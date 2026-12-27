// SPDX-License-Identifier: GPL-3.0-or-later

#include <yams/storage/packed_storage_engine.h>

#include <yams/common/format.h>
#include <yams/common/fs_utils.h>
#include <yams/compression/compression_header.h>
#include <yams/compression/compression_utils.h>
#include <yams/core/thread_annotations.h>
#include <yams/crypto/hasher.h>
#include <yams/metadata/coalesced_batch_lane.h>

#include <spdlog/spdlog.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <cerrno>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <functional>
#include <limits>
#include <map>
#include <mutex>
#include <unordered_map>
#include <unordered_set>

#ifdef _WIN32
#ifndef WIN32_LEAN_AND_MEAN
#define WIN32_LEAN_AND_MEAN
#endif
#ifndef NOMINMAX
#define NOMINMAX
#endif
#include <windows.h>
#else
#include <fcntl.h>
#include <unistd.h>
#include <sys/stat.h>
#endif

namespace yams::storage {

namespace {

constexpr std::uint32_t kPackRecordMagic = 0x314B5059U; // "YPK1" little-endian
constexpr std::uint32_t kFlagTombstone = 1U << 0U;
constexpr std::size_t kRecordHeaderSize = 24;
constexpr std::size_t kMaxSupportedPayloadBytes =
    static_cast<std::size_t>(std::numeric_limits<std::uint32_t>::max()) - 1024U;

struct TransparentStringHash {
    using is_transparent = void;
    std::size_t operator()(std::string_view sv) const noexcept {
        return std::hash<std::string_view>{}(sv);
    }
    std::size_t operator()(const std::string& s) const noexcept {
        return std::hash<std::string_view>{}(s);
    }
};

struct RecordHeader {
    std::uint32_t magic{kPackRecordMagic};
    std::uint32_t flags{0};
    std::uint16_t keyLen{0};
    std::uint16_t reserved{0};
    std::uint32_t payloadLen{0};
    std::uint32_t crc32{0};
    std::uint32_t headerCrc32{0};
};

void writeU16LE(std::byte* dst, std::uint16_t v) noexcept {
    dst[0] = static_cast<std::byte>(v & 0xFFU);
    dst[1] = static_cast<std::byte>((v >> 8U) & 0xFFU);
}

void writeU32LE(std::byte* dst, std::uint32_t v) noexcept {
    dst[0] = static_cast<std::byte>(v & 0xFFU);
    dst[1] = static_cast<std::byte>((v >> 8U) & 0xFFU);
    dst[2] = static_cast<std::byte>((v >> 16U) & 0xFFU);
    dst[3] = static_cast<std::byte>((v >> 24U) & 0xFFU);
}

std::uint16_t readU16LE(const std::byte* src) noexcept {
    return static_cast<std::uint16_t>(std::to_integer<std::uint16_t>(src[0]) |
                                      (std::to_integer<std::uint16_t>(src[1]) << 8U));
}

std::uint32_t readU32LE(const std::byte* src) noexcept {
    return std::to_integer<std::uint32_t>(src[0]) | (std::to_integer<std::uint32_t>(src[1]) << 8U) |
           (std::to_integer<std::uint32_t>(src[2]) << 16U) |
           (std::to_integer<std::uint32_t>(src[3]) << 24U);
}

void encodeHeader(const RecordHeader& h, std::span<std::byte, kRecordHeaderSize> out) noexcept {
    writeU32LE(out.data() + 0, h.magic);
    writeU32LE(out.data() + 4, h.flags);
    writeU16LE(out.data() + 8, h.keyLen);
    writeU16LE(out.data() + 10, h.reserved);
    writeU32LE(out.data() + 12, h.payloadLen);
    writeU32LE(out.data() + 16, h.crc32);
    const auto hdrCrc =
        compression::calculateCRC32(std::span<const std::byte>(out.data(), kRecordHeaderSize - 4));
    writeU32LE(out.data() + 20, hdrCrc);
}

bool decodeHeader(std::span<const std::byte, kRecordHeaderSize> in, RecordHeader& out) noexcept {
    out.magic = readU32LE(in.data() + 0);
    if (out.magic != kPackRecordMagic) {
        return false;
    }
    out.flags = readU32LE(in.data() + 4);
    out.keyLen = readU16LE(in.data() + 8);
    out.reserved = readU16LE(in.data() + 10);
    out.payloadLen = readU32LE(in.data() + 12);
    out.crc32 = readU32LE(in.data() + 16);
    out.headerCrc32 = readU32LE(in.data() + 20);
    if (out.reserved != 0 || out.keyLen == 0 || out.keyLen > 512) {
        return false;
    }
    const auto expectedHdrCrc =
        compression::calculateCRC32(std::span<const std::byte>(in.data(), kRecordHeaderSize - 4));
    return expectedHdrCrc == out.headerCrc32;
}

std::uint32_t computeRecordPayloadCrc(std::uint32_t flags, std::string_view key,
                                      std::span<const std::byte> payload) {
    // Include flags + key + payload in CRC32 so any metadata or payload bit-flip is caught.
    std::vector<std::byte> buf;
    buf.resize(4 + key.size() + payload.size());
    writeU32LE(buf.data(), flags);
    if (!key.empty()) {
        std::memcpy(buf.data() + 4, key.data(), key.size());
    }
    if (!payload.empty()) {
        std::memcpy(buf.data() + 4 + key.size(), payload.data(), payload.size());
    }
    return compression::calculateCRC32(buf);
}

std::filesystem::path segmentFilePath(const std::filesystem::path& packsDir, std::uint64_t segId) {
    return packsDir / yams::format("pack_{:08d}.ypk", segId);
}

bool parseSegmentId(const std::string& filename, std::uint64_t& segIdOut) {
    if (filename.size() < 10 || !filename.starts_with("pack_") || !filename.ends_with(".ypk")) {
        return false;
    }
    const std::size_t digitsStart = 5;
    const std::size_t digitsEnd = filename.size() - 4;
    if (digitsEnd <= digitsStart) {
        return false;
    }
    std::uint64_t val = 0;
    for (std::size_t i = digitsStart; i < digitsEnd; ++i) {
        const char c = filename[i];
        if (c < '0' || c > '9') {
            return false;
        }
        const auto digit = static_cast<std::uint64_t>(c - '0');
        if (val > (std::numeric_limits<std::uint64_t>::max() - digit) / 10ULL) {
            return false;
        }
        val = val * 10ULL + digit;
    }
    if (val == 0) {
        return false;
    }
    segIdOut = val;
    return true;
}

bool isValidPackKey(std::string_view key) noexcept {
    if (key.empty() || key.size() > 512) {
        return false;
    }
    if (key.find("..") != std::string_view::npos || key.find('/') != std::string_view::npos ||
        key.find('\\') != std::string_view::npos) {
        return false;
    }
    return true;
}

/// Ref-counted OS handle for read-only segment access. Holding a `shared_ptr<SegmentReadHandle>`
/// across `pread()` / `ReadFile()` guarantees `compact()` cannot close/reuse an fd mid-read.
struct SegmentReadHandle {
#ifdef _WIN32
    HANDLE handle{INVALID_HANDLE_VALUE};
    explicit SegmentReadHandle(HANDLE h) noexcept : handle(h) {}
    ~SegmentReadHandle() {
        if (handle != INVALID_HANDLE_VALUE) {
            ::CloseHandle(handle);
        }
    }
#else
    int fd{-1};
    explicit SegmentReadHandle(int f) noexcept : fd(f) {}
    ~SegmentReadHandle() {
        if (fd >= 0) {
            ::close(fd);
        }
    }
#endif
    SegmentReadHandle(const SegmentReadHandle&) = delete;
    SegmentReadHandle& operator=(const SegmentReadHandle&) = delete;
};

#ifndef _WIN32
bool writeAllFd(int fd, std::span<const std::byte> data) noexcept {
    std::size_t offset = 0;
    while (offset < data.size()) {
        const ssize_t n = ::write(fd, data.data() + offset, data.size() - offset);
        if (n < 0) {
            if (errno == EINTR) {
                continue;
            }
            return false;
        }
        offset += static_cast<std::size_t>(n);
    }
    return true;
}

bool preadAllFd(int fd, std::span<std::byte> out, std::uint64_t fileOffset) noexcept {
    std::size_t done = 0;
    while (done < out.size()) {
        const ssize_t n = ::pread(fd, out.data() + done, out.size() - done,
                                  static_cast<off_t>(fileOffset + done));
        if (n < 0) {
            if (errno == EINTR) {
                continue;
            }
            return false;
        }
        if (n == 0) {
            return false;
        }
        done += static_cast<std::size_t>(n);
    }
    return true;
}
#else
bool writeAllHandle(HANDLE h, std::span<const std::byte> data) noexcept {
    std::size_t offset = 0;
    while (offset < data.size()) {
        const DWORD chunk = static_cast<DWORD>(
            std::min<std::size_t>(data.size() - offset, std::numeric_limits<DWORD>::max()));
        DWORD written = 0;
        if (!::WriteFile(h, data.data() + offset, chunk, &written, nullptr) || written == 0) {
            return false;
        }
        offset += static_cast<std::size_t>(written);
    }
    return true;
}

bool preadAllHandle(HANDLE h, std::span<std::byte> out, std::uint64_t fileOffset) noexcept {
    std::size_t done = 0;
    while (done < out.size()) {
        const DWORD chunk = static_cast<DWORD>(
            std::min<std::size_t>(out.size() - done, std::numeric_limits<DWORD>::max()));
        const std::uint64_t cur = fileOffset + done;
        OVERLAPPED ov{};
        ov.Offset = static_cast<DWORD>(cur & 0xFFFFFFFFULL);
        ov.OffsetHigh = static_cast<DWORD>((cur >> 32U) & 0xFFFFFFFFULL);
        DWORD got = 0;
        if (!::ReadFile(h, out.data() + done, chunk, &got, &ov) || got == 0) {
            return false;
        }
        done += static_cast<std::size_t>(got);
    }
    return true;
}
#endif

struct PackEntry {
    std::uint64_t segmentId{0};
    std::uint64_t payloadOffset{0};
    std::uint32_t payloadLen{0};
    std::uint32_t crc32{0};
    std::uint32_t flags{0};
};

struct SegmentStats {
    std::uint64_t totalBytes{0};
    std::uint64_t deadBytes{0};
    std::uint64_t liveObjects{0};
    bool hasTombstones{false};
};

enum class WriteOpKind : std::uint8_t {
    Store,
    Replace,
    ReplaceIfExists,
    CompactRelocate,
    Remove,
};

struct WriteRequest {
    WriteOpKind kind{WriteOpKind::Store};
    std::string key;
    std::vector<std::byte> data;
    std::uint64_t expectedSegmentId{0};
    std::uint64_t expectedPayloadOffset{0};
};

} // namespace

struct PackedStorageEngine::Impl {
    PackedStorageConfig config;
    std::filesystem::path packsDir;
    std::shared_ptr<IStorageEngine> fallback;

    mutable std::mutex indexMutex;
    std::unordered_map<std::string, PackEntry, TransparentStringHash, std::equal_to<>>
        index YAMS_GUARDED_BY(indexMutex);
    std::map<std::uint64_t, SegmentStats> segments YAMS_GUARDED_BY(indexMutex);

    mutable std::mutex fdMutex;
    mutable std::unordered_map<std::uint64_t, std::shared_ptr<SegmentReadHandle>>
        readHandles YAMS_GUARDED_BY(fdMutex);

    mutable std::mutex compactMutex;

#ifdef _WIN32
    HANDLE activeHandle{INVALID_HANDLE_VALUE};
#else
    int activeFd{-1};
#endif
    std::atomic<std::uint64_t> activeSegmentId{0};
    std::uint64_t activeSegmentOffset{0};

    // Reused staging buffer on the single writer thread (zero per-batch reallocs).
    std::vector<std::byte> writeBuffer;

    mutable StorageStats stats;
    std::atomic<std::uint64_t> groupCommitBatches{0};
    std::atomic<std::uint64_t> groupCommitItems{0};
    std::atomic<std::uint64_t> fsyncCount{0};
    std::atomic<std::uint64_t> recoveredTruncations{0};

    std::unique_ptr<metadata::CoalescedBatchLane<WriteRequest, uint64_t>> writeLane;

    Impl(PackedStorageConfig cfg, std::shared_ptr<IStorageEngine> fb)
        : config(std::move(cfg)), packsDir(config.basePath / "packs"), fallback(std::move(fb)) {
        if (config.maxPackedObjectBytes > kMaxSupportedPayloadBytes) {
            config.maxPackedObjectBytes = kMaxSupportedPayloadBytes;
        }
        if (config.readOnly) {
            recoverSegments();
            return;
        }
        std::filesystem::create_directories(packsDir);
        recoverSegments();
        if (activeSegmentId.load(std::memory_order_acquire) == 0 || !hasActiveWriterHandle()) {
            (void)openNextSegment();
        }
        writeBuffer.reserve(
            std::min<std::size_t>(config.maxPackedObjectBytes * 4, 4ULL * 1024ULL * 1024ULL));

        metadata::CoalescedBatchLane<WriteRequest, uint64_t>::Options laneOpts;
        laneOpts.maxBatchCount = std::max<std::size_t>(1, config.maxBatchCount);
        laneOpts.maxDelay = config.maxBatchDelay;
        laneOpts.threadName = "yams-pack-wal";
        laneOpts.adaptiveCoalescing = true;

        writeLane = std::make_unique<metadata::CoalescedBatchLane<WriteRequest, uint64_t>>(
            std::move(laneOpts),
            [this](std::vector<WriteRequest>& batch) { return commitBatch(batch); });
    }

    ~Impl() {
        if (writeLane) {
            writeLane->shutdown();
        }
        closeAllHandles();
    }

    bool hasActiveWriterHandle() const noexcept {
#ifdef _WIN32
        return activeHandle != INVALID_HANDLE_VALUE;
#else
        return activeFd >= 0;
#endif
    }

    void closeActiveWriterHandle() noexcept {
#ifdef _WIN32
        if (activeHandle != INVALID_HANDLE_VALUE) {
            ::CloseHandle(activeHandle);
            activeHandle = INVALID_HANDLE_VALUE;
        }
#else
        if (activeFd >= 0) {
            ::close(activeFd);
            activeFd = -1;
        }
#endif
    }

    void closeAllHandles() {
        closeActiveWriterHandle();
        std::lock_guard lock(fdMutex);
        readHandles.clear();
    }

    void evictReadHandle(std::uint64_t segId) {
        std::lock_guard lock(fdMutex);
        readHandles.erase(segId);
    }

    std::shared_ptr<SegmentReadHandle> getOrOpenReadHandle(std::uint64_t segId) const {
        static constexpr std::size_t kMaxCachedReadHandles = 64;
        std::lock_guard lock(fdMutex);
        if (auto it = readHandles.find(segId); it != readHandles.end()) {
            return it->second;
        }
        const auto path = segmentFilePath(packsDir, segId);
#ifdef _WIN32
        const auto pathW = path.wstring();
        HANDLE h = ::CreateFileW(
            pathW.c_str(), GENERIC_READ, FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE,
            nullptr, OPEN_EXISTING, FILE_ATTRIBUTE_NORMAL | FILE_FLAG_RANDOM_ACCESS, nullptr);
        if (h == INVALID_HANDLE_VALUE) {
            return nullptr;
        }
        auto handle = std::make_shared<SegmentReadHandle>(h);
#else
        const int fd = ::open(path.c_str(), O_RDONLY | O_CLOEXEC);
        if (fd < 0) {
            return nullptr;
        }
        auto handle = std::make_shared<SegmentReadHandle>(fd);
#endif
        if (readHandles.size() >= kMaxCachedReadHandles) {
            const std::uint64_t curActive = activeSegmentId.load(std::memory_order_acquire);
            auto victim = readHandles.end();
            for (auto it = readHandles.begin(); it != readHandles.end(); ++it) {
                if (it->first == curActive) {
                    continue;
                }
                if (victim == readHandles.end() || it->first < victim->first) {
                    victim = it;
                }
            }
            if (victim == readHandles.end()) {
                victim = readHandles.begin();
            }
            if (victim != readHandles.end()) {
                readHandles.erase(victim);
            }
        }
        readHandles.emplace(segId, handle);
        return handle;
    }

    Result<void> readSegmentSlice(std::uint64_t segId, std::uint64_t offset,
                                  std::span<std::byte> out) const {
        auto handle = getOrOpenReadHandle(segId);
        if (!handle) {
            return Error{ErrorCode::ChunkNotFound, "Pack segment unavailable for reading"};
        }
#ifdef _WIN32
        if (!preadAllHandle(handle->handle, out, offset)) {
            return Error{ErrorCode::IOError, "Short read from pack segment"};
        }
#else
        if (!preadAllFd(handle->fd, out, offset)) {
            return Error{ErrorCode::IOError, "Short read from pack segment"};
        }
#endif
        return {};
    }

    Result<void> reopenCurrentActiveSegment() {
        const std::uint64_t curId = activeSegmentId.load(std::memory_order_relaxed);
        if (curId == 0) {
            return openNextSegment();
        }
        const auto path = segmentFilePath(packsDir, curId);
#ifdef _WIN32
        const auto pathW = path.wstring();
        HANDLE h = ::CreateFileW(pathW.c_str(), FILE_APPEND_DATA | GENERIC_WRITE,
                                 FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE, nullptr,
                                 OPEN_ALWAYS, FILE_ATTRIBUTE_NORMAL, nullptr);
        if (h == INVALID_HANDLE_VALUE) {
            return Error{ErrorCode::IOError, "Failed to reopen pack segment " + path.string() +
                                                 " (win32 err=" + std::to_string(::GetLastError()) +
                                                 ")"};
        }
        LARGE_INTEGER endPos{};
        LARGE_INTEGER zero{};
        if (!::SetFilePointerEx(h, zero, &endPos, FILE_END)) {
            const DWORD err = ::GetLastError();
            ::CloseHandle(h);
            return Error{ErrorCode::IOError, "Failed to seek pack segment to EOF (win32 err=" +
                                                 std::to_string(err) + ")"};
        }
        closeActiveWriterHandle();
        activeHandle = h;
        activeSegmentOffset = static_cast<std::uint64_t>(endPos.QuadPart);
#else
        const int fd = ::open(path.c_str(), O_WRONLY | O_CREAT | O_APPEND | O_CLOEXEC, 0644);
        if (fd < 0) {
            return Error{ErrorCode::IOError, "Failed to reopen pack segment " + path.string() +
                                                 ": " + std::strerror(errno)};
        }
        struct stat st{};
        if (::fstat(fd, &st) != 0) {
            const int err = errno;
            ::close(fd);
            return Error{ErrorCode::IOError, "Failed to fstat pack segment " + path.string() +
                                                 ": " + std::strerror(err)};
        }
        closeActiveWriterHandle();
        activeFd = fd;
        activeSegmentOffset = st.st_size > 0 ? static_cast<std::uint64_t>(st.st_size) : 0;
#endif
        return {};
    }

    Result<void> openNextSegment() {
        const std::uint64_t nextId = activeSegmentId.load(std::memory_order_relaxed) + 1;
        const auto path = segmentFilePath(packsDir, nextId);
#ifdef _WIN32
        const auto pathW = path.wstring();
        HANDLE h = ::CreateFileW(pathW.c_str(), FILE_APPEND_DATA | GENERIC_WRITE,
                                 FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE, nullptr,
                                 OPEN_ALWAYS, FILE_ATTRIBUTE_NORMAL, nullptr);
        if (h == INVALID_HANDLE_VALUE) {
            return Error{ErrorCode::IOError, "Failed to create pack segment " + path.string() +
                                                 " (win32 err=" + std::to_string(::GetLastError()) +
                                                 ")"};
        }
        LARGE_INTEGER zero{};
        if (!::SetFilePointerEx(h, zero, nullptr, FILE_END)) {
            const DWORD err = ::GetLastError();
            ::CloseHandle(h);
            return Error{ErrorCode::IOError, "Failed to seek pack segment to EOF (win32 err=" +
                                                 std::to_string(err) + ")"};
        }
        closeActiveWriterHandle();
        activeHandle = h;
#else
        const int fd = ::open(path.c_str(), O_WRONLY | O_CREAT | O_APPEND | O_CLOEXEC, 0644);
        if (fd < 0) {
            return Error{ErrorCode::IOError, "Failed to create pack segment " + path.string() +
                                                 ": " + std::strerror(errno)};
        }
        closeActiveWriterHandle();
        activeFd = fd;
        if (config.fsyncOnCommit) {
            (void)common::fsyncDirectory(packsDir);
        }
#endif
        activeSegmentOffset = 0;
        {
            std::lock_guard lock(indexMutex);
            activeSegmentId.store(nextId, std::memory_order_release);
            segments.try_emplace(nextId, SegmentStats{});
        }
        return {};
    }

    bool rollbackActiveSegmentToOffset(std::uint64_t targetOffset) noexcept {
#ifdef _WIN32
        if (activeHandle == INVALID_HANDLE_VALUE) {
            return false;
        }
        LARGE_INTEGER li{};
        li.QuadPart = static_cast<LONGLONG>(targetOffset);
        if (!::SetFilePointerEx(activeHandle, li, nullptr, FILE_BEGIN) ||
            !::SetEndOfFile(activeHandle)) {
            return false;
        }
        if (config.fsyncOnCommit) {
            (void)::FlushFileBuffers(activeHandle);
        }
        return true;
#else
        if (activeFd < 0) {
            return false;
        }
        if (::ftruncate(activeFd, static_cast<off_t>(targetOffset)) != 0) {
            return false;
        }
        if (config.fsyncOnCommit) {
            (void)common::syncFileDescriptor(activeFd);
        }
        return true;
#endif
    }

    Result<void> appendAndSyncActiveSegment(std::span<const std::byte> bytes) {
        if (!hasActiveWriterHandle()) {
            return Error{ErrorCode::InvalidState, "Active pack segment handle is not open"};
        }
        const std::uint64_t priorOffset = activeSegmentOffset;
#ifdef _WIN32
        if (!writeAllHandle(activeHandle, bytes)) {
            const DWORD err = ::GetLastError();
            if (!rollbackActiveSegmentToOffset(priorOffset)) {
                (void)openNextSegment();
            }
            return Error{ErrorCode::WriteError,
                         "Failed to write pack batch (win32 err=" + std::to_string(err) + ")"};
        }
        if (config.fsyncOnCommit) {
            if (!::FlushFileBuffers(activeHandle)) {
                const DWORD err = ::GetLastError();
                if (!rollbackActiveSegmentToOffset(priorOffset)) {
                    (void)openNextSegment();
                }
                return Error{ErrorCode::IOError,
                             "FlushFileBuffers failed on pack segment (win32 err=" +
                                 std::to_string(err) + ")"};
            }
            fsyncCount.fetch_add(1, std::memory_order_relaxed);
        }
        return {};
#else
        if (!writeAllFd(activeFd, bytes)) {
            const int err = errno;
            if (!rollbackActiveSegmentToOffset(priorOffset)) {
                (void)openNextSegment();
            }
            return Error{ErrorCode::WriteError,
                         "Failed to write pack batch: " + std::string(std::strerror(err))};
        }
        if (config.fsyncOnCommit) {
            if (!common::syncFileDescriptor(activeFd)) {
                if (!rollbackActiveSegmentToOffset(priorOffset)) {
                    (void)openNextSegment();
                }
                return Error{ErrorCode::IOError, "Failed to fsync pack segment"};
            }
            fsyncCount.fetch_add(1, std::memory_order_relaxed);
        }
        return {};
#endif
    }

    void recoverSegments() {
        std::vector<std::pair<std::uint64_t, std::filesystem::path>> found;
        std::error_code ec;
        for (const auto& entry : std::filesystem::directory_iterator(packsDir, ec)) {
            if (!entry.is_regular_file(ec)) {
                continue;
            }
            std::uint64_t segId = 0;
            if (parseSegmentId(entry.path().filename().string(), segId)) {
                found.emplace_back(segId, entry.path());
            }
        }
        std::sort(found.begin(), found.end(),
                  [](const auto& a, const auto& b) { return a.first < b.first; });

        std::lock_guard lock(indexMutex);
        bool latestSegmentClean = true;
        for (std::size_t idx = 0; idx < found.size(); ++idx) {
            const auto& [segId, path] = found[idx];
            const bool isLatestSegment = (idx + 1 == found.size());
            const auto fileSize = std::filesystem::file_size(path, ec);
            if (ec) {
                if (isLatestSegment) {
                    activeSegmentId.store(segId, std::memory_order_release);
                    latestSegmentClean = false;
                }
                continue;
            }
            std::ifstream in(path, std::ios::binary);
            if (!in) {
                if (isLatestSegment) {
                    activeSegmentId.store(segId, std::memory_order_release);
                    latestSegmentClean = false;
                }
                continue;
            }

            std::uint64_t pos = 0;
            std::uint64_t validEnd = 0;
            auto& segStats = segments[segId];

            while (pos + kRecordHeaderSize <= fileSize) {
                std::array<std::byte, kRecordHeaderSize> hdrBuf{};
                in.seekg(static_cast<std::streamoff>(pos), std::ios::beg);
                in.read(reinterpret_cast<char*>(hdrBuf.data()), kRecordHeaderSize);
                if (!in || static_cast<std::size_t>(in.gcount()) != kRecordHeaderSize) {
                    break;
                }
                RecordHeader hdr{};
                if (!decodeHeader(hdrBuf, hdr)) {
                    break;
                }
                const std::uint64_t recordSize =
                    kRecordHeaderSize + static_cast<std::uint64_t>(hdr.keyLen) + hdr.payloadLen;
                if (pos + recordSize > fileSize) {
                    break;
                }
                std::string key(hdr.keyLen, '\0');
                in.read(key.data(), hdr.keyLen);
                if (!in || static_cast<std::size_t>(in.gcount()) != hdr.keyLen) {
                    break;
                }
                std::vector<std::byte> payload(hdr.payloadLen);
                if (hdr.payloadLen > 0) {
                    in.read(reinterpret_cast<char*>(payload.data()), hdr.payloadLen);
                    if (!in || static_cast<std::size_t>(in.gcount()) != hdr.payloadLen) {
                        break;
                    }
                }
                if (computeRecordPayloadCrc(hdr.flags, key, payload) != hdr.crc32) {
                    break;
                }

                const std::uint64_t payloadOffset = pos + kRecordHeaderSize + hdr.keyLen;
                const bool isTombstone = (hdr.flags & kFlagTombstone) != 0;
                if (isTombstone) {
                    if (auto it = index.find(key); it != index.end()) {
                        auto& oldSeg = segments[it->second.segmentId];
                        oldSeg.deadBytes += kRecordHeaderSize + key.size() + it->second.payloadLen;
                        if (oldSeg.liveObjects > 0) {
                            --oldSeg.liveObjects;
                        }
                        index.erase(it);
                    }
                    segStats.deadBytes += recordSize;
                    segStats.hasTombstones = true;
                } else {
                    if (auto it = index.find(key); it != index.end()) {
                        auto& oldSeg = segments[it->second.segmentId];
                        oldSeg.deadBytes += kRecordHeaderSize + key.size() + it->second.payloadLen;
                        if (oldSeg.liveObjects > 0) {
                            --oldSeg.liveObjects;
                        }
                    }
                    index[key] = PackEntry{.segmentId = segId,
                                           .payloadOffset = payloadOffset,
                                           .payloadLen = hdr.payloadLen,
                                           .crc32 = hdr.crc32,
                                           .flags = hdr.flags};
                    ++segStats.liveObjects;
                }
                pos += recordSize;
                validEnd = pos;
            }
            in.close();

            // Truncate torn/incomplete trailing bytes ONLY on the latest active segment when opened
            // read-write. Read-only openers (e.g., `yams doctor` against a live daemon) never
            // mutate segment files.
            if (validEnd < fileSize) {
                if (isLatestSegment && !config.readOnly) {
                    std::error_code truncEc;
                    std::filesystem::resize_file(path, validEnd, truncEc);
                    if (!truncEc) {
#ifndef _WIN32
                        if (config.fsyncOnCommit) {
                            (void)common::fsyncFile(path);
                        }
#endif
                        recoveredTruncations.fetch_add(1, std::memory_order_relaxed);
                        spdlog::warn(
                            "PackedStorageEngine: truncated torn tail on {} ({} -> {} bytes)",
                            path.filename().string(), fileSize, validEnd);
                    } else {
                        spdlog::error("PackedStorageEngine: failed to truncate torn tail on {}: "
                                      "{}; rolling to fresh segment",
                                      path.filename().string(), truncEc.message());
                        segStats.totalBytes = fileSize;
                        activeSegmentId.store(segId, std::memory_order_release);
                        activeSegmentOffset = fileSize;
                        latestSegmentClean = false;
                        continue;
                    }
                } else if (isLatestSegment && config.readOnly) {
                    spdlog::debug("PackedStorageEngine (read-only): ignoring trailing {} bytes "
                                  "on active segment {}",
                                  fileSize - validEnd, path.filename().string());
                } else {
                    spdlog::error("PackedStorageEngine: detected corruption in sealed segment {} "
                                  "at offset {} / {}; preserving file without truncation",
                                  path.filename().string(), validEnd, fileSize);
                }
            }
            segStats.totalBytes = (isLatestSegment && !config.readOnly) ? validEnd : fileSize;
            activeSegmentId.store(segId, std::memory_order_release);
            activeSegmentOffset = validEnd;
        }

        if (config.readOnly) {
            return;
        }

        // Reopen the latest segment for append only if it recovered cleanly.
        const std::uint64_t latestId = activeSegmentId.load(std::memory_order_acquire);
        if (latestId > 0 && latestSegmentClean) {
            const auto activePath = segmentFilePath(packsDir, latestId);
            std::error_code szEc;
            const auto actualSize = std::filesystem::file_size(activePath, szEc);
            if (!szEc && actualSize == activeSegmentOffset) {
#ifdef _WIN32
                const auto pathW = activePath.wstring();
                HANDLE h = ::CreateFileW(pathW.c_str(), FILE_APPEND_DATA | GENERIC_WRITE,
                                         FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE,
                                         nullptr, OPEN_EXISTING, FILE_ATTRIBUTE_NORMAL, nullptr);
                if (h != INVALID_HANDLE_VALUE) {
                    LARGE_INTEGER zero{};
                    if (::SetFilePointerEx(h, zero, nullptr, FILE_END)) {
                        activeHandle = h;
                    } else {
                        ::CloseHandle(h);
                    }
                }
#else
                activeFd = ::open(activePath.c_str(), O_WRONLY | O_APPEND | O_CLOEXEC, 0644);
#endif
            }
        }
        if (latestId > 0) {
            stats.totalObjects.store(index.size(), std::memory_order_relaxed);
            std::uint64_t liveBytes = 0;
            for (const auto& [k, e] : index) {
                liveBytes += e.payloadLen;
            }
            stats.totalBytes.store(liveBytes, std::memory_order_relaxed);
        }
    }

    Result<std::vector<uint64_t>> commitBatch(std::vector<WriteRequest>& batch) {
        std::vector<uint64_t> sizes(batch.size(), 0);
        if (batch.empty()) {
            return sizes;
        }

        struct PendingIndexUpdate {
            std::size_t reqIdx{0};
            std::string key;
            bool isTombstone{false};
            std::uint64_t relPayloadOffset{0};
            std::uint32_t payloadLen{0};
            std::uint32_t crc32{0};
            std::uint32_t flags{0};
            std::uint64_t recordSize{0};
        };

        std::vector<PendingIndexUpdate> updates;
        updates.reserve(batch.size());
        writeBuffer.clear();

        // Track intra-batch mutations (both writes AND deletes) so sequences like
        // [Remove(K), Store(K)] or [Remove(K), ReplaceIfExists(K)] are strictly linearizable.
        std::unordered_map<std::string, uint64_t> batchWrittenKeys;
        std::unordered_set<std::string> batchDeletedKeys;
        {
            std::lock_guard lock(indexMutex);
            for (std::size_t i = 0; i < batch.size(); ++i) {
                const auto& req = batch[i];
                const auto existingIt = index.find(req.key);
                const bool existsInIndex = existingIt != index.end();
                const auto batchIt = batchWrittenKeys.find(req.key);
                const bool existsInBatch = batchIt != batchWrittenKeys.end();
                const bool deletedInBatch = batchDeletedKeys.contains(req.key);
                const bool effectivelyExists = existsInBatch || (existsInIndex && !deletedInBatch);

                if (req.kind == WriteOpKind::Store) {
                    if (existsInBatch) {
                        sizes[i] = batchIt->second;
                        continue;
                    }
                    if (existsInIndex && !deletedInBatch) {
                        sizes[i] = existingIt->second.payloadLen;
                        continue;
                    }
                } else if (req.kind == WriteOpKind::ReplaceIfExists) {
                    if (!effectivelyExists) {
                        sizes[i] = UINT64_MAX;
                        continue;
                    }
                } else if (req.kind == WriteOpKind::CompactRelocate) {
                    // Only relocate if the key is still live at the EXACT (segId, offset)
                    // snapshotted by compact(), preventing ABA overwrite of concurrent replaces.
                    if (existsInBatch || deletedInBatch || !existsInIndex ||
                        existingIt->second.segmentId != req.expectedSegmentId ||
                        existingIt->second.payloadOffset != req.expectedPayloadOffset) {
                        sizes[i] = UINT64_MAX;
                        continue;
                    }
                } else if (req.kind == WriteOpKind::Remove) {
                    if (!effectivelyExists) {
                        sizes[i] = UINT64_MAX;
                        continue;
                    }
                }

                const bool isTombstone = (req.kind == WriteOpKind::Remove);
                const std::uint32_t flags = isTombstone ? kFlagTombstone : 0U;
                const std::span<const std::byte> payload =
                    isTombstone ? std::span<const std::byte>{}
                                : std::span<const std::byte>(req.data);
                const std::uint32_t crc = computeRecordPayloadCrc(flags, req.key, payload);
                const std::size_t recStart = writeBuffer.size();
                const std::size_t recSize = kRecordHeaderSize + req.key.size() + payload.size();

                writeBuffer.resize(recStart + recSize);
                RecordHeader hdr{};
                hdr.magic = kPackRecordMagic;
                hdr.flags = flags;
                hdr.keyLen = static_cast<std::uint16_t>(req.key.size());
                hdr.reserved = 0;
                hdr.payloadLen = static_cast<std::uint32_t>(payload.size());
                hdr.crc32 = crc;
                encodeHeader(hdr, std::span<std::byte, kRecordHeaderSize>(
                                      writeBuffer.data() + recStart, kRecordHeaderSize));
                std::memcpy(writeBuffer.data() + recStart + kRecordHeaderSize, req.key.data(),
                            req.key.size());
                if (!payload.empty()) {
                    std::memcpy(writeBuffer.data() + recStart + kRecordHeaderSize + req.key.size(),
                                payload.data(), payload.size());
                }

                updates.push_back(PendingIndexUpdate{
                    .reqIdx = i,
                    .key = req.key,
                    .isTombstone = isTombstone,
                    .relPayloadOffset = recStart + kRecordHeaderSize + req.key.size(),
                    .payloadLen = static_cast<std::uint32_t>(payload.size()),
                    .crc32 = crc,
                    .flags = flags,
                    .recordSize = recSize});
                sizes[i] = static_cast<uint64_t>(payload.size());
                if (isTombstone) {
                    batchWrittenKeys.erase(req.key);
                    batchDeletedKeys.insert(req.key);
                } else {
                    batchDeletedKeys.erase(req.key);
                    batchWrittenKeys[req.key] = static_cast<uint64_t>(payload.size());
                }
            }
        }

        if (updates.empty()) {
            return sizes;
        }

        if (!hasActiveWriterHandle()) {
            if (auto reopen = reopenCurrentActiveSegment(); !reopen) {
                stats.failedOperations.fetch_add(updates.size(), std::memory_order_relaxed);
                return reopen.error();
            }
        }

        // Roll to a new segment if this batch would push the active segment past maxSegmentBytes.
        if (activeSegmentOffset > 0 &&
            activeSegmentOffset + writeBuffer.size() > config.maxSegmentBytes) {
            if (auto roll = openNextSegment(); !roll) {
                stats.failedOperations.fetch_add(updates.size(), std::memory_order_relaxed);
                return roll.error();
            }
        }

        const std::uint64_t baseOffset = activeSegmentOffset;
        if (auto writeRes = appendAndSyncActiveSegment(writeBuffer); !writeRes) {
            stats.failedOperations.fetch_add(updates.size(), std::memory_order_relaxed);
            return writeRes.error();
        }
        activeSegmentOffset += writeBuffer.size();
        groupCommitBatches.fetch_add(1, std::memory_order_relaxed);
        groupCommitItems.fetch_add(updates.size(), std::memory_order_relaxed);

        // Publish to in-memory index ONLY AFTER fsync has succeeded (TLA+ NoSilentLossOfAcked).
        const std::uint64_t curSegId = activeSegmentId.load(std::memory_order_relaxed);
        {
            std::lock_guard lock(indexMutex);
            auto& activeSeg = segments[curSegId];
            activeSeg.totalBytes = activeSegmentOffset;
            for (const auto& u : updates) {
                if (u.isTombstone) {
                    if (auto it = index.find(u.key); it != index.end()) {
                        auto& oldSeg = segments[it->second.segmentId];
                        oldSeg.deadBytes +=
                            kRecordHeaderSize + u.key.size() + it->second.payloadLen;
                        if (oldSeg.liveObjects > 0) {
                            --oldSeg.liveObjects;
                        }
                        stats.totalObjects.fetch_sub(1, std::memory_order_relaxed);
                        stats.totalBytes.fetch_sub(it->second.payloadLen,
                                                   std::memory_order_relaxed);
                        index.erase(it);
                    }
                    activeSeg.deadBytes += u.recordSize;
                    activeSeg.hasTombstones = true;
                    stats.deleteOperations.fetch_add(1, std::memory_order_relaxed);
                } else {
                    if (auto it = index.find(u.key); it != index.end()) {
                        auto& oldSeg = segments[it->second.segmentId];
                        oldSeg.deadBytes +=
                            kRecordHeaderSize + u.key.size() + it->second.payloadLen;
                        if (oldSeg.liveObjects > 0) {
                            --oldSeg.liveObjects;
                        }
                        stats.totalBytes.fetch_sub(it->second.payloadLen,
                                                   std::memory_order_relaxed);
                    } else {
                        stats.totalObjects.fetch_add(1, std::memory_order_relaxed);
                    }
                    index[u.key] = PackEntry{.segmentId = curSegId,
                                             .payloadOffset = baseOffset + u.relPayloadOffset,
                                             .payloadLen = u.payloadLen,
                                             .crc32 = u.crc32,
                                             .flags = u.flags};
                    ++activeSeg.liveObjects;
                    stats.totalBytes.fetch_add(u.payloadLen, std::memory_order_relaxed);
                    stats.writeOperations.fetch_add(1, std::memory_order_relaxed);
                }
            }
        }
        return sizes;
    }
};

PackedStorageEngine::PackedStorageEngine(PackedStorageConfig config,
                                         std::shared_ptr<IStorageEngine> fallback)
    : pImpl(std::make_unique<Impl>(std::move(config), std::move(fallback))) {}

PackedStorageEngine::~PackedStorageEngine() = default;

Result<void> PackedStorageEngine::store(std::string_view hash, std::span<const std::byte> data) {
    if (pImpl->config.readOnly) {
        return Error{ErrorCode::PermissionDenied, "PackedStorageEngine is read-only"};
    }
    if (!isValidPackKey(hash)) {
        return Error{ErrorCode::InvalidArgument, "Invalid pack storage key"};
    }
    if (data.size() > pImpl->config.maxPackedObjectBytes) {
        if (pImpl->fallback) {
            return pImpl->fallback->store(hash, data);
        }
        return Error{ErrorCode::InvalidArgument, "Object exceeds maxPackedObjectBytes"};
    }
    // Fast-path dedup check (O(1) in-memory, zero allocations, zero syscalls).
    {
        std::lock_guard lock(pImpl->indexMutex);
        if (pImpl->index.find(hash) != pImpl->index.end()) {
            return {};
        }
    }
    WriteRequest req{WriteOpKind::Store, std::string(hash),
                     std::vector<std::byte>(data.begin(), data.end()), 0, 0};
    auto res = pImpl->writeLane->submit(std::move(req)).get();
    if (!res) {
        return res.error();
    }
    return {};
}

Result<void> PackedStorageEngine::replace(std::string_view hash, std::span<const std::byte> data) {
    if (pImpl->config.readOnly) {
        return Error{ErrorCode::PermissionDenied, "PackedStorageEngine is read-only"};
    }
    if (!isValidPackKey(hash)) {
        return Error{ErrorCode::InvalidArgument, "Invalid pack storage key"};
    }
    if (data.size() > pImpl->config.maxPackedObjectBytes) {
        if (!pImpl->fallback) {
            return Error{ErrorCode::InvalidArgument, "Object exceeds maxPackedObjectBytes"};
        }
        // Write oversized payload to fallback first, then unconditionally tombstone any prior or
        // concurrently queued packed copy on writeLane so the pack tier never shadows it.
        if (auto fb = pImpl->fallback->replace(hash, data); !fb) {
            return fb;
        }
        WriteRequest rmReq{WriteOpKind::Remove, std::string(hash), {}, 0, 0};
        auto rmRes = pImpl->writeLane->submit(std::move(rmReq)).get();
        if (!rmRes) {
            return rmRes.error();
        }
        return {};
    }
    WriteRequest req{WriteOpKind::Replace, std::string(hash),
                     std::vector<std::byte>(data.begin(), data.end()), 0, 0};
    auto res = pImpl->writeLane->submit(std::move(req)).get();
    if (!res) {
        return res.error();
    }
    // Clean up any shadowed legacy/oversized fallback copy now that the packed copy is durable.
    if (pImpl->fallback) {
        auto fbRes = pImpl->fallback->remove(hash);
        if (!fbRes && fbRes.error().code != ErrorCode::ChunkNotFound &&
            fbRes.error().code != ErrorCode::FileNotFound &&
            fbRes.error().code != ErrorCode::NotFound) {
            return fbRes;
        }
    }
    return {};
}

Result<void> PackedStorageEngine::replaceIfExists(std::string_view hash,
                                                  std::span<const std::byte> data) {
    if (pImpl->config.readOnly) {
        return Error{ErrorCode::PermissionDenied, "PackedStorageEngine is read-only"};
    }
    if (!isValidPackKey(hash)) {
        return Error{ErrorCode::InvalidArgument, "Invalid pack storage key"};
    }
    if (data.size() > pImpl->config.maxPackedObjectBytes) {
        if (!pImpl->fallback) {
            return Error{ErrorCode::ChunkNotFound, "Object not found"};
        }
        bool inPack = false;
        {
            std::lock_guard lock(pImpl->indexMutex);
            inPack = pImpl->index.find(hash) != pImpl->index.end();
        }
        if (inPack) {
            if (auto fb = pImpl->fallback->replace(hash, data); !fb) {
                return fb;
            }
        } else {
            if (auto fb = pImpl->fallback->replaceIfExists(hash, data); !fb) {
                return fb;
            }
        }
        // Unconditionally tombstone on writeLane in case a concurrent store(hash, small) landed.
        WriteRequest rmReq{WriteOpKind::Remove, std::string(hash), {}, 0, 0};
        auto rmRes = pImpl->writeLane->submit(std::move(rmReq)).get();
        if (!rmRes) {
            return rmRes.error();
        }
        return {};
    }
    WriteRequest req{WriteOpKind::ReplaceIfExists, std::string(hash),
                     std::vector<std::byte>(data.begin(), data.end()), 0, 0};
    auto res = pImpl->writeLane->submit(std::move(req)).get();
    if (!res) {
        return res.error();
    }
    if (res.value() == UINT64_MAX) {
        if (pImpl->fallback) {
            return pImpl->fallback->replaceIfExists(hash, data);
        }
        return Error{ErrorCode::ChunkNotFound, "Object does not exist"};
    }
    return {};
}

Result<std::vector<std::byte>> PackedStorageEngine::retrieve(std::string_view hash) const {
    if (!isValidPackKey(hash)) {
        return Error{ErrorCode::InvalidArgument, "Invalid pack storage key"};
    }

    for (int attempt = 0; attempt < 2; ++attempt) {
        PackEntry entry{};
        bool found = false;
        {
            std::lock_guard lock(pImpl->indexMutex);
            if (auto it = pImpl->index.find(hash); it != pImpl->index.end()) {
                entry = it->second;
                found = true;
            }
        }
        if (!found) {
            if (pImpl->fallback) {
                return pImpl->fallback->retrieve(hash);
            }
            return Error{ErrorCode::ChunkNotFound, "Object not found"};
        }

        std::vector<std::byte> payload(entry.payloadLen);
        if (entry.payloadLen > 0) {
            if (auto r = pImpl->readSegmentSlice(entry.segmentId, entry.payloadOffset, payload);
                !r) {
                // Retry once if compact() relocated and unlinked the segment between index lookup
                // and opening the read handle.
                if (attempt == 0 && r.error().code == ErrorCode::ChunkNotFound) {
                    continue;
                }
                pImpl->stats.failedOperations.fetch_add(1, std::memory_order_relaxed);
                return r.error();
            }
        }
        if (computeRecordPayloadCrc(entry.flags, hash, payload) != entry.crc32) {
            pImpl->stats.failedOperations.fetch_add(1, std::memory_order_relaxed);
            return Error{ErrorCode::CorruptedData, "Pack record CRC32 mismatch"};
        }
        if (pImpl->config.verifyReads && !hash.ends_with(".manifest")) {
            auto contentBytes = bytesForContentHash(payload);
            if (!contentBytes ||
                crypto::SHA256Hasher::hash(std::span<const std::byte>(
                    contentBytes.value().data(), contentBytes.value().size())) != hash) {
                pImpl->stats.failedOperations.fetch_add(1, std::memory_order_relaxed);
                return Error{ErrorCode::CorruptedData, "Pack object SHA-256 mismatch"};
            }
        }
        pImpl->stats.readOperations.fetch_add(1, std::memory_order_relaxed);
        return payload;
    }
    return Error{ErrorCode::ChunkNotFound, "Object relocated during read"};
}

Result<IStorageEngine::RawObject> PackedStorageEngine::retrieveRaw(std::string_view hash) const {
    auto bytes = retrieve(hash);
    if (!bytes) {
        return bytes.error();
    }
    RawObject raw;
    raw.data = std::move(bytes).value();
    if (raw.data.size() >= compression::CompressionHeader::SIZE) {
        auto hdr = compression::CompressionHeader::parse(
            std::span<const std::byte>(raw.data.data(), compression::CompressionHeader::SIZE));
        if (hdr.has_value() && hdr.value().validate()) {
            raw.header = hdr.value();
        }
    }
    return raw;
}

Result<bool> PackedStorageEngine::exists(std::string_view hash) const noexcept {
    if (!isValidPackKey(hash)) {
        return false;
    }
    {
        std::lock_guard lock(pImpl->indexMutex);
        if (pImpl->index.find(hash) != pImpl->index.end()) {
            return true;
        }
    }
    if (pImpl->fallback) {
        return pImpl->fallback->exists(hash);
    }
    return false;
}

Result<void> PackedStorageEngine::remove(std::string_view hash) {
    if (pImpl->config.readOnly) {
        return Error{ErrorCode::PermissionDenied, "PackedStorageEngine is read-only"};
    }
    if (!isValidPackKey(hash)) {
        return Error{ErrorCode::InvalidArgument, "Invalid pack storage key"};
    }
    // Remove from fallback FIRST while any packed copy still shadows it so neither a crash
    // nor a concurrent reader can ever observe a resurrected stale fallback copy.
    bool removedFromFallback = false;
    if (pImpl->fallback) {
        auto fbRes = pImpl->fallback->remove(hash);
        if (!fbRes && fbRes.error().code != ErrorCode::ChunkNotFound &&
            fbRes.error().code != ErrorCode::FileNotFound &&
            fbRes.error().code != ErrorCode::NotFound) {
            return fbRes;
        }
        removedFromFallback = static_cast<bool>(fbRes);
    }
    WriteRequest req{WriteOpKind::Remove, std::string(hash), {}, 0, 0};
    auto res = pImpl->writeLane->submit(std::move(req)).get();
    if (!res) {
        return res.error();
    }
    const bool removedFromPack = (res.value() != UINT64_MAX);
    if (!removedFromPack && !removedFromFallback) {
        return Error{ErrorCode::ChunkNotFound, "Object not found"};
    }
    return {};
}

Result<uint64_t> PackedStorageEngine::getBlockSize(std::string_view hash) const {
    if (!isValidPackKey(hash)) {
        return Error{ErrorCode::InvalidArgument, "Invalid pack storage key"};
    }
    {
        std::lock_guard lock(pImpl->indexMutex);
        if (auto it = pImpl->index.find(hash); it != pImpl->index.end()) {
            return static_cast<uint64_t>(it->second.payloadLen);
        }
    }
    if (pImpl->fallback) {
        return pImpl->fallback->getBlockSize(hash);
    }
    return Error{ErrorCode::ChunkNotFound, "Object not found"};
}

Result<IStorageEngine::BlockSizeInfo>
PackedStorageEngine::getBlockSizes(std::string_view hash) const {
    if (!isValidPackKey(hash)) {
        return Error{ErrorCode::InvalidArgument, "Invalid pack storage key"};
    }
    for (int attempt = 0; attempt < 2; ++attempt) {
        PackEntry entry{};
        bool found = false;
        {
            std::lock_guard lock(pImpl->indexMutex);
            if (auto it = pImpl->index.find(hash); it != pImpl->index.end()) {
                entry = it->second;
                found = true;
            }
        }
        if (!found) {
            if (pImpl->fallback) {
                return pImpl->fallback->getBlockSizes(hash);
            }
            return Error{ErrorCode::ChunkNotFound, "Object not found"};
        }
        const uint64_t stored = static_cast<uint64_t>(entry.payloadLen);
        BlockSizeInfo info{stored, stored, false};
        if (stored >= compression::CompressionHeader::SIZE) {
            std::array<std::byte, compression::CompressionHeader::SIZE> hdrBuf{};
            if (auto r = pImpl->readSegmentSlice(entry.segmentId, entry.payloadOffset, hdrBuf);
                !r) {
                if (attempt == 0 && r.error().code == ErrorCode::ChunkNotFound) {
                    continue;
                }
                return r.error();
            }
            auto parsed = compression::CompressionHeader::parse(hdrBuf);
            if (parsed.has_value() && parsed.value().validate() &&
                stored == compression::CompressionHeader::SIZE + parsed.value().compressedSize) {
                info.uncompressedBytes = parsed.value().uncompressedSize;
                info.compressed = true;
            }
        }
        return info;
    }
    return Error{ErrorCode::ChunkNotFound, "Object relocated during size probe"};
}

std::future<Result<void>> PackedStorageEngine::storeAsync(std::string_view hash,
                                                          std::span<const std::byte> data) {
    std::promise<Result<void>> p;
    p.set_value(store(hash, data));
    return p.get_future();
}

std::future<Result<std::vector<std::byte>>>
PackedStorageEngine::retrieveAsync(std::string_view hash) const {
    std::promise<Result<std::vector<std::byte>>> p;
    p.set_value(retrieve(hash));
    return p.get_future();
}

std::future<Result<IStorageEngine::RawObject>>
PackedStorageEngine::retrieveRawAsync(std::string_view hash) const {
    std::promise<Result<RawObject>> p;
    p.set_value(retrieveRaw(hash));
    return p.get_future();
}

std::vector<Result<void>> PackedStorageEngine::storeBatch(
    const std::vector<std::pair<std::string, std::vector<std::byte>>>& items) {
    auto sized = storeBatchWithSizes(items);
    std::vector<Result<void>> out;
    out.reserve(sized.size());
    for (auto& r : sized) {
        if (r) {
            out.emplace_back(Result<void>{});
        } else {
            out.emplace_back(r.error());
        }
    }
    return out;
}

std::vector<Result<uint64_t>> PackedStorageEngine::storeBatchWithSizes(
    const std::vector<std::pair<std::string, std::vector<std::byte>>>& items) {
    if (pImpl->config.readOnly) {
        return std::vector<Result<uint64_t>>(
            items.size(), Result<uint64_t>(Error{ErrorCode::PermissionDenied,
                                                 "PackedStorageEngine is read-only"}));
    }
    std::vector<Result<uint64_t>> results(items.size(), Result<uint64_t>(0));
    std::vector<std::size_t> packIndices;
    std::vector<WriteRequest> packRequests;
    std::vector<std::size_t> fallbackIndices;
    std::vector<std::pair<std::string, std::vector<std::byte>>> fallbackItems;

    packIndices.reserve(items.size());
    packRequests.reserve(items.size());

    for (std::size_t i = 0; i < items.size(); ++i) {
        const auto& [key, data] = items[i];
        if (!isValidPackKey(key)) {
            results[i] = Error{ErrorCode::InvalidArgument, "Invalid pack storage key"};
            continue;
        }
        if (data.size() > pImpl->config.maxPackedObjectBytes) {
            if (pImpl->fallback) {
                fallbackIndices.push_back(i);
                fallbackItems.emplace_back(key, data);
            } else {
                results[i] =
                    Error{ErrorCode::InvalidArgument, "Object exceeds maxPackedObjectBytes"};
            }
            continue;
        }
        packIndices.push_back(i);
        packRequests.push_back(WriteRequest{WriteOpKind::Store, key, data, 0, 0});
    }

    if (!packRequests.empty()) {
        auto futures = pImpl->writeLane->submitBatch(std::move(packRequests));
        for (std::size_t i = 0; i < futures.size(); ++i) {
            results[packIndices[i]] = futures[i].get();
        }
    }
    if (!fallbackItems.empty() && pImpl->fallback) {
        auto fbRes = pImpl->fallback->storeBatchWithSizes(fallbackItems);
        for (std::size_t i = 0; i < fbRes.size(); ++i) {
            results[fallbackIndices[i]] = std::move(fbRes[i]);
        }
    }
    return results;
}

StorageStats PackedStorageEngine::getStats() const noexcept {
    StorageStats combined = pImpl->stats;
    if (pImpl->fallback) {
        const StorageStats fb = pImpl->fallback->getStats();
        combined.totalObjects.fetch_add(fb.totalObjects.load(std::memory_order_relaxed),
                                        std::memory_order_relaxed);
        combined.totalBytes.fetch_add(fb.totalBytes.load(std::memory_order_relaxed),
                                      std::memory_order_relaxed);
        combined.writeOperations.fetch_add(fb.writeOperations.load(std::memory_order_relaxed),
                                           std::memory_order_relaxed);
        combined.readOperations.fetch_add(fb.readOperations.load(std::memory_order_relaxed),
                                          std::memory_order_relaxed);
        combined.deleteOperations.fetch_add(fb.deleteOperations.load(std::memory_order_relaxed),
                                            std::memory_order_relaxed);
        combined.failedOperations.fetch_add(fb.failedOperations.load(std::memory_order_relaxed),
                                            std::memory_order_relaxed);
    }
    return combined;
}

Result<uint64_t> PackedStorageEngine::getStorageSize() const {
    uint64_t total = 0;
    {
        std::lock_guard lock(pImpl->indexMutex);
        for (const auto& [id, seg] : pImpl->segments) {
            total += seg.totalBytes;
        }
    }
    if (pImpl->fallback) {
        auto fb = pImpl->fallback->getStorageSize();
        if (!fb) {
            return fb.error();
        }
        total += fb.value();
    }
    return total;
}

Result<std::vector<std::string>> PackedStorageEngine::list(std::string_view prefix) const {
    std::unordered_set<std::string> keys;
    {
        std::lock_guard lock(pImpl->indexMutex);
        for (const auto& [k, e] : pImpl->index) {
            if (prefix.empty() || k.starts_with(prefix)) {
                keys.insert(k);
            }
        }
    }
    if (pImpl->fallback) {
        auto fb = pImpl->fallback->list(prefix);
        if (!fb) {
            return fb.error();
        }
        for (auto& k : fb.value()) {
            keys.insert(std::move(k));
        }
    }
    std::vector<std::string> out(keys.begin(), keys.end());
    std::sort(out.begin(), out.end());
    return out;
}

Result<std::size_t> PackedStorageEngine::compact() {
    if (pImpl->config.readOnly) {
        return Error{ErrorCode::PermissionDenied, "PackedStorageEngine is read-only"};
    }
    std::lock_guard compactLock(pImpl->compactMutex);
    flush();
    std::vector<std::uint64_t> candidateSegs;
    {
        std::lock_guard lock(pImpl->indexMutex);
        const std::uint64_t curActive = pImpl->activeSegmentId.load(std::memory_order_acquire);
        for (const auto& [segId, seg] : pImpl->segments) {
            if (segId == curActive || seg.totalBytes == 0) {
                continue;
            }
            const double deadRatio =
                static_cast<double>(seg.deadBytes) / static_cast<double>(seg.totalBytes);
            if (deadRatio >= pImpl->config.compactionDeadRatio) {
                candidateSegs.push_back(segId);
            }
        }
    }

    std::size_t compactedSegs = 0;
    for (const std::uint64_t segId : candidateSegs) {
        std::vector<std::pair<std::string, PackEntry>> liveEntries;
        {
            std::lock_guard lock(pImpl->indexMutex);
            for (const auto& [k, e] : pImpl->index) {
                if (e.segmentId == segId) {
                    liveEntries.emplace_back(k, e);
                }
            }
        }

        std::vector<WriteRequest> rewrites;
        rewrites.reserve(liveEntries.size());
        for (const auto& [key, entry] : liveEntries) {
            std::vector<std::byte> payload(entry.payloadLen);
            if (entry.payloadLen > 0) {
                if (auto r = pImpl->readSegmentSlice(entry.segmentId, entry.payloadOffset, payload);
                    !r) {
                    return r.error();
                }
            }
            // CompactRelocate carries the exact (segmentId, payloadOffset) so concurrent replace()
            // or remove()+store() is never silently overwritten by stale data.
            rewrites.push_back(WriteRequest{WriteOpKind::CompactRelocate, key, std::move(payload),
                                            entry.segmentId, entry.payloadOffset});
        }
        if (!rewrites.empty()) {
            auto futs = pImpl->writeLane->submitBatch(std::move(rewrites));
            for (auto& f : futs) {
                auto r = f.get();
                if (!r) {
                    return r.error();
                }
            }
        }

        // Only delete the sealed segment if zero live objects remain AND removing it cannot
        // drop tombstones that mask older segments still on disk (prevents key resurrection
        // across restart).
        bool canDelete = false;
        {
            std::lock_guard lock(pImpl->indexMutex);
            const auto oldestSegId =
                pImpl->segments.empty() ? segId : pImpl->segments.begin()->first;
            if (auto it = pImpl->segments.find(segId);
                it != pImpl->segments.end() && it->second.liveObjects == 0 &&
                (!it->second.hasTombstones || segId == oldestSegId)) {
                canDelete = true;
            }
        }
        if (canDelete) {
            // Evict cached read handle; any active reader still holding its shared_ptr finishes
            // safely before the OS fd/HANDLE is closed.
            pImpl->evictReadHandle(segId);
            std::error_code rmEc;
            const auto segPath = segmentFilePath(pImpl->packsDir, segId);
            std::filesystem::remove(segPath, rmEc);
            if (!rmEc || rmEc == std::errc::no_such_file_or_directory) {
                {
                    std::lock_guard lock(pImpl->indexMutex);
                    if (auto it = pImpl->segments.find(segId);
                        it != pImpl->segments.end() && it->second.liveObjects == 0) {
                        pImpl->segments.erase(it);
                    }
                }
#ifndef _WIN32
                if (pImpl->config.fsyncOnCommit) {
                    (void)common::fsyncDirectory(pImpl->packsDir);
                }
#endif
                ++compactedSegs;
            } else {
                spdlog::warn("PackedStorageEngine: failed to remove compacted segment {}: {}",
                             segPath.filename().string(), rmEc.message());
            }
        }
    }
    return compactedSegs;
}

Result<void> PackedStorageEngine::verify() const {
    std::lock_guard compactLock(pImpl->compactMutex);
    std::vector<std::pair<std::string, PackEntry>> snapshot;
    {
        std::lock_guard lock(pImpl->indexMutex);
        snapshot.reserve(pImpl->index.size());
        for (const auto& [k, e] : pImpl->index) {
            snapshot.emplace_back(k, e);
        }
    }
    for (const auto& [key, entry] : snapshot) {
        std::vector<std::byte> payload(entry.payloadLen);
        if (entry.payloadLen > 0) {
            if (auto r = pImpl->readSegmentSlice(entry.segmentId, entry.payloadOffset, payload);
                !r) {
                return Error{ErrorCode::CorruptedData,
                             "Pack verify read failed for " + key + ": " + r.error().message};
            }
        }
        if (computeRecordPayloadCrc(entry.flags, key, payload) != entry.crc32) {
            return Error{ErrorCode::CorruptedData, "Pack verify CRC32 mismatch for " + key};
        }
        if (!key.ends_with(".manifest")) {
            auto contentBytes = bytesForContentHash(payload);
            if (!contentBytes ||
                crypto::SHA256Hasher::hash(std::span<const std::byte>(
                    contentBytes.value().data(), contentBytes.value().size())) != key) {
                return Error{ErrorCode::CorruptedData, "Pack verify SHA-256 mismatch for " + key};
            }
        }
    }
    return {};
}

Result<void> PackedStorageEngine::verifyStorage() const {
    if (auto v = verify(); !v) {
        return v;
    }
    if (pImpl->fallback) {
        auto fb = pImpl->fallback->verifyStorage();
        if (!fb && fb.error().code != ErrorCode::NotSupported) {
            return fb;
        }
    }
    return {};
}

Result<void> PackedStorageEngine::compactStorage() {
    auto c = compact();
    if (!c) {
        return c.error();
    }
    if (pImpl->fallback) {
        auto fb = pImpl->fallback->compactStorage();
        if (!fb && fb.error().code != ErrorCode::NotSupported) {
            return fb;
        }
    }
    return {};
}

bool PackedStorageEngine::isVerifyReadsEnabled() const noexcept {
    return pImpl->config.verifyReads ||
           (pImpl->fallback && pImpl->fallback->isVerifyReadsEnabled());
}

std::optional<std::filesystem::path> PackedStorageEngine::storageBasePath() const {
    return pImpl->config.basePath;
}

void PackedStorageEngine::flush() {
    if (pImpl->writeLane) {
        pImpl->writeLane->flush();
    }
}

PackedStorageMetrics PackedStorageEngine::getPackedMetrics() const noexcept {
    PackedStorageMetrics m;
    {
        std::lock_guard lock(pImpl->indexMutex);
        m.packedObjects = pImpl->index.size();
        m.segmentCount = pImpl->segments.size();
        for (const auto& [id, seg] : pImpl->segments) {
            m.deadBytes += seg.deadBytes;
        }
    }
    m.packedBytes = pImpl->stats.totalBytes.load(std::memory_order_relaxed);
    m.groupCommitBatches = pImpl->groupCommitBatches.load(std::memory_order_relaxed);
    m.groupCommitItems = pImpl->groupCommitItems.load(std::memory_order_relaxed);
    m.fsyncCount = pImpl->fsyncCount.load(std::memory_order_relaxed);
    m.recoveredTruncations = pImpl->recoveredTruncations.load(std::memory_order_relaxed);
    return m;
}

} // namespace yams::storage
