#include <yams/metadata/path_utils.h>
#include <yams/metadata/tree_builder.h>

#include <spdlog/spdlog.h>
#include <algorithm>
#include <array>
#include <charconv>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <span>
#include <fmt/format.h>
#include <openssl/sha.h>
#include <yams/storage/storage_engine.h>

namespace fs = std::filesystem;

namespace yams::metadata {

namespace {

constexpr char kHexDigits[16] = {'0', '1', '2', '3', '4', '5', '6', '7',
                                 '8', '9', 'a', 'b', 'c', 'd', 'e', 'f'};

constexpr uint8_t kInvalidNibble = 0xFF;

constexpr std::array<uint8_t, 256> makeHexDecodeTable() noexcept {
    std::array<uint8_t, 256> table{};
    table.fill(kInvalidNibble);
    for (uint8_t c = '0'; c <= '9'; ++c) {
        table[c] = static_cast<uint8_t>(c - '0');
    }
    for (uint8_t c = 'a'; c <= 'f'; ++c) {
        table[c] = static_cast<uint8_t>(c - 'a' + 10);
    }
    for (uint8_t c = 'A'; c <= 'F'; ++c) {
        table[c] = static_cast<uint8_t>(c - 'A' + 10);
    }
    return table;
}

constexpr auto kHexDecodeTable = makeHexDecodeTable();

std::string bytesToHex(std::span<const uint8_t> bytes) {
    std::string out(bytes.size() * 2, '\0');
    for (std::size_t i = 0; i < bytes.size(); ++i) {
        const uint8_t b = bytes[i];
        out[2 * i] = kHexDigits[b >> 4];
        out[2 * i + 1] = kHexDigits[b & 0x0F];
    }
    return out;
}

bool decodeHexHash(std::string_view hex, std::array<uint8_t, SHA256_DIGEST_LENGTH>& out) noexcept {
    if (hex.size() != SHA256_DIGEST_LENGTH * 2) {
        return false;
    }
    for (std::size_t i = 0; i < SHA256_DIGEST_LENGTH; ++i) {
        const uint8_t hi = kHexDecodeTable[static_cast<unsigned char>(hex[2 * i])];
        const uint8_t lo = kHexDecodeTable[static_cast<unsigned char>(hex[2 * i + 1])];
        if (hi == kInvalidNibble || lo == kInvalidNibble) {
            return false;
        }
        out[i] = static_cast<uint8_t>((hi << 4) | lo);
    }
    return true;
}

std::string sha256Hex(std::span<const uint8_t> data) {
    std::array<uint8_t, SHA256_DIGEST_LENGTH> digest{};
    SHA256(data.data(), data.size(), digest.data());
    return bytesToHex(digest);
}

} // namespace

// -----------------------------------------------------------------------------
// TreeEntry
// -----------------------------------------------------------------------------

TreeNode::TreeNode(std::vector<TreeEntry> entries) : entries_(std::move(entries)) {
    std::sort(entries_.begin(), entries_.end());
    sorted_ = true;
}

void TreeNode::addEntry(TreeEntry entry) {
    entries_.push_back(std::move(entry));
    cachedHash_.reset();
    sorted_ = false;
}

void TreeNode::ensureSorted() const {
    if (!sorted_) {
        std::sort(entries_.begin(), entries_.end());
        sorted_ = true;
    }
}

std::string TreeNode::computeHash() const {
    ensureSorted();

    if (cachedHash_) {
        return *cachedHash_;
    }

    // Serialize tree to canonical format and hash directly
    auto serialized = serialize();
    std::string hexHash = sha256Hex(serialized);

    cachedHash_ = hexHash;
    return hexHash;
}

std::vector<uint8_t> TreeNode::serialize() const {
    ensureSorted();
    std::vector<uint8_t> result;

    std::size_t estimatedSize = 0;
    for (const auto& entry : entries_) {
        estimatedSize += 10 + entry.name.size() + 1 + SHA256_DIGEST_LENGTH;
    }
    result.reserve(estimatedSize);

    for (const auto& entry : entries_) {
        // Format: "<mode> <name>\0<hash_bytes>"
        // Example: "100644 file.txt\0<32-byte-hash>"

        // Validate and decode hash BEFORE emitting header bytes so malformed entries cannot
        // corrupt the serialized stream.
        std::array<uint8_t, SHA256_DIGEST_LENGTH> hashBytes{};
        if (!decodeHexHash(entry.hash, hashBytes)) {
            spdlog::warn("TreeNode::serialize: invalid hex hash for entry {} (len={})", entry.name,
                         entry.hash.size());
            continue;
        }

        // Append mode (as ASCII string)
        std::array<char, 16> modeBuf{};
        auto [modeEnd, modeEc] =
            std::to_chars(modeBuf.data(), modeBuf.data() + modeBuf.size(), entry.mode);
        if (modeEc == std::errc{}) {
            result.insert(result.end(), reinterpret_cast<const uint8_t*>(modeBuf.data()),
                          reinterpret_cast<const uint8_t*>(modeEnd));
        }
        result.push_back(' ');

        // Append name
        result.insert(result.end(), entry.name.begin(), entry.name.end());
        result.push_back('\0');

        // Append binary SHA-256 hash (32 bytes)
        result.insert(result.end(), hashBytes.begin(), hashBytes.end());
    }

    return result;
}

Result<TreeNode> TreeNode::deserialize(std::span<const uint8_t> data) {
    TreeNode node;
    size_t pos = 0;

    while (pos < data.size()) {
        TreeEntry entry;

        // Parse mode (ASCII digits until space)
        const size_t modeStart = pos;
        while (pos < data.size() && data[pos] != ' ') {
            ++pos;
        }
        if (pos >= data.size()) {
            return Error(ErrorCode::InvalidArgument,
                         "Truncated tree data: missing space after mode");
        }
        const size_t modeLen = pos - modeStart;
        if (modeLen == 0) {
            return Error(ErrorCode::InvalidArgument, "Invalid tree data: empty mode");
        }
        uint32_t parsedMode = 0;
        const auto* modeBegin = reinterpret_cast<const char*>(data.data() + modeStart);
        const auto* modeEnd = modeBegin + modeLen;
        auto [ptr, ec] = std::from_chars(modeBegin, modeEnd, parsedMode);
        if (ec != std::errc{} || ptr != modeEnd) {
            return Error(ErrorCode::InvalidArgument, "Invalid tree data: malformed mode");
        }
        pos++; // Skip space

        entry.mode = parsedMode;
        entry.isDirectory = (entry.mode == 040000);

        // Parse name (until null byte)
        const size_t nameStart = pos;
        while (pos < data.size() && data[pos] != '\0') {
            ++pos;
        }
        if (pos >= data.size()) {
            return Error(ErrorCode::InvalidArgument,
                         "Truncated tree data: missing null after name");
        }
        entry.name.assign(reinterpret_cast<const char*>(data.data() + nameStart), pos - nameStart);
        pos++; // Skip null byte

        // Parse hash (32 bytes binary, convert to lowercase hex via LUT)
        if (pos + SHA256_DIGEST_LENGTH > data.size()) {
            return Error(ErrorCode::InvalidArgument, "Truncated tree data: incomplete hash");
        }

        entry.hash = bytesToHex(data.subspan(pos, SHA256_DIGEST_LENGTH));
        pos += SHA256_DIGEST_LENGTH;

        node.addEntry(std::move(entry));
    }

    return node;
}

Result<TreeNode> TreeNode::deserialize(std::span<const std::byte> data) {
    return deserialize(
        std::span<const uint8_t>(reinterpret_cast<const uint8_t*>(data.data()), data.size()));
}

// -----------------------------------------------------------------------------
// TreeBuilder
// -----------------------------------------------------------------------------

TreeBuilder::TreeBuilder(std::shared_ptr<::yams::storage::IStorageEngine> storageEngine)
    : storageEngine_(std::move(storageEngine)) {
    if (!storageEngine_) {
        throw std::invalid_argument("TreeBuilder: storageEngine cannot be null");
    }
}

Result<std::string>
TreeBuilder::buildFromDirectory(std::string_view directoryPath,
                                const std::vector<std::string>& excludePatterns) {
    if (!fs::exists(directoryPath)) {
        return Error(ErrorCode::NotFound, fmt::format("Directory not found: {}", directoryPath));
    }

    if (!fs::is_directory(directoryPath)) {
        return Error(ErrorCode::InvalidArgument,
                     fmt::format("Path is not a directory: {}", directoryPath));
    }

    std::error_code ec;
    fs::path rootPath = fs::weakly_canonical(fs::path(directoryPath), ec);
    if (ec) {
        rootPath = fs::absolute(fs::path(directoryPath), ec);
        if (ec) {
            rootPath = fs::path(directoryPath);
        }
    }
    std::string normalizedRoot = computePathDerivedValues(rootPath.generic_string()).normalizedPath;

    return buildTreeRecursive(rootPath.generic_string(), excludePatterns, normalizedRoot);
}

Result<std::string> TreeBuilder::buildFromEntries(const std::vector<TreeEntry>& entries) {
    TreeNode node(entries);
    return storeTree(node);
}

Result<TreeNode> TreeBuilder::getTree(std::string_view treeHash) {
    // Retrieve from CAS
    auto dataResult = storageEngine_->retrieve(treeHash);
    if (!dataResult) {
        return Error(dataResult.error());
    }

    // Zero-copy deserialize directly over the retrieved std::byte buffer
    return TreeNode::deserialize(std::span<const std::byte>(dataResult.value()));
}

Result<bool> TreeBuilder::hasTree(std::string_view treeHash) {
    return storageEngine_->exists(treeHash);
}

Result<std::string> TreeBuilder::buildTreeRecursive(const std::string& dirPath,
                                                    const std::vector<std::string>& excludePatterns,
                                                    const std::string& rootPath) {
    TreeNode node;

    try {
        for (const auto& dirEntry : fs::directory_iterator(dirPath)) {
            const auto& path = dirEntry.path();
            std::string pathStr = path.string();

            // Check exclude patterns
            const bool isDirectory = dirEntry.is_directory();
            if (shouldExclude(pathStr, rootPath, excludePatterns, isDirectory)) {
                spdlog::debug("TreeBuilder: excluding {}", pathStr);
                continue;
            }

            TreeEntry entry;
            entry.name = path.filename().string();

            if (isDirectory) {
                // Recurse into subdirectory
                auto subtreeResult = buildTreeRecursive(pathStr, excludePatterns, rootPath);
                if (!subtreeResult) {
                    return subtreeResult; // Propagate error
                }

                entry.mode = 040000; // Directory mode
                entry.hash = subtreeResult.value();
                entry.isDirectory = true;
                entry.size = 0;

            } else if (dirEntry.is_regular_file()) {
                // Read file content with pre-sized buffered I/O without seeking (so special or
                // unseekable files never hit seekg failbit and hash as empty).
                std::ifstream file(pathStr, std::ios::binary);
                if (!file) {
                    return Error(ErrorCode::IOError,
                                 fmt::format("Failed to open file: {}", pathStr));
                }

                auto readRemaining = [&](std::vector<uint8_t>& out) -> Result<void> {
                    std::array<char, 65536> buf{};
                    while (file.read(buf.data(), static_cast<std::streamsize>(buf.size())) ||
                           file.gcount() > 0) {
                        const auto n = static_cast<std::size_t>(file.gcount());
                        const auto prev = out.size();
                        out.resize(prev + n);
                        std::memcpy(out.data() + prev, buf.data(), n);
                        if (file.eof()) {
                            break;
                        }
                    }
                    if (file.bad() || (file.fail() && !file.eof())) {
                        return Error(ErrorCode::IOError,
                                     fmt::format("Failed to read file: {}", pathStr));
                    }
                    return {};
                };

                std::vector<uint8_t> content;
                std::error_code sizeEc;
                const auto fileSize = dirEntry.file_size(sizeEc);
                if (!sizeEc && fileSize > 0) {
                    content.resize(static_cast<std::size_t>(fileSize));
                    file.read(reinterpret_cast<char*>(content.data()),
                              static_cast<std::streamsize>(content.size()));
                    const auto bytesRead = static_cast<std::size_t>(file.gcount());
                    if (file.bad() || (file.fail() && !file.eof())) {
                        return Error(ErrorCode::IOError,
                                     fmt::format("Failed to read file: {}", pathStr));
                    }
                    content.resize(bytesRead);
                    if (!file.eof() && bytesRead == static_cast<std::size_t>(fileSize)) {
                        if (auto drainRes = readRemaining(content); !drainRes) {
                            return drainRes.error();
                        }
                    }
                } else {
                    if (auto drainRes = readRemaining(content); !drainRes) {
                        return drainRes.error();
                    }
                }

                // Compute SHA-256 hex digest via fast LUT
                std::string hexHash = sha256Hex(content);

                // Store file content in CAS (convert to std::byte)
                std::span<const std::byte> byteSpan(
                    reinterpret_cast<const std::byte*>(content.data()), content.size());
                auto storeResult = storageEngine_->store(hexHash, byteSpan);
                if (!storeResult) {
                    spdlog::warn("TreeBuilder: failed to store file content for {}: {}", pathStr,
                                 storeResult.error().message);
                }

                entry.mode = static_cast<uint32_t>(dirEntry.status().permissions());
                entry.hash = hexHash;
                entry.isDirectory = false;
                entry.size = static_cast<int64_t>(content.size());

            } else {
                // Skip symlinks, devices, etc.
                spdlog::debug("TreeBuilder: skipping non-regular entry: {}", pathStr);
                continue;
            }

            node.addEntry(std::move(entry));
        }

    } catch (const fs::filesystem_error& e) {
        return Error(ErrorCode::IOError,
                     fmt::format("Filesystem error in {}: {}", dirPath, e.what()));
    }

    // Store tree node and return its hash
    return storeTree(node);
}

Result<std::string> TreeBuilder::storeTree(const TreeNode& node) {
    // Serialize once and hash the serialized bytes directly (matches TreeNode::computeHash()).
    auto serialized = node.serialize();
    std::string treeHash = sha256Hex(serialized);

    // Check if already exists (deduplication)
    auto existsResult = storageEngine_->exists(treeHash);
    if (existsResult && existsResult.value()) {
        spdlog::debug("TreeBuilder: tree {} already exists (deduplicated)", treeHash);
        return treeHash;
    }

    // Convert to std::byte span
    std::span<const std::byte> byteSpan(reinterpret_cast<const std::byte*>(serialized.data()),
                                        serialized.size());

    // Store in CAS
    auto storeResult = storageEngine_->store(treeHash, byteSpan);
    if (!storeResult) {
        return Error(storeResult.error());
    }

    spdlog::debug("TreeBuilder: stored tree {} ({} entries, {} bytes)", treeHash, node.size(),
                  serialized.size());

    return treeHash;
}

namespace {
inline bool hasGlobMeta(const std::string& s) {
    return s.find('*') != std::string::npos || s.find('?') != std::string::npos ||
           s.find('[') != std::string::npos;
}

#if !defined(_WIN32)
#include <fnmatch.h>
inline bool fnmatchWrap(const std::string& pat, const std::string& p) {
    // If the pattern uses "**" allow matching across '/'; otherwise respect path boundaries
    int flags = FNM_PERIOD;
    std::string pattern = pat;
    bool hasDoubleStar = pattern.find("**") != std::string::npos;
    if (!hasDoubleStar) {
        flags |= FNM_PATHNAME;
    } else {
        // collapse '**' to '*' for libc fnmatch semantics where '*' may cross '/'
        std::string collapsed;
        collapsed.reserve(pattern.size());
        for (size_t i = 0; i < pattern.size(); ++i) {
            if (pattern[i] == '*' && i + 1 < pattern.size() && pattern[i + 1] == '*') {
                collapsed.push_back('*');
                ++i;
            } else {
                collapsed.push_back(pattern[i]);
            }
        }
        pattern.swap(collapsed);
    }
    return fnmatch(pattern.c_str(), p.c_str(), flags) == 0;
}
#else
// Minimal wildcard matcher for Windows: '*' matches any, '?' matches single char; no '[]'
inline bool simpleGlob(const char* pat, const char* str) {
    if (!pat || !str)
        return false;
    while (*pat) {
        if (*pat == '*') {
            while (*pat == '*')
                ++pat;
            if (!*pat)
                return true;
            for (const char* s = str; *s; ++s) {
                if (simpleGlob(pat, s))
                    return true;
            }
            return false;
        } else if (*pat == '?') {
            if (!*str)
                return false;
            ++pat;
            ++str;
        } else {
            if (*pat != *str)
                return false;
            ++pat;
            ++str;
        }
    }
    return *str == '\0';
}
#endif
} // namespace

bool TreeBuilder::shouldExclude(std::string_view path, std::string_view root,
                                const std::vector<std::string>& patterns, bool isDirectory) const {
    auto derived = computePathDerivedValues(std::string(path));
    const std::string normPath = derived.normalizedPath;

    std::string relativePath;
    if (!root.empty()) {
        std::error_code ec;
        fs::path normFs(normPath);
        fs::path rootFs{std::string(root)};
        auto rel = normFs.lexically_relative(rootFs);
        if (!ec && !rel.empty() && rel != fs::path(".")) {
            relativePath = rel.generic_string();
        } else if (!rel.empty() && rel == fs::path(".")) {
            relativePath.clear();
        } else {
            const std::string rootString = rootFs.generic_string();
            if (normPath.rfind(rootString, 0) == 0) {
                relativePath = normPath.substr(rootString.size());
                if (!relativePath.empty() &&
                    (relativePath.front() == '/' || relativePath.front() == '\\')) {
                    relativePath.erase(relativePath.begin());
                }
            } else {
                relativePath = normPath;
            }
        }
    } else {
        relativePath = normPath;
    }

    auto normalizeSlashes = [](std::string s) {
        std::replace(s.begin(), s.end(), '\\', '/');
        return s;
    };
    auto trimLeadingDot = [](std::string& s) {
        while (s.rfind("./", 0) == 0) {
            s.erase(0, 2);
        }
        if (s == ".") {
            s.clear();
        }
    };

    std::vector<std::string> candidates;
    std::string relNormalized = normalizeSlashes(relativePath);
    trimLeadingDot(relNormalized);
    if (!relNormalized.empty()) {
        candidates.push_back(relNormalized);
    }

    std::string absNormalized = normalizeSlashes(normPath);
    if (candidates.empty() ||
        std::find(candidates.begin(), candidates.end(), absNormalized) == candidates.end()) {
        candidates.push_back(absNormalized);
    }

    if (isDirectory) {
        const std::size_t original = candidates.size();
        for (std::size_t i = 0; i < original; ++i) {
            std::string withSlash = candidates[i];
            if (!withSlash.empty() && withSlash.back() != '/') {
                withSlash.push_back('/');
                if (std::find(candidates.begin(), candidates.end(), withSlash) ==
                    candidates.end()) {
                    candidates.push_back(std::move(withSlash));
                }
            }
        }
    }

    for (const auto& rawPattern : patterns) {
        if (rawPattern.empty())
            continue;
        std::string pattern = normalizeSlashes(rawPattern);
        const bool hasMeta = hasGlobMeta(pattern);
        if (!hasMeta) {
            for (const auto& candidate : candidates) {
                if (candidate.find(pattern) != std::string::npos)
                    return true;
            }
            continue;
        }

        for (const auto& candidate : candidates) {
            if (candidate.empty())
                continue;
#if !defined(_WIN32)
            if (fnmatchWrap(pattern, candidate))
                return true;
#else
            if (simpleGlob(pattern.c_str(), candidate.c_str()))
                return true;
#endif
        }
    }

    return false;
}

} // namespace yams::metadata
