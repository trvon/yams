#define YAMS_DAEMON_TEST_HOOKS_IMPL 1
#include <yams/daemon/components/ServiceManager.h>
#include <yams/daemon/p2p/p2p_manager.h>

#include <algorithm>
#include <array>
#include <cctype>
#include <cerrno>
#include <charconv>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <filesystem>
#include <functional>
#include <limits>
#include <memory>
#include <mutex>
#include <optional>
#include <ranges>
#include <span>
#include <sstream>
#include <string>
#include <string_view>
#include <system_error>
#include <thread>
#include <utility>
#include <vector>

#include <nlohmann/json.hpp>
#include <spdlog/spdlog.h>
#include <openssl/rand.h>

#include <yams/api/content_store.h>
#include <yams/common/fs_utils.h>
#include <yams/common/utf8_utils.h>
#include <yams/config/config_helpers.h>
#include <yams/daemon/components/RepairService.h>
#include <yams/daemon/components/ResourceGovernor.h>
#include <yams/daemon/p2p/p2p_daemon_admission.h>
#include <yams/memory_sync/memory_sync_config.h>
#include <yams/memory_sync/memory_sync_service.h>
#include <yams/metadata/metadata_repository.h>
#include <yams/search/search_engine.h>
#include <yams/search/search_execution_context.h>
#include <yams/storage/storage_runtime_resolver.h>

#ifdef _WIN32
#include <aclapi.h>
#include <io.h>
#include <limits>
#include <windows.h>
#define getpid _getpid
#else
#include <fcntl.h>
#include <unistd.h>
#include <sys/stat.h>
#endif

#undef YAMS_DAEMON_TEST_HOOKS_IMPL

namespace {

std::string systemErrorMessage(int code) {
    return std::error_code(code, std::generic_category()).message();
}

constexpr std::size_t kMaxP2pPrivateKeyBytes = std::size_t{64} * 1024;

#ifdef _WIN32
class WindowsTokenUser {
public:
    ~WindowsTokenUser() {
        if (token_ != nullptr) {
            CloseHandle(token_);
        }
    }

    WindowsTokenUser(const WindowsTokenUser&) = delete;
    WindowsTokenUser& operator=(const WindowsTokenUser&) = delete;
    WindowsTokenUser() = default;

    yams::Result<void> initialize() {
        if (!OpenThreadToken(GetCurrentThread(), TOKEN_QUERY, TRUE, &token_)) {
            if (GetLastError() != ERROR_NO_TOKEN ||
                !OpenProcessToken(GetCurrentProcess(), TOKEN_QUERY, &token_)) {
                return yams::Error{yams::ErrorCode::IOError,
                                   "cannot open effective token for P2P identity key ACL"};
            }
        }
        DWORD bytes = 0;
        GetTokenInformation(token_, TokenUser, nullptr, 0, &bytes);
        if (bytes == 0 || GetLastError() != ERROR_INSUFFICIENT_BUFFER) {
            return yams::Error{yams::ErrorCode::IOError,
                               "cannot size effective SID for P2P identity key ACL"};
        }
        user_.resize(bytes);
        if (!GetTokenInformation(token_, TokenUser, user_.data(), bytes, &bytes)) {
            return yams::Error{yams::ErrorCode::IOError,
                               "cannot read effective SID for P2P identity key ACL"};
        }
        return {};
    }

    PSID sid() const { return reinterpret_cast<const TOKEN_USER*>(user_.data())->User.Sid; }

private:
    HANDLE token_{nullptr};
    std::vector<std::byte> user_;
};

class WindowsOwnerOnlySecurity {
public:
    ~WindowsOwnerOnlySecurity() {
        if (acl_ != nullptr) {
            LocalFree(acl_);
        }
    }

    WindowsOwnerOnlySecurity(const WindowsOwnerOnlySecurity&) = delete;
    WindowsOwnerOnlySecurity& operator=(const WindowsOwnerOnlySecurity&) = delete;
    WindowsOwnerOnlySecurity() = default;

    yams::Result<SECURITY_ATTRIBUTES*> initialize() {
        if (auto initialized = user_.initialize(); !initialized) {
            return initialized.error();
        }
        EXPLICIT_ACCESSW access{};
        access.grfAccessPermissions = GENERIC_ALL;
        access.grfAccessMode = SET_ACCESS;
        access.grfInheritance = NO_INHERITANCE;
        BuildTrusteeWithSidW(&access.Trustee, user_.sid());
        const auto aclResult = SetEntriesInAclW(1, &access, nullptr, &acl_);
        if (aclResult != ERROR_SUCCESS) {
            return yams::Error{yams::ErrorCode::IOError,
                               "cannot build owner-only P2P identity key ACL"};
        }
        if (!InitializeSecurityDescriptor(&descriptor_, SECURITY_DESCRIPTOR_REVISION) ||
            !SetSecurityDescriptorOwner(&descriptor_, user_.sid(), FALSE) ||
            !SetSecurityDescriptorDacl(&descriptor_, TRUE, acl_, FALSE) ||
            !SetSecurityDescriptorControl(&descriptor_, SE_DACL_PROTECTED, SE_DACL_PROTECTED)) {
            return yams::Error{yams::ErrorCode::IOError,
                               "cannot initialize owner-only P2P identity key ACL"};
        }
        attributes_.nLength = sizeof(attributes_);
        attributes_.lpSecurityDescriptor = &descriptor_;
        attributes_.bInheritHandle = FALSE;
        return &attributes_;
    }

private:
    WindowsTokenUser user_;
    PACL acl_{nullptr};
    SECURITY_DESCRIPTOR descriptor_{};
    SECURITY_ATTRIBUTES attributes_{};
};

class WindowsHandle {
public:
    explicit WindowsHandle(HANDLE handle) : handle_(handle) {}
    ~WindowsHandle() {
        if (handle_ != INVALID_HANDLE_VALUE) {
            CloseHandle(handle_);
        }
    }
    WindowsHandle(const WindowsHandle&) = delete;
    WindowsHandle& operator=(const WindowsHandle&) = delete;
    HANDLE get() const { return handle_; }

private:
    HANDLE handle_{INVALID_HANDLE_VALUE};
};

yams::Result<std::string> readProtectedP2pFile(const std::filesystem::path& keyPath,
                                               bool ownerOnlyRead, std::size_t maxBytes) {
    WindowsHandle file(CreateFileW(keyPath.c_str(), GENERIC_READ | READ_CONTROL, 0, nullptr,
                                   OPEN_EXISTING,
                                   FILE_ATTRIBUTE_NORMAL | FILE_FLAG_OPEN_REPARSE_POINT, nullptr));
    if (file.get() == INVALID_HANDLE_VALUE) {
        return yams::Error{yams::ErrorCode::IOError, "cannot open P2P identity key"};
    }
    FILE_ATTRIBUTE_TAG_INFO attributes{};
    if (!GetFileInformationByHandleEx(file.get(), FileAttributeTagInfo, &attributes,
                                      sizeof(attributes)) ||
        (attributes.FileAttributes & (FILE_ATTRIBUTE_DIRECTORY | FILE_ATTRIBUTE_REPARSE_POINT)) !=
            0 ||
        GetFileType(file.get()) != FILE_TYPE_DISK) {
        return yams::Error{yams::ErrorCode::Unauthorized,
                           "P2P identity key must be a non-reparse regular file"};
    }

    WindowsTokenUser expectedUser;
    if (auto initialized = expectedUser.initialize(); !initialized) {
        return initialized.error();
    }
    PSID owner = nullptr;
    PACL dacl = nullptr;
    PSECURITY_DESCRIPTOR rawDescriptor = nullptr;
    const auto status = GetSecurityInfo(file.get(), SE_FILE_OBJECT,
                                        OWNER_SECURITY_INFORMATION | DACL_SECURITY_INFORMATION,
                                        &owner, nullptr, &dacl, nullptr, &rawDescriptor);
    std::unique_ptr<void, decltype(&LocalFree)> descriptor(rawDescriptor, LocalFree);
    if (status != ERROR_SUCCESS || owner == nullptr || dacl == nullptr ||
        !EqualSid(owner, expectedUser.sid())) {
        return yams::Error{yams::ErrorCode::Unauthorized,
                           "P2P identity key must have an explicit effective-user-only ACL"};
    }
    SECURITY_DESCRIPTOR_CONTROL control{};
    DWORD revision = 0;
    if (!GetSecurityDescriptorControl(rawDescriptor, &control, &revision) ||
        (control & SE_DACL_PROTECTED) == 0) {
        return yams::Error{yams::ErrorCode::Unauthorized,
                           "P2P identity key ACL must be protected from inheritance"};
    }
    ACL_SIZE_INFORMATION info{};
    if (!GetAclInformation(dacl, &info, sizeof(info), AclSizeInformation)) {
        return yams::Error{yams::ErrorCode::IOError, "cannot inspect P2P identity key ACL"};
    }
    bool ownerAllowed = false;
    for (DWORD index = 0; index < info.AceCount; ++index) {
        void* rawAce = nullptr;
        if (!GetAce(dacl, index, &rawAce) || rawAce == nullptr) {
            return yams::Error{yams::ErrorCode::IOError,
                               "cannot inspect P2P identity key ACL entry"};
        }
        const auto* header = static_cast<const ACE_HEADER*>(rawAce);
        if (header->AceType == ACCESS_ALLOWED_ACE_TYPE) {
            constexpr std::size_t sidOffset = offsetof(ACCESS_ALLOWED_ACE, SidStart);
            // nosemgrep: yams.cpp.suspicious-add-sizeof -- byte-count validation
            if (header->AceSize < sidOffset + sizeof(DWORD) ||
                (header->AceFlags & INHERITED_ACE) != 0) {
                return yams::Error{yams::ErrorCode::Unauthorized,
                                   "P2P identity key ACL contains an unsafe allow entry"};
            }
            const auto* ace = static_cast<const ACCESS_ALLOWED_ACE*>(rawAce);
            auto* sid = const_cast<DWORD*>(&ace->SidStart);
            if (!IsValidSid(sid) || GetLengthSid(sid) > header->AceSize - sidOffset) {
                return yams::Error{yams::ErrorCode::Unauthorized,
                                   "P2P trust file ACL contains an invalid SID"};
            }
            const bool ownerSid = EqualSid(expectedUser.sid(), sid);
            constexpr ACCESS_MASK readable =
                GENERIC_ALL | GENERIC_READ | FILE_GENERIC_READ | FILE_READ_DATA | FILE_EXECUTE;
            constexpr ACCESS_MASK writable = GENERIC_ALL | GENERIC_WRITE | FILE_GENERIC_WRITE |
                                             FILE_WRITE_DATA | FILE_APPEND_DATA | FILE_WRITE_EA |
                                             FILE_WRITE_ATTRIBUTES | FILE_DELETE_CHILD | DELETE |
                                             WRITE_DAC | WRITE_OWNER;
            if ((!ownerSid && ownerOnlyRead && ace->Mask != 0) ||
                (!ownerSid && (ace->Mask & writable) != 0)) {
                return yams::Error{yams::ErrorCode::Unauthorized,
                                   "P2P trust file ACL grants unsafe external access"};
            }
            ownerAllowed = ownerAllowed || (ownerSid && (ace->Mask & readable) != 0);
        } else if (header->AceType != ACCESS_DENIED_ACE_TYPE &&
                   header->AceType != ACCESS_DENIED_OBJECT_ACE_TYPE &&
                   header->AceType != ACCESS_DENIED_CALLBACK_ACE_TYPE &&
                   header->AceType != ACCESS_DENIED_CALLBACK_OBJECT_ACE_TYPE) {
            return yams::Error{yams::ErrorCode::Unauthorized,
                               "P2P identity key ACL contains an unsupported entry type"};
        }
    }
    if (!ownerAllowed) {
        return yams::Error{yams::ErrorCode::Unauthorized,
                           "P2P identity key ACL does not grant effective-user read access"};
    }

    LARGE_INTEGER size{};
    if (!GetFileSizeEx(file.get(), &size) || size.QuadPart <= 0 ||
        static_cast<unsigned long long>(size.QuadPart) > maxBytes) {
        return yams::Error{yams::ErrorCode::InvalidArgument,
                           "P2P identity key is empty or oversized"};
    }
    std::string content(static_cast<std::size_t>(size.QuadPart), '\0');
    std::size_t offset = 0;
    while (offset < content.size()) {
        DWORD read = 0;
        const auto remaining =
            std::min<std::size_t>(content.size() - offset, std::numeric_limits<DWORD>::max());
        if (!ReadFile(file.get(), content.data() + offset, static_cast<DWORD>(remaining), &read,
                      nullptr) ||
            read == 0) {
            return yams::Error{yams::ErrorCode::IOError, "cannot read complete P2P identity key"};
        }
        offset += read;
    }
    return content;
}
#else
yams::Result<std::string> readProtectedP2pFile(const std::filesystem::path& keyPath,
                                               bool ownerOnlyRead, std::size_t maxBytes) {
    return yams::common::readProtectedFile(keyPath, maxBytes, "P2P trust file", ownerOnlyRead);
}
#endif

} // namespace

namespace yams::daemon::service_manager_detail {

yams::Result<std::string> readProtectedP2pPrivateKey(const std::filesystem::path& keyPath) {
    return readProtectedP2pFile(keyPath, true, kMaxP2pPrivateKeyBytes);
}

yams::Result<std::string> readProtectedP2pTrustFile(const std::filesystem::path& path,
                                                    std::size_t maxBytes) {
    return readProtectedP2pFile(path, false, maxBytes);
}

yams::Result<void> writeExclusiveP2pPrivateKey(const std::filesystem::path& path,
                                               std::string_view contents) {
#ifdef _WIN32
    WindowsOwnerOnlySecurity security;
    auto securityAttributes = security.initialize();
    if (!securityAttributes) {
        return securityAttributes.error();
    }
    HANDLE file = CreateFileW(path.c_str(), GENERIC_WRITE, 0, securityAttributes.value(),
                              CREATE_NEW, FILE_ATTRIBUTE_NORMAL, nullptr);
    if (file == INVALID_HANDLE_VALUE) {
        const auto code = GetLastError();
        return yams::Error{code == ERROR_FILE_EXISTS || code == ERROR_ALREADY_EXISTS
                               ? yams::ErrorCode::ResourceBusy
                               : yams::ErrorCode::IOError,
                           "cannot exclusively create temporary P2P identity key"};
    }
    DWORD written = 0;
    const bool writeOk =
        contents.size() <= std::numeric_limits<DWORD>::max() &&
        WriteFile(file, contents.data(), static_cast<DWORD>(contents.size()), &written, nullptr) &&
        written == contents.size() && FlushFileBuffers(file);
    const bool closeOk = CloseHandle(file);
    if (!writeOk || !closeOk) {
        std::error_code ignored;
        std::filesystem::remove(path, ignored);
        return yams::Error{yams::ErrorCode::WriteError, "cannot write P2P identity key"};
    }
#else
    int flags = O_WRONLY | O_CREAT | O_EXCL;
#ifdef O_CLOEXEC
    flags |= O_CLOEXEC;
#endif
#ifdef O_NOFOLLOW
    flags |= O_NOFOLLOW;
#endif
    const int file = ::open(path.c_str(), flags, S_IRUSR | S_IWUSR);
    if (file < 0) {
        const int openError = errno;
        return yams::Error{openError == EEXIST ? yams::ErrorCode::ResourceBusy
                                               : yams::ErrorCode::IOError,
                           "cannot exclusively create temporary P2P identity key: " +
                               systemErrorMessage(openError)};
    }
    std::size_t offset = 0;
    while (offset < contents.size()) {
        const auto written = ::write(file, contents.data() + offset, contents.size() - offset);
        if (written < 0 && errno == EINTR) {
            continue;
        }
        if (written <= 0) {
            const auto message = systemErrorMessage(errno);
            (void)::close(file);
            std::error_code ignored;
            std::filesystem::remove(path, ignored);
            return yams::Error{yams::ErrorCode::WriteError,
                               "cannot write P2P identity key: " + message};
        }
        offset += static_cast<std::size_t>(written);
    }
    const bool synced = ::fsync(file) == 0;
    const bool closed = ::close(file) == 0;
    if (!synced || !closed) {
        std::error_code ignored;
        std::filesystem::remove(path, ignored);
        return yams::Error{yams::ErrorCode::WriteError, "cannot finalize P2P identity key"};
    }
#endif
    return {};
}

} // namespace yams::daemon::service_manager_detail

namespace {

yams::Result<bool> installP2pPrivateKey(const std::filesystem::path& temporary,
                                        const std::filesystem::path& keyPath) {
#ifdef _WIN32
    if (MoveFileExW(temporary.c_str(), keyPath.c_str(), MOVEFILE_WRITE_THROUGH)) {
        return true;
    }
    const auto code = GetLastError();
    std::error_code ignored;
    std::filesystem::remove(temporary, ignored);
    if (code == ERROR_FILE_EXISTS || code == ERROR_ALREADY_EXISTS) {
        return false;
    }
    return yams::Error{yams::ErrorCode::IOError, "cannot install P2P identity key"};
#else
    if (::link(temporary.c_str(), keyPath.c_str()) == 0) {
        std::error_code ignored;
        std::filesystem::remove(temporary, ignored);
        return true;
    }
    const int installError = errno;
    std::error_code ignored;
    std::filesystem::remove(temporary, ignored);
    if (installError == EEXIST) {
        return false;
    }
    return yams::Error{yams::ErrorCode::IOError,
                       "cannot install P2P identity key: " + systemErrorMessage(installError)};
#endif
}

yams::Result<std::string> loadOrCreateP2pPrivateKey(const std::filesystem::path& keyPath) {
    std::error_code error;
    if (std::filesystem::exists(keyPath, error)) {
        return yams::daemon::service_manager_detail::readProtectedP2pPrivateKey(keyPath);
    }
    if (error) {
        return yams::Error{yams::ErrorCode::IOError,
                           "cannot inspect P2P identity key: " + error.message()};
    }
    if (!yams::common::ensureDirectories(keyPath.parent_path(), error)) {
        return yams::Error{yams::ErrorCode::IOError,
                           "cannot create P2P identity directory: " + error.message()};
    }
    auto generated = yams::memory_sync::generateWriterKeyPair();
    if (!generated) {
        return generated.error();
    }
    std::random_device random;
    for (int attempt = 0; attempt < 8; ++attempt) {
        auto temporary = keyPath;
        temporary += ".tmp." + std::to_string(static_cast<unsigned long long>(::getpid())) + "." +
                     std::to_string(static_cast<unsigned long long>(random())) + "." +
                     std::to_string(static_cast<unsigned long long>(random()));
        auto written = yams::daemon::service_manager_detail::writeExclusiveP2pPrivateKey(
            temporary, generated.value().privateKeyPem);
        if (!written) {
            if (written.error().code == yams::ErrorCode::ResourceBusy) {
                continue;
            }
            return written.error();
        }
        auto installed = installP2pPrivateKey(temporary, keyPath);
        if (!installed) {
            return installed.error();
        }
        if (!installed.value()) {
            return yams::daemon::service_manager_detail::readProtectedP2pPrivateKey(keyPath);
        }
        return std::move(generated.value().privateKeyPem);
    }
    return yams::Error{yams::ErrorCode::ResourceBusy,
                       "cannot allocate a unique temporary P2P identity key"};
}

yams::Result<std::string>
loadP2pPrivateKey(const yams::daemon::DaemonConfig::MemorySyncPolicy& policy,
                  const std::filesystem::path& dataDir) {
    if (!policy.identityKeyPath.empty()) {
        const std::filesystem::path configured(policy.identityKeyPath);
        return loadOrCreateP2pPrivateKey(configured.is_absolute() ? configured
                                                                  : dataDir / configured);
    }
    if (!policy.writerAuthManifestPath.empty()) {
        const std::filesystem::path manifestPath(policy.writerAuthManifestPath);
        auto bytes = yams::daemon::service_manager_detail::readProtectedP2pTrustFile(
            manifestPath, std::size_t{1024} * 1024);
        if (!bytes) {
            return bytes.error();
        }
        try {
            const auto manifest = nlohmann::json::parse(bytes.value());
            if (manifest.at("schema_version").get<std::uint32_t>() != 1 ||
                manifest.at("corpus_id").get<std::string>() != policy.corpusId ||
                manifest.at("corpus_epoch").get<std::uint64_t>() != policy.corpusEpoch) {
                return yams::Error{yams::ErrorCode::InvalidArgument,
                                   "writer authentication manifest corpus or epoch mismatch"};
            }
            const auto& local = manifest.at("local_key");
            if (local.at("writer_id").get<std::string>() != policy.nodeId) {
                return yams::Error{yams::ErrorCode::InvalidArgument,
                                   "writer authentication manifest local writer mismatch"};
            }
            std::filesystem::path keyPath(local.at("private_key_path").get<std::string>());
            if (!keyPath.is_absolute()) {
                keyPath = manifestPath.parent_path() / keyPath;
            }
            return yams::daemon::service_manager_detail::readProtectedP2pPrivateKey(keyPath);
        } catch (const std::exception&) {
            return yams::Error{yams::ErrorCode::InvalidArgument,
                               "writer authentication manifest is malformed"};
        }
    }
    return loadOrCreateP2pPrivateKey(dataDir / "p2p" / "identity.pem");
}

} // namespace

namespace yams::daemon {

using yams::Error;
using yams::ErrorCode;
using yams::Result;

Result<std::string>
ServiceManager::__test_loadOrCreateP2pPrivateKey(const std::filesystem::path& keyPath) {
    return loadOrCreateP2pPrivateKey(keyPath);
}

Result<void>
ServiceManager::__test_writeProtectedP2pPrivateKey(const std::filesystem::path& keyPath,
                                                   std::string_view contents) {
    return service_manager_detail::writeExclusiveP2pPrivateKey(keyPath, contents);
}

Result<p2p::P2pSyncResult> ServiceManager::connectP2p(std::string_view connectionString) {
    const auto manager = p2pManagerSnapshot();
    if (!manager) {
        return Error{ErrorCode::InvalidState, "direct P2P transport is not enabled"};
    }
    return manager->connect(connectionString);
}

Result<void> ServiceManager::disconnectP2p(std::string_view nodeId) {
    const auto manager = p2pManagerSnapshot();
    if (!manager) {
        return Error{ErrorCode::InvalidState, "direct P2P transport is not enabled"};
    }
    return manager->disconnect(nodeId);
}

Result<void> ServiceManager::enrollP2pPeer(std::string_view nodeId, std::string_view spkiPin) {
    const auto manager = p2pManagerSnapshot();
    if (!manager) {
        return Error{ErrorCode::InvalidState, "direct P2P transport is not enabled"};
    }
    return manager->enrollPeer(nodeId, spkiPin);
}

Result<void> ServiceManager::forgetP2pPeer(std::string_view nodeId) {
    const auto manager = p2pManagerSnapshot();
    if (!manager) {
        return Error{ErrorCode::InvalidState, "direct P2P transport is not enabled"};
    }
    return manager->forget(nodeId);
}

Result<p2p::P2pLocalIdentity> ServiceManager::getP2pIdentity() const {
    const auto manager = p2pManagerSnapshot();
    if (!manager) {
        return Error{ErrorCode::InvalidState, "direct P2P transport is not enabled"};
    }
    return manager->localIdentity();
}

Result<std::vector<p2p::PeerRegistryRecord>> ServiceManager::listP2pPeers() const {
    const auto manager = p2pManagerSnapshot();
    if (!manager) {
        return Error{ErrorCode::InvalidState, "direct P2P transport is not enabled"};
    }
    return manager->peers();
}

Result<std::shared_ptr<p2p::P2pManager>>
ServiceManager::initializeDirectP2p(const std::filesystem::path& dataDir) {
    const auto& policy = config_.memorySync;
    if (!policy.enabled || policy.transport != "direct") {
        return std::shared_ptr<p2p::P2pManager>{};
    }
    const auto sync = memorySyncSnapshot();
    if (!sync) {
        return Error{ErrorCode::InvalidState, "direct P2P requires memory sync service"};
    }
    auto listen = p2p::parseP2pConnectionString(policy.listen);
    if (!listen) {
        return Error{listen.error().code, "invalid memory_sync.listen: " + listen.error().message};
    }
    auto privateKey = loadP2pPrivateKey(policy, dataDir);
    if (!privateKey) {
        return privateKey.error();
    }
    // Hydrate persisted peer Ed25519 public keys from p2p_peers BEFORE local op-store recovery
    // (syncFully -> sweep) so records authored by first-contact or enrolled peers verify cleanly
    // across daemon restarts instead of being quarantined.
    if (auto restored = p2p::restorePeerWriterKeys(dataDir / "yams.db", policy.maxPeers, *sync);
        !restored) {
        spdlog::warn("[ServiceManager] could not restore P2P peer keys: {}",
                     restored.error().message);
    }
    auto synchronized = sync->syncFully();
    if (!synchronized) {
        return Error{synchronized.error().code,
                     "direct P2P local op-store recovery failed: " + synchronized.error().message};
    }
    if (sync->legacyUnauthenticatedHistoryObserved()) {
        return Error{ErrorCode::InvalidState,
                     "direct P2P operation store contains unsigned legacy history; preserve it "
                     "for audit, advance corpus_epoch, and bootstrap a fresh store"};
    }
    if (policy.allowFirstContact) {
        spdlog::warn("[ServiceManager] memory_sync.allow_first_contact=true permits unsolicited "
                     "P2P peer enrollment; use operator-pinned enrollment instead");
    }
    auto truncateUtf8 = [](std::string_view sv, std::size_t maxBytes) -> std::string {
        if (sv.size() <= maxBytes) {
            return std::string(sv);
        }
        const auto* data = reinterpret_cast<const unsigned char*>(sv.data());
        std::size_t cut = 0;
        while (cut < maxBytes) {
            const std::size_t len = yams::common::wellFormedUtf8Length(data, cut, sv.size());
            const std::size_t step = len > 0 ? len : 1U;
            if (cut + step > maxBytes) {
                break;
            }
            cut += step;
        }
        return std::string(sv.substr(0, cut));
    };

    auto extractDocumentTags = [](const std::shared_ptr<metadata::MetadataRepository>& repo,
                                  std::int64_t docId) -> std::vector<std::string> {
        std::vector<std::string> tags;
        if (!repo || docId <= 0) {
            return tags;
        }
        const std::int64_t id = docId;
        auto tagsRes = repo->batchGetDocumentTags(std::span<const std::int64_t>(&id, 1));
        if (!tagsRes) {
            return tags;
        }
        const auto it = tagsRes.value().find(docId);
        if (it != tagsRes.value().end()) {
            tags = it->second;
            if (tags.size() > p2p::kMaxP2pRemoteSearchTags) {
                tags.resize(p2p::kMaxP2pRemoteSearchTags);
            }
        }
        return tags;
    };

    const auto asciiLower = [](std::string_view value) {
        std::string out(value);
        std::ranges::transform(
            out, out.begin(), [](unsigned char ch) { return static_cast<char>(std::tolower(ch)); });
        return out;
    };
    const auto containsTag = [asciiLower](const std::vector<std::string>& tags,
                                          std::string_view tag) {
        const std::string needle = asciiLower(tag);
        return std::ranges::any_of(
            tags, [&](const std::string& candidate) { return asciiLower(candidate) == needle; });
    };
    auto matchesAnyTag = [containsTag](const std::vector<std::string>& docTags,
                                       const std::vector<std::string>& allowedTags) -> bool {
        if (allowedTags.empty()) {
            return false;
        }
        return std::ranges::any_of(
            docTags, [&](const std::string& tag) { return containsTag(allowedTags, tag); });
    };
    auto visibleTags = [containsTag](const std::vector<std::string>& docTags,
                                     const std::vector<std::string>& queryTags) {
        std::vector<std::string> out;
        for (const auto& tag : docTags) {
            if ((queryTags.empty() || containsTag(queryTags, tag)) && !containsTag(out, tag)) {
                out.push_back(tag);
            }
        }
        return out;
    };

    const std::vector<std::string> queryTags = policy.queryTags;

    auto onRemoteSearch =
        [this, extractDocumentTags, matchesAnyTag, visibleTags, truncateUtf8,
         queryTags](const nlohmann::json& req,
                    const p2p::P2pQueryContext& context) -> Result<nlohmann::json> {
        if (context.cancelled()) {
            return Error{ErrorCode::OperationCancelled, "remote search deadline exceeded"};
        }
        const std::string query = req.value("query", std::string{});
        const std::size_t limit =
            std::clamp<std::size_t>(req.value("limit", std::size_t{20}), 1U, 50U);
        const std::string searchType = req.value("search_type", std::string{"hybrid"});
        std::vector<std::string> filterTags;
        if (const auto it = req.find("tags"); it != req.end() && it->is_array()) {
            for (const auto& t : *it) {
                if (t.is_string() && !t.get_ref<const std::string&>().empty()) {
                    filterTags.push_back(t.get<std::string>());
                }
            }
        }

        auto repo = getMetadataRepo();
        auto searchEngine = getSearchEngineSnapshot();
        nlohmann::json resultsArr = nlohmann::json::array();
        std::size_t runningJsonBytes = 160U + query.size();
        bool truncated = false;

        auto appendResult = [&](const metadata::SearchResult& hit) -> bool {
            if (context.cancelled()) {
                return false;
            }
            if (resultsArr.size() >= limit) {
                return false;
            }
            const auto docTags = extractDocumentTags(repo, hit.document.id);
            if ((!queryTags.empty() && !matchesAnyTag(docTags, queryTags)) ||
                (!filterTags.empty() && !matchesAnyTag(docTags, filterTags))) {
                return true;
            }
            const auto responseTags = visibleTags(docTags, queryTags);
            const auto modifiedSec = static_cast<std::uint64_t>(
                std::max<std::int64_t>(0, std::chrono::duration_cast<std::chrono::seconds>(
                                              hit.document.modifiedTime.time_since_epoch())
                                              .count()));
            const std::string title = truncateUtf8(
                !hit.document.fileName.empty() ? hit.document.fileName : hit.document.filePath,
                256U);
            const std::string boundedPath = truncateUtf8(hit.document.filePath, 512U);
            const std::string boundedSnippet = truncateUtf8(hit.snippet, 1024U);
            nlohmann::json hitJson{
                {"hash", hit.document.sha256Hash},
                {"title", title},
                {"path", boundedPath},
                {"mime_type", hit.document.mimeType},
                {"size",
                 static_cast<std::uint64_t>(std::max<std::int64_t>(0, hit.document.fileSize))},
                {"score", hit.score},
                {"snippet", boundedSnippet},
                {"tags", responseTags},
                {"modified_unix_sec", modifiedSec},
            };
            const std::size_t hitBytes =
                hitJson.dump(-1, ' ', false, nlohmann::json::error_handler_t::replace).size() + 1U;
            if (runningJsonBytes + hitBytes > p2p::kMaxP2pQueryResultBytes) {
                truncated = true;
                return false;
            }
            runningJsonBytes += hitBytes;
            resultsArr.push_back(std::move(hitJson));
            return resultsArr.size() < limit;
        };

        const int fetchLimit = std::min<int>(200, static_cast<int>(limit * 4U));

        if (searchType == "semantic" && !searchEngine) {
            return Error{ErrorCode::InvalidState, "semantic search backend is unavailable"};
        }

        bool usedEngine = false;
        if (searchEngine && searchType != "fts") {
            search::SearchParams params;
            params.limit = fetchLimit;
            params.tags = queryTags;
            params.matchAllTags = false;
            params.semanticOnly = (searchType == "semantic");
            auto execContext = search::defaultSearchExecutionContext();
            execContext.cancellationSignal = context.cancellationSignal;
            execContext.concurrencyLimit = 1;
            execContext.recommendedWorkers = 1;
            search::SearchExecutionContextGuard executionGuard(execContext);
            auto res = searchEngine->search(query, params);
            if (context.cancelled()) {
                return Error{ErrorCode::OperationCancelled, "remote search deadline exceeded"};
            }
            if (res) {
                usedEngine = true;
                for (const auto& hit : res.value()) {
                    if (!appendResult(hit)) {
                        break;
                    }
                }
            } else if (res.error().code == ErrorCode::OperationCancelled ||
                       searchType == "semantic") {
                return res.error();
            }
        }
        if (!usedEngine) {
            if (!repo) {
                return Error{ErrorCode::InvalidState, "search backend is unavailable"};
            }
            auto res = repo->search(query, fetchLimit, 0);
            if (!res) {
                return res.error();
            }
            for (const auto& hit : res.value().results) {
                if (!appendResult(hit)) {
                    break;
                }
            }
        }

        if (context.cancelled()) {
            return Error{ErrorCode::OperationCancelled, "remote search deadline exceeded"};
        }
        nlohmann::json out{
            {"type", "remote_search_result"},
            {"ok", true},
            {"query", query},
            {"total", resultsArr.size()},
            {"results", std::move(resultsArr)},
        };
        if (truncated) {
            out["truncated"] = true;
        }
        return out;
    };

    auto onRemoteFetch = [this, extractDocumentTags, matchesAnyTag, visibleTags, truncateUtf8,
                          queryTags](const nlohmann::json& req, const p2p::P2pQueryContext& context)
        -> Result<std::pair<nlohmann::json, std::vector<std::byte>>> {
        if (context.cancelled()) {
            return Error{ErrorCode::OperationCancelled, "remote fetch deadline exceeded"};
        }
        auto repo = getMetadataRepo();
        auto store = getContentStore();
        if (!repo || !store) {
            return Error{ErrorCode::InvalidState, "document storage is unavailable"};
        }
        const std::string hash = req.value("hash", std::string{});
        const std::size_t maxBytes = std::min<std::size_t>(
            req.value("max_bytes", p2p::kP2pMaxValuePayloadBytes), p2p::kP2pMaxValuePayloadBytes);
        auto docRes = repo->getDocumentByHash(hash);
        if (!docRes) {
            return docRes.error();
        }
        if (!docRes.value().has_value()) {
            return Error{ErrorCode::NotFound, "document not found"};
        }
        const auto& doc = *docRes.value();
        const auto docTags = extractDocumentTags(repo, doc.id);
        if (!queryTags.empty() && !matchesAnyTag(docTags, queryTags)) {
            return Error{ErrorCode::Unauthorized, "document is outside allowed query_tags scope"};
        }
        if (doc.fileSize > 0 && static_cast<std::uint64_t>(doc.fileSize) > maxBytes) {
            return Error{ErrorCode::InvalidArgument, "document exceeds max_bytes limit"};
        }
        // Bounded prefix read ensures we never load an oversized blob into memory even if
        // doc.fileSize is <= 0 or stale in metadata.
        auto bytesRes = store->retrieveBytesPrefix(hash, maxBytes + 1U);
        if (!bytesRes) {
            return bytesRes.error();
        }
        if (context.cancelled()) {
            return Error{ErrorCode::OperationCancelled, "remote fetch deadline exceeded"};
        }
        if (bytesRes.value().size() > maxBytes) {
            return Error{ErrorCode::InvalidArgument, "document payload exceeds max_bytes limit"};
        }
        const auto modifiedSec = static_cast<std::uint64_t>(std::max<std::int64_t>(
            0, std::chrono::duration_cast<std::chrono::seconds>(doc.modifiedTime.time_since_epoch())
                   .count()));
        const std::string title =
            truncateUtf8(!doc.fileName.empty() ? doc.fileName : doc.filePath, 256U);
        const std::string boundedPath = truncateUtf8(doc.filePath, 512U);
        const auto responseTags = visibleTags(docTags, queryTags);
        nlohmann::json meta{
            {"type", "remote_fetch_meta"},
            {"ok", true},
            {"hash", doc.sha256Hash},
            {"title", title},
            {"path", boundedPath},
            {"mime_type", doc.mimeType},
            {"size", bytesRes.value().size()},
            {"tags", responseTags},
            {"modified_unix_sec", modifiedSec},
        };
        return std::make_pair(std::move(meta), std::move(bytesRes.value()));
    };

    p2pCancelSignal_->store(false, std::memory_order_release);
    p2p::P2pManagerOptions managerOptions{
        .nodeId = policy.nodeId,
        .corpusId = policy.corpusId,
        .corpusEpoch = policy.corpusEpoch,
        .privateKeyPem = std::move(privateKey.value()),
        .databasePath = dataDir / "yams.db",
        .listenHost = listen.value().host,
        .listenPort = listen.value().port,
        .allowFirstContact = policy.allowFirstContact,
        .maxPeers = policy.maxPeers,
        .reconnectInterval = std::chrono::milliseconds(policy.syncIntervalMs),
        .timeout = std::chrono::seconds(10),
        .canAdmitWork = p2p::makeDaemonOutboundAdmission(),
        .canAdmitInbound = p2p::makeDaemonInboundAdmission(),
        .isCancelled = [signal = p2pCancelSignal_]() -> bool {
            return signal && signal->load(std::memory_order_acquire);
        },
        .cancellationSignal = p2pCancelSignal_,
        // Empty query_tags searches the full corpus for operator-pinned peers; non-empty
        // query_tags restricts remote search/fetch to those tags (publish_tags scopes
        // automatic replication only).
        .onRemoteSearch = std::move(onRemoteSearch),
        .onRemoteFetch = std::move(onRemoteFetch),
    };
    auto manager = p2p::P2pManager::create(std::move(managerOptions), *sync);
    if (!manager) {
        return manager.error();
    }
    if (auto started = manager.value()->start(); !started) {
        return started.error();
    }
    spdlog::info("[ServiceManager] direct P2P listening on {}:{} with identity {}",
                 listen.value().host, manager.value()->boundPort(), policy.nodeId);
    return std::shared_ptr<p2p::P2pManager>{std::move(manager.value())};
}

namespace {
// Retry cadence while the resource governor defers recovery. The governor's starvation guard
// still admits one pass per background_max_deferral, so a busy host delays but never blocks P2P.
constexpr auto kDirectP2pDeferredRetryInterval = std::chrono::seconds(5);

std::mutex& directP2pRecoveryGateMutex() {
    static std::mutex mutex;
    return mutex;
}
std::function<void()>& directP2pRecoveryGate() {
    static std::function<void()> gate;
    return gate;
}
} // namespace

void ServiceManager::testingSetDirectP2pRecoveryGate(std::function<void()> gate) {
    std::lock_guard lock(directP2pRecoveryGateMutex());
    directP2pRecoveryGate() = std::move(gate);
}

std::shared_ptr<p2p::P2pManager> ServiceManager::p2pManagerSnapshot() const {
    std::lock_guard lock(p2pManagerMutex_);
    return p2pManager_;
}

void ServiceManager::startDirectP2pRecovery(std::filesystem::path dataDir) {
    const auto& policy = config_.memorySync;
    if (!policy.enabled || policy.transport != "direct") {
        return;
    }
    std::lock_guard recoveryLock(p2pRecoveryMutex_);
    if (p2pRecoveryStop_ || p2pRecoveryThread_.joinable()) {
        return;
    }
    // The local op-store scan is corpus-sized (minutes to hours on a large store). Search,
    // ingest and readiness must not wait for it; P2P starts listening when it completes.
    try {
        p2pRecoveryThread_ = std::thread([this, dataDir = std::move(dataDir)] {
            const auto stopRequested = [this] {
                std::lock_guard lock(p2pRecoveryMutex_);
                return p2pRecoveryStop_;
            };
            // An exception escaping a std::thread terminates the process. Treat it like any
            // other recovery failure: degrade "p2p" unless shutdown already cancelled the work.
            const auto degrade = [this, &stopRequested](const std::string& reason) {
                if (stopRequested()) {
                    return;
                }
                spdlog::error("[ServiceManager] {}; daemon continues without P2P", reason);
                lifecycleFsm_.setSubsystemDegraded("p2p", true, reason);
            };
            try {
                while (!ResourceGovernor::instance().admitDeferrable(DeferrableWork::P2pRecovery)) {
                    std::unique_lock lock(p2pRecoveryMutex_);
                    if (p2pRecoveryCv_.wait_for(lock, kDirectP2pDeferredRetryInterval,
                                                [this] { return p2pRecoveryStop_; })) {
                        return;
                    }
                }
                if (stopRequested()) {
                    return;
                }
                {
                    std::function<void()> gate;
                    {
                        std::lock_guard lock(directP2pRecoveryGateMutex());
                        gate = directP2pRecoveryGate();
                    }
                    if (gate) {
                        gate();
                    }
                }
                auto manager = initializeDirectP2p(dataDir);
                if (!manager) {
                    // A shutdown-cancelled scan is not a P2P failure; degrade() checks that.
                    degrade("direct P2P initialization failed: " + manager.error().message);
                    return;
                }
                if (!manager.value()) {
                    return;
                }
                std::lock_guard recovery(p2pRecoveryMutex_);
                if (p2pRecoveryStop_) {
                    manager.value()->stop(); // shutdown began while the listener was starting
                    return;
                }
                {
                    std::lock_guard lock(p2pManagerMutex_);
                    p2pManager_ = std::move(manager.value());
                }
                lifecycleFsm_.setSubsystemDegraded("p2p", false);
            } catch (const std::exception& e) {
                degrade(std::string{"direct P2P recovery failed: "} + e.what());
            } catch (...) {
                degrade("direct P2P recovery failed with an unknown exception");
            }
        });
    } catch (const std::exception& e) {
        const std::string reason = std::string{"direct P2P recovery could not start: "} + e.what();
        spdlog::error("[ServiceManager] {}", reason);
        lifecycleFsm_.setSubsystemDegraded("p2p", true, reason);
    }
}

void ServiceManager::stopDirectP2pRecovery() noexcept {
    if (p2pCancelSignal_) {
        p2pCancelSignal_->store(true, std::memory_order_release);
    }
    {
        std::lock_guard lock(p2pRecoveryMutex_);
        p2pRecoveryStop_ = true;
    }
    p2pRecoveryCv_.notify_all();
    if (p2pRecoveryThread_.joinable()) {
        // Recovery may be inside memory_sync's corpus-sized scan. Stopping memory_sync
        // (idempotent; shutdown stops it again next) cancels that scan between entries.
        if (!p2pManagerSnapshot()) {
            if (const auto sync = memorySyncSnapshot()) {
                sync->stop();
            }
        }
        try {
            p2pRecoveryThread_.join();
        } catch (const std::exception& e) {
            spdlog::error("[ServiceManager] direct P2P recovery join failed: {}", e.what());
        }
    }
    std::shared_ptr<p2p::P2pManager> manager;
    {
        std::lock_guard lock(p2pManagerMutex_);
        manager = std::move(p2pManager_);
    }
    if (manager) {
        manager->stop();
    }
}

namespace {

constexpr std::size_t kMaxRepairTrustFileBytes = 1024 * 1024; // 1 MiB

Result<std::string> readRepairRegularFile(const std::filesystem::path& path, std::size_t maxBytes) {
#ifdef _WIN32
    // Reject symlinks/reparse points without requiring SE_DACL_PROTECTED, because config.toml
    // and repair metadata files on Windows inherit standard user-profile ACLs.
    std::error_code ec;
    const auto st = std::filesystem::symlink_status(path, ec);
    if (ec || !std::filesystem::exists(st)) {
        return Error{ErrorCode::NotFound, "repair file not found: " + path.string()};
    }
    if (std::filesystem::is_symlink(st) || !std::filesystem::is_regular_file(st)) {
        return Error{ErrorCode::Unauthorized,
                     "refusing to read non-regular or symlink repair file: " + path.string()};
    }
    HANDLE raw = CreateFileW(path.c_str(), GENERIC_READ, FILE_SHARE_READ, nullptr, OPEN_EXISTING,
                             FILE_ATTRIBUTE_NORMAL | FILE_FLAG_OPEN_REPARSE_POINT, nullptr);
    if (raw == INVALID_HANDLE_VALUE) {
        return Error{ErrorCode::IOError, "cannot open repair file: " + path.string()};
    }
    struct HandleCloser {
        HANDLE h{INVALID_HANDLE_VALUE};
        ~HandleCloser() {
            if (h != INVALID_HANDLE_VALUE) {
                CloseHandle(h);
            }
        }
    } guard{raw};
    BY_HANDLE_FILE_INFORMATION info{};
    if (!GetFileInformationByHandle(raw, &info) ||
        (info.dwFileAttributes & (FILE_ATTRIBUTE_DIRECTORY | FILE_ATTRIBUTE_REPARSE_POINT)) != 0) {
        return Error{ErrorCode::Unauthorized,
                     "refusing to read reparse point or directory during P2P repair: " +
                         path.string()};
    }
    LARGE_INTEGER size{};
    if (!GetFileSizeEx(raw, &size) || size.QuadPart < 0 ||
        static_cast<unsigned long long>(size.QuadPart) > maxBytes) {
        return Error{ErrorCode::InvalidArgument,
                     "repair file is oversized or unreadable: " + path.string()};
    }
    std::string content(static_cast<std::size_t>(size.QuadPart), '\0');
    std::size_t offset = 0;
    while (offset < content.size()) {
        DWORD chunk = 0;
        const auto remaining =
            std::min<std::size_t>(content.size() - offset, std::numeric_limits<DWORD>::max());
        if (!ReadFile(raw, content.data() + offset, static_cast<DWORD>(remaining), &chunk,
                      nullptr) ||
            chunk == 0) {
            return Error{ErrorCode::IOError, "cannot read complete repair file: " + path.string()};
        }
        offset += chunk;
    }
    return content;
#else
    return service_manager_detail::readProtectedP2pTrustFile(path, maxBytes);
#endif
}

Result<std::optional<std::uint64_t>> readJsonCorpusEpoch(const std::filesystem::path& path) {
    std::error_code ec;
    if (path.empty()) {
        return std::optional<std::uint64_t>{std::nullopt};
    }
    const auto st = std::filesystem::symlink_status(path, ec);
    if (ec || !std::filesystem::exists(st)) {
        return std::optional<std::uint64_t>{std::nullopt};
    }
    auto content = readRepairRegularFile(path, kMaxRepairTrustFileBytes);
    if (!content) {
        return content.error();
    }
    try {
        const auto parsed = nlohmann::json::parse(content.value());
        const auto it = parsed.find("corpus_epoch");
        if (it == parsed.end() || !it->is_number_unsigned()) {
            return Error{ErrorCode::DataCorruption,
                         "missing or invalid unsigned corpus_epoch in " + path.string()};
        }
        return std::optional<std::uint64_t>{it->get<std::uint64_t>()};
    } catch (const std::exception& e) {
        return Error{ErrorCode::DataCorruption,
                     "malformed JSON in " + path.string() + ": " + e.what()};
    }
}

Result<std::uint64_t> parseStrictUnsignedEpoch(std::string_view val,
                                               const std::filesystem::path& path) {
    while (!val.empty() && (val.front() == ' ' || val.front() == '\t')) {
        val.remove_prefix(1);
    }
    while (!val.empty() && (val.back() == ' ' || val.back() == '\t' || val.back() == '\r')) {
        val.remove_suffix(1);
    }
    if (val.empty() || val.front() == '-' || val.front() == '+') {
        return Error{ErrorCode::InvalidData,
                     "invalid corpus_epoch value in " + path.string() + ": " + std::string(val)};
    }
    std::uint64_t parsed = 0;
    const auto* first = val.data();
    const auto* last = val.data() + val.size();
    const auto [ptr, ec] = std::from_chars(first, last, parsed);
    if (ec != std::errc{} || ptr != last) {
        return Error{ErrorCode::InvalidData,
                     "invalid corpus_epoch value in " + path.string() + ": " + std::string(val)};
    }
    return parsed;
}

Result<std::optional<std::uint64_t>> readConfigMemorySyncEpoch(const std::filesystem::path& path) {
    std::error_code ec;
    if (path.empty()) {
        return std::optional<std::uint64_t>{std::nullopt};
    }
    const auto st = std::filesystem::symlink_status(path, ec);
    if (ec || !std::filesystem::exists(st)) {
        return std::optional<std::uint64_t>{std::nullopt};
    }
    // Validate regular file / O_NOFOLLOW before delegating to canonical parse_simple_toml().
    if (auto guarded = readRepairRegularFile(path, kMaxRepairTrustFileBytes); !guarded) {
        return guarded.error();
    }
    const auto kv = yams::config::parse_simple_toml(path);
    const auto it = kv.find("memory_sync.corpus_epoch");
    if (it == kv.end()) {
        return std::optional<std::uint64_t>{std::nullopt};
    }
    auto parsed = parseStrictUnsignedEpoch(it->second, path);
    if (!parsed) {
        return parsed.error();
    }
    return std::optional<std::uint64_t>{parsed.value()};
}

std::string randomHexSuffix() {
    std::array<unsigned char, 8> bytes{};
    if (RAND_bytes(bytes.data(), static_cast<int>(bytes.size())) != 1) {
        return std::to_string(static_cast<long long>(::getpid())) + "." +
               std::to_string(std::chrono::steady_clock::now().time_since_epoch().count());
    }
    static constexpr char kHex[] = "0123456789abcdef";
    std::string out;
    out.reserve(bytes.size() * 2);
    for (const auto b : bytes) {
        out.push_back(kHex[b >> 4]);
        out.push_back(kHex[b & 0x0f]);
    }
    return out;
}

Result<void> atomicWriteProtectedFile(const std::filesystem::path& target,
                                      const std::string& content,
                                      std::optional<std::filesystem::perms> restorePerms) {
    std::error_code ec;
    const auto targetStatus = std::filesystem::symlink_status(target, ec);
    if (!ec && std::filesystem::is_symlink(targetStatus)) {
        return Error{ErrorCode::InvalidState,
                     "refusing to overwrite symlink during P2P repair: " + target.string()};
    }

    std::filesystem::path tmpPath;
    bool created = false;
    for (int attempt = 0; attempt < 8; ++attempt) {
        tmpPath = target.parent_path() /
                  (target.filename().string() + ".repair-tmp." + randomHexSuffix());
        auto wr = service_manager_detail::writeExclusiveP2pPrivateKey(tmpPath, content);
        if (wr) {
            created = true;
            break;
        }
        if (wr.error().code != ErrorCode::ResourceBusy) {
            return wr.error();
        }
    }
    if (!created) {
        return Error{ErrorCode::ResourceBusy,
                     "could not allocate unique temp file for " + target.string()};
    }

    if (restorePerms) {
        std::filesystem::permissions(
            tmpPath, *restorePerms,
            std::filesystem::perm_options::replace | std::filesystem::perm_options::nofollow, ec);
        if (ec) {
            std::error_code rmEc;
            std::filesystem::remove(tmpPath, rmEc);
            return Error{ErrorCode::IOError, "failed to restore file permissions on " +
                                                 tmpPath.string() + ": " + ec.message()};
        }
    }

    std::filesystem::rename(tmpPath, target, ec);
    if (ec) {
        std::error_code rmEc;
        std::filesystem::remove(tmpPath, rmEc);
        return Error{ErrorCode::IOError,
                     "failed to atomically replace " + target.string() + ": " + ec.message()};
    }
    return Result<void>{};
}

Result<std::string> updateMemorySyncEpochInConfig(const std::string& content,
                                                  const std::filesystem::path& path,
                                                  std::uint64_t nextEpoch) {
    std::istringstream in(content);
    std::ostringstream out;
    bool inMemorySync = false;
    bool replaced = false;
    bool sawMemorySync = false;
    std::string line;
    while (std::getline(in, line)) {
        const auto hashPos = line.find('#');
        const auto trimmedView = std::string_view(line).substr(0, hashPos);
        const auto first = trimmedView.find_first_not_of(" \t\r\n");
        std::string_view trimmed;
        if (first != std::string_view::npos) {
            const auto last = trimmedView.find_last_not_of(" \t\r\n");
            trimmed = trimmedView.substr(first, last - first + 1);
        }
        if (!trimmed.empty() && trimmed.front() == '[') {
            if (inMemorySync && !replaced) {
                out << "corpus_epoch = " << nextEpoch << "\n";
                replaced = true;
            }
            inMemorySync = (trimmed == "[memory_sync]");
            if (inMemorySync) {
                sawMemorySync = true;
            }
            out << line << "\n";
            continue;
        }
        if (inMemorySync) {
            const auto eqPos = trimmed.find('=');
            if (eqPos != std::string_view::npos) {
                auto key = trimmed.substr(0, eqPos);
                while (!key.empty() && (key.back() == ' ' || key.back() == '\t')) {
                    key.remove_suffix(1);
                }
                if (key == "corpus_epoch") {
                    if (!replaced) {
                        out << "corpus_epoch = " << nextEpoch << "\n";
                        replaced = true;
                    }
                    // Drop any duplicate corpus_epoch entries inside [memory_sync].
                    continue;
                }
            }
        }
        out << line << "\n";
    }
    if (inMemorySync && !replaced) {
        out << "corpus_epoch = " << nextEpoch << "\n";
        replaced = true;
    }
    if (!sawMemorySync) {
        return Error{ErrorCode::InvalidState,
                     "config file has no [memory_sync] section: " + path.string()};
    }
    return out.str();
}

Result<std::filesystem::path> chooseArchivePath(const std::filesystem::path& dataDir,
                                                std::uint64_t oldEpoch) {
    const std::string base = "p2p.epoch" + std::to_string(oldEpoch) + ".bak";
    auto isUnused = [](const std::filesystem::path& candidate) {
        std::error_code ec;
        const auto st = std::filesystem::symlink_status(candidate, ec);
        return st.type() == std::filesystem::file_type::not_found;
    };
    auto candidate = dataDir / base;
    if (isUnused(candidate)) {
        return candidate;
    }
    for (std::uint64_t suffix = 1; suffix < 10000; ++suffix) {
        candidate = dataDir / (base + "." + std::to_string(suffix));
        if (isUnused(candidate)) {
            return candidate;
        }
    }
    return Error{ErrorCode::ResourceBusy, "exhausted unique archive paths for retired P2P epoch " +
                                              std::to_string(oldEpoch)};
}

} // namespace

Result<P2pEpochRepairResult> advanceDirectP2pEpochOnDisk(const P2pEpochRepairSpec& spec) {
    if (spec.dataDir.empty()) {
        return Error{ErrorCode::InvalidArgument, "P2P epoch repair requires a non-empty dataDir"};
    }
    const auto p2pDir = spec.dataDir / "p2p";
    const auto storeMarker = p2pDir / "authenticated-store-v1.json";

    auto storeEpochRes = readJsonCorpusEpoch(storeMarker);
    if (!storeEpochRes) {
        return storeEpochRes.error();
    }
    auto manifestEpochRes = readJsonCorpusEpoch(spec.writerAuthManifestPath);
    if (!manifestEpochRes) {
        return manifestEpochRes.error();
    }
    auto configEpochRes = readConfigMemorySyncEpoch(spec.configFilePath);
    if (!configEpochRes) {
        return configEpochRes.error();
    }

    const auto storeEpoch = storeEpochRes.value();
    const auto manifestEpoch = manifestEpochRes.value();
    const auto configEpoch = configEpochRes.value();

    std::uint64_t currentEpoch = spec.configuredEpoch;
    if (configEpoch && *configEpoch > currentEpoch) {
        currentEpoch = *configEpoch;
    }
    if (manifestEpoch && *manifestEpoch > currentEpoch) {
        currentEpoch = *manifestEpoch;
    }
    if (storeEpoch && *storeEpoch > currentEpoch) {
        currentEpoch = *storeEpoch;
    }
    if (currentEpoch == 0) {
        currentEpoch = 1;
    }
    if (currentEpoch == std::numeric_limits<std::uint64_t>::max()) {
        return Error{ErrorCode::InvalidState, "corpus_epoch overflow: cannot advance further"};
    }

    const bool epochSkew = (configEpoch && *configEpoch != currentEpoch) ||
                           (manifestEpoch && *manifestEpoch != currentEpoch) ||
                           (storeEpoch && *storeEpoch != currentEpoch) ||
                           (spec.configuredEpoch > 0 && spec.configuredEpoch != currentEpoch);
    const bool diverged =
        spec.handshakeWatermarkDiverged || spec.quarantinedWriters > 0 || epochSkew;

    P2pEpochRepairResult result;
    result.divergenceDetected = diverged;
    result.previousEpoch = currentEpoch;
    result.nextEpoch = diverged || spec.force ? (currentEpoch + 1) : currentEpoch;

    if (!diverged && !spec.force) {
        result.message = "Direct P2P epoch (" + std::to_string(currentEpoch) +
                         ") and watermarks are aligned; no repair needed";
        return result;
    }

    auto archivePathRes = chooseArchivePath(spec.dataDir, currentEpoch);
    if (!archivePathRes) {
        return archivePathRes.error();
    }
    const auto archivePath = archivePathRes.value();
    if (spec.dryRun) {
        result.archivedStorePath = archivePath;
        result.message = "Dry-run: detected P2P " +
                         std::string(spec.handshakeWatermarkDiverged
                                         ? "watermark divergence"
                                         : (epochSkew ? "epoch skew" : "forced epoch advance")) +
                         "; would archive " + p2pDir.string() + " -> " + archivePath.string() +
                         " and advance corpus_epoch " + std::to_string(currentEpoch) + " -> " +
                         std::to_string(result.nextEpoch);
        return result;
    }

    // Prepare rewritten file contents BEFORE mutating anything on disk so parse/schema/symlink
    // failures fail closed without touching the active store.
    std::optional<std::string> originalManifest;
    std::optional<std::string> updatedManifest;
    if (!spec.writerAuthManifestPath.empty()) {
        auto manifestContent =
            readRepairRegularFile(spec.writerAuthManifestPath, kMaxRepairTrustFileBytes);
        if (!manifestContent) {
            return manifestContent.error();
        }
        originalManifest = std::move(manifestContent.value());
        try {
            auto parsed = nlohmann::json::parse(*originalManifest);
            parsed["corpus_epoch"] = result.nextEpoch;
            updatedManifest = parsed.dump(2) + "\n";
        } catch (const std::exception& e) {
            return Error{ErrorCode::DataCorruption,
                         std::string("malformed writer_auth_manifest: ") + e.what()};
        }
    }

    std::optional<std::string> originalConfig;
    std::optional<std::string> updatedConfig;
    std::optional<std::filesystem::perms> configPerms;
    if (!spec.configFilePath.empty()) {
        std::error_code ec;
        const auto cfgStatus = std::filesystem::symlink_status(spec.configFilePath, ec);
        if (ec || !std::filesystem::exists(cfgStatus)) {
            return Error{ErrorCode::NotFound,
                         "config file not found: " + spec.configFilePath.string()};
        }
        if (std::filesystem::is_symlink(cfgStatus)) {
            return Error{ErrorCode::InvalidState,
                         "refusing to follow symlink config file: " + spec.configFilePath.string()};
        }
        configPerms = cfgStatus.permissions();
        auto cfgContent = readRepairRegularFile(spec.configFilePath, kMaxRepairTrustFileBytes);
        if (!cfgContent) {
            return cfgContent.error();
        }
        originalConfig = std::move(cfgContent.value());
        auto rewritten =
            updateMemorySyncEpochInConfig(*originalConfig, spec.configFilePath, result.nextEpoch);
        if (!rewritten) {
            return rewritten.error();
        }
        updatedConfig = std::move(rewritten.value());
    }

    // 1. Archive retired p2p/ op-store (TLA+ RetiredEpochsArchived).
    bool movedStore = false;
    {
        std::error_code ec;
        const auto p2pStatus = std::filesystem::symlink_status(p2pDir, ec);
        if (!ec && std::filesystem::is_symlink(p2pStatus)) {
            return Error{ErrorCode::InvalidState,
                         "refusing to archive symlink P2P store: " + p2pDir.string()};
        }
        if (!ec && std::filesystem::exists(p2pStatus)) {
            std::filesystem::rename(p2pDir, archivePath, ec);
            if (ec) {
                return Error{ErrorCode::IOError, "failed to archive P2P store " + p2pDir.string() +
                                                     " -> " + archivePath.string() + ": " +
                                                     ec.message()};
            }
            movedStore = true;
            result.archivedStorePath = archivePath;
        }
    }

    bool wroteManifest = false;
    bool wroteConfig = false;
    auto rollback = [&]() -> std::string {
        std::string rollbackErrors;
        std::error_code ec;
        if (wroteConfig && originalConfig) {
            if (auto r =
                    atomicWriteProtectedFile(spec.configFilePath, *originalConfig, configPerms);
                !r) {
                rollbackErrors += "; config rollback failed: " + r.error().message;
            }
        }
        if (wroteManifest && originalManifest) {
            if (auto r = atomicWriteProtectedFile(spec.writerAuthManifestPath, *originalManifest,
                                                  std::nullopt);
                !r) {
                rollbackErrors += "; manifest rollback failed: " + r.error().message;
            }
        }
        if (movedStore) {
            std::filesystem::rename(archivePath, p2pDir, ec);
            if (ec) {
                rollbackErrors += "; p2p store rollback failed: " + ec.message();
            }
        }
        return rollbackErrors;
    };

    // 2. Atomically align writer_auth_manifest (0600) and config.toml (TLA+ EpochTripleAligned).
    if (updatedManifest) {
        if (auto wr = atomicWriteProtectedFile(spec.writerAuthManifestPath, *updatedManifest,
                                               std::nullopt);
            !wr) {
            const auto rb = rollback();
            return Error{wr.error().code, wr.error().message + rb};
        }
        wroteManifest = true;
    }
    if (updatedConfig) {
        if (auto wr = atomicWriteProtectedFile(spec.configFilePath, *updatedConfig, configPerms);
            !wr) {
            const auto rb = rollback();
            return Error{wr.error().code, wr.error().message + rb};
        }
        wroteConfig = true;
    }

    result.repaired = true;
    result.message = "Archived P2P store and advanced corpus_epoch " +
                     std::to_string(currentEpoch) + " -> " + std::to_string(result.nextEpoch) +
                     "; run 'yams p2p pair' to reconnect peers";
    return result;
}

Result<P2pEpochRepairResult> ServiceManager::repairDirectP2pWatermark(bool dryRun, bool force) {
    if (shutdownInvoked_.load(std::memory_order_acquire)) {
        return Error{ErrorCode::InvalidState, "ServiceManager is shutting down"};
    }
    const auto& policy = config_.memorySync;
    if (!policy.enabled || policy.transport != "direct") {
        P2pEpochRepairResult skipped;
        skipped.message = "Direct P2P memory sync is not enabled";
        return skipped;
    }

    std::lock_guard<std::mutex> p2pLifecycleLock(p2pLifecycleMutex_);
    if (shutdownInvoked_.load(std::memory_order_acquire)) {
        return Error{ErrorCode::InvalidState, "ServiceManager is shutting down"};
    }

    bool watermarkDiverged = false;
    std::uint64_t quarantinedWriters = 0;
    if (auto st = getMemorySyncStatus(); st) {
        quarantinedWriters = st.value().quarantinedWriters;
        watermarkDiverged = st.value().lastInboundFailure.find(
                                "peer writer watermark is ahead of authenticated local history") !=
                            std::string::npos;
    }

    P2pEpochRepairSpec spec;
    spec.dataDir = config_.dataDir;
    spec.configFilePath = config_.configFilePath;
    spec.writerAuthManifestPath = policy.writerAuthManifestPath;
    spec.corpusId = policy.corpusId;
    spec.configuredEpoch = policy.corpusEpoch;
    spec.handshakeWatermarkDiverged = watermarkDiverged;
    spec.quarantinedWriters = quarantinedWriters;
    spec.dryRun = dryRun;
    spec.force = force;

    if (dryRun) {
        return advanceDirectP2pEpochOnDisk(spec);
    }

    // Probe first without stopping live P2P if healthy and not forced.
    if (!force) {
        auto probeSpec = spec;
        probeSpec.dryRun = true;
        auto probe = advanceDirectP2pEpochOnDisk(probeSpec);
        if (!probe || !probe.value().divergenceDetected) {
            return probe;
        }
    }

    // Stop P2P listener, recovery thread, and memory_sync before mutating on-disk store/config
    // (TLA+ BeginOperatorRepair). Both workers are joined before config_.memorySync.corpusEpoch
    // is updated, preventing any concurrent data race.
    stopDirectP2pRecovery();
    stopMemorySyncForShutdown();

    if (shutdownInvoked_.load(std::memory_order_acquire)) {
        return Error{ErrorCode::InvalidState, "ServiceManager is shutting down"};
    }

    auto outcome = advanceDirectP2pEpochOnDisk(spec);
    if (outcome && outcome.value().repaired) {
        config_.memorySync.corpusEpoch = outcome.value().nextEpoch;
        activeMemorySyncEpoch_.store(outcome.value().nextEpoch, std::memory_order_release);
    }

    // Always restore P2P + memory_sync cleanly on the active epoch (new epoch on success,
    // unchanged epoch on failure) so the daemon never stays dark or permanently cancelled.
    {
        std::lock_guard lock(p2pRecoveryMutex_);
        p2pRecoveryStop_ = false;
    }
    if (p2pCancelSignal_) {
        p2pCancelSignal_->store(false, std::memory_order_release);
    }
    auto syncInit = initializeMemorySync(config_.dataDir);
    if (syncInit) {
        syncInit = configureMemorySyncApply();
    }
    if (!syncInit) {
        lifecycleFsm_.setSubsystemDegraded("p2p", true,
                                           "memory_sync re-init after P2P repair failed: " +
                                               syncInit.error().message);
        if (!outcome) {
            return Error{outcome.error().code,
                         outcome.error().message +
                             "; memory_sync restart failed: " + syncInit.error().message};
        }
        return Error{syncInit.error().code,
                     "P2P epoch advanced on disk, but memory_sync restart failed: " +
                         syncInit.error().message};
    }
    startDirectP2pRecovery(config_.dataDir);
    return outcome;
}

} // namespace yams::daemon
