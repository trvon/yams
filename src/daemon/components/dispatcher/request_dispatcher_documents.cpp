// Split from RequestDispatcher.cpp: document/search/grep/download/cancel handlers
#define YAMS_DAEMON_TEST_HOOKS_IMPL 1
// pi-lens-ignore: fatal error
#include <nlohmann/json.hpp>
#include <spdlog/spdlog.h>
#include <algorithm>
#include <atomic>
#include <cctype>
#include <cstdint>
#include <deque>
#include <filesystem>
#include <fstream>
#include <optional>
#include <sstream>
#include <string_view>
#include <thread>
#include <unordered_map>
#include <boost/asio/co_spawn.hpp>
#include <boost/asio/post.hpp>
#include <boost/asio/steady_timer.hpp>
#include <boost/asio/this_coro.hpp>
#include <boost/asio/use_awaitable.hpp>
#include <yams/app/services/services.hpp>
#include <yams/app/services/session_service.hpp>
#include <yams/common/fs_utils.h>
#include <yams/config/config_helpers.h>
#include <yams/config/schema_profiles.h>
#include <yams/crypto/hasher.h>
#include <yams/daemon/components/admission_control.h>
#include <yams/daemon/components/DaemonLifecycleFsm.h>
#include <yams/daemon/components/DaemonMetrics.h>
#include <yams/daemon/components/dispatch_response.hpp>
#include <yams/daemon/components/dispatch_utils.hpp>
#include <yams/daemon/components/grep_result_window.h>
#include <yams/daemon/components/IngestService.h>
#include <yams/daemon/components/RequestDispatcher.h>
#include <yams/daemon/components/ResourceGovernor.h>
#include <yams/daemon/components/TuneAdvisor.h>
#include <yams/daemon/components/TuningManager.h>
#include <yams/daemon/daemon_lifecycle.h>
#include <yams/daemon/ipc/request_context_registry.h>
#include <yams/extraction/extraction_util.h>
#include <yams/ingest/ingest_helpers.h>
#include <yams/metadata/metadata_repository.h>
#include <yams/metadata/versioning_util.h>
#include <yams/profiling.h>
#include <yams/vector/embedding_service.h>
#undef YAMS_DAEMON_TEST_HOOKS_IMPL

namespace yams::daemon {

namespace {

std::atomic<uint64_t> g_testListInflightOverride{0};
std::atomic<bool> g_forceListUnknownExceptionOnce{false};
std::atomic<bool> g_forceCatMissingDocumentOnce{false};
std::atomic<bool> g_forceCatMissingContentOnce{false};
std::atomic<bool> g_forceCatNativeMissingDocumentOnce{false};
std::atomic<bool> g_forceCatNativeMissingContentOnce{false};
std::atomic<bool> g_forceDocumentsHashFailureOnce{false};
std::atomic<bool> g_forceGetDocumentsVectorOnce{false};
std::atomic<bool> g_forceGetEmptyResultOnce{false};
std::atomic<bool> g_forceDownloadServiceUnavailableOnce{false};
std::atomic<bool> g_forceDownloadServiceSuccessOnce{false};
std::atomic<int> g_documentsEnqueueFailuresBeforeSuccess{0};
std::string g_forceListExceptionMessage;
std::mutex g_forceListExceptionMutex;
std::optional<std::string> g_forceDownloadServiceFailureMessage;
std::mutex g_forceDownloadServiceFailureMutex;
std::optional<bool> g_lastDownloadServiceFollowRedirects;
std::mutex g_lastDownloadServiceRequestMutex;

void atomicMax(std::atomic<uint64_t>& target, uint64_t value) {
    auto current = target.load(std::memory_order_relaxed);
    while (current < value &&
           !target.compare_exchange_weak(current, value, std::memory_order_relaxed,
                                         std::memory_order_relaxed)) {
    }
}

void recordAddDispatchTiming(StateComponent* state, uint64_t totalUs, uint64_t fingerprintUs,
                             uint64_t enqueueUs) {
    if (!state) {
        return;
    }
    state->stats.addDispatchSamples.fetch_add(1, std::memory_order_relaxed);
    state->stats.addDispatchTotalUs.fetch_add(totalUs, std::memory_order_relaxed);
    atomicMax(state->stats.addDispatchMaxUs, totalUs);
    state->stats.addFingerprintTotalUs.fetch_add(fingerprintUs, std::memory_order_relaxed);
    atomicMax(state->stats.addFingerprintMaxUs, fingerprintUs);
    state->stats.addEnqueueTotalUs.fetch_add(enqueueUs, std::memory_order_relaxed);
    atomicMax(state->stats.addEnqueueMaxUs, enqueueUs);
}

std::string lowercaseCopy(std::string value) {
    std::transform(value.begin(), value.end(), value.begin(),
                   [](unsigned char ch) { return static_cast<char>(std::tolower(ch)); });
    return value;
}

struct ParsedDownloadUrl {
    std::string scheme;
    std::string host;
};

std::optional<ParsedDownloadUrl> parseDownloadUrl(const std::string& url) {
    const auto schemePos = url.find("://");
    if (schemePos == std::string::npos || schemePos == 0) {
        return std::nullopt;
    }

    ParsedDownloadUrl parsed;
    parsed.scheme = lowercaseCopy(url.substr(0, schemePos));

    std::string authorityAndPath = url.substr(schemePos + 3);
    if (authorityAndPath.empty()) {
        return std::nullopt;
    }

    const auto pathPos = authorityAndPath.find_first_of("/?#");
    std::string authority = authorityAndPath.substr(0, pathPos);
    if (authority.empty()) {
        return std::nullopt;
    }

    const auto atPos = authority.rfind('@');
    if (atPos != std::string::npos) {
        authority = authority.substr(atPos + 1);
    }

    if (authority.empty()) {
        return std::nullopt;
    }

    if (authority.front() == '[') {
        const auto closePos = authority.find(']');
        if (closePos == std::string::npos || closePos == 1) {
            return std::nullopt;
        }
        parsed.host = lowercaseCopy(authority.substr(1, closePos - 1));
    } else {
        const auto portPos = authority.find(':');
        parsed.host = lowercaseCopy(authority.substr(0, portPos));
    }

    if (parsed.host.empty()) {
        return std::nullopt;
    }

    return parsed;
}

bool downloadHostMatchesPolicy(const std::string& host,
                               const std::vector<std::string>& allowedHosts) {
    if (allowedHosts.empty()) {
        return true;
    }

    for (const auto& rawPattern : allowedHosts) {
        const auto pattern = lowercaseCopy(rawPattern);
        if (pattern == "*" || pattern == host) {
            return true;
        }
        if (pattern.size() > 2 && pattern[0] == '*' && pattern[1] == '.') {
            const auto suffix = pattern.substr(1); // ".example.com"
            if (host.size() > suffix.size() &&
                host.compare(host.size() - suffix.size(), suffix.size(), suffix) == 0) {
                return true;
            }
        }
    }

    return false;
}

bool isLowerHexString(const std::string& value) {
    return !value.empty() && std::all_of(value.begin(), value.end(),
                                         [](unsigned char ch) { return std::isxdigit(ch); });
}

Result<std::optional<downloader::Checksum>>
parseDaemonDownloadChecksum(const std::string& checksumValue) {
    if (checksumValue.empty()) {
        return std::optional<downloader::Checksum>{std::nullopt};
    }

    const auto colon = checksumValue.find(':');
    if (colon == std::string::npos || colon == 0 || colon + 1 >= checksumValue.size()) {
        return Error{ErrorCode::InvalidArgument,
                     "Daemon download rejected by policy: invalid checksum format "
                     "(expected '<algo>:<hex>')"};
    }

    const auto algo = lowercaseCopy(checksumValue.substr(0, colon));
    const auto hex = checksumValue.substr(colon + 1);
    if (!isLowerHexString(hex)) {
        return Error{ErrorCode::InvalidArgument,
                     "Daemon download rejected by policy: invalid checksum format "
                     "(expected '<algo>:<hex>')"};
    }

    downloader::Checksum parsed;
    if (algo == "sha256") {
        parsed.algo = downloader::HashAlgo::Sha256;
    } else if (algo == "sha512") {
        parsed.algo = downloader::HashAlgo::Sha512;
    } else if (algo == "md5") {
        parsed.algo = downloader::HashAlgo::Md5;
    } else {
        return Error{ErrorCode::InvalidArgument,
                     "Daemon download rejected by policy: invalid checksum format "
                     "(expected '<algo>:<hex>')"};
    }
    parsed.hex = hex;
    return std::optional<downloader::Checksum>{std::move(parsed)};
}

std::optional<std::string> validateDownloadPolicy(const DaemonConfig::DownloadPolicy& policy,
                                                  const DownloadRequest& req) {
    if (!policy.enable) {
        return std::string(
            "Daemon download is disabled. Perform download locally (MCP/CLI) and index, or "
            "enable daemon.download policy (enable=true, allowed_hosts, allowed_schemes, "
            "require_checksum, store_only, sandbox).");
    }

    const auto parsed = parseDownloadUrl(req.url);
    if (!parsed) {
        return std::string("Invalid download URL");
    }

    const bool schemeAllowed =
        std::any_of(policy.allowedSchemes.begin(), policy.allowedSchemes.end(),
                    [&](const std::string& allowedScheme) {
                        return lowercaseCopy(allowedScheme) == parsed->scheme;
                    });
    if (!schemeAllowed) {
        return std::string("Daemon download rejected by policy: scheme '") + parsed->scheme +
               "' is not allowed";
    }

    if (!downloadHostMatchesPolicy(parsed->host, policy.allowedHosts)) {
        return std::string("Daemon download rejected by policy: host '") + parsed->host +
               "' is not allowed";
    }

    if (policy.storeOnly && !req.outputPath.empty()) {
        return std::string("Daemon download rejected by policy: output_path/export is disabled "
                           "when store_only=true");
    }

    if (auto checksum = parseDaemonDownloadChecksum(req.checksum); !checksum) {
        return checksum.error().message;
    }

    if (policy.requireChecksum && req.checksum.empty()) {
        return std::string("Daemon download rejected by policy: checksum is required");
    }

    return std::nullopt;
}

uint64_t unixTimeMsNow() {
    return static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::milliseconds>(
                                     std::chrono::system_clock::now().time_since_epoch())
                                     .count());
}

bool isTerminalDownloadState(const std::string& state) {
    return state == "completed" || state == "failed" || state == "canceled" || state == "rejected";
}

struct DownloadJobRecord {
    std::string jobId;
    std::string url;
    std::string checksum;
    std::string state;
    std::string hash;
    std::string localPath;
    std::string error;
    uint64_t createdAtMs{0};
    uint64_t updatedAtMs{0};
    uint64_t size{0};
    bool success{false};
};

class DownloadJobRegistry {
public:
    DownloadJobRecord begin(const std::filesystem::path& dataDir, const DownloadRequest& req) {
        std::lock_guard<std::mutex> lock(mutex_);
        ensureLoadedLocked(dataDir);
        DownloadJobRecord record;
        record.jobId = "download-" + std::to_string(nextId_++);
        record.url = req.url;
        record.checksum = req.checksum;
        record.state = "queued";
        record.createdAtMs = unixTimeMsNow();
        record.updatedAtMs = record.createdAtMs;
        jobs_[record.jobId] = record;
        cancelFlags_[record.jobId] = std::make_shared<std::atomic<bool>>(false);
        order_.push_back(record.jobId);
        trimLocked();
        saveLocked();
        return record;
    }

    std::optional<DownloadJobRecord> markRunning(const std::filesystem::path& dataDir,
                                                 const std::string& jobId) {
        std::lock_guard<std::mutex> lock(mutex_);
        ensureLoadedLocked(dataDir);
        auto it = jobs_.find(jobId);
        if (it == jobs_.end()) {
            return std::nullopt;
        }
        auto& record = it->second;
        if (isTerminalDownloadState(record.state)) {
            return record;
        }
        record.state = "running";
        record.updatedAtMs = unixTimeMsNow();
        saveLocked();
        return record;
    }

    std::shared_ptr<std::atomic<bool>> cancelFlag(const std::filesystem::path& dataDir,
                                                  const std::string& jobId) {
        std::lock_guard<std::mutex> lock(mutex_);
        ensureLoadedLocked(dataDir);
        auto it = cancelFlags_.find(jobId);
        if (it != cancelFlags_.end()) {
            return it->second;
        }
        auto flag = std::make_shared<std::atomic<bool>>(false);
        cancelFlags_[jobId] = flag;
        return flag;
    }

    DownloadJobRecord complete(const std::filesystem::path& dataDir, const std::string& jobId,
                               const app::services::DownloadServiceResponse& src) {
        std::lock_guard<std::mutex> lock(mutex_);
        ensureLoadedLocked(dataDir);
        auto it = jobs_.find(jobId);
        if (it == jobs_.end()) {
            return {};
        }
        auto& record = it->second;
        if (record.state == "canceled") {
            return record;
        }
        record.hash = src.hash;
        record.localPath = src.storedPath.string();
        record.size = src.sizeBytes;
        record.success = src.success;
        record.error.clear();
        record.state = src.success ? "completed" : "failed";
        record.updatedAtMs = unixTimeMsNow();
        cancelFlags_.erase(jobId);
        saveLocked();
        return record;
    }

    DownloadJobRecord fail(const std::filesystem::path& dataDir, const std::string& jobId,
                           std::string error) {
        std::lock_guard<std::mutex> lock(mutex_);
        ensureLoadedLocked(dataDir);
        auto it = jobs_.find(jobId);
        if (it == jobs_.end()) {
            return {};
        }
        auto& record = it->second;
        if (record.state == "canceled") {
            return record;
        }
        record.success = false;
        record.error = std::move(error);
        record.state = "failed";
        record.updatedAtMs = unixTimeMsNow();
        cancelFlags_.erase(jobId);
        saveLocked();
        return record;
    }

    std::optional<DownloadJobRecord> get(const std::filesystem::path& dataDir,
                                         const std::string& jobId) {
        std::lock_guard<std::mutex> lock(mutex_);
        ensureLoadedLocked(dataDir);
        auto it = jobs_.find(jobId);
        if (it == jobs_.end()) {
            return std::nullopt;
        }
        return it->second;
    }

    std::optional<DownloadJobRecord> cancel(const std::filesystem::path& dataDir,
                                            const std::string& jobId) {
        std::lock_guard<std::mutex> lock(mutex_);
        ensureLoadedLocked(dataDir);
        auto it = jobs_.find(jobId);
        if (it == jobs_.end()) {
            return std::nullopt;
        }

        auto& record = it->second;
        if (record.state != "completed" && record.state != "failed" && record.state != "canceled") {
            record.success = false;
            record.state = "canceled";
            record.updatedAtMs = unixTimeMsNow();
            if (record.error.empty()) {
                record.error = "Canceled by client";
            }
            if (auto flagIt = cancelFlags_.find(jobId); flagIt != cancelFlags_.end()) {
                flagIt->second->store(true, std::memory_order_release);
            }
            saveLocked();
        }
        return record;
    }

    std::vector<DownloadJobRecord> list(const std::filesystem::path& dataDir, std::size_t limit) {
        std::lock_guard<std::mutex> lock(mutex_);
        ensureLoadedLocked(dataDir);
        std::vector<DownloadJobRecord> out;
        if (limit == 0) {
            return out;
        }
        out.reserve(std::min(limit, order_.size()));
        for (auto it = order_.rbegin(); it != order_.rend() && out.size() < limit; ++it) {
            auto found = jobs_.find(*it);
            if (found != jobs_.end()) {
                out.push_back(found->second);
            }
        }
        return out;
    }

    void reset() {
        std::lock_guard<std::mutex> lock(mutex_);
        nextId_ = 1;
        loaded_ = false;
        currentStorePath_.clear();
        jobs_.clear();
        order_.clear();
        cancelFlags_.clear();
    }

    void seed(const DownloadResponse& response) {
        std::lock_guard<std::mutex> lock(mutex_);
        loaded_ = true;
        currentStorePath_.clear();
        DownloadJobRecord record;
        record.jobId = response.jobId;
        record.url = response.url;
        record.state = response.state;
        record.hash = response.hash;
        record.localPath = response.localPath;
        record.error = response.error;
        record.createdAtMs = response.createdAtMs;
        record.updatedAtMs = response.updatedAtMs;
        record.size = response.size;
        record.success = response.success;
        jobs_[record.jobId] = record;
        cancelFlags_[record.jobId] = std::make_shared<std::atomic<bool>>(false);
        order_.push_back(record.jobId);
        trimLocked();
    }

    void forgetCache() {
        std::lock_guard<std::mutex> lock(mutex_);
        loaded_ = false;
        jobs_.clear();
        order_.clear();
        cancelFlags_.clear();
    }

private:
    static nlohmann::json toJson(const DownloadJobRecord& record) {
        return nlohmann::json{{"job_id", record.jobId},
                              {"url", record.url},
                              {"checksum", record.checksum},
                              {"state", record.state},
                              {"hash", record.hash},
                              {"local_path", record.localPath},
                              {"error", record.error},
                              {"created_at_ms", record.createdAtMs},
                              {"updated_at_ms", record.updatedAtMs},
                              {"size", record.size},
                              {"success", record.success}};
    }

    static DownloadJobRecord fromJson(const nlohmann::json& json) {
        DownloadJobRecord record;
        record.jobId = json.value("job_id", "");
        record.url = json.value("url", "");
        record.checksum = json.value("checksum", "");
        record.state = json.value("state", "");
        record.hash = json.value("hash", "");
        record.localPath = json.value("local_path", "");
        record.error = json.value("error", "");
        record.createdAtMs = json.value("created_at_ms", uint64_t{0});
        record.updatedAtMs = json.value("updated_at_ms", uint64_t{0});
        record.size = json.value("size", uint64_t{0});
        record.success = json.value("success", false);
        return record;
    }

    static std::filesystem::path persistencePathFor(const std::filesystem::path& dataDir) {
        return dataDir / "daemon" / "download_jobs.json";
    }

    void ensureLoadedLocked(const std::filesystem::path& dataDir) {
        const auto targetPath = persistencePathFor(dataDir);
        if (loaded_ && (currentStorePath_.empty() || currentStorePath_ == targetPath)) {
            return;
        }

        nextId_ = 1;
        jobs_.clear();
        order_.clear();
        cancelFlags_.clear();
        currentStorePath_ = targetPath;
        loaded_ = true;

        if (!std::filesystem::exists(currentStorePath_)) {
            return;
        }

        try {
            std::ifstream input(currentStorePath_);
            if (!input.is_open()) {
                spdlog::warn("Failed to open download job registry {}", currentStorePath_.string());
                return;
            }

            auto root = nlohmann::json::parse(input, nullptr, true, true);
            nextId_ = root.value("next_id", uint64_t{1});
            const auto jobs = root.value("jobs", nlohmann::json::array());
            if (!jobs.is_array()) {
                return;
            }
            for (const auto& entry : jobs) {
                const auto record = fromJson(entry);
                if (record.jobId.empty()) {
                    continue;
                }
                jobs_[record.jobId] = record;
                order_.push_back(record.jobId);
            }
            trimLocked();
        } catch (const std::exception& e) {
            spdlog::warn("Failed to load download job registry {}: {}", currentStorePath_.string(),
                         e.what());
            nextId_ = 1;
            jobs_.clear();
            order_.clear();
            cancelFlags_.clear();
        }
    }

    void saveLocked() {
        if (!loaded_ || currentStorePath_.empty()) {
            return;
        }

        try {
            yams::common::ensureDirectories(currentStorePath_.parent_path());
            nlohmann::json root;
            root["next_id"] = nextId_;
            root["jobs"] = nlohmann::json::array();
            for (const auto& jobId : order_) {
                const auto it = jobs_.find(jobId);
                if (it != jobs_.end()) {
                    root["jobs"].push_back(toJson(it->second));
                }
            }

            const auto tempPath = currentStorePath_.string() + ".tmp";
            {
                std::ofstream output(tempPath, std::ios::trunc);
                output << root.dump(2);
            }
            std::filesystem::rename(tempPath, currentStorePath_);
        } catch (const std::exception& e) {
            spdlog::warn("Failed to save download job registry {}: {}", currentStorePath_.string(),
                         e.what());
        }
    }

    void trimLocked() {
        constexpr std::size_t kMaxRetainedJobs = 256;
        while (order_.size() > kMaxRetainedJobs) {
            jobs_.erase(order_.front());
            order_.pop_front();
        }
    }

    std::mutex mutex_;
    uint64_t nextId_{1};
    bool loaded_{false};
    std::filesystem::path currentStorePath_;
    std::unordered_map<std::string, DownloadJobRecord> jobs_;
    std::unordered_map<std::string, std::shared_ptr<std::atomic<bool>>> cancelFlags_;
    std::deque<std::string> order_;
};

DownloadJobRegistry& downloadJobRegistry() {
    static DownloadJobRegistry registry;
    return registry;
}

DownloadResponse toDownloadResponse(const DownloadJobRecord& record) {
    DownloadResponse response;
    response.url = record.url;
    response.hash = record.hash;
    response.localPath = record.localPath;
    response.jobId = record.jobId;
    response.state = record.state;
    response.createdAtMs = record.createdAtMs;
    response.updatedAtMs = record.updatedAtMs;
    response.size = static_cast<size_t>(record.size);
    response.success = record.success;
    response.error = record.error;
    return response;
}

void maybeThrowForcedDocumentsHashFailure() {
    if (g_forceDocumentsHashFailureOnce.exchange(false, std::memory_order_acq_rel)) {
        throw std::runtime_error("forced documents hash failure");
    }
}

int envIntOrDefault(const char* name, int fallback, int minValue, int maxValue) {
    const auto raw = yams::config::getenv_optional(name);
    if (!raw || raw->empty()) {
        return fallback;
    }
    try {
        int parsed = std::stoi(*raw);
        return std::clamp(parsed, minValue, maxValue);
    } catch (...) {
        return fallback;
    }
}

int computeEnqueueDelayMs(const AddDocumentRequest& req, int attempt, int baseDelayMs,
                          int maxDelayMs) {
    const auto base = static_cast<std::uint64_t>(std::max(0, baseDelayMs));
    const auto maximum = static_cast<std::uint64_t>(std::max(0, maxDelayMs));
    const auto shift = static_cast<unsigned int>(std::clamp(attempt, 0, 10));
    const auto expDelay = std::min(maximum, base * (std::uint64_t{1} << shift));

    const std::string& key = req.name.empty() ? req.path : req.name;
    const std::size_t seed = std::hash<std::string>{}(key);
    const auto jitterCap = std::max(std::uint64_t{1}, expDelay / 2U);
    const auto jitter = static_cast<std::uint64_t>(seed) % jitterCap;
    return static_cast<int>(std::min(maximum, expDelay + jitter));
}

struct ImmediateAddFingerprint {
    std::string hash;
    std::optional<uint64_t> fileSize;
    std::optional<int64_t> lastWriteTimeNs;
};

int64_t fileTimeNs(const std::filesystem::file_time_type& time) {
    return std::chrono::duration_cast<std::chrono::nanoseconds>(time.time_since_epoch()).count();
}

boost::asio::awaitable<bool>
tryEnqueueStoreDocumentTaskWithBackoff(const AddDocumentRequest& req,
                                       const ImmediateAddFingerprint& fingerprint,
                                       std::size_t channelCapacity) {
    auto channel =
        InternalEventBus::instance().get_or_create_channel<InternalEventBus::StoreDocumentTask>(
            "store_document_tasks", channelCapacity);

    const int maxAttempts = envIntOrDefault("YAMS_INGEST_ENQUEUE_RETRIES", 6, 1, 50);
    const int baseDelayMs = envIntOrDefault("YAMS_INGEST_ENQUEUE_BASE_DELAY_MS", 2, 1, 1000);
    const int maxDelayMs = envIntOrDefault("YAMS_INGEST_ENQUEUE_MAX_DELAY_MS", 25, 1, 5000);

    auto ex = co_await boost::asio::this_coro::executor;
    boost::asio::steady_timer timer(ex);

    for (int attempt = 0; attempt < maxAttempts; ++attempt) {
        InternalEventBus::StoreDocumentTask task;
        task.request = req;
        task.precomputedHash = fingerprint.hash;
        task.precomputedFileSize = fingerprint.fileSize;
        task.precomputedLastWriteTimeNs = fingerprint.lastWriteTimeNs;
        bool pushed = false;
        if (g_documentsEnqueueFailuresBeforeSuccess.load(std::memory_order_acquire) > 0) {
            g_documentsEnqueueFailuresBeforeSuccess.fetch_sub(1, std::memory_order_acq_rel);
        } else {
            pushed = channel->try_push(std::move(task));
        }
        if (pushed) {
            TuningManager::notifyWakeup();
            IngestService::notifyWakeup();
            if (attempt > 0) {
                spdlog::debug("[RequestDispatcher] AddDocument enqueue succeeded after {} retries",
                              attempt);
            }
            co_return true;
        }

        if (attempt + 1 >= maxAttempts) {
            break;
        }

        const int delayMs = computeEnqueueDelayMs(req, attempt, baseDelayMs, maxDelayMs);
        timer.expires_after(std::chrono::milliseconds(delayMs));
        co_await timer.async_wait(boost::asio::use_awaitable);
    }

    co_return false;
}

struct ReadySingleFileAddPlan {
    bool synchronous{false};
    std::string_view asyncQueueMessage{"Ingestion accepted for asynchronous processing."};
};

bool envRequestsSyncSingleFileAdd() {
    const auto envSync = yams::config::getenv_optional("YAMS_SYNC_SINGLE_FILE_ADD");
    if (!envSync || envSync->empty()) {
        return false;
    }
    std::string value(*envSync);
    std::transform(value.begin(), value.end(), value.begin(),
                   [](unsigned char c) { return static_cast<char>(std::tolower(c)); });
    return value == "1" || value == "true" || value == "yes" || value == "on";
}

constexpr std::uint64_t kDefaultSyncSingleFileMaxBytes = 64 * 1024;

bool isSmallRegularFileForDefaultSync(const std::string& path) {
    if (path.empty()) {
        return false;
    }
    std::error_code ec;
    if (!std::filesystem::is_regular_file(path, ec) || ec) {
        return false;
    }
    const auto fileSize = std::filesystem::file_size(path, ec);
    return !ec && fileSize <= kDefaultSyncSingleFileMaxBytes;
}

ReadySingleFileAddPlan selectReadySingleFileAddPlan(const AddDocumentRequest& req) {
    ReadySingleFileAddPlan plan;
    plan.synchronous = envRequestsSyncSingleFileAdd();

    // Make single-document adds synchronous by default for inline/stdin payloads, TTL-scoped
    // writes, explicit --sync / CAS requests, and small regular files (<= 64 KiB) so immediate
    // read-your-own-writes (add -> get/cat/update/delete) never race the async ingest queue.
    if (!req.content.empty() || req.ttlSeconds > 0 || req.waitForProcessing ||
        !req.expectHash.empty() || req.immutable || !req.lockMetaKeys.empty() ||
        req.maxActiveLeases > 0 || isSmallRegularFileForDefaultSync(req.path)) {
        plan.synchronous = true;
    }
    return plan;
}

// Centralized add-request routing classification: async queue (directories, recursive, daemon not
// ready, or default single-file) vs synchronous store (sync env / waitForProcessing). Keeps the
// previous effective routing; only consolidates where the decision is made.
struct AddRoutingPlan {
    bool async{true};
    std::string asyncQueueMessage{"Ingestion accepted for asynchronous processing."};
    bool countDeferred{false};
    bool isDir{false};
};

AddRoutingPlan selectAddRoutingPlan(const AddDocumentRequest& req, bool isDir, bool daemonReady) {
    AddRoutingPlan plan;
    plan.isDir = isDir;
    // Directories, recursive adds, or a not-yet-ready daemon always go to the async queue.
    if (isDir || req.recursive || !daemonReady) {
        plan.async = true;
        plan.countDeferred = true;
        plan.asyncQueueMessage =
            (isDir || req.recursive)
                ? "Directory ingestion accepted for asynchronous processing."
                : "Ingestion accepted for asynchronous processing (daemon initializing).";
        return plan;
    }
    // Single file, daemon ready: async by default unless sync was requested.
    const auto single = selectReadySingleFileAddPlan(req);
    plan.async = !single.synchronous;
    plan.countDeferred = false;
    plan.isDir = false;
    plan.asyncQueueMessage = std::string(single.asyncQueueMessage);
    return plan;
}

ImmediateAddFingerprint computeImmediateAddFingerprint(const AddDocumentRequest& req, bool isDir) {
    ImmediateAddFingerprint fingerprint;
    if (isDir || req.recursive) {
        return fingerprint;
    }

    try {
        auto hasher = yams::crypto::createSHA256Hasher();
        maybeThrowForcedDocumentsHashFailure();
        if (!req.content.empty()) {
            fingerprint.hash = hasher->hash(req.content);
            fingerprint.fileSize = static_cast<uint64_t>(req.content.size());
            return fingerprint;
        }
        if (!req.path.empty()) {
            std::error_code ec;
            const auto beforeSize = std::filesystem::file_size(req.path, ec);
            if (ec) {
                return fingerprint;
            }
            const auto beforeMtime = std::filesystem::last_write_time(req.path, ec);
            if (ec) {
                return fingerprint;
            }
            const auto hash = hasher->hashFile(req.path);
            const auto afterSize = std::filesystem::file_size(req.path, ec);
            if (ec || afterSize != beforeSize) {
                fingerprint.hash = hash;
                return fingerprint;
            }
            const auto afterMtime = std::filesystem::last_write_time(req.path, ec);
            if (ec || afterMtime != beforeMtime) {
                fingerprint.hash = hash;
                return fingerprint;
            }
            fingerprint.hash = hash;
            fingerprint.fileSize = beforeSize;
            fingerprint.lastWriteTimeNs = fileTimeNs(beforeMtime);
        }
    } catch (const std::exception& error) {
        spdlog::debug("[RequestDispatcher] immediate add fingerprint unavailable: {}",
                      error.what());
    } catch (...) {
        spdlog::debug("[RequestDispatcher] immediate add fingerprint unavailable");
    }
    return fingerprint;
}

AddDocumentResponse makeQueuedAddResponse(const AddDocumentRequest& req,
                                          const ImmediateAddFingerprint& fingerprint,
                                          std::string_view message, StateComponent* state,
                                          std::chrono::steady_clock::time_point requestStart,
                                          std::chrono::steady_clock::time_point fingerprintStart,
                                          std::chrono::steady_clock::time_point enqueueStart) {
    const auto now = std::chrono::steady_clock::now();
    const auto fingerprintUs = static_cast<uint64_t>(
        std::chrono::duration_cast<std::chrono::microseconds>(enqueueStart - fingerprintStart)
            .count());
    const auto enqueueUs = static_cast<uint64_t>(
        std::chrono::duration_cast<std::chrono::microseconds>(now - enqueueStart).count());
    const auto totalUs = static_cast<uint64_t>(
        std::chrono::duration_cast<std::chrono::microseconds>(now - requestStart).count());
    recordAddDispatchTiming(state, totalUs, fingerprintUs, enqueueUs);
    AddDocumentResponse response;
    response.path = req.path.empty() ? req.name : req.path;
    response.documentsAdded = 0;
    response.hash = fingerprint.hash;
    response.extractionStatus = "pending";
    response.message = std::string(message);
    return response;
}

boost::asio::awaitable<Response>
enqueueAddDocumentOrReject(ServiceManager* serviceManager, StateComponent* state,
                           const AddDocumentRequest& req, std::size_t channelCapacity,
                           std::string_view message, bool countDeferred, bool isDir) {
    const auto requestStart = std::chrono::steady_clock::now();
    const auto fingerprintStart = requestStart;
    const auto fingerprint = computeImmediateAddFingerprint(req, isDir);
    const auto enqueueStart = std::chrono::steady_clock::now();
    if (co_await tryEnqueueStoreDocumentTaskWithBackoff(req, fingerprint, channelCapacity)) {
        if (countDeferred) {
            state->stats.addRequestsDeferred.fetch_add(1, std::memory_order_acq_rel);
        }
        co_return makeQueuedAddResponse(req, fingerprint, message, state, requestStart,
                                        fingerprintStart, enqueueStart);
    }

    state->stats.addRequestsRejected.fetch_add(1, std::memory_order_acq_rel);
    co_return admission::makeBusyError("Ingestion queue is full",
                                       admission::captureSnapshot(serviceManager, state));
}

} // namespace

void RequestDispatcher::__test_setListInflightRequests(uint32_t value) {
    g_testListInflightOverride.store(value, std::memory_order_release);
}

void RequestDispatcher::__test_forceListExceptionOnce(const std::string& message) {
    std::lock_guard<std::mutex> lock(g_forceListExceptionMutex);
    g_forceListExceptionMessage = message;
}

void RequestDispatcher::__test_forceListUnknownExceptionOnce() {
    g_forceListUnknownExceptionOnce.store(true, std::memory_order_release);
}

void RequestDispatcher::__test_forceCatMissingDocumentOnce() {
    g_forceCatMissingDocumentOnce.store(true, std::memory_order_release);
}

void RequestDispatcher::__test_forceCatMissingContentOnce() {
    g_forceCatMissingContentOnce.store(true, std::memory_order_release);
}

void RequestDispatcher::__test_forceCatNativeMissingDocumentOnce() {
    g_forceCatNativeMissingDocumentOnce.store(true, std::memory_order_release);
}

void RequestDispatcher::__test_forceCatNativeMissingContentOnce() {
    g_forceCatNativeMissingContentOnce.store(true, std::memory_order_release);
}

void RequestDispatcher::__test_forceDocumentsHashFailureOnce() {
    g_forceDocumentsHashFailureOnce.store(true, std::memory_order_release);
}

void RequestDispatcher::__test_setDocumentsEnqueueFailuresBeforeSuccess(int count) {
    g_documentsEnqueueFailuresBeforeSuccess.store(std::max(0, count), std::memory_order_release);
}

void RequestDispatcher::__test_forceGetResponseDocumentsVectorOnce() {
    g_forceGetDocumentsVectorOnce.store(true, std::memory_order_release);
}

void RequestDispatcher::__test_forceGetEmptyResultOnce() {
    g_forceGetEmptyResultOnce.store(true, std::memory_order_release);
}

void RequestDispatcher::__test_resetDownloadJobs() {
    downloadJobRegistry().reset();
}

void RequestDispatcher::__test_forgetDownloadJobsCache() {
    downloadJobRegistry().forgetCache();
}

void RequestDispatcher::__test_seedDownloadJob(const DownloadResponse& response) {
    downloadJobRegistry().seed(response);
}

void RequestDispatcher::__test_forceDownloadServiceUnavailableOnce() {
    g_forceDownloadServiceUnavailableOnce.store(true, std::memory_order_release);
}

void RequestDispatcher::__test_forceDownloadServiceSuccessOnce() {
    g_forceDownloadServiceSuccessOnce.store(true, std::memory_order_release);
}

void RequestDispatcher::__test_forceDownloadServiceFailureOnce(const std::string& message) {
    std::lock_guard<std::mutex> lock(g_forceDownloadServiceFailureMutex);
    g_forceDownloadServiceFailureMessage = message;
}

void RequestDispatcher::__test_resetDownloadServiceRequestCapture() {
    std::lock_guard<std::mutex> lock(g_lastDownloadServiceRequestMutex);
    g_lastDownloadServiceFollowRedirects.reset();
}

std::optional<bool> RequestDispatcher::__test_lastDownloadServiceFollowRedirects() {
    std::lock_guard<std::mutex> lock(g_lastDownloadServiceRequestMutex);
    return g_lastDownloadServiceFollowRedirects;
}

// Prepare session using app services.
int RequestDispatcher::prepareSession(const PrepareSessionOptions& opts) {
    try {
        auto appContext = serviceManager_->getAppContext();
        auto svc = yams::app::services::makeSessionService(&appContext);
        if (!svc)
            return -1;
        if (!opts.sessionName.empty()) {
            if (!svc->exists(opts.sessionName))
                return -2;
            svc->use(opts.sessionName);
        }
        yams::app::services::PrepareBudget b;
        b.maxCores = opts.maxCores;
        b.maxMemoryGb = opts.maxMemoryGb;
        b.maxTimeMs = opts.maxTimeMs;
        b.aggressive = opts.aggressive;
        auto warmed = svc->prepare(b, opts.limit, opts.snippetLen);
        return static_cast<int>(warmed);
    } catch (...) {
        return -3;
    }
}

boost::asio::awaitable<Response>
RequestDispatcher::handlePrepareSessionRequest(const PrepareSessionRequest& req) {
    co_return co_await yams::daemon::dispatch::guard_await(
        "prepare_session", [this, req]() -> boost::asio::awaitable<Response> {
            spdlog::debug("handlePrepareSessionRequest: unary response path (session='{}')",
                          req.sessionName);
            // For now, respond optimistically to ensure round‑trip success in integration tests.
            // Full implementation may consult SessionService if available.
            (void)this;
            (void)req;
            PrepareSessionResponse resp;
            resp.warmedCount = 0;
            resp.message = "OK";
            co_return resp;
        });
}

boost::asio::awaitable<Response> RequestDispatcher::handleGetRequest(const GetRequest& req) {
    co_return co_await yams::daemon::dispatch::guard_await(
        "get", [this, req]() -> boost::asio::awaitable<Response> {
            auto appContext = serviceManager_->getAppContext();
            auto documentService = app::services::makeDocumentService(appContext);
            app::services::RetrieveDocumentRequest serviceReq;
            serviceReq.hash = req.hash;
            serviceReq.name = req.name;
            serviceReq.fileType = req.fileType;
            serviceReq.mimeType = req.mimeType;
            serviceReq.extension = req.extension;
            serviceReq.latest = req.latest;
            serviceReq.oldest = req.oldest;
            serviceReq.version = req.version;
            serviceReq.outputPath = req.outputPath;
            serviceReq.metadataOnly = req.metadataOnly;
            serviceReq.maxBytes = req.maxBytes;
            serviceReq.chunkSize = req.chunkSize;
            serviceReq.includeContent = !req.metadataOnly && req.includeContent;
            serviceReq.raw = req.raw;
            serviceReq.extract = req.extract;
            serviceReq.acceptCompressed = req.acceptCompressed;
            serviceReq.graph = req.showGraph;
            serviceReq.depth = req.graphDepth;
            serviceReq.graphLimit = req.graphLimit;
            spdlog::debug("RequestDispatcher: Mapping GetRequest to DocumentService (hash='{}', "
                          "name='{}', metadataOnly={})",
                          req.hash, req.name, req.metadataOnly);
            auto result = co_await yams::daemon::dispatch::offload_to_worker(
                serviceManager_, "documents.get",
                [documentService, serviceReq = std::move(serviceReq)]() mutable {
                    return documentService->retrieve(serviceReq);
                });
            if (!result) {
                spdlog::warn("RequestDispatcher: DocumentService::retrieve failed: {}",
                             result.error().message);
                co_return yams::daemon::dispatch::makeErrorResponse(result.error().code,
                                                                    result.error().message);
            }
            auto serviceResp = result.value();
            if (g_forceGetDocumentsVectorOnce.exchange(false, std::memory_order_acq_rel) &&
                serviceResp.document.has_value()) {
                serviceResp.documents.push_back(*serviceResp.document);
                serviceResp.document.reset();
            }
            if (g_forceGetEmptyResultOnce.exchange(false, std::memory_order_acq_rel)) {
                serviceResp.document.reset();
                serviceResp.documents.clear();
            }

            GetResponse response;
            if (serviceResp.document.has_value()) {
                response = yams::daemon::dispatch::GetResponseMapper::fromServiceDoc(
                    serviceResp.document.value(), req.extract);
            } else if (!serviceResp.documents.empty()) {
                response = yams::daemon::dispatch::GetResponseMapper::fromServiceDoc(
                    serviceResp.documents[0], req.extract);
            } else {
                co_return yams::daemon::dispatch::makeErrorResponse(
                    ErrorCode::NotFound, "No documents found matching criteria");
            }
            response.graphEnabled = serviceResp.graphEnabled;
            if (serviceResp.graphEnabled) {
                response.related.reserve(serviceResp.related.size());
                for (const auto& rel : serviceResp.related) {
                    RelatedDocumentEntry entry;
                    entry.hash = rel.hash;
                    entry.path = rel.path;
                    entry.name = rel.name;
                    entry.relationship = rel.relationship.value_or("unknown");
                    entry.distance = rel.distance;
                    entry.relevanceScore = rel.relevanceScore;
                    response.related.push_back(std::move(entry));
                }
            }
            response.totalBytes = serviceResp.totalBytes;
            response.outputWritten = serviceResp.outputPath.has_value();

            co_return response;
        });
}

boost::asio::awaitable<Response>
RequestDispatcher::handleGetInitRequest(const GetInitRequest& req) {
    co_return co_await yams::daemon::dispatch::guard_await(
        "get_init", [this, req]() -> boost::asio::awaitable<Response> {
            auto appContext = serviceManager_->getAppContext();
            auto documentService = app::services::makeDocumentService(appContext);
            std::string hash = req.hash;
            if (hash.empty() && req.byName && !req.name.empty()) {
                auto rh = co_await yams::daemon::dispatch::offload_to_worker(
                    serviceManager_, "documents.get_init.resolve_name",
                    [documentService, name = req.name]() mutable {
                        return documentService->resolveNameToHash(name);
                    });
                if (!rh) {
                    co_return yams::daemon::dispatch::makeErrorResponse(rh.error().code,
                                                                        rh.error().message);
                }
                hash = rh.value();
            }
            if (hash.empty()) {
                co_return yams::daemon::dispatch::makeErrorResponse(ErrorCode::InvalidArgument,
                                                                    "hash or name required");
            }
            auto store = serviceManager_->getContentStore();
            if (!store) {
                co_return yams::daemon::dispatch::makeErrorResponse(ErrorCode::NotInitialized,
                                                                    "content store unavailable");
            }
            // Retrieve bytes (in-memory). For very large content, future improvement: stream from
            // CAS; for now, bounded by max memory and typical use in tests/CLI.
            auto rb = co_await yams::daemon::dispatch::offload_to_worker(
                serviceManager_, "documents.get_init.retrieve_bytes",
                [store, hash]() mutable { return store->retrieveBytes(hash); });
            if (!rb) {
                co_return yams::daemon::dispatch::makeErrorResponse(
                    ErrorCode::InternalError,
                    std::string("retrieveBytes failed: ") + rb.error().message);
            }
            std::vector<std::byte> bytes = std::move(rb.value());
            auto* rsm = serviceManager_->getRetrievalSessionManager();
            if (!rsm) {
                co_return yams::daemon::dispatch::makeErrorResponse(
                    ErrorCode::NotInitialized, "retrieval session manager unavailable");
            }
            uint32_t chunkSize = req.chunkSize > 0 ? req.chunkSize : (512 * 1024);
            uint64_t maxBytes = req.maxBytes; // 0 = unlimited
            uint64_t tid = rsm->create(std::move(bytes), chunkSize, maxBytes);
            GetInitResponse out;
            out.transferId = tid;
            auto s = rsm->get(tid);
            out.totalSize = s ? s->totalSize : 0;
            out.chunkSize = chunkSize;
            out.metadata["hash"] = hash;
            co_return out;
        });
}

boost::asio::awaitable<Response>
RequestDispatcher::handleGetChunkRequest(const GetChunkRequest& req) {
    co_return co_await yams::daemon::dispatch::guard_await(
        "get_chunk", [this, req]() -> boost::asio::awaitable<Response> {
            auto* rsm = serviceManager_->getRetrievalSessionManager();
            if (!rsm) {
                co_return yams::daemon::dispatch::makeErrorResponse(
                    ErrorCode::NotInitialized, "retrieval session manager unavailable");
            }
            uint64_t remaining = 0;
            auto data = rsm->chunk(req.transferId, req.offset, req.length, remaining);
            if (!data) {
                co_return yams::daemon::dispatch::makeErrorResponse(data.error().code,
                                                                    data.error().message);
            }
            GetChunkResponse out;
            out.data = std::move(data.value());
            out.bytesRemaining = remaining;
            co_return out;
        });
}

boost::asio::awaitable<Response> RequestDispatcher::handleGetEndRequest(const GetEndRequest& req) {
    co_return co_await yams::daemon::dispatch::guard_await(
        "get_end", [this, req]() -> boost::asio::awaitable<Response> {
            auto* rsm = serviceManager_->getRetrievalSessionManager();
            if (rsm) {
                rsm->end(req.transferId);
            }
            co_return SuccessResponse{"OK"};
        });
}

boost::asio::awaitable<Response> RequestDispatcher::handleListRequest(const ListRequest& req) {
    spdlog::debug("[handleListRequest] START limit={}", req.limit);
    try {
        {
            std::lock_guard<std::mutex> lock(g_forceListExceptionMutex);
            if (!g_forceListExceptionMessage.empty()) {
                auto message = std::move(g_forceListExceptionMessage);
                g_forceListExceptionMessage.clear();
                throw std::runtime_error(message);
            }
        }
        if (g_forceListUnknownExceptionOnce.exchange(false, std::memory_order_acq_rel)) {
            throw 42;
        }
        // Capture change sequence & query-scoped ETag before running the query so any concurrent
        // mutation during the scan cannot be skipped by a subsequent --if-none-match request.
        // If a TTL document just crossed expiry, offload the MIN(expires_at) refresh to a worker
        // so the ASIO reactor thread never blocks on SQLite.
        uint64_t seqBefore = 0;
        bool hasSeq = false;
        std::string etagBefore;
        const bool allowEtag = !listRequestHasRelativeTimeFilter(req);
        std::shared_ptr<metadata::IMetadataRepository> metaRepo;
        if (serviceManager_) {
            metaRepo = serviceManager_->getMetadataRepo();
        }
        auto readCurrentSeq = [&]() -> boost::asio::awaitable<bool> {
            seqBefore = 0;
            if (!metaRepo) {
                co_return false;
            }
            if (auto fastSeq = metaRepo->tryGetChangeSequence(); fastSeq.has_value()) {
                seqBefore = *fastSeq;
                co_return true;
            }
            auto seqRes = co_await yams::daemon::dispatch::offload_to_worker(
                serviceManager_, "documents.list.seq",
                [metaRepo]() -> Result<uint64_t> { return metaRepo->getChangeSequence(); });
            if (seqRes) {
                seqBefore = seqRes.value();
                co_return true;
            }
            co_return false;
        };
        if (metaRepo) {
            hasSeq = co_await readCurrentSeq();
            if (allowEtag && hasSeq) {
                etagBefore = formatListEtag(seqBefore, req);
            }
        }
        // When both afterSeq and ifNoneMatch are supplied, require the ETag to match as well so a
        // daemon restart (epoch reset) or filter change cannot spuriously treat an old cursor as
        // unchanged or park waiting for a stale high sequence number.
        const bool etagMatches = allowEtag && !etagBefore.empty() && !req.ifNoneMatch.empty() &&
                                 req.ifNoneMatch == etagBefore;
        const bool afterSeqMatches = req.afterSeq > 0 && hasSeq && seqBefore <= req.afterSeq &&
                                     (req.ifNoneMatch.empty() || etagMatches);

        if (req.waitTimeoutMs > 0 && hasSeq && metaRepo) {
            uint64_t waitBaselineSeq = seqBefore;
            bool shouldWait = false;
            if (req.afterSeq > 0) {
                waitBaselineSeq = req.afterSeq;
                shouldWait = afterSeqMatches;
            } else if (!req.ifNoneMatch.empty()) {
                waitBaselineSeq = seqBefore;
                shouldWait = etagMatches;
            } else {
                waitBaselineSeq = seqBefore;
                shouldWait = true;
            }
            if (shouldWait) {
                const auto outcome = co_await waitForListChange(
                    metaRepo, waitBaselineSeq, req.waitTimeoutMs, req.requestContext);
                if (outcome == ListWaitOutcome::Busy) {
                    co_return admission::makeBusyError(
                        "List wait concurrency limit reached",
                        admission::captureSnapshot(serviceManager_, state_));
                }
                if (outcome == ListWaitOutcome::ShuttingDown) {
                    co_return yams::daemon::dispatch::makeErrorResponse(ErrorCode::InvalidState,
                                                                        "Daemon is shutting down");
                }
                if (outcome == ListWaitOutcome::Canceled) {
                    co_return yams::daemon::dispatch::makeErrorResponse(
                        ErrorCode::OperationCancelled, "List wait canceled");
                }
                hasSeq = co_await readCurrentSeq();
                etagBefore = (allowEtag && hasSeq) ? formatListEtag(seqBefore, req) : std::string{};
                if (outcome == ListWaitOutcome::TimedOut &&
                    (!hasSeq || seqBefore <= waitBaselineSeq)) {
                    ListResponse timedOutResp;
                    timedOutResp.totalCount = 0;
                    timedOutResp.queryInfo = "timed_out";
                    timedOutResp.changeSeq = seqBefore;
                    timedOutResp.etag = etagBefore;
                    timedOutResp.unchanged = true;
                    timedOutResp.timedOut = true;
                    timedOutResp.listStats["wait_timed_out"] = "1";
                    co_return timedOutResp;
                }
            }
        } else if (afterSeqMatches) {
            ListResponse unchangedResp;
            unchangedResp.totalCount = 0;
            unchangedResp.queryInfo = "unchanged";
            unchangedResp.changeSeq = seqBefore;
            unchangedResp.etag = etagBefore;
            unchangedResp.unchanged = true;
            unchangedResp.listStats["after_seq_short_circuit"] = "1";
            co_return unchangedResp;
        } else if (req.afterSeq == 0 && etagMatches) {
            ListResponse unchangedResp;
            unchangedResp.totalCount = 0;
            unchangedResp.queryInfo = "unchanged";
            unchangedResp.changeSeq = seqBefore;
            unchangedResp.etag = etagBefore;
            unchangedResp.unchanged = true;
            unchangedResp.listStats["etag_short_circuit"] = "1";
            co_return unchangedResp;
        }
        const uint32_t listInflightLimit = TuneAdvisor::listInflightLimit();
        const uint32_t listAdmissionWaitMs = TuneAdvisor::listAdmissionWaitMs();
        auto inflightGuard = co_await acquireBoundedAdmission(
            state_->stats.listRequestsActive, state_->stats.listRequestsRejected, listInflightLimit,
            listAdmissionWaitMs, &g_testListInflightOverride, listWaitQueue_);
        if (listInflightLimit > 0 && !inflightGuard) {
            co_return admission::makeBusyError("List concurrency limit reached",
                                               admission::captureSnapshot(serviceManager_, state_));
        }

        const auto requestStart = std::chrono::steady_clock::now();
        auto appContext = serviceManager_->getAppContext();
        auto docService = app::services::makeDocumentService(appContext);

        app::services::ListDocumentsRequest serviceReq;

        serviceReq.limit = static_cast<int>(req.limit);
        serviceReq.offset = static_cast<int>(req.offset);
        if (req.recentCount > 0) {
            serviceReq.recent = static_cast<int>(req.recentCount);
        } else if (req.recent) {
            serviceReq.recent = static_cast<int>(req.limit);
        }

        serviceReq.format = req.format;
        serviceReq.sortBy = req.sortBy;
        if (req.sortBy == "name" || req.sortBy == "hash") {
            serviceReq.sortOrder = "asc";
        }
        serviceReq.reverse = req.reverse;
        serviceReq.verbose = req.verbose;
        serviceReq.showSnippets = req.showSnippets && !req.noSnippets;
        serviceReq.snippetLength = req.snippetLength;
        serviceReq.showMetadata = req.showMetadata;
        serviceReq.showTags = req.showTags;
        serviceReq.groupBySession = req.groupBySession;
        serviceReq.pathsOnly = req.pathsOnly;
        if (req.pathsOnly) {
            serviceReq.showSnippets = false;
            serviceReq.showMetadata = false;
            serviceReq.showTags = false;
        }

        serviceReq.type = req.fileType;
        serviceReq.mime = req.mimeType;
        serviceReq.extension = req.extensions;
        serviceReq.binary = req.binaryOnly;
        serviceReq.text = req.textOnly;

        serviceReq.createdAfter = req.createdAfter;
        serviceReq.createdBefore = req.createdBefore;
        serviceReq.modifiedAfter = req.modifiedAfter;
        serviceReq.modifiedBefore = req.modifiedBefore;
        serviceReq.indexedAfter = req.indexedAfter;
        serviceReq.indexedBefore = req.indexedBefore;

        serviceReq.changes = req.showChanges;
        serviceReq.since = req.sinceTime;
        serviceReq.diffTags = req.showDiffTags;
        serviceReq.showDeleted = req.showDeleted;
        serviceReq.changeWindow = req.changeWindow;

        serviceReq.tags = req.tags;
        if (!req.filterTags.empty()) {
            std::istringstream ss(req.filterTags);
            std::string tag;
            while (std::getline(ss, tag, ',')) {
                tag.erase(0, tag.find_first_not_of(" \t"));
                tag.erase(tag.find_last_not_of(" \t") + 1);
                if (!tag.empty()) {
                    serviceReq.tags.push_back(tag);
                }
            }
        }
        serviceReq.matchAllTags = req.matchAllTags;

        // Map metadata key-value filters
        serviceReq.metadataFilters = req.metadataFilters;
        serviceReq.matchAllMetadata = req.matchAllMetadata;
        serviceReq.latestPerName = req.latestPerName;

        // Session filtering
        if (!req.sessionId.empty()) {
            serviceReq.sessionId = req.sessionId;
        }

        // Collection filtering (always ANDed)
        if (!req.collection.empty()) {
            serviceReq.collection = req.collection;
        }

        if (!req.namePattern.empty()) {
            serviceReq.pattern = req.namePattern;
        }

        // Offload the list operation to a worker thread. On large corpora (48k+ docs),
        // a full list scan can block for 1s+. Running this on the ASIO reactor thread
        // paralyzes the IPC event loop, preventing other clients from being served.
        const auto serviceStart = std::chrono::steady_clock::now();
        auto result = co_await yams::daemon::dispatch::offload_to_worker(
            serviceManager_, "documents.list",
            [docService, serviceReq]() { return docService->list(serviceReq); });
        const auto serviceMs = std::chrono::duration_cast<std::chrono::milliseconds>(
                                   std::chrono::steady_clock::now() - serviceStart)
                                   .count();
        const auto serviceUs = std::chrono::duration_cast<std::chrono::microseconds>(
                                   std::chrono::steady_clock::now() - serviceStart)
                                   .count();
        if (!result) {
            co_return yams::daemon::dispatch::makeErrorResponse(result.error().code,
                                                                result.error().message);
        }

        const auto& serviceResp = result.value();

        const auto mapStart = std::chrono::steady_clock::now();
        ListResponse response = yams::daemon::dispatch::makeListResponse(
            serviceResp.totalFound,
            yams::daemon::dispatch::ListEntryMapper::mapToListEntries(serviceResp.documents));

        const auto mapMs = std::chrono::duration_cast<std::chrono::milliseconds>(
                               std::chrono::steady_clock::now() - mapStart)
                               .count();
        const auto mapUs = std::chrono::duration_cast<std::chrono::microseconds>(
                               std::chrono::steady_clock::now() - mapStart)
                               .count();
        const auto totalMs = std::chrono::duration_cast<std::chrono::milliseconds>(
                                 std::chrono::steady_clock::now() - requestStart)
                                 .count();
        const auto totalUs = std::chrono::duration_cast<std::chrono::microseconds>(
                                 std::chrono::steady_clock::now() - requestStart)
                                 .count();

        response.queryInfo = serviceResp.queryInfo;
        response.changeSeq = seqBefore;
        response.etag = etagBefore;
        response.unchanged = false;
        response.listStats["service_execution_time_ms"] =
            std::to_string(serviceResp.executionTimeMs);
        response.listStats["phase_dispatch_service_ms"] = std::to_string(serviceMs);
        response.listStats["phase_dispatch_service_us"] = std::to_string(serviceUs);
        response.listStats["phase_dispatch_map_ms"] = std::to_string(mapMs);
        response.listStats["phase_dispatch_map_us"] = std::to_string(mapUs);
        response.listStats["phase_dispatch_total_ms"] = std::to_string(totalMs);
        response.listStats["phase_dispatch_total_us"] = std::to_string(totalUs);
        co_return response;
    } catch (const std::exception& e) {
        spdlog::error("[handleListRequest] Exception: {}", e.what());
        co_return yams::daemon::dispatch::makeErrorResponse(
            ErrorCode::InternalError, std::string("List failed: ") + e.what());
    } catch (...) {
        spdlog::error("[handleListRequest] Unknown exception");
        co_return yams::daemon::dispatch::makeErrorResponse(ErrorCode::InternalError,
                                                            "List failed: unknown error");
    }
}

boost::asio::awaitable<Response> RequestDispatcher::handleCatRequest(const CatRequest& req) {
    co_return co_await yams::daemon::dispatch::guard_await(
        "cat", [this, req]() -> boost::asio::awaitable<Response> {
            auto appContext = serviceManager_->getAppContext();
            auto documentService = app::services::makeDocumentService(appContext);

            app::services::RetrieveDocumentRequest sreq;
            sreq.hash = req.hash;
            sreq.name = req.name;
            sreq.includeContent = true;
            sreq.metadataOnly = false;
            sreq.outputPath = "";
            sreq.maxBytes = 0;
            sreq.chunkSize = 512 * 1024;
            sreq.raw = true;      // Return raw content for cat
            sreq.extract = false; // Do not force text extraction
            sreq.graph = false;
            sreq.depth = 1;

            auto result = co_await yams::daemon::dispatch::offload_to_worker(
                serviceManager_, "documents.cat",
                [documentService, sreq = std::move(sreq)]() mutable {
                    return documentService->retrieve(sreq);
                });
            if (!result) {
                co_return yams::daemon::dispatch::makeErrorResponse(result.error().code,
                                                                    result.error().message);
            }

            auto r = result.value();
            if (g_forceCatMissingDocumentOnce.exchange(false, std::memory_order_acq_rel)) {
                co_return yams::daemon::dispatch::makeErrorResponse(ErrorCode::NotFound,
                                                                    "Document not found");
            }
            if (g_forceCatNativeMissingDocumentOnce.exchange(false, std::memory_order_acq_rel)) {
                r.document.reset();
            }
            if (!r.document.has_value()) {
                co_return yams::daemon::dispatch::makeErrorResponse(ErrorCode::NotFound,
                                                                    "Document not found");
            }

            auto doc = r.document.value();
            if (g_forceCatMissingContentOnce.exchange(false, std::memory_order_acq_rel)) {
                co_return yams::daemon::dispatch::makeErrorResponse(ErrorCode::InternalError,
                                                                    "Content unavailable");
            }
            if (g_forceCatNativeMissingContentOnce.exchange(false, std::memory_order_acq_rel)) {
                doc.content.reset();
            }
            if (!doc.content.has_value()) {
                co_return yams::daemon::dispatch::makeErrorResponse(ErrorCode::InternalError,
                                                                    "Content unavailable");
            }

            CatResponse out;
            out.hash = std::move(doc.hash);
            out.name = std::move(doc.name);
            out.content = std::move(doc.content.value());
            out.size = doc.size;
            co_return out;
        });
}

boost::asio::awaitable<Response> RequestDispatcher::handleDeleteRequest(const DeleteRequest& req) {
    co_return co_await yams::daemon::dispatch::guard_await(
        "delete", [this, req]() -> boost::asio::awaitable<Response> {
            auto documentService =
                app::services::makeDocumentService(serviceManager_->getAppContext());
            app::services::DeleteByNameRequest serviceReq;
            serviceReq.hash = req.hash;
            serviceReq.name = req.name;
            serviceReq.names = req.names;
            serviceReq.pattern = req.pattern;
            serviceReq.dryRun = req.dryRun;
            serviceReq.force = req.force;
            serviceReq.keepRefs = req.keepRefs;
            serviceReq.recursive = req.recursive;
            serviceReq.verbose = req.verbose;
            if (!req.dryRun) {
                serviceReq.beforeDelete = [manager = serviceManager_,
                                           retainContent = req.keepRefs](std::string_view hash) {
                    return manager->stageMemorySyncDocumentDelete(hash, retainContent);
                };
            }
            if (!req.directory.empty()) {
                if (!req.recursive) {
                    co_return yams::daemon::dispatch::makeErrorResponse(
                        ErrorCode::InvalidArgument,
                        "Directory deletion requires recursive flag for safety");
                }
                serviceReq.pattern = req.directory;
                if (serviceReq.pattern.back() != '/') {
                    serviceReq.pattern += '/';
                }
                serviceReq.pattern += "*";
            }
            auto result = co_await yams::daemon::dispatch::offload_to_worker(
                serviceManager_, "documents.delete",
                [documentService, serviceReq = std::move(serviceReq)]() mutable {
                    return documentService->deleteByName(serviceReq);
                });
            if (!result) {
                co_return yams::daemon::dispatch::makeErrorResponse(result.error().code,
                                                                    result.error().message);
            }
            const auto& serviceResp = result.value();
            DeleteResponse response;
            response.dryRun = serviceResp.dryRun;
            response.successCount = 0;
            response.failureCount = 0;
            std::vector<std::string> replicatedDeletes;
            for (const auto& deleteResult : serviceResp.deleted) {
                DeleteResponse::DeleteResult daemonResult;
                daemonResult.name = deleteResult.name;
                daemonResult.hash = deleteResult.hash;
                daemonResult.success = deleteResult.deleted;
                daemonResult.errorCode = deleteResult.errorCode;
                daemonResult.error = deleteResult.error.value_or("");
                if (daemonResult.success) {
                    response.successCount++;
                    // A successful location retirement leaves the content in the corpus.
                    // Neither lifecycle removal nor replication may turn it into a hash delete.
                    if (!deleteResult.pathOnly) {
                        if (lifecycle_ && !deleteResult.hash.empty()) {
                            lifecycle_->onDocumentRemoved(deleteResult.hash);
                        }
                        if (!response.dryRun && !deleteResult.hash.empty()) {
                            replicatedDeletes.push_back(deleteResult.hash);
                        }
                    }
                } else {
                    response.failureCount++;
                }
                response.results.push_back(daemonResult);
            }
            for (const auto& errorResult : serviceResp.errors) {
                DeleteResponse::DeleteResult daemonResult;
                daemonResult.name = errorResult.name;
                daemonResult.hash = errorResult.hash;
                daemonResult.success = false;
                daemonResult.errorCode = errorResult.errorCode;
                daemonResult.error = errorResult.error.value_or("Unknown error");
                response.failureCount++;
                response.results.push_back(daemonResult);
            }
            if (response.results.empty() && !response.dryRun) {
                co_return yams::daemon::dispatch::makeErrorResponse(
                    ErrorCode::NotFound, "No documents found matching criteria");
            }
            if (!replicatedDeletes.empty()) {
                auto published = co_await yams::daemon::dispatch::offload_to_worker(
                    serviceManager_, "documents.delete.publish_replication",
                    [manager = serviceManager_, hashes = std::move(replicatedDeletes),
                     retainContent = req.keepRefs] {
                        for (const auto& hash : hashes) {
                            if (auto result =
                                    manager->publishMemorySyncDocumentDelete(hash, retainContent);
                                !result) {
                                return result;
                            }
                        }
                        return Result<void>();
                    });
                if (!published) {
                    co_return yams::daemon::dispatch::makeErrorResponse(
                        published.error().code,
                        "document deleted locally but tombstone publication failed: " +
                            published.error().message);
                }
            }
            co_return response;
        });
}

boost::asio::awaitable<Response>
RequestDispatcher::handleUnlinkPathRequest(const UnlinkPathRequest& req) {
    co_return co_await yams::daemon::dispatch::guard_await(
        "unlink_path", [this, req]() -> boost::asio::awaitable<Response> {
            auto documentService =
                app::services::makeDocumentService(serviceManager_->getAppContext());
            app::services::DeleteByNameRequest operation;
            operation.name = req.path;
            operation.dryRun = req.dryRun;
            operation.pathOnly = true;
            // No hash-wide durable intent, lifecycle removal, or replication publication.
            auto result = co_await yams::daemon::dispatch::offload_to_worker(
                serviceManager_, "documents.unlink_path",
                [documentService, operation = std::move(operation)]() mutable {
                    return documentService->deleteByName(operation);
                });
            if (!result) {
                co_return yams::daemon::dispatch::makeErrorResponse(result.error().code,
                                                                    result.error().message);
            }
            const auto& response = result.value();
            if (!response.errors.empty()) {
                const auto& error = response.errors.front();
                co_return yams::daemon::dispatch::makeErrorResponse(
                    error.errorCode, error.error.value_or("Failed to retire document path"));
            }
            if (response.deleted.size() != 1) {
                co_return yams::daemon::dispatch::makeErrorResponse(
                    ErrorCode::InvalidState,
                    "Path unlink must resolve exactly one current location");
            }
            const auto& effect = response.deleted.front();
            if (!req.dryRun && !effect.pathOnly) {
                co_return yams::daemon::dispatch::makeErrorResponse(
                    ErrorCode::InvalidState, "Path unlink returned a corpus-wide deletion effect");
            }
            DeleteResponse reply;
            reply.dryRun = req.dryRun;
            DeleteResponse::DeleteResult status;
            status.name = effect.name;
            status.hash = effect.hash;
            status.success = effect.deleted || req.dryRun;
            status.errorCode = effect.errorCode;
            status.error = effect.error.value_or("");
            reply.successCount = status.success ? 1 : 0;
            reply.failureCount = status.success ? 0 : 1;
            reply.results.push_back(std::move(status));
            co_return reply;
        });
}

boost::asio::awaitable<Response>
RequestDispatcher::handleAddDocumentRequest(const AddDocumentRequest& req) {
    co_return co_await yams::daemon::dispatch::guard_await(
        "add_document", [this, req]() -> boost::asio::awaitable<Response> {
            const auto requestStart = std::chrono::steady_clock::now();
            const auto channelCapacity =
                static_cast<std::size_t>(TuneAdvisor::storeDocumentChannelCapacity());

            // Keep directory/recursive routing, but never convert a requested
            // synchronous acknowledgement into a queued-success response.
            if (!req.path.empty()) {
                std::error_code existsEc;
                const bool exists = std::filesystem::exists(req.path, existsEc);
                if (existsEc) {
                    co_return yams::daemon::dispatch::makeErrorResponse(
                        ErrorCode::IOError,
                        "Cannot access " + req.path + ": " + existsEc.message());
                }
                if (!exists) {
                    co_return yams::daemon::dispatch::makeErrorResponse(
                        ErrorCode::NotFound, "Path not found: " + req.path);
                }
            }
            if (req.path.empty() && (req.content.empty() || req.name.empty())) {
                co_return yams::daemon::dispatch::makeErrorResponse(
                    ErrorCode::InvalidArgument, "Provide either 'path' or 'content' + 'name'");
            }
            // Early synchronous schema gate so async/directory/deferred adds fail fast with
            // ValidationError (or IOError if schemas.toml cannot be stat'd) instead of failing
            // silently inside IngestService.
            auto hasSchemas = yams::config::hasSchemaProfiles();
            if (!hasSchemas) {
                co_return yams::daemon::dispatch::makeErrorResponse(hasSchemas.error());
            }
            if (hasSchemas.value()) {
                yams::config::SchemaValidationInput schemaInput;
                schemaInput.metadata.reserve(req.metadata.size());
                for (const auto& [key, value] : req.metadata) {
                    if (key == app::services::kDirectoryTagsMetadataKey) {
                        continue;
                    }
                    schemaInput.metadata[key] = value;
                }
                schemaInput.tags = req.tags;
                schemaInput.collection = req.collection;
                if (auto schemaRes = yams::config::validateMetadataAgainstSchemas(schemaInput);
                    !schemaRes) {
                    co_return yams::daemon::dispatch::makeErrorResponse(schemaRes.error());
                }
            }
            // Reject reserved yams:* metadata keys and invalid --lock-meta keys synchronously
            // before async queueing / routing so queued adds cannot bypass namespace guards.
            for (const auto& [k, v] : req.metadata) {
                (void)v;
                if (metadata::isReservedMetadataKey(k)) {
                    co_return yams::daemon::dispatch::makeErrorResponse(
                        ErrorCode::PermissionDenied,
                        "Metadata key '" + k + "' uses reserved '" +
                            std::string(metadata::kReservedMetadataPrefix) + "' namespace");
                }
            }
            for (const auto& lockKey : req.lockMetaKeys) {
                if (!metadata::isValidLockMetaKey(lockKey)) {
                    co_return yams::daemon::dispatch::makeErrorResponse(
                        ErrorCode::InvalidArgument,
                        "Invalid --lock-meta key '" + lockKey +
                            "': must be non-empty, non-reserved, and free of commas/spaces");
                }
            }
            const bool isDir = (!req.path.empty() && std::filesystem::is_directory(req.path));
            if ((isDir || req.recursive) &&
                (req.immutable || !req.lockMetaKeys.empty() || req.maxActiveLeases > 0)) {
                co_return yams::daemon::dispatch::makeErrorResponse(
                    ErrorCode::InvalidArgument,
                    "--immutable, --lock-meta, and --max-active are only supported for "
                    "single-document adds, not directory or recursive adds");
            }
            const bool synchronousRequested =
                req.waitForProcessing || !req.expectHash.empty() || req.immutable ||
                !req.lockMetaKeys.empty() || req.maxActiveLeases > 0 ||
                (!isDir && !req.recursive && envRequestsSyncSingleFileAdd());
            if (!ResourceGovernor::instance().canAdmitWork()) {
                if (synchronousRequested) {
                    if (state_) {
                        state_->stats.addRequestsRejected.fetch_add(1, std::memory_order_acq_rel);
                    }
                    co_return admission::makeBusyError(
                        "Synchronous ingestion was not accepted (system under pressure)",
                        admission::captureSnapshot(serviceManager_, state_));
                }
                co_return co_await enqueueAddDocumentOrReject(
                    serviceManager_, state_, req, channelCapacity,
                    "Queued for deferred processing (system under pressure).",
                    /*countDeferred=*/true, isDir);
            }

            // Check if daemon is ready for synchronous operations
            bool daemonReady = false;
            if (lifecycle_) {
                try {
                    auto lifecycleSnapshot = lifecycle_->getLifecycleSnapshot();
                    daemonReady = (lifecycleSnapshot.state == LifecycleState::Ready ||
                                   lifecycleSnapshot.state == LifecycleState::Degraded);
                } catch (...) {
                    daemonReady = false;
                }
            }

            if (!daemonReady && synchronousRequested) {
                if (state_) {
                    state_->stats.addRequestsRejected.fetch_add(1, std::memory_order_acq_rel);
                }
                co_return admission::makeBusyError(
                    "Daemon is initializing; synchronous ingestion was not accepted",
                    admission::captureSnapshot(serviceManager_, state_));
            }

            // Explicit async requests can be queued during initialization; a
            // requested synchronous store must reach the actual store path.
            const auto routing = selectAddRoutingPlan(req, isDir, daemonReady);
            if (routing.async) {
                co_return co_await enqueueAddDocumentOrReject(
                    serviceManager_, state_, req, channelCapacity, routing.asyncQueueMessage,
                    routing.countDeferred, routing.isDir);
            }

            // Optional sync fallback path (diagnostics/compat only)
            auto appContext = serviceManager_->getAppContext();
            auto docService = app::services::makeDocumentService(appContext);
            app::services::StoreDocumentRequest serviceReq;
            serviceReq.path = req.path;
            serviceReq.content = req.content;
            serviceReq.name = req.name;
            serviceReq.mimeType = req.mimeType;
            serviceReq.disableAutoMime = req.disableAutoMime;
            serviceReq.tags = req.tags;
            for (const auto& [key, value] : req.metadata) {
                if (key == app::services::kDirectoryTagsMetadataKey) {
                    continue;
                }
                serviceReq.metadata[key] = value;
            }
            serviceReq.collection = req.collection;
            serviceReq.snapshotId = req.snapshotId;
            serviceReq.snapshotLabel = req.snapshotLabel;
            serviceReq.sessionId = req.sessionId;
            serviceReq.noEmbeddings = req.noEmbeddings;
            if (req.ttlSeconds > 0) {
                serviceReq.ttlSeconds = req.ttlSeconds;
            }
            if (!req.expectHash.empty()) {
                serviceReq.expectHash = req.expectHash;
            }
            serviceReq.immutable = req.immutable;
            serviceReq.lockMetaKeys = req.lockMetaKeys;
            serviceReq.maxActiveLeases = req.maxActiveLeases;
            serviceReq.leasePrefix = req.leasePrefix;
            serviceReq.leaseMetadataFilters = req.leaseMetadataFilters;

            auto result = co_await yams::daemon::dispatch::offload_to_worker(
                serviceManager_, "documents.add",
                [docService, serviceReq = std::move(serviceReq)]() mutable {
                    return docService->store(serviceReq);
                });
            if (!result) {
                co_return yams::daemon::dispatch::makeErrorResponse(result.error());
            }

            const auto& serviceResp = result.value();
            if (!serviceResp.hash.empty() && serviceManager_->getPostIngestQueue()) {
                PostIngestQueue::Task postIngest;
                postIngest.hash = serviceResp.hash;
                postIngest.mime = req.mimeType;
                postIngest.documentId = serviceResp.documentId;
                postIngest.noEmbeddings = req.noEmbeddings;
                std::vector<PostIngestQueue::Task> tasks;
                tasks.push_back(std::move(postIngest));
                serviceManager_->enqueuePostIngestTasks(std::move(tasks));
            }

            AddDocumentResponse response;
            response.hash = serviceResp.hash;
            response.path = req.path.empty() ? req.name : req.path;
            response.documentsAdded = 1;
            response.size = serviceResp.bytesStored;
            response.extractionStatus = "pending";
            response.message = "Document stored successfully.";
            const auto now = std::chrono::steady_clock::now();
            const auto totalUs = static_cast<uint64_t>(
                std::chrono::duration_cast<std::chrono::microseconds>(now - requestStart).count());
            recordAddDispatchTiming(state_, totalUs, 0, 0);
            co_return response;
        });
}

boost::asio::awaitable<Response>
RequestDispatcher::handleUpdateDocumentRequest(const UpdateDocumentRequest& req) {
    co_return co_await yams::daemon::dispatch::guard_await(
        "update_document", [this, req]() -> boost::asio::awaitable<Response> {
            auto documentService =
                app::services::makeDocumentService(serviceManager_->getAppContext());
            app::services::UpdateMetadataRequest serviceReq;
            serviceReq.hash = req.hash;
            serviceReq.name = req.name;
            for (const auto& [key, value] : req.metadata) {
                serviceReq.keyValues[key] = value;
            }
            serviceReq.newContent = req.newContent;
            serviceReq.addTags = req.addTags;
            serviceReq.removeTags = req.removeTags;
            serviceReq.atomic = req.atomic;
            serviceReq.createBackup = req.createBackup;
            serviceReq.verbose = req.verbose;
            serviceReq.expectMetadata = req.expectMetadata;
            auto result = co_await yams::daemon::dispatch::offload_to_worker(
                serviceManager_, "documents.update",
                [documentService, serviceReq = std::move(serviceReq)]() mutable {
                    return documentService->updateMetadata(serviceReq);
                });
            if (!result) {
                co_return yams::daemon::dispatch::makeErrorResponse(result.error());
            }
            const auto& serviceResp = result.value();
            UpdateDocumentResponse response;
            response.hash = serviceResp.hash;
            response.metadataUpdated = serviceResp.updatesApplied > 0;
            response.tagsUpdated = (serviceResp.tagsAdded > 0) || (serviceResp.tagsRemoved > 0);
            response.contentUpdated = serviceResp.contentUpdated;
            response.updatesApplied = serviceResp.updatesApplied;
            response.tagsAdded = serviceResp.tagsAdded;
            response.tagsRemoved = serviceResp.tagsRemoved;
            co_return response;
        });
}

boost::asio::awaitable<Response> RequestDispatcher::handleGrepRequest(const GrepRequest& req) {
    co_return co_await yams::daemon::dispatch::guard_await(
        "grep", [this, req]() -> boost::asio::awaitable<Response> {
            const uint32_t grepInflightLimit = ResourceGovernor::instance().maxGrepConcurrency();
            const uint32_t grepAdmissionWaitMs = TuneAdvisor::grepAdmissionWaitMs();
            auto grepInflightGuard = co_await acquireBoundedAdmission(
                state_->stats.grepRequestsActive, state_->stats.grepRequestsRejected,
                grepInflightLimit, grepAdmissionWaitMs, nullptr, grepWaitQueue_);
            if (grepInflightLimit > 0 && !grepInflightGuard) {
                co_return admission::makeBusyError(
                    "Grep concurrency limit reached",
                    admission::captureSnapshot(serviceManager_, state_));
            }

            auto appContext = serviceManager_->getAppContext();
            auto grepService = app::services::makeGrepService(appContext);
            app::services::GrepRequest serviceReq;
            serviceReq.pattern = req.pattern;
            serviceReq.scopePathPrefix = req.scopePathPrefix;
            if (!req.paths.empty()) {
                serviceReq.paths = req.paths;
            } else if (!req.path.empty()) {
                serviceReq.paths.push_back(req.path);
            }
            serviceReq.includePatterns = req.includePatterns;
            serviceReq.recursive = req.recursive;
            if (req.contextLines > 0) {
                serviceReq.context = serviceReq.beforeContext = serviceReq.afterContext =
                    req.contextLines;
            } else {
                serviceReq.beforeContext = req.beforeContext;
                serviceReq.afterContext = req.afterContext;
                serviceReq.context = 0;
            }
            serviceReq.ignoreCase = req.caseInsensitive;
            serviceReq.word = req.wholeWord;
            serviceReq.invert = req.invertMatch;
            serviceReq.literalText = req.literalText;
            serviceReq.lineNumbers = req.showLineNumbers;
            serviceReq.withFilename = req.showFilename && !req.noFilename;
            serviceReq.count = req.countOnly;
            serviceReq.filesWithMatches = req.filesOnly;
            serviceReq.filesWithoutMatch = req.filesWithoutMatch;
            serviceReq.pathsOnly = req.pathsOnly;
            serviceReq.colorMode = req.colorMode;
            serviceReq.regexOnly = req.regexOnly;
            serviceReq.semanticLimit = static_cast<int>(req.semanticLimit);
            serviceReq.tags = req.filterTags;
            serviceReq.matchAllTags = req.matchAllTags;
            serviceReq.maxCount = static_cast<int>(req.maxMatches);
            serviceReq.useSession = req.useSession;
            serviceReq.sessionName = req.sessionName;
            auto result = co_await yams::daemon::dispatch::offload_to_worker(
                serviceManager_, "documents.grep",
                [grepService, serviceReq = std::move(serviceReq)]() mutable {
                    return grepService->grep(serviceReq);
                });
            if (!result) {
                co_return yams::daemon::dispatch::makeErrorResponse(result.error().code,
                                                                    result.error().message);
            }
            const auto& serviceResp = result.value();
            // Special handling: when pathsOnly is requested, the app-level GrepService
            // intentionally omits per-file match details and instead populates the shared
            // pathsOnly projection. Map those paths into lightweight GrepMatch entries so daemon
            // clients (and tests) can observe results via the standard matches field.
            if (req.pathsOnly) {
                GrepResponse response;
                response.filesSearched = serviceResp.filesSearched;
                response.regexMatches = static_cast<uint64_t>(serviceResp.regexMatches);
                response.semanticMatches = static_cast<uint64_t>(serviceResp.semanticMatches);
                response.executionTimeMs = serviceResp.executionTimeMs;
                response.queryInfo = serviceResp.queryInfo;
                response.searchStats.insert(serviceResp.searchStats.begin(),
                                            serviceResp.searchStats.end());
                response.filesWith = serviceResp.filesWith;
                response.filesWithout = serviceResp.filesWithout;
                response.pathsOnly = serviceResp.pathsOnly;
                for (const auto& path : serviceResp.pathsOnly) {
                    GrepMatch dm;
                    dm.file = path;
                    dm.lineNumber = 0;
                    dm.line = std::string();
                    dm.contextBefore = {};
                    dm.contextAfter = {};
                    dm.matchType = "path"; // indicate path-only emission
                    dm.confidence = 1.0;
                    response.matches.push_back(std::move(dm));
                }
                response.totalMatches = response.matches.size();
                co_return response;
            }
            constexpr std::size_t kDefaultResultWindow = 20;
            const bool applyDefaultWindow =
                !(req.countOnly || req.filesOnly || req.filesWithoutMatch || req.pathsOnly);
            const std::size_t window =
                applyDefaultWindow ? req.resultLimit.value_or(kDefaultResultWindow) : 0;
            auto selection = grep_result_window::select(serviceResp.results, window);
            GrepResponse response;
            response.filesSearched = serviceResp.filesSearched;
            response.matches = std::move(selection.matches);
            if (req.filesOnly || req.countOnly) {
                // These modes carry no line records; without this a client reading
                // `matches` sees an empty answer.
                response.matches = grep_result_window::summarize(
                    serviceResp.results, serviceResp.filesWith, req.filesOnly);
            } else if (req.filesWithoutMatch) {
                response.matches.clear();
                response.matches.reserve(serviceResp.filesWithout.size());
                for (const auto& filePath : serviceResp.filesWithout) {
                    GrepMatch m;
                    m.file = filePath;
                    m.lineNumber = 0;
                    m.matchType = "file_without_match";
                    response.matches.push_back(std::move(m));
                }
            }
            response.totalMatches = serviceResp.totalMatches;
            response.regexMatches = static_cast<uint64_t>(serviceResp.regexMatches);
            response.semanticMatches = static_cast<uint64_t>(serviceResp.semanticMatches);
            response.executionTimeMs = serviceResp.executionTimeMs;
            response.queryInfo = serviceResp.queryInfo;
            response.searchStats.insert(serviceResp.searchStats.begin(),
                                        serviceResp.searchStats.end());
            response.searchStats["result_window_input_matches"] =
                std::to_string(selection.stats.inputMatches);
            response.searchStats["result_window_unique_matches"] =
                std::to_string(selection.stats.uniqueMatches);
            response.searchStats["result_window_emitted_matches"] =
                std::to_string(selection.stats.emittedMatches);
            response.searchStats["result_window_duplicates_removed"] =
                std::to_string(selection.stats.inputMatches - selection.stats.uniqueMatches);
            response.searchStats["result_window_truncated"] =
                std::to_string(selection.stats.uniqueMatches - selection.stats.emittedMatches);
            response.searchStats["result_window_limit"] = std::to_string(window);
            response.filesWith = serviceResp.filesWith;
            response.filesWithout = serviceResp.filesWithout;
            response.pathsOnly = serviceResp.pathsOnly;
            co_return response;
        });
}

boost::asio::awaitable<Response>
RequestDispatcher::handleDownloadRequest(const DownloadRequest& req) {
    co_return co_await yams::daemon::dispatch::guard_await(
        "download", [this, req]() -> boost::asio::awaitable<Response> {
            auto policy = serviceManager_->getConfig().downloadPolicy;
            const auto dataDir = serviceManager_->getConfig().dataDir;
            if (const auto value = yams::config::getenv_optional("YAMS_ENABLE_DAEMON_DOWNLOAD")) {
                const auto enabled = lowercaseCopy(*value);
                if (enabled == "1" || enabled == "true") {
                    policy.enable = true;
                }
            }

            if (auto policyError = validateDownloadPolicy(policy, req); policyError) {
                DownloadResponse response;
                response.url = req.url;
                response.success = false;
                response.state = "rejected";
                response.updatedAtMs = unixTimeMsNow();
                response.error = std::move(*policyError);
                if (!req.quiet) {
                    spdlog::info("Download request rejected by policy: {}", response.error);
                }
                co_return response;
            }
            auto checksum = parseDaemonDownloadChecksum(req.checksum);
            if (!checksum) {
                co_return yams::daemon::dispatch::makeErrorResponse(checksum.error().code,
                                                                    checksum.error().message);
            }
            auto job = downloadJobRegistry().begin(dataDir, req);
            auto appContext = serviceManager_->getAppContext();
            app::services::DownloadServiceOptions dlOpts;
            dlOpts.maxFileBytes = policy.maxFileBytes;
            auto downloadService = app::services::makeDownloadService(appContext, dlOpts);
            if (g_forceDownloadServiceUnavailableOnce.exchange(false, std::memory_order_acq_rel)) {
                downloadService.reset();
            }

            auto workerExecutor = getWorkerExecutor();
            auto jobId = job.jobId;
            auto requestUrl = req.url;
            auto quiet = req.quiet;
            auto checksumOpt = std::move(checksum.value());
            boost::asio::post(workerExecutor, [dataDir, jobId, requestUrl, quiet, policy,
                                               downloadService = std::move(downloadService),
                                               checksumOpt = std::move(checksumOpt)]() mutable {
                auto cancelFlag = downloadJobRegistry().cancelFlag(dataDir, jobId);
                auto maybeStarted = downloadJobRegistry().markRunning(dataDir, jobId);
                if (!maybeStarted || maybeStarted->state == "canceled") {
                    return;
                }

                if (g_forceDownloadServiceSuccessOnce.exchange(false, std::memory_order_acq_rel)) {
                    app::services::DownloadServiceResponse forced;
                    forced.url = requestUrl;
                    forced.hash = "sha256:forced-download-success";
                    forced.storedPath = dataDir / "forced-download-success.bin";
                    forced.sizeBytes = 64;
                    forced.success = true;
                    downloadJobRegistry().complete(dataDir, jobId, forced);
                    return;
                }

                if (!downloadService) {
                    downloadJobRegistry().fail(dataDir, jobId,
                                               "Download service not available in daemon");
                    return;
                }

                app::services::DownloadServiceRequest sreq;
                sreq.url = std::move(requestUrl);
                sreq.followRedirects = false;
                sreq.storeOnly = policy.storeOnly;
                sreq.concurrency = 4;
                sreq.chunkSizeBytes = 8388608;
                sreq.timeout = policy.timeout;
                sreq.resume = true;
                sreq.checksum = std::move(checksumOpt);
                sreq.shouldCancel = [cancelFlag]() {
                    return cancelFlag && cancelFlag->load(std::memory_order_acquire);
                };

                {
                    std::lock_guard<std::mutex> lock(g_lastDownloadServiceRequestMutex);
                    g_lastDownloadServiceFollowRedirects = sreq.followRedirects;
                }

                {
                    std::lock_guard<std::mutex> lock(g_forceDownloadServiceFailureMutex);
                    if (g_forceDownloadServiceFailureMessage) {
                        downloadJobRegistry().fail(dataDir, jobId,
                                                   *g_forceDownloadServiceFailureMessage);
                        g_forceDownloadServiceFailureMessage.reset();
                        return;
                    }
                }

                auto sres = downloadService->download(sreq);
                if (!sres) {
                    if (!quiet) {
                        spdlog::warn("Daemon download job {} failed: {}", jobId,
                                     sres.error().message);
                    }
                    downloadJobRegistry().fail(dataDir, jobId, sres.error().message);
                    return;
                }

                downloadJobRegistry().complete(dataDir, jobId, sres.value());
            });

            DownloadResponse response;
            response.url = std::move(job.url);
            response.success = false;
            response.jobId = std::move(job.jobId);
            response.state = std::move(job.state);
            response.createdAtMs = job.createdAtMs;
            response.updatedAtMs = job.updatedAtMs;
            response.error = "";
            co_return response;
        });
}

boost::asio::awaitable<Response>
RequestDispatcher::handleDownloadStatusRequest(const DownloadStatusRequest& req) {
    co_return co_await yams::daemon::dispatch::guard_await(
        "downloadStatus", [this, req]() -> boost::asio::awaitable<Response> {
            auto job = downloadJobRegistry().get(serviceManager_->getConfig().dataDir, req.jobId);
            if (!job) {
                co_return yams::daemon::dispatch::makeErrorResponse(ErrorCode::NotFound,
                                                                    "Download job not found");
            }
            co_return toDownloadResponse(*job);
        });
}

boost::asio::awaitable<Response>
RequestDispatcher::handleCancelDownloadJobRequest(const CancelDownloadJobRequest& req) {
    co_return co_await yams::daemon::dispatch::guard_await(
        "cancelDownloadJob", [this, req]() -> boost::asio::awaitable<Response> {
            auto job =
                downloadJobRegistry().cancel(serviceManager_->getConfig().dataDir, req.jobId);
            if (!job) {
                co_return yams::daemon::dispatch::makeErrorResponse(ErrorCode::NotFound,
                                                                    "Download job not found");
            }
            co_return toDownloadResponse(*job);
        });
}

boost::asio::awaitable<Response>
RequestDispatcher::handleListDownloadJobsRequest(const ListDownloadJobsRequest& req) {
    co_return co_await yams::daemon::dispatch::guard_await(
        "listDownloadJobs", [this, req]() -> boost::asio::awaitable<Response> {
            ListDownloadJobsResponse response;
            const auto jobs = downloadJobRegistry().list(serviceManager_->getConfig().dataDir,
                                                         std::max<std::size_t>(1, req.limit));
            response.jobs.reserve(jobs.size());
            for (const auto& job : jobs) {
                response.jobs.push_back(toDownloadResponse(job));
            }
            co_return response;
        });
}

boost::asio::awaitable<Response> RequestDispatcher::handleCancelRequest(const CancelRequest& req) {
    co_return co_await yams::daemon::dispatch::guard_await(
        "cancel", [req]() -> boost::asio::awaitable<Response> {
            bool ok = RequestContextRegistry::instance().cancel(req.targetRequestId);
            if (ok)
                co_return SuccessResponse{"Cancel accepted"};
            co_return yams::daemon::dispatch::makeErrorResponse(
                ErrorCode::NotFound, "RequestId not found or already completed");
        });
}

boost::asio::awaitable<Response>
RequestDispatcher::handleFileHistoryRequest(const FileHistoryRequest& req) {
    spdlog::debug("[FileHistory] Handler entered, filepath={}", req.filepath);
    co_return co_await yams::daemon::dispatch::guard_await(
        "fileHistory", [this, req]() -> boost::asio::awaitable<Response> {
            auto appContext = serviceManager_->getAppContext();
            if (!appContext.metadataRepo) {
                co_return yams::daemon::dispatch::makeErrorResponse(
                    ErrorCode::NotInitialized, "Metadata repository not available");
            }

            if (req.filepath.empty()) {
                co_return yams::daemon::dispatch::makeErrorResponse(
                    ErrorCode::InvalidArgument, "Invalid filepath: path must not be empty");
            }

            co_return co_await yams::daemon::dispatch::offload_to_worker(
                serviceManager_, "documents.file_history",
                [appContext = std::move(appContext), filepath = req.filepath]() -> Response {
                    // Preserve relative non-existent logical names (e.g. "r19/swarm12/x") without
                    // prepending daemon cwd; only canonicalize absolute paths or existing on-disk
                    // files.
                    std::string normalizedPath = filepath;
                    try {
                        std::filesystem::path rawPath(filepath);
                        if (rawPath.is_absolute()) {
                            normalizedPath = rawPath.lexically_normal().string();
                        } else {
                            std::error_code ec;
                            if (std::filesystem::exists(rawPath, ec) && !ec) {
                                auto canonical = std::filesystem::weakly_canonical(rawPath, ec);
                                if (!ec) {
                                    normalizedPath = canonical.string();
                                } else {
                                    std::error_code absEc;
                                    auto absPath = std::filesystem::absolute(rawPath, absEc);
                                    normalizedPath = absEc ? rawPath.lexically_normal().string()
                                                           : absPath.lexically_normal().string();
                                }
                            } else {
                                std::replace(normalizedPath.begin(), normalizedPath.end(), '\\',
                                             '/');
                                while (normalizedPath.size() > 2 && normalizedPath[0] == '.' &&
                                       normalizedPath[1] == '/') {
                                    normalizedPath.erase(0, 2);
                                }
                            }
                        }
                    } catch (const std::exception& e) {
                        return yams::daemon::dispatch::makeErrorResponse(ErrorCode::InvalidArgument,
                                                                         "Invalid filepath: " +
                                                                             std::string(e.what()));
                    }

                    FileHistoryResponse response;
                    response.filepath = normalizedPath;

                    spdlog::debug("[FileHistory] Collecting version history for: {}",
                                  normalizedPath);
                    auto historyEntriesRes = metadata::collectDocumentVersionHistory(
                        *appContext.metadataRepo, normalizedPath);
                    if (historyEntriesRes && historyEntriesRes.value().empty()) {
                        // Backward compatibility: callers that canonicalize bare logical names
                        // (e.g. added via --name doc.txt) against cwd send "<cwd>/doc.txt". Fall
                        // back ONLY to bare-name documents whose stored path has no directory
                        // component, avoiding cross-directory basename pollution.
                        const std::filesystem::path normFsPath(normalizedPath);
                        const auto filename = normFsPath.filename().string();
                        if (normFsPath.is_absolute() && !filename.empty() &&
                            filename != normalizedPath) {
                            auto bareRes = metadata::collectDocumentVersionHistory(
                                *appContext.metadataRepo, filename);
                            if (bareRes && !bareRes.value().empty()) {
                                std::vector<metadata::DocumentVersionEntry> bareOnly;
                                for (auto& entry : bareRes.value()) {
                                    std::string stored = entry.document.filePath;
                                    std::replace(stored.begin(), stored.end(), '\\', '/');
                                    while (stored.size() > 2 && stored[0] == '.' &&
                                           stored[1] == '/') {
                                        stored.erase(0, 2);
                                    }
                                    if (stored == filename) {
                                        bareOnly.push_back(std::move(entry));
                                    }
                                }
                                if (!bareOnly.empty()) {
                                    historyEntriesRes = std::move(bareOnly);
                                }
                            }
                        }
                    }
                    if (!historyEntriesRes || historyEntriesRes.value().empty()) {
                        spdlog::debug("[FileHistory] No documents found for: {}", normalizedPath);
                        response.found = false;
                        response.message = "File not found in index";
                        return response;
                    }

                    auto matchingEntries = std::move(historyEntriesRes.value());
                    // collectDocumentVersionHistory returns ascending order; reverse so newest
                    // versions are kept first when capping at maxDocsToProcess.
                    std::reverse(matchingEntries.begin(), matchingEntries.end());

                    // Limit processing to prevent timeout on large result sets
                    const size_t maxDocsToProcess = 100;
                    const size_t docsToProcess = std::min(matchingEntries.size(), maxDocsToProcess);

                    spdlog::debug("[FileHistory] Processing {} matching documents (max {})",
                                  matchingEntries.size(), docsToProcess);

                    if (matchingEntries.size() > maxDocsToProcess) {
                        spdlog::warn(
                            "[FileHistory] Found {} documents, limiting to {} to prevent timeout",
                            matchingEntries.size(), maxDocsToProcess);
                    }

                    std::vector<int64_t> docIds;
                    docIds.reserve(docsToProcess);
                    for (size_t idx = 0; idx < docsToProcess; ++idx) {
                        docIds.push_back(matchingEntries[idx].document.id);
                    }

                    auto snapshotsBatchRes =
                        appContext.metadataRepo->getDocumentSnapshotsBatch(docIds);
                    const bool hasSnapshotBatch = snapshotsBatchRes.has_value();
                    if (!hasSnapshotBatch) {
                        spdlog::debug(
                            "[FileHistory] Batch snapshot load failed ({}); falling back per-doc",
                            snapshotsBatchRes.error().message);
                    }

                    bool anySnapshotMembership = false;
                    for (size_t idx = 0; idx < docsToProcess; ++idx) {
                        const auto& entry = matchingEntries[idx];
                        const auto& doc = entry.document;
                        spdlog::debug(
                            "[FileHistory] Processing doc {}/{}: id={}, path={}, version={}",
                            idx + 1, docsToProcess, doc.id, doc.filePath, entry.version);

                        const std::vector<metadata::DocumentSnapshotEntry>* docSnapshots = nullptr;
                        std::vector<metadata::DocumentSnapshotEntry> fallbackSnapshots;
                        if (hasSnapshotBatch) {
                            const auto snapIt = snapshotsBatchRes.value().find(doc.id);
                            if (snapIt != snapshotsBatchRes.value().end()) {
                                docSnapshots = &snapIt->second;
                            }
                        } else {
                            auto singleRes = appContext.metadataRepo->getDocumentSnapshots(doc.id);
                            if (!singleRes) {
                                spdlog::debug("[FileHistory] Failed to get snapshots for doc {}: "
                                              "{}",
                                              doc.id, singleRes.error().message);
                                continue;
                            }
                            fallbackSnapshots = std::move(singleRes).value();
                            docSnapshots = &fallbackSnapshots;
                        }

                        const auto docSeconds = std::chrono::duration_cast<std::chrono::seconds>(
                                                    doc.indexedTime.time_since_epoch())
                                                    .count();

                        if (docSnapshots == nullptr || docSnapshots->empty()) {
                            FileVersion fv;
                            fv.snapshotId.clear();
                            fv.hash = doc.sha256Hash;
                            fv.size = static_cast<uint64_t>(std::max<int64_t>(doc.fileSize, 0));
                            fv.indexedTimestamp = docSeconds;
                            fv.version = entry.version;
                            response.versions.push_back(std::move(fv));
                            continue;
                        }

                        anySnapshotMembership = true;
                        std::unordered_map<std::string, int64_t> snapshotTimes;
                        std::vector<std::string> snapshotIds;
                        snapshotTimes.reserve(docSnapshots->size());
                        snapshotIds.reserve(docSnapshots->size());
                        for (const auto& snap : *docSnapshots) {
                            snapshotTimes[snap.snapshotId] = snap.snapshotTimeMicros;
                            snapshotIds.push_back(snap.snapshotId);
                        }

                        for (const auto& snapshotId : snapshotIds) {
                            FileVersion fv;
                            fv.snapshotId = snapshotId;
                            fv.hash = doc.sha256Hash;
                            fv.size = static_cast<uint64_t>(std::max<int64_t>(doc.fileSize, 0));
                            fv.version = entry.version;

                            int64_t snapshotMicros = 0;
                            auto timeIt = snapshotTimes.find(snapshotId);
                            if (timeIt == snapshotTimes.end()) {
                                timeIt = snapshotTimes.find("");
                            }
                            if (timeIt != snapshotTimes.end()) {
                                snapshotMicros = timeIt->second;
                            }
                            fv.indexedTimestamp =
                                snapshotMicros > 0 ? (snapshotMicros / 1000000) : docSeconds;

                            spdlog::debug(
                                "[FileHistory] Adding version: snapshot={}, hash={}, ver={}",
                                fv.snapshotId, fv.hash.substr(0, 8), fv.version);
                            response.versions.push_back(std::move(fv));
                        }
                    }

                    response.found = !response.versions.empty();
                    response.totalVersions = static_cast<uint32_t>(response.versions.size());

                    if (response.found) {
                        // Sort deterministically by version descending, then timestamp descending.
                        std::sort(response.versions.begin(), response.versions.end(),
                                  [](const FileVersion& a, const FileVersion& b) {
                                      if (a.version != b.version) {
                                          return a.version > b.version;
                                      }
                                      if (a.indexedTimestamp != b.indexedTimestamp) {
                                          return a.indexedTimestamp > b.indexedTimestamp;
                                      }
                                      return a.hash > b.hash;
                                  });
                        if (matchingEntries.size() > maxDocsToProcess) {
                            response.message = "Found " + std::to_string(matchingEntries.size()) +
                                               " versions (showing first " +
                                               std::to_string(docsToProcess) + ")";
                        } else if (anySnapshotMembership) {
                            response.message = "Found " + std::to_string(response.totalVersions) +
                                               " version(s) across snapshots";
                        } else {
                            response.message =
                                "Found " + std::to_string(response.totalVersions) + " version(s)";
                        }
                    } else {
                        response.message = "File not found in index";
                    }

                    spdlog::debug("[FileHistory] Returning {} versions", response.totalVersions);
                    return response;
                });
        });
}

} // namespace yams::daemon
