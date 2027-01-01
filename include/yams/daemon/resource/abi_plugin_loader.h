#pragma once

#include <filesystem>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <string>
#include <vector>
#include <yams/core/thread_annotations.h>
#include <yams/core/types.h>

namespace yams::daemon {

class AbiPluginLoader {
public:
    enum class NamePolicy { Relaxed, Spec };
    struct ScanResult {
        std::string name;
        std::string version;
        uint32_t abiVersion{0};
        std::filesystem::path path;
        std::string manifestJson;
        std::vector<std::string> interfaces; // parsed from manifest if present
    };

    AbiPluginLoader() = default;

    // Trust policy (config-backed)
    std::vector<std::filesystem::path> trustList() const;
    Result<void> trustAdd(const std::filesystem::path& p);
    Result<void> trustRemove(const std::filesystem::path& p);

    // Scanning APIs (no init)
    Result<ScanResult> scanTarget(const std::filesystem::path& file) const;
    Result<std::vector<ScanResult>> scanDirectory(const std::filesystem::path& dir) const;

    // Loading APIs (init/shutdown)
    Result<ScanResult> load(const std::filesystem::path& file, const std::string& configJson = "");
    Result<void> unload(const std::string& name);
    std::vector<ScanResult> loaded() const;
    Result<std::shared_ptr<void>> acquireKeepAlive(const std::string& name) const;

    // Query plugin health JSON via ABI, if the plugin exposes it
    Result<std::string> health(const std::string& name) const;

    // Configuration
    void setTrustFile(const std::filesystem::path& f) {
        {
            std::lock_guard<std::mutex> lock(mutex_);
            trustFile_ = f;
        }
        // Load existing trust entries from disk (if any)
        loadTrust();
    }
    void setNamePolicy(NamePolicy p) {
        std::lock_guard<std::mutex> lock(mutex_);
        namePolicy_ = p;
    }
    NamePolicy getNamePolicy() const {
        std::lock_guard<std::mutex> lock(mutex_);
        return namePolicy_;
    }

    struct SkipInfo {
        std::filesystem::path path;
        std::string reason;
    };
    std::vector<SkipInfo> getLastSkips() const {
        std::lock_guard<std::mutex> lock(mutex_);
        return lastSkips_;
    }

private:
    struct HandleInfo {
        void* handle{nullptr};
        void* host_context{nullptr};
        ScanResult info;
        ~HandleInfo();
    };

    mutable std::mutex mutex_;
    mutable std::map<std::string, std::shared_ptr<HandleInfo>> loaded_ YAMS_GUARDED_BY(mutex_);
    std::filesystem::path trustFile_ YAMS_GUARDED_BY(mutex_);
    std::set<std::filesystem::path> trusted_ YAMS_GUARDED_BY(mutex_);
    NamePolicy namePolicy_ YAMS_GUARDED_BY(mutex_){NamePolicy::Relaxed};
    mutable std::vector<SkipInfo> lastSkips_ YAMS_GUARDED_BY(mutex_);

    void loadTrust();
    void saveTrust() const;
    bool isTrusted(const std::filesystem::path& p) const;

public:
    // Retrieve a typed interface from a loaded plugin via C-ABI
    // Returns pointer to interface table/struct as provided by the plugin.
    Result<void*> getInterface(const std::string& name, const std::string& ifaceId,
                               uint32_t version) const;
};

} // namespace yams::daemon
