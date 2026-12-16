// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (c) 2026 YAMS Contributors

#pragma once

#include <yams/core/types.h>

#include <filesystem>
#include <memory>
#include <mutex>
#include <string>
#include <string_view>

namespace yams::api {
class IContentStore;
} // namespace yams::api

namespace yams::metadata {
class MetadataRepository;
} // namespace yams::metadata

namespace yams::mobile::sync {

class MobileSyncStore {
public:
    explicit MobileSyncStore(std::filesystem::path dataDir,
                             std::shared_ptr<api::IContentStore> contentStore = nullptr,
                             std::shared_ptr<metadata::MetadataRepository> metadataRepo = nullptr);

    void setStorage(std::shared_ptr<api::IContentStore> contentStore,
                    std::shared_ptr<metadata::MetadataRepository> metadataRepo);

    Result<std::string> statusJson();
    Result<std::string> generateInviteJson(std::string_view requestJson);
    Result<std::string> acceptInviteJson(std::string_view requestJson);
    Result<std::string> revokePeerJson(std::string_view requestJson);
    Result<std::string> triggerJson(std::string_view requestJson);
    Result<std::string> remoteSearchJson(std::string_view requestJson);
    Result<std::string> remoteFetchJson(std::string_view requestJson);

private:
    std::filesystem::path dataDir_;
    std::filesystem::path statePath_;
    std::shared_ptr<api::IContentStore> contentStore_;
    std::shared_ptr<metadata::MetadataRepository> metadataRepo_;
    std::mutex mutex_;
};

} // namespace yams::mobile::sync
