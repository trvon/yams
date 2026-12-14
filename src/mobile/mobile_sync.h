// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (c) 2026 YAMS Contributors

#pragma once

#include <yams/core/types.h>

#include <filesystem>
#include <mutex>
#include <string>
#include <string_view>

namespace yams::mobile::sync {

class MobileSyncStore {
public:
    explicit MobileSyncStore(std::filesystem::path dataDir);

    Result<std::string> statusJson();
    Result<std::string> generateInviteJson(std::string_view requestJson);
    Result<std::string> acceptInviteJson(std::string_view requestJson);
    Result<std::string> revokePeerJson(std::string_view requestJson);
    Result<std::string> triggerJson(std::string_view requestJson);

private:
    std::filesystem::path dataDir_;
    std::filesystem::path statePath_;
    std::mutex mutex_;
};

} // namespace yams::mobile::sync
