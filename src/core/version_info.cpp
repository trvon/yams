// Copyright (c) 2025-2026 YAMS Contributors
// SPDX-License-Identifier: GPL-3.0-or-later

#include <yams/version.hpp>

#include <string>

#if __has_include(<version_generated.h>)
#include <version_generated.h>
#endif

#ifndef YAMS_EFFECTIVE_VERSION
#define YAMS_EFFECTIVE_VERSION "0.0.0-dev"
#endif

#ifndef YAMS_PROJECT_VERSION
#define YAMS_PROJECT_VERSION YAMS_EFFECTIVE_VERSION
#endif

#ifndef YAMS_OVERRIDE_VERSION
#define YAMS_OVERRIDE_VERSION ""
#endif

#ifndef YAMS_BUILD_TIMESTAMP
#define YAMS_BUILD_TIMESTAMP "unknown"
#endif

#ifndef YAMS_GIT_DESCRIBE
#define YAMS_GIT_DESCRIBE ""
#endif

#ifndef YAMS_GIT_COMMIT
#define YAMS_GIT_COMMIT "unknown"
#endif

namespace yams::version {

namespace {

constexpr const char kEffectiveVersion[] = YAMS_EFFECTIVE_VERSION;
constexpr const char kProjectVersion[] = YAMS_PROJECT_VERSION;
constexpr const char kOverrideVersion[] = YAMS_OVERRIDE_VERSION;
constexpr const char kBuildTimestamp[] = YAMS_BUILD_TIMESTAMP;
constexpr const char kGitDescribe[] = YAMS_GIT_DESCRIBE;
constexpr const char kGitCommit[] = YAMS_GIT_COMMIT;
constexpr const char kLongVersion[] =
    YAMS_EFFECTIVE_VERSION " (commit: " YAMS_GIT_COMMIT ", built: " YAMS_BUILD_TIMESTAMP ")";

constexpr VersionInfo kVersionInfo{
    kEffectiveVersion, kProjectVersion, kOverrideVersion, kBuildTimestamp, kGitDescribe, kGitCommit,
};

} // namespace

const VersionInfo& info() noexcept {
    return kVersionInfo;
}

const char* string() noexcept {
    return kEffectiveVersion;
}

const char* commit() noexcept {
    return kGitCommit;
}

const char* build_date() noexcept {
    return kBuildTimestamp;
}

const char* long_string() noexcept {
    return kLongVersion;
}

std::string cli_version_string() {
    std::string longVersion(kEffectiveVersion);
    if (kGitCommit[0] != '\0') {
        longVersion += " (commit: ";
        longVersion += kGitCommit;
        longVersion += ")";
    } else if (kGitDescribe[0] != '\0') {
        longVersion += " (";
        longVersion += kGitDescribe;
        longVersion += ")";
    }
    longVersion += " built:";
    longVersion += kBuildTimestamp;
    return longVersion;
}

const char* const string_v = kEffectiveVersion;
const char* const commit_v = kGitCommit;
const char* const build_date_v = kBuildTimestamp;
const char* const long_string_v = kLongVersion;

} // namespace yams::version
