/*
 * Version interface for YAMS
 *
 * Runtime version metadata (git commit, build timestamp, effective version) is
 * compiled once in src/core/version_info.cpp so regenerating version_generated.h
 * on new commits does not force downstream CLI/daemon/MCP TUs to recompile.
 */

#pragma once

#if defined(__cplusplus)
#include <string>

#ifndef YAMS_VERSION_INFO_DEFINED
#define YAMS_VERSION_INFO_DEFINED 1
namespace yams {

struct VersionInfo {
    const char* effective_version;
    const char* project_version;
    const char* override_version;
    const char* build_timestamp;
    const char* git_describe;
    const char* git_commit;
};

} // namespace yams
#endif

namespace yams::version {

const VersionInfo& info() noexcept;
const char* string() noexcept;
const char* commit() noexcept;
const char* build_date() noexcept;
const char* long_string() noexcept;
std::string cli_version_string();

extern const char* const string_v;
extern const char* const commit_v;
extern const char* const build_date_v;
extern const char* const long_string_v;

} // namespace yams::version

#ifndef YAMS_VERSION_STRING
#define YAMS_VERSION_STRING (::yams::version::string())
#endif

#ifndef YAMS_GIT_COMMIT
#define YAMS_GIT_COMMIT (::yams::version::commit())
#endif

#ifndef YAMS_BUILD_DATE
#define YAMS_BUILD_DATE (::yams::version::build_date())
#endif

#ifndef YAMS_VERSION_LONG_STRING
#define YAMS_VERSION_LONG_STRING (::yams::version::long_string())
#endif

#else // !__cplusplus

#ifndef YAMS_VERSION_STRING
#define YAMS_VERSION_STRING "0.0.0-dev"
#endif

#ifndef YAMS_GIT_COMMIT
#define YAMS_GIT_COMMIT "unknown"
#endif

#ifndef YAMS_BUILD_DATE
#define YAMS_BUILD_DATE "unknown"
#endif

#ifndef YAMS_VERSION_LONG_STRING
#define YAMS_VERSION_LONG_STRING                                                                   \
    YAMS_VERSION_STRING " (commit: " YAMS_GIT_COMMIT ", built: " YAMS_BUILD_DATE ")"
#endif

#endif // __cplusplus
