#pragma once
#include <optional>
#include <string>
#include <string_view>

#include <yams/core/types.h>
#include <yams/daemon/client/ipc_failure.h>

namespace yams::cli {

inline constexpr std::string_view kDaemonLoadMessage = "System is under load, give time to process";

/**
 * Centralized error hint system for CLI.
 * Provides actionable hints based on error codes and message patterns.
 */
struct ErrorHint {
    std::string hint;    // Short actionable suggestion
    std::string command; // Suggested command to run (if any)
    std::string docLink; // Documentation link (if any)
    // Stable machine-readable class for policy refusals (e.g. "immutable_path"); empty otherwise.
    // Printed as its own "class:" line so scripts and agents can branch without parsing prose.
    std::string errorClass;
};

/**
 * Hints for metadata write-guard rejections. These come back as
 * PermissionDenied, ResourceExhausted or Conflict, whose generic hints
 * (file permissions, batch size, database lock) do not apply. Each carries a
 * stable errorClass; the class names are a CLI contract, do not rename them.
 */
inline std::optional<ErrorHint> getWriteGuardHint(std::string_view message) {
    auto has = [&](std::string_view needle) {
        return message.find(needle) != std::string_view::npos;
    };
    ErrorHint hint;
    if (has("is immutable and cannot be")) {
        hint.hint = "Path was added with --immutable; it cannot be overwritten, updated or "
                    "deleted while active: until its --ttl expires, or for good if it has "
                    "none. Write to a new path instead";
        hint.errorClass = "immutable_path";
        return hint;
    }
    if (has("Locked metadata key '") || has("' is locked and cannot be modified")) {
        hint.hint = "Key was locked with --lock-meta; resend it with its current value, or write "
                    "to a new path";
        hint.errorClass = "metadata_key_locked";
        return hint;
    }
    if (has("active lease cap reached")) {
        hint.hint = "--max-active limit reached for this lease scope; wait for a lease to expire, "
                    "delete one, or raise --max-active";
        hint.errorClass = "lease_cap_reached";
        return hint;
    }
    if (has("uses reserved '")) {
        hint.hint = "Metadata keys starting with 'yams:' are reserved for YAMS; rename the key";
        hint.errorClass = "reserved_metadata_key";
        return hint;
    }
    if (has("conflict: current_hash=") || has("conflict: metadata key '")) {
        hint.hint = "Path head changed (--expect-hash, --expect-meta or --if-not-exists "
                    "precondition failed); re-read the head and its metadata, merge, and retry "
                    "with the current values";
        hint.errorClass = "precondition_failed";
        return hint;
    }
    return std::nullopt;
}

/**
 * Get an actionable hint for a given error.
 *
 * @param code The ErrorCode enum value
 * @param message The error message (used for pattern matching)
 * @param command The command that was executing (for context)
 * @return An ErrorHint with actionable suggestions
 */
inline ErrorHint getErrorHint(ErrorCode code, std::string_view message,
                              std::string_view command = "") {
    ErrorHint hint;

    // Daemon IPC failures (typed via stable message prefix)
    if (auto kindOpt = yams::daemon::parseIpcFailureKind(message)) {
        using yams::daemon::IpcFailureKind;
        switch (*kindOpt) {
            case IpcFailureKind::SocketMissing:
                hint.hint = "Daemon IPC socket not found; start the daemon or check socket path";
                hint.command = "yams daemon start";
                return hint;
            case IpcFailureKind::PathNotSocket:
                hint.hint =
                    "Daemon socket path exists but is not a socket; check configuration/env";
                return hint;
            case IpcFailureKind::Refused:
                hint.hint = "Daemon refused the IPC connection; start or restart the daemon";
                hint.command = "yams daemon start";
                return hint;
            case IpcFailureKind::Timeout:
                if (command == "prune") {
                    hint.hint =
                        "Daemon did not complete prune; inspect it before retrying or narrow the "
                        "category";
                    hint.command = "yams daemon status";
                } else {
                    hint.hint = std::string(kDaemonLoadMessage);
                }
                return hint;
            case IpcFailureKind::ResetOrBrokenPipe:
            case IpcFailureKind::Eof:
                hint.hint = "Daemon connection dropped; retry the command";
                return hint;
            case IpcFailureKind::Cancelled:
                hint.hint = "Request cancelled; retry the command";
                return hint;
            case IpcFailureKind::Other:
                hint.hint = "Daemon IPC error; retry or start the daemon";
                hint.command = "yams daemon start";
                return hint;
        }
    }

    // Write guards (--immutable, --lock-meta, --max-active, reserved keys, CAS).
    // Checked before the generic patterns: guard messages quote user paths and
    // keys, which can contain words like "daemon", "vector" or "locked".
    if (auto guard = getWriteGuardHint(message)) {
        return *guard;
    }

    // Configuration key and file errors quote user key names (e.g. 'embeddings.model',
    // 'search.fts_tokenizer', 'daemon.auto_start') or config file paths (e.g. '/tmp/daemon.toml')
    // that contain words matched by generic subsystem heuristics below.
    const bool isConfigKeyError = (code == ErrorCode::NotFound || code == ErrorCode::FileNotFound ||
                                   code == ErrorCode::InvalidArgument) &&
                                  (message.find("Key '") != std::string_view::npos ||
                                   message.find("Configuration ") != std::string_view::npos ||
                                   message.find("configuration") != std::string_view::npos);
    if (isConfigKeyError) {
        if (code == ErrorCode::FileNotFound) {
            hint.hint = "Verify the file path exists and is accessible";
        } else if (code == ErrorCode::InvalidArgument) {
            hint.command =
                command.empty() ? "yams --help" : "yams " + std::string(command) + " --help";
        }
        return hint;
    }

    // Pattern-based hints (check message content first for specificity)
    if (message.find("fts5: syntax error") != std::string_view::npos ||
        message.find("FTS5 syntax error") != std::string_view::npos) {
        hint.hint = "Query contains FTS5 syntax characters; retry with -F/--literal-text";
        hint.command = "";
        return hint;
    }

    if (message.find("FTS5") != std::string_view::npos ||
        message.find("tokenize") != std::string_view::npos ||
        message.find("fts_") != std::string_view::npos) {
        hint.hint = "Full-text search index may be corrupted";
        hint.command = "yams doctor --fix";
        return hint;
    }

    if (message.find("embedding") != std::string_view::npos ||
        message.find("vector") != std::string_view::npos ||
        message.find("dimension mismatch") != std::string_view::npos) {
        hint.hint = "Embedding model or vector index issue detected";
        hint.command = "yams doctor";
        return hint;
    }

    if (message.find("daemon") != std::string_view::npos ||
        message.find("socket") != std::string_view::npos ||
        message.find("connection refused") != std::string_view::npos) {
        if (command == "daemon") {
            hint.hint = "Check daemon logs or run diagnostics";
            hint.command = "yams daemon doctor";
        } else {
            hint.hint = "Daemon connection issue detected";
            hint.command = "yams daemon start";
        }
        return hint;
    }

    if (message.find("constraint failed") != std::string_view::npos ||
        message.find("UNIQUE constraint") != std::string_view::npos) {
        hint.hint = "Database integrity issue detected";
        hint.command = "yams doctor --fix";
        return hint;
    }

    if (message.find("no such table") != std::string_view::npos ||
        message.find("table not found") != std::string_view::npos) {
        hint.hint = "Database schema may need repair or migration";
        hint.command = "yams doctor --fix";
        return hint;
    }

    if (message.find("locked") != std::string_view::npos ||
        message.find("SQLITE_BUSY") != std::string_view::npos ||
        message.find("database is locked") != std::string_view::npos) {
        hint.hint = "Database is locked by another process";
        hint.command = "yams daemon restart";
        return hint;
    }

    if (message.find("permission") != std::string_view::npos ||
        message.find("Permission denied") != std::string_view::npos ||
        message.find("EACCES") != std::string_view::npos) {
        hint.hint = "Check file/directory permissions";
        hint.command = "";
        return hint;
    }

    if (message.find("model") != std::string_view::npos &&
        (message.find("not found") != std::string_view::npos ||
         message.find("load") != std::string_view::npos)) {
        hint.hint = "Embedding model may need to be downloaded";
        hint.command = "yams model --download";
        return hint;
    }

    if (message.find("not initialized") != std::string_view::npos ||
        message.find("NotInitialized") != std::string_view::npos) {
        hint.hint = "YAMS data directory not initialized";
        hint.command = "yams init";
        return hint;
    }

    // Error code-based hints (fallback)
    switch (code) {
        case ErrorCode::NotInitialized:
            hint.hint = "YAMS not initialized";
            hint.command = "yams init";
            break;

        case ErrorCode::FileNotFound:
            hint.hint = "Verify the file path exists and is accessible";
            break;

        case ErrorCode::PermissionDenied:
            hint.hint = "Check file/directory permissions";
            break;

        case ErrorCode::DatabaseError:
            hint.hint = "Run diagnostics to check database health";
            hint.command = "yams doctor";
            break;

        case ErrorCode::NetworkError:
            hint.hint = "Check network connectivity and try again";
            break;

        case ErrorCode::Timeout:
            hint.hint = std::string(kDaemonLoadMessage);
            break;

        case ErrorCode::ResourceExhausted:
            hint.hint = "System resources exhausted; try reducing batch size";
            break;

        case ErrorCode::InvalidArgument:
            // The message already says what was wrong; point at the usage only.
            hint.command = command.empty()
                               ? "yams --help"
                               : std::string("yams ") + std::string(command) + " --help";
            break;

        case ErrorCode::CorruptedData:
        case ErrorCode::DataCorruption:
            hint.hint = "Data corruption detected; run repair";
            hint.command = "yams doctor --fix";
            break;

        case ErrorCode::StorageFull:
            hint.hint = "Disk space is low; free up space or change data directory";
            break;

        default:
            // No specific hint available
            break;
    }

    return hint;
}

inline bool isDaemonConnectionError(ErrorCode code, std::string_view message) {
    (void)code;
    if (yams::daemon::parseIpcFailureKind(message))
        return true;
    if (message.find("daemon") != std::string_view::npos ||
        message.find("socket") != std::string_view::npos ||
        message.find("connection refused") != std::string_view::npos ||
        message.find("Connection closed") != std::string_view::npos ||
        message.find("ECONNREFUSED") != std::string_view::npos ||
        message.find("ECONNRESET") != std::string_view::npos ||
        message.find("Broken pipe") != std::string_view::npos ||
        message.find("Read failed") != std::string_view::npos ||
        message.find("read header failed") != std::string_view::npos ||
        message.find("read payload failed") != std::string_view::npos) {
        return true;
    }
    return false;
}

/**
 * Format an error message with an actionable hint.
 *
 * @param code The ErrorCode enum value
 * @param message The error message
 * @param command The command that was executing (for context)
 * @return Formatted error message with hint
 */
inline std::string formatErrorWithHint(ErrorCode code, std::string_view message,
                                       std::string_view command = "") {
    auto hint = getErrorHint(code, message, command);

    // One format for every command: "error: <message>", then optional lines
    // "hint: <advice> (`<command>`)" and "see: <link>".
    std::string result = "error: " + std::string(message);
    if (!hint.hint.empty()) {
        result += "\nhint: " + hint.hint;
        if (!hint.command.empty())
            result += " (`" + hint.command + "`)";
    } else if (!hint.command.empty()) {
        result += "\nhint: run `" + hint.command + "`";
    }
    if (!hint.docLink.empty())
        result += "\nsee: " + hint.docLink;
    if (!hint.errorClass.empty())
        result += "\nclass: " + hint.errorClass;
    return result;
}

/**
 * Check if an error should suggest running 'yams init'.
 */
inline bool shouldSuggestInit(ErrorCode code, std::string_view message) {
    if (code == ErrorCode::NotInitialized) {
        return true;
    }
    if (message.find("not initialized") != std::string_view::npos ||
        message.find("no such table") != std::string_view::npos ||
        message.find("database not found") != std::string_view::npos) {
        return true;
    }
    return false;
}

/**
 * Check if an error should suggest running 'yams doctor'.
 */
inline bool shouldSuggestDoctor(ErrorCode code, std::string_view message) {
    if (code == ErrorCode::DatabaseError || code == ErrorCode::CorruptedData ||
        code == ErrorCode::DataCorruption) {
        return true;
    }
    if (message.find("FTS5") != std::string_view::npos ||
        message.find("constraint") != std::string_view::npos ||
        message.find("integrity") != std::string_view::npos ||
        message.find("embedding") != std::string_view::npos) {
        return true;
    }
    return false;
}

} // namespace yams::cli
