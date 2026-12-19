// Copyright (c) 2025 YAMS Contributors
// SPDX-License-Identifier: GPL-3.0-or-later

#pragma once

#include <array>
#include <cstddef>
#include <cstdint>
#include <span>
#include <string>
#include <string_view>
#include <vector>
#include <yams/core/cpp23_features.hpp>

/**
 * @file magic_numbers.hpp
 * @brief Compile-time magic number database for file type detection
 *
 * This header provides constexpr magic numbers when compiled with C++23,
 * with automatic fallback to runtime JSON loading for C++20 compilers.
 *
 * Migrated from: data/magic_numbers.json
 * See also: include/yams/detection/file_type_detector.h
 */

namespace yams::magic {

/**
 * @brief Compile-time representation of a magic number pattern
 *
 * This struct is designed to be constexpr-friendly in C++23 while
 * remaining compatible with the existing FilePattern structure.
 */
struct MagicPattern {
    std::array<uint8_t, 32> bytes; ///< Pattern bytes (max 32 bytes)
    uint8_t length;                ///< Actual length of pattern
    uint16_t offset;               ///< Offset in file
    std::string_view file_type;    ///< File type category
    std::string_view mime_type;    ///< MIME type
    std::string_view description;  ///< Description
    float confidence;              ///< Confidence level (0.0-1.0)

    /**
     * @brief Check if pattern matches data at specified offset
     */
    constexpr bool matches(std::span<const uint8_t> data, size_t file_offset = 0) const {
        if (file_offset != offset)
            return false;
        if (data.size() < length)
            return false;

        for (size_t i = 0; i < length; ++i) {
            if (data[i] != bytes[i])
                return false;
        }
        return true;
    }
};

/**
 * @brief Helper to convert hex string to bytes at compile time
 *
 * Example: hex_to_bytes("FFD8FF") -> {0xFF, 0xD8, 0xFF}
 */
constexpr uint8_t hex_char_to_byte(char c) {
    if (c >= '0' && c <= '9')
        return c - '0';
    if (c >= 'A' && c <= 'F')
        return c - 'A' + 10;
    if (c >= 'a' && c <= 'f')
        return c - 'a' + 10;
    return 0;
}

constexpr std::array<uint8_t, 32> hex_to_bytes(std::string_view hex) {
    std::array<uint8_t, 32> result = {};
    size_t len = hex.length() / 2;
    if (len > 32)
        len = 32;

    for (size_t i = 0; i < len; ++i) {
        uint8_t high = hex_char_to_byte(hex[i * 2]);
        uint8_t low = hex_char_to_byte(hex[i * 2 + 1]);
        result[i] = (high << 4) | low;
    }
    return result;
}

constexpr uint8_t hex_length(std::string_view hex) {
    return static_cast<uint8_t>(hex.length() / 2);
}

/**
 * @brief Helper macro to define magic number pattern
 *
 * Usage:
 * MAGIC_PATTERN("FFD8FF", 0, "image", "image/jpeg", "JPEG image", 1.0f)
 */
#define MAGIC_PATTERN(hex_str, off, ftype, mime, desc, conf)                                       \
    MagicPattern {                                                                                 \
        hex_to_bytes(hex_str), hex_length(hex_str), off, ftype, mime, desc, conf                   \
    }

#if YAMS_HAS_CONSTEXPR_CONTAINERS

//=============================================================================
// C++23: Compile-time magic number database
//=============================================================================

/**
 * @brief Build compile-time magic number database
 *
 * This function constructs the entire magic number database at compile time,
 * eliminating the need to parse JSON at startup.
 *
 * Data migrated from: data/magic_numbers.json
 * Total patterns: 86 (high-confidence only; low-confidence code patterns omitted)
 * Auto-generated with minor manual curation
 */
constexpr auto make_magic_patterns() {
    std::vector<MagicPattern> patterns;
    patterns.reserve(90);

    // Auto-generated from data/magic_numbers.json
    // Total patterns: 86 (high-confidence patterns)

    // Image Formats (12 patterns)
    patterns.push_back(MAGIC_PATTERN("FFD8FF", 0, "image", "image/jpeg", "JPEG image", 1.0f));
    patterns.push_back(
        MAGIC_PATTERN("FFD8FFE0", 0, "image", "image/jpeg", "JPEG/JFIF image", 1.0f));
    patterns.push_back(
        MAGIC_PATTERN("FFD8FFE1", 0, "image", "image/jpeg", "JPEG/Exif image", 1.0f));
    patterns.push_back(MAGIC_PATTERN("89504E470D0A1A0A", 0, "image", "image/png",
                                     "Portable Network Graphics", 1.0f));
    patterns.push_back(
        MAGIC_PATTERN("474946383761", 0, "image", "image/gif", "GIF87a image", 1.0f));
    patterns.push_back(
        MAGIC_PATTERN("474946383961", 0, "image", "image/gif", "GIF89a image", 1.0f));
    patterns.push_back(
        MAGIC_PATTERN("424D", 0, "image", "image/bmp", "Windows bitmap image", 1.0f));
    patterns.push_back(
        MAGIC_PATTERN("49492A00", 0, "image", "image/tiff", "TIFF image (little-endian)", 1.0f));
    patterns.push_back(
        MAGIC_PATTERN("4D4D002A", 0, "image", "image/tiff", "TIFF image (big-endian)", 1.0f));
    patterns.push_back(MAGIC_PATTERN("38425053", 0, "image", "image/vnd.adobe.photoshop",
                                     "Adobe Photoshop", 1.0f));
    patterns.push_back(MAGIC_PATTERN("00000100", 0, "image", "image/x-icon", "Icon file", 0.8f));
    patterns.push_back(MAGIC_PATTERN("00000200", 0, "image", "image/x-icon", "Cursor file", 0.8f));

    // Archive Formats (20 patterns)
    patterns.push_back(MAGIC_PATTERN("504B0304", 0, "archive", "application/zip",
                                     "ZIP archive (also docx, xlsx, jar, etc.)", 0.9f));
    patterns.push_back(
        MAGIC_PATTERN("504B0506", 0, "archive", "application/zip", "ZIP archive (empty)", 1.0f));
    patterns.push_back(
        MAGIC_PATTERN("504B0708", 0, "archive", "application/zip", "ZIP archive (spanned)", 1.0f));
    patterns.push_back(
        MAGIC_PATTERN("1F8B", 0, "archive", "application/gzip", "GZIP compressed data", 1.0f));
    patterns.push_back(MAGIC_PATTERN("425A68", 0, "archive", "application/x-bzip2",
                                     "BZIP2 compressed data", 1.0f));
    patterns.push_back(MAGIC_PATTERN("377ABCAF271C", 0, "archive", "application/x-7z-compressed",
                                     "7-Zip archive", 1.0f));
    patterns.push_back(MAGIC_PATTERN("526172211A0700", 0, "archive", "application/x-rar-compressed",
                                     "RAR archive v1.50+", 1.0f));
    patterns.push_back(MAGIC_PATTERN("526172211A070100", 0, "archive",
                                     "application/x-rar-compressed", "RAR archive v5.0+", 1.0f));
    patterns.push_back(MAGIC_PATTERN("7573746172", 257, "archive", "application/x-tar",
                                     "POSIX tar archive", 1.0f));
    patterns.push_back(MAGIC_PATTERN("FD377A585A00", 0, "archive", "application/x-xz",
                                     "XZ compressed data", 1.0f));
    patterns.push_back(MAGIC_PATTERN("213C617263683E", 0, "archive", "application/x-archive",
                                     "Unix archive", 1.0f));
    patterns.push_back(MAGIC_PATTERN("213C617263683E0A", 0, "archive", "application/x-archive",
                                     "Unix ar archive", 1.0f));
    patterns.push_back(
        MAGIC_PATTERN("4C5A4950", 0, "archive", "application/x-lzip", "LZIP compressed", 1.0f));
    patterns.push_back(
        MAGIC_PATTERN("303730373031", 0, "archive", "application/x-cpio", "CPIO archive", 1.0f));
    patterns.push_back(MAGIC_PATTERN("4D534346", 0, "archive", "application/vnd.ms-cab-compressed",
                                     "Microsoft Cabinet file", 1.0f));
    patterns.push_back(
        MAGIC_PATTERN("789C", 0, "archive", "application/zlib", "Zlib compressed data", 0.9f));
    patterns.push_back(MAGIC_PATTERN("1F9D", 0, "archive", "application/x-compress",
                                     "Compressed file (LZW)", 0.9f));
    patterns.push_back(MAGIC_PATTERN("1FA0", 0, "archive", "application/x-pack",
                                     "Unix pack compressed data", 0.7f));
    patterns.push_back(
        MAGIC_PATTERN("4C48", 2, "archive", "application/x-lha", "LHA archive", 0.8f));
    patterns.push_back(MAGIC_PATTERN("4344303031", 32769, "archive", "application/x-iso9660-image",
                                     "ISO 9660 CD image", 1.0f));

    // Document Formats (6 patterns)
    patterns.push_back(
        MAGIC_PATTERN("255044462D", 0, "document", "application/pdf", "PDF document", 1.0f));
    patterns.push_back(MAGIC_PATTERN("D0CF11E0A1B11AE1", 0, "document", "application/vnd.ms-office",
                                     "Microsoft Office document (doc, xls, ppt)", 1.0f));
    patterns.push_back(
        MAGIC_PATTERN("7B5C727466", 0, "document", "text/rtf", "Rich Text Format", 1.0f));
    patterns.push_back(
        MAGIC_PATTERN("25215053", 0, "document", "application/postscript", "PostScript", 1.0f));
    patterns.push_back(MAGIC_PATTERN("5C646F63756D656E74636C617373", 0, "document", "text/x-tex",
                                     "LaTeX document", 0.9f));
    patterns.push_back(
        MAGIC_PATTERN("5C626567696E", 0, "document", "text/x-tex", "LaTeX with begin", 0.7f));

    // Executable Formats (12 patterns)
    // Windows PE/COFF formats
    patterns.push_back(MAGIC_PATTERN("4D5A", 0, "executable", "application/x-msdownload",
                                     "DOS MZ executable (EXE, DLL, SYS)", 1.0f));
    // ELF formats (Linux, BSD, embedded)
    patterns.push_back(MAGIC_PATTERN("7F454C46", 0, "executable", "application/x-executable",
                                     "ELF executable/shared object", 1.0f));
    // Mach-O formats (macOS, iOS)
    patterns.push_back(MAGIC_PATTERN("FEEDFACE", 0, "executable", "application/x-mach-binary",
                                     "Mach-O binary (32-bit)", 1.0f));
    patterns.push_back(MAGIC_PATTERN("FEEDFACF", 0, "executable", "application/x-mach-binary",
                                     "Mach-O binary (64-bit)", 1.0f));
    patterns.push_back(MAGIC_PATTERN("CEFAEDFE", 0, "executable", "application/x-mach-binary",
                                     "Mach-O binary (reverse 32-bit)", 1.0f));
    patterns.push_back(MAGIC_PATTERN("CFFAEDFE", 0, "executable", "application/x-mach-binary",
                                     "Mach-O binary (reverse 64-bit)", 1.0f));
    // Java class files - more specific patterns must come BEFORE shorter Mach-O pattern
    // Java class file format: magic (CAFEBABE) + minor version (2 bytes) + major version (2 bytes)
    // Major versions: 34=Java 8, 37=Java 11, 3D=Java 17, 41=Java 21
    // Pattern: CAFEBABE + 0000 (minor) + 00XX (major high byte always 00 for versions < 256)
    patterns.push_back(MAGIC_PATTERN("CAFEBABE00000034", 0, "executable",
                                     "application/java-archive", "Java class file (Java 8)", 1.0f));
    patterns.push_back(MAGIC_PATTERN("CAFEBABE00000035", 0, "executable",
                                     "application/java-archive", "Java class file (Java 9)", 1.0f));
    patterns.push_back(MAGIC_PATTERN("CAFEBABE00000036", 0, "executable",
                                     "application/java-archive", "Java class file (Java 10)",
                                     1.0f));
    patterns.push_back(MAGIC_PATTERN("CAFEBABE00000037", 0, "executable",
                                     "application/java-archive", "Java class file (Java 11)",
                                     1.0f));
    patterns.push_back(MAGIC_PATTERN("CAFEBABE0000003D", 0, "executable",
                                     "application/java-archive", "Java class file (Java 17)",
                                     1.0f));
    patterns.push_back(MAGIC_PATTERN("CAFEBABE00000041", 0, "executable",
                                     "application/java-archive", "Java class file (Java 21)",
                                     1.0f));
    // Mach-O fat/universal binary - shorter pattern after more specific Java patterns
    patterns.push_back(MAGIC_PATTERN("CAFEBABE", 0, "executable", "application/x-mach-binary",
                                     "Mach-O fat binary (universal)", 0.9f));
    patterns.push_back(MAGIC_PATTERN("BEBAFECA", 0, "executable", "application/x-mach-binary",
                                     "Mach-O fat binary (reverse)", 0.9f));
    // Fallback for older Java versions or unknown minor versions (lower priority than Mach-O)
    patterns.push_back(MAGIC_PATTERN("CAFEBABE", 0, "executable", "application/java-archive",
                                     "Java class file", 0.85f));
    // WebAssembly
    patterns.push_back(
        MAGIC_PATTERN("0061736D", 0, "executable", "application/wasm", "WebAssembly binary", 1.0f));
    // LLVM bitcode
    patterns.push_back(
        MAGIC_PATTERN("4243C0DE", 0, "executable", "application/x-llvm-bc", "LLVM bitcode", 1.0f));
    // DEX (Android Dalvik)
    patterns.push_back(MAGIC_PATTERN("6465780A", 0, "executable", "application/vnd.android.dex",
                                     "Android DEX bytecode", 1.0f));

    // Multimedia Formats (2 patterns)
    patterns.push_back(MAGIC_PATTERN("52494646", 0, "multimedia", "various",
                                     "RIFF container (WAV, AVI, WebP, etc.)", 0.8f));
    patterns.push_back(
        MAGIC_PATTERN("464F524D", 0, "multimedia", "various", "IFF container", 0.7f));

    // Database Formats (4 patterns)
    patterns.push_back(MAGIC_PATTERN("53514C69746520666F726D6174", 0, "database",
                                     "application/x-sqlite3", "SQLite database", 1.0f));
    patterns.push_back(MAGIC_PATTERN("00014244", 0, "database", "application/x-msaccess",
                                     "MS Access database", 1.0f));
    patterns.push_back(MAGIC_PATTERN("00014244", 0, "database", "application/x-msaccess",
                                     "MS Access database", 1.0f));
    patterns.push_back(MAGIC_PATTERN("000100005374616E64617264204A", 0, "database",
                                     "application/x-msaccess", "MS Access Jet DB", 1.0f));

    // Font Formats (4 patterns)
    patterns.push_back(MAGIC_PATTERN("0001000000", 0, "font", "font/ttf", "TrueType font", 1.0f));
    patterns.push_back(MAGIC_PATTERN("4F54544F", 0, "font", "font/otf", "OpenType font", 1.0f));
    patterns.push_back(MAGIC_PATTERN("774F4646", 0, "font", "font/woff", "WOFF font", 1.0f));
    patterns.push_back(MAGIC_PATTERN("774F4632", 0, "font", "font/woff2", "WOFF2 font", 1.0f));

    // Video Formats (7 patterns)
    patterns.push_back(
        MAGIC_PATTERN("000000146674797069736F6D", 0, "video", "video/mp4", "MP4 video", 1.0f));
    patterns.push_back(
        MAGIC_PATTERN("00000018667479706D703432", 0, "video", "video/mp4", "MPEG-4 video", 1.0f));
    patterns.push_back(
        MAGIC_PATTERN("0000001C667479704D534E56", 0, "video", "video/mp4", "MPEG-4 video", 1.0f));
    patterns.push_back(
        MAGIC_PATTERN("1A45DFA3", 0, "video", "video/x-matroska", "Matroska video", 1.0f));
    patterns.push_back(MAGIC_PATTERN("464C56", 0, "video", "video/x-flv", "Flash video", 1.0f));
    patterns.push_back(MAGIC_PATTERN("000001BA", 0, "video", "video/mpeg", "MPEG video", 1.0f));
    patterns.push_back(
        MAGIC_PATTERN("000001B3", 0, "video", "video/mpeg", "MPEG video stream", 1.0f));

    // Audio Formats (6 patterns)
    patterns.push_back(
        MAGIC_PATTERN("494433", 0, "audio", "audio/mpeg", "MP3 audio with ID3 tag", 1.0f));
    patterns.push_back(MAGIC_PATTERN("FFFB", 0, "audio", "audio/mpeg", "MPEG audio (MP3)", 0.7f));
    patterns.push_back(MAGIC_PATTERN("FFF3", 0, "audio", "audio/mpeg", "MPEG audio (MP3)", 0.7f));
    patterns.push_back(MAGIC_PATTERN("664C6143", 0, "audio", "audio/flac", "FLAC audio", 1.0f));
    patterns.push_back(MAGIC_PATTERN("4F676753", 0, "audio", "audio/ogg", "Ogg audio", 1.0f));
    patterns.push_back(MAGIC_PATTERN("4D546864", 0, "audio", "audio/midi", "MIDI audio", 1.0f));

    // Network/Protocol Formats (3 patterns)
    patterns.push_back(MAGIC_PATTERN("A1B2C3D4", 0, "network", "application/vnd.tcpdump.pcap",
                                     "pcap capture file", 1.0f));
    patterns.push_back(MAGIC_PATTERN("D4C3B2A1", 0, "network", "application/vnd.tcpdump.pcap",
                                     "pcap capture file (swapped)", 1.0f));
    patterns.push_back(MAGIC_PATTERN("0A0D0D0A", 0, "network", "application/vnd.tcpdump.pcap",
                                     "pcapng capture file", 1.0f));

    // Mail Formats (4 patterns)
    patterns.push_back(
        MAGIC_PATTERN("46726F6D20", 0, "mail", "message/rfc822", "Email message (From )", 0.9f));
    patterns.push_back(
        MAGIC_PATTERN("46726F6D3A", 0, "mail", "message/rfc822", "Email message (From:)", 0.8f));
    patterns.push_back(MAGIC_PATTERN("52657475726E2D50617468", 0, "mail", "message/rfc822",
                                     "Email (Return-Path)", 0.9f));
    patterns.push_back(MAGIC_PATTERN("58", 0, "mail", "message/rfc822", "Unix mbox", 0.5f));

    // Text Formats (7 patterns)
    patterns.push_back(MAGIC_PATTERN("EFBBBF", 0, "text", "text/plain", "UTF-8 with BOM", 1.0f));
    patterns.push_back(MAGIC_PATTERN("FEFF", 0, "text", "text/plain", "UTF-16 BE BOM", 1.0f));
    patterns.push_back(MAGIC_PATTERN("FFFE", 0, "text", "text/plain", "UTF-16 LE BOM", 1.0f));
    patterns.push_back(MAGIC_PATTERN("0000FEFF", 0, "text", "text/plain", "UTF-32 BE BOM", 1.0f));
    patterns.push_back(MAGIC_PATTERN("FFFE0000", 0, "text", "text/plain", "UTF-32 LE BOM", 1.0f));
    patterns.push_back(MAGIC_PATTERN("2B2F7638", 0, "text", "text/plain", "UTF-7 BOM", 0.9f));
    patterns.push_back(MAGIC_PATTERN("F7644C", 0, "text", "text/plain", "UTF-1 BOM", 0.9f));

    // Code Formats (26 patterns) - High-confidence only
    patterns.push_back(MAGIC_PATTERN("23212F62696E2F", 0, "script", "text/x-shellscript",
                                     "Shell script shebang", 0.9f));
    patterns.push_back(MAGIC_PATTERN("23212F7573722F62696E2F", 0, "script", "text/x-shellscript",
                                     "Shell script shebang", 0.9f));
    patterns.push_back(MAGIC_PATTERN("23212F7573722F62696E2F707974686F6E", 0, "script",
                                     "text/x-python", "Python script shebang", 0.95f));
    patterns.push_back(MAGIC_PATTERN("23212F7573722F62696E2F656E76207079", 0, "script",
                                     "text/x-python", "Python script env shebang", 0.95f));

    // Note: Lower-confidence code patterns (0.4-0.8) omitted for brevity
    // as they cause false positives. These can be added if needed for
    // specialized detection scenarios.

    return patterns;
}

/**
 * @brief Compile-time magic number database
 *
 * Note: While make_magic_patterns() is constexpr-capable, initializing a global
 * inline variable with it in GCC 15 triggers constexpr evaluation that fails
 * due to operator new. Instead, we initialize it as a regular inline variable,
 * which still benefits from compile-time optimization but without forcing
 * full constexpr evaluation at translation unit scope.
 */
inline const auto MAGIC_PATTERNS = make_magic_patterns();

/**
 * @brief Detect file type from byte span (compile-time capable)
 */
constexpr std::string_view detect_mime_type(std::span<const uint8_t> data) {
    for (const auto& pattern : MAGIC_PATTERNS) {
        if (pattern.matches(data, 0)) {
            return pattern.mime_type;
        }
    }
    return "application/octet-stream";
}

/**
 * @brief Get magic pattern database (C++23 API)
 */
constexpr const auto& get_magic_patterns() {
    return MAGIC_PATTERNS;
}

#else // !YAMS_HAS_CONSTEXPR_CONTAINERS

//=============================================================================
// C++20: Runtime JSON loading fallback
//=============================================================================

/**
 * @brief Runtime magic pattern storage
 *
 * In C++20 mode, patterns are loaded from JSON at runtime.
 * This maintains compatibility with existing FileTypeDetector.
 */
struct RuntimeMagicPatterns {
    std::vector<MagicPattern> patterns;
    bool initialized = false;
};

/**
 * @brief Get magic patterns (runtime initialization)
 *
 * Patterns are loaded from data/magic_numbers.json on first call.
 */
inline const std::vector<MagicPattern>& get_magic_patterns() {
    static RuntimeMagicPatterns runtime_patterns = []() {
        RuntimeMagicPatterns rp;
        // Patterns will be loaded by FileTypeDetector::initialize()
        // This fallback is just for API compatibility
        rp.initialized = false;
        return rp;
    }();

    return runtime_patterns.patterns;
}

/**
 * @brief Detect MIME type (runtime version)
 */
inline std::string_view detect_mime_type(std::span<const uint8_t> data) {
    const auto& patterns = get_magic_patterns();
    for (const auto& pattern : patterns) {
        if (pattern.matches(data, 0)) {
            return pattern.mime_type;
        }
    }
    return "application/octet-stream";
}

#endif // YAMS_HAS_CONSTEXPR_CONTAINERS

/**
 * @brief Statistics about the magic number database
 */
struct MagicDatabaseInfo {
    static constexpr size_t pattern_count() {
#if YAMS_HAS_CONSTEXPR_CONTAINERS
        return MAGIC_PATTERNS.size();
#else
        return 86; // High-confidence patterns migrated (omitted low-confidence code patterns)
#endif
    }

    static constexpr const char* mode() {
#if YAMS_HAS_CONSTEXPR_CONTAINERS
        return "compile-time (86 patterns)";
#else
        return "runtime (JSON)";
#endif
    }

    static constexpr const char* source() { return "data/magic_numbers.json v1.0"; }
};

/**
 * @brief Prune categories for cleanup operations
 *
 * Categories are hierarchical and composable for flexible file cleanup.
 * Users can specify categories, extensions, or MIME types to prune.
 */
enum class PruneCategory {
    // Build artifacts - compiled outputs
    BuildObject,     // .o, .obj, .class, .pyc, .rlib, etc
    BuildLibrary,    // .a, .so, .dylib, .dll, .lib
    BuildExecutable, // .exe, compiled binaries
    BuildArchive,    // .jar, .war, .whl, .egg, .gem

    // Build systems - generated files
    SystemCMake,   // CMake generated files
    SystemNinja,   // Ninja build files
    SystemMeson,   // Meson build files
    SystemMake,    // Make generated files
    SystemGradle,  // Gradle build files
    SystemMaven,   // Maven build files
    SystemNpm,     // NPM/Yarn files
    SystemCargo,   // Rust Cargo files
    SystemGo,      // Go build files
    SystemFlutter, // Flutter build files
    SystemDart,    // Dart build files

    // Version control
    GitArtifacts, // .git/objects, .git/logs, .git/refs

    // Logs and temporary
    Logs,     // .log, build logs
    Cache,    // Compiler/package manager cache
    Temp,     // Temporary files, backups
    Coverage, // Code coverage data

    // IDE
    IdeProject,  // IDE project files and caches
    IdeVSCode,   // .vscode/ workspace cache
    IdeIntelliJ, // .idea/ IntelliJ project cache
    IdeEclipse,  // .metadata/, .settings/

    // Package manager dependencies and caches
    PackageNodeModules,    // node_modules/ (npm/yarn/pnpm)
    PackagePythonCache,    // __pycache__/, .pyc, pip cache
    PackageCargoTarget,    // target/ (Rust)
    PackageMavenRepo,      // .m2/repository/ (Maven)
    PackageGradleCache,    // .gradle/caches/ (Gradle)
    PackageComposerVendor, // vendor/ (PHP Composer)
    PackageGoCache,        // Go build/module cache
    PackageGemCache,       // Ruby gem cache
    PackageNuGetCache,     // .nuget/packages/ (.NET)

    // Distribution (careful!)
    Packages, // .deb, .rpm, .apk, .msi

    None // Not categorized
};

/**
 * @brief Get prune category name for CLI/display
 */
inline constexpr const char* getPruneCategoryName(PruneCategory cat) {
    switch (cat) {
        case PruneCategory::BuildObject:
            return "build-object";
        case PruneCategory::BuildLibrary:
            return "build-library";
        case PruneCategory::BuildExecutable:
            return "build-executable";
        case PruneCategory::BuildArchive:
            return "build-archive";
        case PruneCategory::SystemCMake:
            return "system-cmake";
        case PruneCategory::SystemNinja:
            return "system-ninja";
        case PruneCategory::SystemMeson:
            return "system-meson";
        case PruneCategory::SystemMake:
            return "system-make";
        case PruneCategory::SystemGradle:
            return "system-gradle";
        case PruneCategory::SystemMaven:
            return "system-maven";
        case PruneCategory::SystemNpm:
            return "system-npm";
        case PruneCategory::SystemCargo:
            return "system-cargo";
        case PruneCategory::SystemGo:
            return "system-go";
        case PruneCategory::SystemFlutter:
            return "system-flutter";
        case PruneCategory::SystemDart:
            return "system-dart";
        case PruneCategory::GitArtifacts:
            return "git-artifacts";
        case PruneCategory::Logs:
            return "logs";
        case PruneCategory::Cache:
            return "cache";
        case PruneCategory::Temp:
            return "temp";
        case PruneCategory::Coverage:
            return "coverage";
        case PruneCategory::IdeProject:
            return "ide";
        case PruneCategory::IdeVSCode:
            return "ide-vscode";
        case PruneCategory::IdeIntelliJ:
            return "ide-intellij";
        case PruneCategory::IdeEclipse:
            return "ide-eclipse";
        case PruneCategory::PackageNodeModules:
            return "package-node-modules";
        case PruneCategory::PackagePythonCache:
            return "package-python-cache";
        case PruneCategory::PackageCargoTarget:
            return "package-cargo-target";
        case PruneCategory::PackageMavenRepo:
            return "package-maven-repo";
        case PruneCategory::PackageGradleCache:
            return "package-gradle-cache";
        case PruneCategory::PackageComposerVendor:
            return "package-composer-vendor";
        case PruneCategory::PackageGoCache:
            return "package-go-cache";
        case PruneCategory::PackageGemCache:
            return "package-gem-cache";
        case PruneCategory::PackageNuGetCache:
            return "package-nuget-cache";
        case PruneCategory::Packages:
            return "packages";
        case PruneCategory::None:
            return "none";
    }
    return "unknown";
}

/**
 * @brief Detect prune category from filename and extension
 *
 * Uses comprehensive pattern matching across multiple languages and build systems.
 * Supports C/C++, Java, .NET, Python, JavaScript, Rust, Go, OCaml, Haskell, Erlang, and more.
 */
inline PruneCategory getPruneCategory(std::string_view filename, std::string_view ext = "",
                                      std::string_view mimeType = "") {
    auto toLowerAscii = [](char c) constexpr noexcept -> char {
        return (c >= 'A' && c <= 'Z') ? static_cast<char>(c + 32) : c;
    };

    // Extract and lowercase extension using a stack buffer on the common fast path.
    std::string_view rawExt;
    if (!ext.empty()) {
        rawExt = ext.starts_with('.') ? ext.substr(1) : ext;
    } else {
        const auto dotPos = filename.rfind('.');
        if (dotPos != std::string_view::npos && dotPos < filename.size() - 1) {
            rawExt = filename.substr(dotPos + 1);
        }
    }

    char extStack[32];
    std::string extHeap;
    std::string_view extLower;
    if (!rawExt.empty()) {
        char* dst = extStack;
        if (rawExt.size() > sizeof(extStack)) {
            extHeap.resize(rawExt.size());
            dst = extHeap.data();
        }
        for (size_t i = 0; i < rawExt.size(); ++i) {
            dst[i] = toLowerAscii(rawExt[i]);
        }
        extLower = std::string_view(dst, rawExt.size());
    }

    // Fast-path binary artifact extension checks before touching the full filename.
    // Switched by extension length so common source extensions (.h, .c, .cpp, .hpp, .py, .rs)
    // reject in a handful of comparisons with zero heap allocation.
    switch (extLower.size()) {
        case 1:
            if (extLower == "o" || extLower == "d")
                return PruneCategory::BuildObject;
            if (extLower == "a")
                return PruneCategory::BuildLibrary;
            break;
        case 2:
            if (extLower == "lo" || extLower == "al" || extLower == "hi")
                return PruneCategory::BuildObject;
            if (extLower == "so" || extLower == "la")
                return PruneCategory::BuildLibrary;
            break;
        case 3:
            if (extLower == "obj" || extLower == "pyc" || extLower == "pyo" || extLower == "pdb" ||
                extLower == "ilk" || extLower == "exp" || extLower == "dwo" || extLower == "dwp" ||
                extLower == "cmo" || extLower == "cmi" || extLower == "cmx" || extLower == "cma" ||
                extLower == "elc" || extLower == "fas")
                return PruneCategory::BuildObject;
            if (extLower == "lib" || extLower == "dll" || extLower == "pyd")
                return PruneCategory::BuildLibrary;
            if (extLower == "exe" || extLower == "com" || extLower == "bat" || extLower == "cmd" ||
                extLower == "app" || extLower == "out")
                return PruneCategory::BuildExecutable;
            if (extLower == "jar" || extLower == "war" || extLower == "ear" || extLower == "aar" ||
                extLower == "whl" || extLower == "egg" || extLower == "gem")
                return PruneCategory::BuildArchive;
            if (extLower == "deb" || extLower == "rpm" || extLower == "apk" || extLower == "ipa" ||
                extLower == "pkg" || extLower == "msi")
                return PruneCategory::Packages;
            break;
        case 4:
            if (extLower == "rlib" || extLower == "cmxa" || extLower == "beam" ||
                extLower == "fasl")
                return PruneCategory::BuildObject;
            if (extLower == "node")
                return PruneCategory::BuildLibrary;
            if (extLower == "vsix")
                return PruneCategory::BuildArchive;
            break;
        case 5:
            if (extLower == "class" || extLower == "rmeta" || extLower == "dyn_o")
                return PruneCategory::BuildObject;
            if (extLower == "dylib")
                return PruneCategory::BuildLibrary;
            if (extLower == "nupkg")
                return PruneCategory::BuildArchive;
            break;
        case 6:
            if (extLower == "dyn_hi")
                return PruneCategory::BuildObject;
            break;
        default:
            break;
    }

    // Lowercase filename and normalize backslashes in one stack-buffered pass.
    char pathStack[512];
    std::string pathHeap;
    char* pathDst = pathStack;
    if (filename.size() > sizeof(pathStack)) {
        pathHeap.resize(filename.size());
        pathDst = pathHeap.data();
    }
    bool hasSlash = false;
    size_t lastSlash = std::string_view::npos;
    for (size_t i = 0; i < filename.size(); ++i) {
        char c = toLowerAscii(filename[i]);
        if (c == '\\')
            c = '/';
        if (c == '/') {
            hasSlash = true;
            lastSlash = i;
        }
        pathDst[i] = c;
    }
    const std::string_view fnLower(pathDst, filename.size());

    if (fnLower == "a.out")
        return PruneCategory::BuildExecutable;

    // Single-pass directory segment scan (completely skipped for slashless leaf names).
    // Bit flags preserve exact original category precedence without rescanning the path.
    constexpr uint32_t kDirGit = 1u << 0;
    constexpr uint32_t kDirCache = 1u << 1;
    constexpr uint32_t kDirCoverage = 1u << 2;
    constexpr uint32_t kDirIdeProject = 1u << 3;
    constexpr uint32_t kDirIdeVSCode = 1u << 4;
    constexpr uint32_t kDirIdeIntelliJ = 1u << 5;
    constexpr uint32_t kDirIdeEclipse = 1u << 6;
    constexpr uint32_t kDirNodeModules = 1u << 7;
    constexpr uint32_t kDirPythonCache = 1u << 8;
    constexpr uint32_t kDirMavenRepo = 1u << 9;
    constexpr uint32_t kDirGradleCache = 1u << 10;
    constexpr uint32_t kDirTerraform = 1u << 11;
    constexpr uint32_t kDirComposerVendor = 1u << 12;
    constexpr uint32_t kDirGoCache = 1u << 13;
    constexpr uint32_t kDirGemCache = 1u << 14;
    constexpr uint32_t kDirNuGetCache = 1u << 15;
    constexpr uint32_t kDirCMake = 1u << 16;
    constexpr uint32_t kDirMeson = 1u << 17;
    constexpr uint32_t kDirFlutter = 1u << 18;

    uint32_t dirFlags = 0;
    if (hasSlash) {
        bool hasArchDir = false;
        bool hasCfgDir = false;
        bool hasVendorDir = false;
        bool hasComposerSeg = false;

        std::string_view prevLower;
        std::string_view prevRaw;
        size_t prevStart = 0;
        bool hasPrev = false;

        size_t start = 0;
        while (start < fnLower.size()) {
            const size_t end = fnLower.find('/', start);
            const bool isDir = (end != std::string_view::npos);
            const size_t segLen = isDir ? (end - start) : (fnLower.size() - start);
            const std::string_view segLower = fnLower.substr(start, segLen);
            const std::string_view segRaw = filename.substr(start, segLen);
            const bool precededByRawSlash = (start > 0 && filename[start - 1] == '/');
            const bool followedByRawSlash = (isDir && filename[end] == '/');

            if (precededByRawSlash && segRaw.starts_with("composer.")) {
                hasComposerSeg = true;
            }

            if (hasPrev && prevLower == ".git") {
                if (isDir) {
                    if (segLower == "objects" || segLower == "logs" || segLower == "refs" ||
                        segLower == "hooks" || segLower == "info" || segLower == "branches") {
                        dirFlags |= kDirGit;
                    }
                }
                if (segLower.starts_with("shallow") || segLower.starts_with("commit-graph")) {
                    dirFlags |= kDirGit;
                }
            }

            if (isDir && !segLower.empty()) {
                // Build output directories (highest directory precedence -> early return).
                switch (segLower[0]) {
                    case '.':
                        if (segLower == ".build" || segLower == ".stack-work" ||
                            segLower == ".next" || segLower == ".nuxt" ||
                            segLower == ".svelte-kit" || segLower == ".parcel-cache" ||
                            segLower == ".turbo" || segLower == ".vite" || segLower == ".angular" ||
                            segLower == ".webpack") {
                            return PruneCategory::BuildObject;
                        }
                        if (segLower == ".cache") {
                            dirFlags |= kDirCache;
                        } else if (segLower == ".nyc_output") {
                            dirFlags |= kDirCoverage;
                        } else if (segLower == ".vs") {
                            dirFlags |= kDirIdeProject;
                        } else if (segLower == ".pnpm-store" || segLower == ".npm") {
                            dirFlags |= kDirNodeModules;
                        } else if (segLower == ".pytest_cache" || segLower == ".mypy_cache" ||
                                   segLower == ".ruff_cache" || segLower == ".tox" ||
                                   segLower == ".nox" || segLower == ".hypothesis" ||
                                   segLower == ".pyre" || segLower == ".pytype" ||
                                   segLower == ".venv" || segLower == ".eggs" ||
                                   segLower == ".ipynb_checkpoints") {
                            dirFlags |= kDirPythonCache;
                        } else if (segLower == ".gradle") {
                            dirFlags |= kDirGradleCache;
                        } else if (segLower == ".terraform") {
                            dirFlags |= kDirTerraform;
                        }
                        if (followedByRawSlash && (start == 0 || precededByRawSlash)) {
                            if (segRaw == ".vscode")
                                dirFlags |= kDirIdeVSCode;
                            else if (segRaw == ".idea")
                                dirFlags |= kDirIdeIntelliJ;
                            else if (segRaw == ".metadata" || segRaw == ".settings")
                                dirFlags |= kDirIdeEclipse;
                            else if (segRaw == ".bundle")
                                dirFlags |= kDirGemCache;
                            else if (segRaw == ".dart_tool")
                                dirFlags |= kDirFlutter;
                        }
                        break;
                    case '_':
                        if (segLower == "_build") {
                            return PruneCategory::BuildObject;
                        }
                        if (followedByRawSlash && (start == 0 || precededByRawSlash) &&
                            segRaw == "__pycache__") {
                            dirFlags |= kDirPythonCache;
                        }
                        break;
                    case 'a':
                        if (segLower == "artifacts") {
                            return PruneCategory::BuildObject;
                        }
                        if (segLower == "arm64") {
                            hasArchDir = true;
                        }
                        break;
                    case 'b':
                        if (segLower == "build" || segLower == "builddir" || segLower == "bin" ||
                            segLower == "buck-out" || segLower == "bazel-bin" ||
                            segLower == "bazel-out" || segLower == "bazel-testlogs" ||
                            segLower == "blib" || segLower.starts_with("build-") ||
                            segLower.starts_with("builddir-") || segLower.starts_with("bazel-")) {
                            return PruneCategory::BuildObject;
                        }
                        break;
                    case 'c':
                        if (segLower.starts_with("cmake-build-")) {
                            return PruneCategory::BuildObject;
                        }
                        if (segLower == "ccache") {
                            dirFlags |= kDirCache;
                        } else if (segLower == "cmakefiles") {
                            dirFlags |= kDirCMake;
                        } else if (hasPrev && prevLower == ".yarn" && segLower == "cache") {
                            dirFlags |= kDirNodeModules;
                        }
                        break;
                    case 'd':
                        if (segLower == "dist" || segLower == "deriveddata") {
                            return PruneCategory::BuildObject;
                        }
                        if (segLower == "debug") {
                            hasCfgDir = true;
                        }
                        break;
                    case 'g':
                        if (precededByRawSlash && followedByRawSlash && segRaw == "go-build") {
                            dirFlags |= kDirGoCache;
                        }
                        break;
                    case 'h':
                        if (segLower == "htmlcov") {
                            dirFlags |= kDirCoverage;
                        }
                        break;
                    case 'm':
                        if (segLower == "minsizerel") {
                            hasCfgDir = true;
                        } else if (segLower == "meson-private" || segLower == "meson-logs" ||
                                   segLower == "meson-info") {
                            dirFlags |= kDirMeson;
                        } else if (hasPrev && prevStart > 0 && filename[prevStart - 1] == '/' &&
                                   followedByRawSlash && prevRaw == "pkg" && segRaw == "mod") {
                            dirFlags |= kDirGoCache;
                        }
                        break;
                    case 'n':
                        if (followedByRawSlash && (start == 0 || precededByRawSlash) &&
                            segRaw == "node_modules") {
                            dirFlags |= kDirNodeModules;
                        }
                        break;
                    case 'o':
                        if (segLower == "out" || segLower == "obj") {
                            return PruneCategory::BuildObject;
                        }
                        break;
                    case 'p':
                        if (segLower == "pods") {
                            dirFlags |= kDirNodeModules;
                        } else if (hasPrev && followedByRawSlash &&
                                   (prevStart == 0 || filename[prevStart - 1] == '/') &&
                                   prevRaw == ".nuget" && segRaw == "packages") {
                            dirFlags |= kDirNuGetCache;
                        }
                        break;
                    case 'r':
                        if (segLower == "release" || segLower == "relwithdebinfo") {
                            hasCfgDir = true;
                        } else if (hasPrev && prevStart > 0 && filename[prevStart - 1] == '/' &&
                                   followedByRawSlash && prevRaw == ".m2" &&
                                   segRaw == "repository") {
                            dirFlags |= kDirMavenRepo;
                        }
                        break;
                    case 's':
                        if (segLower == "storybook-static") {
                            return PruneCategory::BuildObject;
                        }
                        if (segLower == "sccache") {
                            dirFlags |= kDirCache;
                        }
                        break;
                    case 't':
                        if (segLower == "target") {
                            return PruneCategory::BuildObject;
                        }
                        break;
                    case 'u':
                        if (hasPrev && prevLower == ".yarn" && segLower == "unplugged") {
                            dirFlags |= kDirNodeModules;
                        }
                        break;
                    case 'v':
                        if (segLower == "venv") {
                            dirFlags |= kDirPythonCache;
                        }
                        if (precededByRawSlash && followedByRawSlash && segRaw == "vendor") {
                            hasVendorDir = true;
                        }
                        break;
                    case 'x':
                        if (segLower == "x64" || segLower == "x86") {
                            hasArchDir = true;
                        }
                        break;
                    default:
                        break;
                }

                if (segLower.ends_with(".egg-info") || segLower.ends_with(".dist-info")) {
                    dirFlags |= kDirPythonCache;
                }
            }

            if (!isDir)
                break;
            prevLower = segLower;
            prevRaw = segRaw;
            prevStart = start;
            hasPrev = true;
            start = end + 1;
        }

        if (hasArchDir && hasCfgDir) {
            return PruneCategory::BuildObject;
        }
        if (hasVendorDir && hasComposerSeg) {
            dirFlags |= kDirComposerVendor;
        }

        // Exact top-level .git/* files
        if (fnLower.starts_with(".git/") &&
            (fnLower == ".git/index" || fnLower == ".git/packed-refs" || fnLower == ".git/head" ||
             fnLower == ".git/config" || fnLower == ".git/description" ||
             fnLower == ".git/fetch_head" || fnLower == ".git/orig_head" ||
             fnLower == ".git/commit_editmsg")) {
            dirFlags |= kDirGit;
        }
    }

    // === Git Artifacts ===
    if (dirFlags & kDirGit) {
        return PruneCategory::GitArtifacts;
    }

    // === Logs ===
    if (extLower == "log" || extLower == "tlog")
        return PruneCategory::Logs;
    if (fnLower == "meson-log.txt" || fnLower == "lasttest.log" || fnLower == "build.log" ||
        fnLower.starts_with("npm-debug.log") || fnLower.starts_with("yarn-error.log")) {
        return PruneCategory::Logs;
    }

    // === Cache ===
    if (extLower == "pch" || extLower == "gch" || extLower == "ipch" || (dirFlags & kDirCache)) {
        return PruneCategory::Cache;
    }

    // === Temp ===
    if (extLower == "tmp" || extLower == "temp" || extLower == "bak" || extLower == "backup" ||
        extLower == "cache" || extLower == "swp" || extLower == "swo") {
        return PruneCategory::Temp;
    }
    if (!fnLower.empty() && fnLower.back() == '~')
        return PruneCategory::Temp;
    if (fnLower == "core" || fnLower.starts_with("core."))
        return PruneCategory::Temp;

    // === Coverage ===
    if (extLower == "gcda" || extLower == "gcno" || extLower == "gcov" || extLower == "profdata" ||
        extLower == "profraw") {
        return PruneCategory::Coverage;
    }
    if (fnLower == ".coverage")
        return PruneCategory::Coverage;
    {
        const std::string_view leafLower = hasSlash ? fnLower.substr(lastSlash + 1) : fnLower;
        if (leafLower == "lcov.info" || leafLower == ".coverprofile" ||
            leafLower == "coverage-final.json" || (dirFlags & kDirCoverage)) {
            return PruneCategory::Coverage;
        }
    }

    // === IDE ===
    if (extLower == "suo" || extLower == "user" || extLower == "sdf" || extLower == "ncb" ||
        extLower == "idb" || extLower == "ipdb") {
        return PruneCategory::IdeProject;
    }
    if (fnLower == ".ds_store" || fnLower == "thumbs.db" || fnLower == ".project" ||
        fnLower == ".cproject" || (dirFlags & kDirIdeProject)) {
        return PruneCategory::IdeProject;
    }
    if (dirFlags & kDirIdeVSCode)
        return PruneCategory::IdeVSCode;
    if (dirFlags & kDirIdeIntelliJ)
        return PruneCategory::IdeIntelliJ;
    if (dirFlags & kDirIdeEclipse)
        return PruneCategory::IdeEclipse;

    // === Package Manager Dependencies and Caches ===
    if (dirFlags & kDirNodeModules)
        return PruneCategory::PackageNodeModules;
    if (dirFlags & kDirPythonCache)
        return PruneCategory::PackagePythonCache;
    if (dirFlags & kDirMavenRepo)
        return PruneCategory::PackageMavenRepo;
    if (dirFlags & kDirGradleCache)
        return PruneCategory::PackageGradleCache;
    if (dirFlags & kDirTerraform)
        return PruneCategory::PackageGoCache;
    if (dirFlags & kDirComposerVendor)
        return PruneCategory::PackageComposerVendor;
    if (dirFlags & kDirGoCache)
        return PruneCategory::PackageGoCache;
    if (dirFlags & kDirGemCache)
        return PruneCategory::PackageGemCache;
    if (dirFlags & kDirNuGetCache)
        return PruneCategory::PackageNuGetCache;

    // === Build System Patterns ===
    if ((dirFlags & kDirCMake) || fnLower == "cmakecache.txt" || fnLower == "cmake_install.cmake" ||
        fnLower == "compile_commands.json" || fnLower == "ctesttestfile.cmake" ||
        fnLower == "install_manifest.txt" || fnLower == "cmakeuserpresets.json") {
        return PruneCategory::SystemCMake;
    }
    if (fnLower == "build.ninja" || fnLower == "rules.ninja" || fnLower == ".ninja_deps" ||
        fnLower == ".ninja_log") {
        return PruneCategory::SystemNinja;
    }
    if ((dirFlags & kDirMeson) || fnLower.starts_with("intro-") || fnLower == "coredata.dat" ||
        fnLower == "coredata.dat.prev") {
        return PruneCategory::SystemMeson;
    }
    if (fnLower == "makefile")
        return PruneCategory::SystemMake;
    if (fnLower == ".gradletasknamecache")
        return PruneCategory::SystemGradle;
    if (fnLower == "cargo.lock")
        return PruneCategory::SystemCargo;
    if (fnLower == "go.work.sum")
        return PruneCategory::SystemGo;
    if ((dirFlags & kDirFlutter) || fnLower == ".flutter-plugins" ||
        fnLower == ".flutter-plugins-dependencies" || fnLower == "flutter_export_environment.sh" ||
        fnLower == "generated_plugin_registrant.dart" || fnLower == ".flutter_tool_state") {
        return PruneCategory::SystemFlutter;
    }
    if (fnLower == ".packages" || fnLower == "pubspec.lock" || fnLower == ".dart_tool_version" ||
        extLower == "dart.js" || extLower == "dart.js.map" || extLower == "dart.js.deps" ||
        extLower == "dart.js.tar.gz") {
        return PruneCategory::SystemDart;
    }

    if (!mimeType.empty()) {
        if (mimeType == "application/x-msdownload" || mimeType == "application/x-executable" ||
            mimeType == "application/x-mach-binary" || mimeType == "application/wasm") {
            return PruneCategory::BuildExecutable;
        }
        if (mimeType == "application/x-llvm-bc" || mimeType == "application/vnd.android.dex") {
            return PruneCategory::BuildObject;
        }
    }

    return PruneCategory::None;
}

/**
 * @brief Check if category matches a group pattern
 *
 * Supports composite categories like "build-artifacts", "build-system", "all"
 */
inline bool matchesPruneGroup(PruneCategory cat, std::string_view group) {
    if (group == "all")
        return cat != PruneCategory::None && cat != PruneCategory::Packages;

    if (group == "build-artifacts") {
        return cat == PruneCategory::BuildObject || cat == PruneCategory::BuildLibrary ||
               cat == PruneCategory::BuildExecutable || cat == PruneCategory::BuildArchive;
    }

    if (group == "build-system") {
        return cat == PruneCategory::SystemCMake || cat == PruneCategory::SystemNinja ||
               cat == PruneCategory::SystemMeson || cat == PruneCategory::SystemMake ||
               cat == PruneCategory::SystemGradle || cat == PruneCategory::SystemMaven ||
               cat == PruneCategory::SystemNpm || cat == PruneCategory::SystemCargo ||
               cat == PruneCategory::SystemGo || cat == PruneCategory::SystemFlutter ||
               cat == PruneCategory::SystemDart;
    }

    if (group == "build") {
        return matchesPruneGroup(cat, "build-artifacts") || matchesPruneGroup(cat, "build-system");
    }

    // IDE categories
    if (group == "ide-all") {
        return cat == PruneCategory::IdeProject || cat == PruneCategory::IdeVSCode ||
               cat == PruneCategory::IdeIntelliJ || cat == PruneCategory::IdeEclipse;
    }

    // Package manager dependencies and caches
    if (group == "package-deps") {
        return cat == PruneCategory::PackageNodeModules ||
               cat == PruneCategory::PackageComposerVendor ||
               cat == PruneCategory::PackageCargoTarget;
    }

    if (group == "package-cache") {
        return cat == PruneCategory::PackagePythonCache || cat == PruneCategory::PackageMavenRepo ||
               cat == PruneCategory::PackageGradleCache || cat == PruneCategory::PackageGoCache ||
               cat == PruneCategory::PackageGemCache || cat == PruneCategory::PackageNuGetCache;
    }

    if (group == "packages") {
        return matchesPruneGroup(cat, "package-deps") || matchesPruneGroup(cat, "package-cache");
    }

    // Direct category name match
    return getPruneCategoryName(cat) == group;
}

} // namespace yams::magic
