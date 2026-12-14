#include <yams/common/string_utils.h>
#include <yams/common/utf8_utils.h>
#include <yams/config/config_helpers.h>
#include <yams/core/magic_numbers.hpp> // C++23 constexpr patterns
#include <yams/detection/file_type_detector.h>

#include <nlohmann/json.hpp>
#include <spdlog/fmt/fmt.h>
#include <spdlog/spdlog.h>

#include <algorithm>
#include <cctype>
#include <cstring>
#include <exception>
#include <fstream>
#include <iomanip>
#include <limits>
#include <mutex>
#include <shared_mutex>
#include <sstream>
#include <string_view>

#ifdef __linux__
#include <unistd.h>
#include <linux/limits.h>
#endif

#ifdef __APPLE__
#include <mach-o/dyld.h>
#endif

#ifdef YAMS_HAS_LIBMAGIC
#include <magic.h>
#endif

namespace yams::detection {

namespace {

std::string normalizeExtensionCopy(std::string extension) {
    if (extension.empty())
        return {};
    if (extension.front() != '.')
        extension.insert(extension.begin(), '.');
    return yams::common::asciiToLowerCopy(std::move(extension));
}

std::string normalizeMimeType(std::string mimeType) {
    mimeType = yams::common::asciiToLowerCopy(std::move(mimeType));

    if (mimeType == "application/x-dosexec")
        return "application/x-msdownload";
    if (mimeType == "application/x-pie-executable" || mimeType == "application/x-elf")
        return "application/x-executable";
    if (mimeType == "application/x-java-class")
        return "application/java-vm";

    return mimeType;
}

bool isCodeMime(std::string_view mimeType) {
    return mimeType.find("text/x-c") == 0 || mimeType.find("text/x-python") == 0 ||
           mimeType.find("text/x-java") == 0 || mimeType.find("text/x-rust") == 0 ||
           mimeType.find("text/x-go") == 0 || mimeType.find("text/x-ruby") == 0 ||
           mimeType.find("text/x-perl") == 0 || mimeType.find("text/x-php") == 0 ||
           mimeType.find("text/x-swift") == 0 || mimeType.find("text/x-kotlin") == 0 ||
           mimeType.find("text/x-scala") == 0 || mimeType.find("text/x-typescript") == 0 ||
           mimeType.find("text/x-csharp") == 0 || mimeType.find("text/x-objc") == 0 ||
           mimeType.find("text/x-asm") == 0 || mimeType.find("text/x-makefile") == 0 ||
           mimeType.find("text/x-cmake") == 0 || mimeType == "application/javascript" ||
           mimeType == "application/x-sh" || mimeType == "application/x-perl" ||
           mimeType == "application/x-python" || mimeType == "application/x-ruby";
}

bool isStructuredTextMime(std::string_view mimeType) {
    return mimeType == "application/json" || mimeType == "application/xml" ||
           mimeType == "application/x-yaml" || mimeType == "application/yaml" ||
           // JSON Lines / newline-delimited JSON: one JSON value per line.
           mimeType == "application/x-ndjson" || mimeType == "application/ndjson" ||
           mimeType == "application/jsonl" || mimeType == "application/x-jsonlines" ||
           // Plain-text containers: mailboxes, and PEM (base64 between BEGIN/END markers).
           mimeType == "application/mbox" || mimeType == "application/x-pem-file";
}

bool isExecutableMime(std::string_view mimeType) {
    return mimeType == "application/x-msdownload" || mimeType == "application/x-executable" ||
           mimeType == "application/x-sharedlib" || mimeType == "application/x-mach-binary" ||
           mimeType == "application/x-object" || mimeType == "application/vnd.android.dex" ||
           mimeType == "application/wasm" || mimeType == "application/java-vm" ||
           mimeType == "application/java-archive";
}

bool isKnownGenericBinaryExtension(std::string_view extension) {
    return extension == ".bin" || extension == ".out";
}

bool isConvincingTextData(std::span<const std::byte> data) {
    if (data.empty())
        return false;

    const auto* rawBytes = reinterpret_cast<const unsigned char*>(data.data());
    const size_t checkLength = std::min(data.size(), size_t(512));
    size_t asciiPrintable = 0;
    size_t whitespace = 0;
    size_t alphaNum = 0;
    size_t punctuation = 0;
    size_t utf8Bytes = 0;
    size_t invalidUtf8Bytes = 0;

    for (size_t i = 0; i < checkLength; ++i) {
        const unsigned char c = rawBytes[i];

        if (c == '\t' || c == '\n' || c == '\r' || c == ' ') {
            whitespace++;
            continue;
        }

        if (c >= 32 && c < 127) {
            asciiPrintable++;
            if (std::isalnum(c))
                alphaNum++;
            else if (std::ispunct(c))
                punctuation++;
            continue;
        }

        if (c < 0x80) {
            invalidUtf8Bytes++;
            continue;
        }

        const size_t sequenceLength = yams::common::wellFormedUtf8Length(rawBytes, i, checkLength);
        if (sequenceLength == 0) {
            invalidUtf8Bytes++;
            continue;
        }

        utf8Bytes += sequenceLength;
        i += sequenceLength - 1;
    }

    const size_t textishBytes = asciiPrintable + whitespace + utf8Bytes;
    if (invalidUtf8Bytes > checkLength / 50)
        return false;
    if (textishBytes < (checkLength * 9) / 10)
        return false;
    if (whitespace == 0 && alphaNum < checkLength / 3)
        return false;
    if (alphaNum < checkLength / 5 && punctuation > alphaNum * 2)
        return false;

    return true;
}

std::string classifyMimeCategory(std::string mimeType) {
    mimeType = normalizeMimeType(std::move(mimeType));

    if (isCodeMime(mimeType))
        return "code";
    if (isExecutableMime(mimeType))
        return "executable";
    if (mimeType.find("text/") == 0)
        return "text";
    if (mimeType.find("image/") == 0)
        return "image";
    if (mimeType.find("video/") == 0)
        return "video";
    if (mimeType.find("audio/") == 0)
        return "audio";
    if (mimeType.find("application/pdf") == 0 || mimeType.find("application/msword") == 0 ||
        mimeType.find("application/vnd.") == 0)
        return "document";
    if (mimeType.find("zip") != std::string::npos || mimeType.find("tar") != std::string::npos ||
        mimeType.find("compressed") != std::string::npos ||
        mimeType.find("archive") != std::string::npos)
        return "archive";
    if (isStructuredTextMime(mimeType))
        return "text";

    return "binary";
}

void applyExtensionHint(FileSignature& signature, const std::string& extension) {
    const std::string normalizedExtension = normalizeExtensionCopy(extension);
    if (normalizedExtension.empty())
        return;

    const std::string extensionMime =
        normalizeMimeType(FileTypeDetector::getMimeTypeFromExtension(normalizedExtension));
    const std::string detectedMime = normalizeMimeType(signature.mimeType);

    if (signature.fileType == "executable" && classifyMimeCategory(extensionMime) == "executable" &&
        extensionMime != "application/octet-stream" && extensionMime != detectedMime) {
        signature.mimeType = extensionMime;
        signature.fileType = "executable";
        signature.isBinary = true;
        return;
    }

    const bool lowConfidenceText = signature.confidence <= 0.3f &&
                                   (signature.fileType == "text" || detectedMime == "text/plain");
    if (!lowConfidenceText)
        return;

    const std::string extensionFileType = classifyMimeCategory(extensionMime);
    if (extensionMime != "application/octet-stream" &&
        (extensionFileType == "executable" || extensionFileType == "binary")) {
        signature.mimeType = extensionMime;
        signature.fileType = extensionFileType;
        signature.isBinary = true;
        signature.description =
            extensionFileType == "executable" ? "Executable file" : "Binary file";
        signature.confidence = 0.6f;
        return;
    }

    if (isKnownGenericBinaryExtension(normalizedExtension)) {
        signature.mimeType = "application/octet-stream";
        signature.fileType = "binary";
        signature.isBinary = true;
        signature.description = "Binary file";
        signature.confidence = 0.55f;
    }
}

std::string makeBufferCacheKey(std::span<const std::byte> data) {
    const size_t sampleLen = std::min(data.size(), size_t(512));
    uint64_t h1 = 14695981039346656037ULL;
    uint64_t h2 = 0x9e3779b97f4a7c15ULL;
    for (size_t i = 0; i < sampleLen; ++i) {
        const uint8_t b = static_cast<uint8_t>(data[i]);
        h1 ^= b;
        h1 *= 1099511628211ULL;
        h2 ^= static_cast<uint64_t>(b) + 0x9e3779b97f4a7c15ULL + (h2 << 6) + (h2 >> 2);
    }
    return fmt::format("{:x}:{:016x}{:016x}", data.size(), h1, h2);
}

// Extension to MIME type mapping - wrapped in function to avoid static initialization order fiasco
const std::unordered_map<std::string, std::string>& getExtensionMimeMap() {
    static const std::unordered_map<std::string, std::string> EXTENSION_MIME_MAP = {
        // Text formats
        {".txt", "text/plain"},
        {".html", "text/html"},
        {".htm", "text/html"},
        {".css", "text/css"},
        {".js", "application/javascript"},
        {".json", "application/json"},
        {".xml", "application/xml"},
        {".yaml", "application/x-yaml"},
        {".yml", "application/x-yaml"},
        {".md", "text/markdown"},
        {".csv", "text/csv"},

        // Documents
        {".pdf", "application/pdf"},
        {".doc", "application/msword"},
        {".docx", "application/vnd.openxmlformats-officedocument.wordprocessingml.document"},
        {".xls", "application/vnd.ms-excel"},
        {".xlsx", "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"},
        {".ppt", "application/vnd.ms-powerpoint"},
        {".pptx", "application/vnd.openxmlformats-officedocument.presentationml.presentation"},

        // Images
        {".jpg", "image/jpeg"},
        {".jpeg", "image/jpeg"},
        {".png", "image/png"},
        {".gif", "image/gif"},
        {".bmp", "image/bmp"},
        {".svg", "image/svg+xml"},
        {".webp", "image/webp"},
        {".ico", "image/x-icon"},

        // Audio/Video
        {".mp3", "audio/mpeg"},
        {".wav", "audio/wav"},
        {".ogg", "audio/ogg"},
        {".m4a", "audio/mp4"},
        {".mp4", "video/mp4"},
        {".avi", "video/x-msvideo"},
        {".mkv", "video/x-matroska"},
        {".webm", "video/webm"},
        {".mov", "video/quicktime"},

        // Archives
        {".zip", "application/zip"},
        {".tar", "application/x-tar"},
        {".gz", "application/gzip"},
        {".bz2", "application/x-bzip2"},
        {".7z", "application/x-7z-compressed"},
        {".rar", "application/x-rar-compressed"},
        {".xz", "application/x-xz"},

        // Programming
        {".cpp", "text/x-c++"},
        {".c", "text/x-c"},
        {".h", "text/x-c"},
        {".hpp", "text/x-c++"},
        {".py", "text/x-python"},
        {".java", "text/x-java"},
        {".rs", "text/x-rust"},
        {".go", "text/x-go"},
        {".sh", "application/x-sh"},
        {".bat", "application/x-msdos-program"},

        // Executables
        {".exe", "application/x-msdownload"},
        {".dll", "application/x-msdownload"},
        {".sys", "application/x-msdownload"},
        {".drv", "application/x-msdownload"},
        {".ocx", "application/x-msdownload"},
        {".cpl", "application/x-msdownload"},
        {".scr", "application/x-msdownload"},
        {".elf", "application/x-executable"},
        {".so", "application/x-sharedlib"},
        {".dylib", "application/x-sharedlib"},
        {".o", "application/x-object"},
        {".obj", "application/x-object"},
        {".a", "application/x-object"},
        {".bin", "application/octet-stream"},
        {".out", "application/octet-stream"},
        {".dex", "application/vnd.android.dex"},
        {".wasm", "application/wasm"},
        {".class", "application/java-vm"},
        {".jar", "application/java-archive"}};
    return EXTENSION_MIME_MAP;
}
} // namespace

class FileTypeDetector::Impl {
public:
    mutable std::shared_mutex lifecycleMutex; // Exclusive during initialize(), shared during detect
    FileTypeDetectorConfig config;
    mutable std::mutex configMutex;
    std::vector<FilePattern> patterns;
    mutable std::mutex patternsMutex;

    // Cache for detection results
    struct CacheEntry {
        std::string hash;
        FileSignature signature;
    };
    mutable std::unordered_map<std::string, FileSignature> cache;
    mutable std::mutex cacheMutex;
    mutable CacheStats cacheStats;

    // Classification maps built from patterns (protected by patternsMutex)
    std::unordered_map<std::string, std::string> mimeToFileType;
    std::unordered_map<std::string, bool> mimeToIsBinary;

#ifdef YAMS_HAS_LIBMAGIC
    magic_t magicCookie = nullptr;
    mutable std::mutex magicMutex; // Protect libmagic operations (not thread-safe)
#endif

    Impl() = default;

    ~Impl() {
#ifdef YAMS_HAS_LIBMAGIC
        std::lock_guard<std::mutex> lock(magicMutex);
        if (magicCookie) {
            magic_close(magicCookie);
            magicCookie = nullptr;
        }
#endif
    }

    bool isTextMimeTypeLocked(const std::string& mimeType) const {
        const std::string normalizedMime = normalizeMimeType(mimeType);

        auto it = mimeToIsBinary.find(normalizedMime);
        if (it != mimeToIsBinary.end()) {
            return !it->second;
        }

        if (normalizedMime.find("text/") == 0)
            return true;

        return isStructuredTextMime(normalizedMime) || normalizedMime == "application/javascript" ||
               normalizedMime == "application/x-sh";
    }

    bool isBinaryMimeTypeLocked(const std::string& mimeType) const {
        return !isTextMimeTypeLocked(mimeType);
    }

    std::string getFileTypeCategoryLocked(const std::string& mimeType) const {
        const std::string normalizedMime = normalizeMimeType(mimeType);

        auto it = mimeToFileType.find(normalizedMime);
        if (it != mimeToFileType.end()) {
            return it->second;
        }

        return classifyMimeCategory(normalizedMime);
    }

    Result<void> initializeLibMagic() {
#ifdef YAMS_HAS_LIBMAGIC
        std::lock_guard<std::mutex> lock(magicMutex); // Protect initialization

        if (magicCookie) {
            magic_close(magicCookie);
            magicCookie = nullptr;
        }

        magicCookie = magic_open(MAGIC_MIME_TYPE | MAGIC_ERROR);
        if (!magicCookie) {
            return Error{ErrorCode::InternalError, "Failed to initialize libmagic"};
        }

        if (magic_load(magicCookie, nullptr) != 0) {
            const char* rawError = magic_error(magicCookie);
            std::string error = rawError ? rawError : "unknown libmagic error";
            magic_close(magicCookie);
            magicCookie = nullptr;
            return Error{ErrorCode::InternalError, "Failed to load magic database: " + error};
        }

        // Debug: Initialized libmagic successfully
#endif
        return {};
    }

    Result<FileSignature> detectWithLibMagic(std::span<const std::byte> data [[maybe_unused]]) {
#ifdef YAMS_HAS_LIBMAGIC
        std::string detectedMime;
        {
            std::lock_guard<std::mutex> lock(magicMutex); // Protect libmagic calls

            if (!magicCookie) {
                return Error{ErrorCode::NotInitialized, "libmagic not initialized"};
            }

            const char* mimeType = magic_buffer(magicCookie, data.data(), data.size());
            if (!mimeType) {
                const char* rawError = magic_error(magicCookie);
                return Error{ErrorCode::InternalError,
                             std::string("libmagic detection failed: ") +
                                 (rawError ? rawError : "unknown libmagic error")};
            }
            detectedMime = mimeType;
        }

        FileSignature sig;
        sig.mimeType = normalizeMimeType(std::move(detectedMime));
        sig.magicNumber = FileTypeDetector::bytesToHex(data, 16);
        {
            std::lock_guard<std::mutex> lock(patternsMutex);
            sig.isBinary = isBinaryMimeTypeLocked(sig.mimeType);
            sig.fileType = getFileTypeCategoryLocked(sig.mimeType);
        }
        sig.confidence = 0.95f; // High confidence from libmagic

        // Set description based on file type
        if (sig.fileType == "image") {
            sig.description = "Image file";
        } else if (sig.fileType == "video") {
            sig.description = "Video file";
        } else if (sig.fileType == "audio") {
            sig.description = "Audio file";
        } else if (sig.fileType == "text" || sig.fileType == "code") {
            sig.description = "Text file";
        } else if (sig.fileType == "archive") {
            sig.description = "Archive file";
        } else if (sig.fileType == "document") {
            sig.description = "Document file";
        } else if (sig.fileType == "application") {
            sig.description = "Application file";
        } else {
            sig.description = "Unknown file type";
        }

        return sig;
#else
        // Silence unused parameter warning when libmagic support is not compiled in
        (void)data;
        return Error{ErrorCode::NotSupported, "libmagic not available"};
#endif
    }

    Result<FileSignature> detectWithPatterns(std::span<const std::byte> data) {
        std::lock_guard<std::mutex> lock(patternsMutex);

        auto match_pass = [&](bool exclude_generic) -> std::optional<FileSignature> {
            FileSignature bestMatch;
            float bestConfidence = 0.0f;

            for (const auto& pattern : patterns) {
                // Optionally exclude overly generic patterns (like debug/octet-stream)
                if (exclude_generic) {
                    if (pattern.mimeType == "application/octet-stream" ||
                        pattern.fileType == "debug" || pattern.fileType == "binary") {
                        continue;
                    }
                }

                // Check if we have enough data for this pattern without size_t overflow
                if (pattern.offset > data.size() ||
                    pattern.pattern.size() > data.size() - pattern.offset) {
                    continue;
                }

                // Compare pattern at specified offset
                bool matches = true;
                for (size_t i = 0; i < pattern.pattern.size(); ++i) {
                    if (data[pattern.offset + i] != pattern.pattern[i]) {
                        matches = false;
                        break;
                    }
                }

                if (matches && pattern.confidence > bestConfidence) {
                    bestMatch.mimeType = pattern.mimeType;
                    bestMatch.fileType = pattern.fileType;
                    bestMatch.description = pattern.description;
                    bestMatch.magicNumber = pattern.patternHex;
                    bestMatch.confidence = pattern.confidence;
                    bestMatch.isBinary = isBinaryMimeTypeLocked(pattern.mimeType);
                    bestConfidence = pattern.confidence;
                }
            }

            if (bestConfidence > 0.0f) {
                return bestMatch;
            }
            return std::nullopt;
        };

        // First try matching with generic patterns excluded to prefer specific signatures
        if (auto res = match_pass(true)) {
            return *res;
        }
        // Fallback to full pass including generic patterns
        if (auto res = match_pass(false)) {
            return *res;
        }

        return Error{ErrorCode::NotFound, "No matching pattern found"};
    }
};

FileTypeDetector::FileTypeDetector() : pImpl(std::make_unique<Impl>()) {}

FileTypeDetector::~FileTypeDetector() = default;

FileTypeDetector& FileTypeDetector::instance() {
    static FileTypeDetector instance;
    return instance;
}

Result<void> FileTypeDetector::initialize(const FileTypeDetectorConfig& config) {
    // Hold exclusive lifecycle lock so concurrent detectFromBuffer() calls never observe
    // partially-rebuilt patterns, cache, or libmagic state during reinitialization.
    std::unique_lock<std::shared_mutex> lifecycleLock(pImpl->lifecycleMutex);

    // Reset internal state to ensure clean initialization between runs/tests
    {
        std::lock_guard<std::mutex> lock_config(pImpl->configMutex);
        pImpl->config = config;
    }
    {
        // Clear pattern database and classification maps
        std::lock_guard<std::mutex> lock_patterns(pImpl->patternsMutex);
        pImpl->patterns.clear();
        pImpl->mimeToFileType.clear();
        pImpl->mimeToIsBinary.clear();
    }
    {
        // Clear cache to avoid stale detections carrying over between configurations
        std::lock_guard<std::mutex> lock_cache(pImpl->cacheMutex);
        pImpl->cache.clear();
        pImpl->cacheStats = {};
        pImpl->cacheStats.maxSize = config.cacheSize;
    }

    // Initialize or close libmagic according to the new config
    if (config.useLibMagic) {
        auto result = pImpl->initializeLibMagic();
        if (!result && result.error().code != ErrorCode::NotSupported) {
            // Warning: Failed to initialize libmagic
        }
    } else {
#ifdef YAMS_HAS_LIBMAGIC
        std::lock_guard<std::mutex> lock_magic(pImpl->magicMutex);
        if (pImpl->magicCookie) {
            magic_close(pImpl->magicCookie);
            pImpl->magicCookie = nullptr;
        }
#endif
    }

    // Load built-in patterns
    if (config.useBuiltinPatterns) {
        auto builtinPatterns = getDefaultPatterns();
        std::lock_guard<std::mutex> lock_patterns(pImpl->patternsMutex);
        pImpl->patterns = std::move(builtinPatterns);

        // Build classification maps from built-in patterns
        for (const auto& pattern : pImpl->patterns) {
            if (!pattern.mimeType.empty()) {
                const std::string normalizedMime = normalizeMimeType(pattern.mimeType);
                pImpl->mimeToFileType[normalizedMime] = classifyMimeCategory(normalizedMime);
                pImpl->mimeToIsBinary[normalizedMime] = !isStructuredTextMime(normalizedMime) &&
                                                        normalizedMime.find("text/") != 0 &&
                                                        !isCodeMime(normalizedMime);
            }
        }
    }

    // Load custom patterns from file if specified
    if (config.useCustomPatterns && !config.patternsFile.empty()) {
        auto result = loadPatternsFromFile(config.patternsFile);
        if (!result) {
            // Warning: Failed to load custom patterns
        }
    }

    // Always populate extension-based MIME mappings
    {
        std::lock_guard<std::mutex> lock_patterns(pImpl->patternsMutex);
        for (const auto& [ext, mime] : getExtensionMimeMap()) {
            const std::string normalizedMime = normalizeMimeType(mime);
            if (pImpl->mimeToFileType.find(normalizedMime) == pImpl->mimeToFileType.end()) {
                const std::string fileType = classifyMimeCategory(normalizedMime);
                pImpl->mimeToFileType[normalizedMime] = fileType;
                pImpl->mimeToIsBinary[normalizedMime] = (fileType != "text" && fileType != "code");
            }
        }
    }

    return {};
}

Result<void> FileTypeDetector::initializeWithMagicNumbers() {
    // Serialize initialization across threads and make it idempotent on success.
    // We want to avoid concurrent initialize() calls (which reset internal state and may
    // touch libmagic) while still allowing retries if a previous attempt failed.
    static std::mutex initMutex;
    static bool initialized = false;
    std::lock_guard<std::mutex> lk(initMutex);
    if (initialized) {
        return Result<void>();
    }

    // Find the magic_numbers.json file
    auto magicNumbersPath = findMagicNumbersFile();

    // Create configuration
    FileTypeDetectorConfig config;

    if (!magicNumbersPath.empty()) {
        config.patternsFile = magicNumbersPath;
        config.useCustomPatterns = true;
    } else {
        config.useCustomPatterns = false;
    }

    // Always use built-in patterns as fallback
    config.useBuiltinPatterns = true;
    config.cacheResults = true;
    config.cacheSize = 1000;

    // Initialize the singleton instance
    auto res = instance().initialize(config);
    if (res) {
        initialized = true;
    }
    return res;
}

std::filesystem::path FileTypeDetector::findMagicNumbersFile() {
    namespace fs = std::filesystem;

    std::vector<fs::path> searchPaths;

    // 1. Check environment variable
    if (const auto dataDir = yams::config::getenv_optional("YAMS_DATA_DIR")) {
        searchPaths.push_back(fs::path(*dataDir) / "magic_numbers.json");
    }

    // 2. Check relative to executable location (for installed binaries)
    try {
        // Get the path to the current executable
#ifdef __linux__
        char result[PATH_MAX]{};
        ssize_t count = readlink("/proc/self/exe", result, PATH_MAX);
        if (count != -1) {
            fs::path exePath(std::string(result, count));
            // Check ../share/yams/data relative to binary
            searchPaths.push_back(exePath.parent_path().parent_path() / "share" / "yams" / "data" /
                                  "magic_numbers.json");
        }
#elif defined(__APPLE__)
        char path[1024]{};
        uint32_t size = sizeof(path);
        if (_NSGetExecutablePath(path, &size) == 0) {
            fs::path exePath(path);
            // Check ../share/yams/data relative to binary
            searchPaths.push_back(exePath.parent_path().parent_path() / "share" / "yams" / "data" /
                                  "magic_numbers.json");
        }
#endif
    } catch (const std::exception& e) {
        spdlog::debug("Executable-relative magic-number lookup failed: {}; trying fallback paths",
                      e.what());
    } catch (...) {
        spdlog::debug("Executable-relative magic-number lookup failed; trying fallback paths");
    }

    // 3. Check common installation paths
    searchPaths.push_back("/usr/local/share/yams/data/magic_numbers.json");
    searchPaths.push_back("/usr/share/yams/data/magic_numbers.json");
    searchPaths.push_back("/opt/yams/share/data/magic_numbers.json");

    // 4. Check relative to current working directory (for development)
    searchPaths.push_back("data/magic_numbers.json");
    searchPaths.push_back("../data/magic_numbers.json");
    searchPaths.push_back("../../data/magic_numbers.json");
    searchPaths.push_back("../../../data/magic_numbers.json");
    searchPaths.push_back("../../../../data/magic_numbers.json");

    // 5. Check in home directory
    if (const auto home = yams::config::getenv_optional("HOME")) {
        searchPaths.push_back(fs::path(*home) / ".local" / "share" / "yams" / "data" /
                              "magic_numbers.json");
    }

    // Find the first existing file
    for (const auto& path : searchPaths) {
        std::error_code ec;
        if (fs::exists(path, ec) && !ec && fs::is_regular_file(path, ec) && !ec) {
            // Found magic_numbers.json at this path
            return path;
        }
    }

    // magic_numbers.json not found in any standard location
    return {};
}

Result<FileSignature> FileTypeDetector::detectFromBuffer(std::span<const std::byte> data) {
    if (data.empty()) {
        return Error{ErrorCode::InvalidArgument, "Empty buffer"};
    }

    std::shared_lock<std::shared_mutex> lifecycleLock(pImpl->lifecycleMutex);

    FileTypeDetectorConfig cfg;
    {
        std::lock_guard<std::mutex> lock(pImpl->configMutex);
        cfg = pImpl->config;
    }

    std::string cacheKey;
    // makeBufferCacheKey() only hashes the first 512 bytes; skip caching larger buffers so
    // custom patterns at offset >= 512 cannot collide with cached detections.
    const bool useCache = cfg.cacheResults && cfg.cacheSize > 0 && data.size() <= 512;

    // Check cache if enabled
    if (useCache) {
        cacheKey = makeBufferCacheKey(data);

        std::lock_guard<std::mutex> lock(pImpl->cacheMutex);
        auto it = pImpl->cache.find(cacheKey);
        if (it != pImpl->cache.end()) {
            pImpl->cacheStats.hits++;
            return it->second;
        }
        pImpl->cacheStats.misses++;
    }

    FileSignature result;
    bool detected = false;

    // Try libmagic first if available
#ifdef YAMS_HAS_LIBMAGIC
    if (cfg.useLibMagic) {
        auto magicResult = pImpl->detectWithLibMagic(data);
        if (magicResult) {
            // Generic ASCII text still needs our conservative content check: libmagic also
            // labels printable binary blobs as text/plain. Keep specific formats and Unicode
            // verdicts unchanged rather than applying an ASCII word heuristic to them.
            const auto& m = magicResult.value().mimeType;
            const auto sample = data.first(std::min(data.size(), size_t(512)));
            const bool weakAsciiText =
                m == "text/plain" &&
                std::all_of(
                    sample.begin(), sample.end(),
                    [](std::byte value) { return static_cast<unsigned char>(value) < 0x80; }) &&
                !isConvincingTextData(sample);
            const bool isGeneric = (m == "application/octet-stream") || weakAsciiText;
            if (!isGeneric) {
                // Generic text is not stronger evidence than a known binary signature.
                // In particular, libmagic can call an eight-byte PNG signature text/plain.
                if (m == "text/plain" && cfg.useBuiltinPatterns) {
                    auto patternResult = pImpl->detectWithPatterns(data);
                    if (patternResult && isBinaryMimeType(patternResult.value().mimeType)) {
                        result = patternResult.value();
                        detected = true;
                    }
                }
                if (!detected) {
                    result = magicResult.value();
                    detected = true;
                }
            }
        }
    }
#endif

    // Try pattern matching if libmagic failed or not available
    if (!detected && cfg.useBuiltinPatterns) {
        auto patternResult = pImpl->detectWithPatterns(data);
        if (patternResult) {
            result = patternResult.value();
            detected = true;
        }
    }

    // Fallback to binary/text detection
    if (!detected) {
        result.isBinary = isBinaryData(data) || !isConvincingTextData(data);
        result.mimeType = result.isBinary ? "application/octet-stream" : "text/plain";
        result.fileType = result.isBinary ? "binary" : "text";
        result.description = result.isBinary ? "Binary file" : "Text file";
        result.magicNumber = extractMagicNumber(data);
        result.confidence = 0.3f; // Low confidence for fallback
    }

    // Cache result if enabled
    if (useCache && detected) {
        std::lock_guard<std::mutex> lock(pImpl->cacheMutex);
        while (pImpl->cache.size() >= cfg.cacheSize && !pImpl->cache.empty()) {
            // Simple eviction: remove first element
            pImpl->cache.erase(pImpl->cache.begin());
        }
        pImpl->cache[cacheKey] = result;
        pImpl->cacheStats.entries = pImpl->cache.size();
    }

    return result;
}

Result<FileSignature> FileTypeDetector::detectFromFile(const std::filesystem::path& path) {
    std::error_code ec;
    if (!std::filesystem::exists(path, ec) || ec) {
        return Error{ErrorCode::FileNotFound, "File not found: " + path.string()};
    }

    // Read first bytes of file
    std::ifstream file(path, std::ios::binary);
    if (!file) {
        return Error{ErrorCode::PermissionDenied, "Cannot open file: " + path.string()};
    }

    size_t maxBytesToRead = 0;
    {
        std::lock_guard<std::mutex> lock(pImpl->configMutex);
        maxBytesToRead = pImpl->config.maxBytesToRead;
    }

    const auto readLimit =
        std::min(maxBytesToRead, static_cast<size_t>(std::numeric_limits<std::streamsize>::max()));
    std::vector<std::byte> buffer(readLimit);
    file.read(reinterpret_cast<char*>(buffer.data()), static_cast<std::streamsize>(buffer.size()));
    size_t bytesRead = file.gcount();
    buffer.resize(bytesRead);

    auto result = detectFromBuffer(buffer);

    if (result) {
        result.value().mimeType = normalizeMimeType(result.value().mimeType);
        result.value().fileType = classifyMimeCategory(result.value().mimeType);
        result.value().isBinary =
            (result.value().fileType != "text" && result.value().fileType != "code");
        applyExtensionHint(result.value(), path.extension().string());
    }

    // If detection failed or has low confidence, try extension-based detection
    if (!result || result.value().confidence < 0.5f) {
        std::string extension = path.extension().string();
        std::string mimeType = normalizeMimeType(getMimeTypeFromExtension(extension));

        if (mimeType != "application/octet-stream") {
            FileSignature sig;
            sig.mimeType = mimeType;
            sig.confidence = 0.6f; // Medium confidence for extension-based
            sig.magicNumber = extractMagicNumber(buffer);
            // Use the instance methods to ensure consistency
            sig.isBinary = FileTypeDetector::instance().isBinaryMimeType(mimeType);
            sig.fileType = FileTypeDetector::instance().getFileTypeCategory(mimeType);

            return sig;
        }

        if (isKnownGenericBinaryExtension(normalizeExtensionCopy(extension))) {
            FileSignature sig;
            sig.mimeType = "application/octet-stream";
            sig.confidence = 0.55f;
            sig.magicNumber = extractMagicNumber(buffer);
            sig.isBinary = true;
            sig.fileType = "binary";
            sig.description = "Binary file";
            return sig;
        }
    }

    return result;
}

Result<void> FileTypeDetector::loadPatternsFromFile(const std::filesystem::path& patternsFile) {
    std::error_code ec;
    if (!std::filesystem::exists(patternsFile, ec) || ec) {
        return Error{ErrorCode::FileNotFound, "Patterns file not found: " + patternsFile.string()};
    }

    try {
        std::ifstream file(patternsFile);
        nlohmann::json j;
        file >> j;

        std::vector<FilePattern> parsedPatterns;
        std::vector<std::string> parsedMimes;
        for (const auto& item : j["patterns"]) {
            const int64_t rawOffset = item.value("offset", int64_t{0});
            if (rawOffset < 0) {
                return Error{ErrorCode::InvalidArgument,
                             "Invalid negative pattern offset in patterns file"};
            }

            FilePattern pattern;
            pattern.patternHex = item["hex"];
            pattern.offset = static_cast<size_t>(rawOffset);
            pattern.fileType = item["type"];
            pattern.mimeType = item.value("mime", "application/octet-stream");
            pattern.description = item.value("description", "");
            pattern.confidence = item.value("confidence", 1.0f);

            // Convert hex to bytes
            auto bytesResult = hexToBytes(pattern.patternHex);
            if (bytesResult) {
                pattern.pattern = bytesResult.value();
                parsedPatterns.push_back(std::move(pattern));
            }
            if (!item.value("mime", "application/octet-stream").empty()) {
                parsedMimes.push_back(item.value("mime", "application/octet-stream"));
            }
        }

        std::lock_guard<std::mutex> lock(pImpl->patternsMutex);
        for (auto& pattern : parsedPatterns) {
            pImpl->patterns.push_back(std::move(pattern));
        }
        for (const auto& mime : parsedMimes) {
            const std::string normalizedMime = normalizeMimeType(mime);
            pImpl->mimeToFileType[normalizedMime] = classifyMimeCategory(normalizedMime);
            pImpl->mimeToIsBinary[normalizedMime] = !isStructuredTextMime(normalizedMime) &&
                                                    normalizedMime.find("text/") != 0 &&
                                                    !isCodeMime(normalizedMime);
        }

        // Also add extension-based MIME types to maps
        for (const auto& [ext, mime] : getExtensionMimeMap()) {
            // Only add if not already present from patterns
            const std::string normalizedMime = normalizeMimeType(mime);
            if (pImpl->mimeToFileType.find(normalizedMime) == pImpl->mimeToFileType.end()) {
                const std::string fileType = classifyMimeCategory(normalizedMime);
                pImpl->mimeToFileType[normalizedMime] = fileType;
                pImpl->mimeToIsBinary[normalizedMime] = (fileType != "text" && fileType != "code");
            }
        }

        // Info: Loaded patterns from file
        return {};

    } catch (const std::exception& e) {
        return Error{ErrorCode::InvalidArgument,
                     "Failed to parse patterns file: " + std::string(e.what())};
    }
}

Result<void> FileTypeDetector::addPattern(const FilePattern& pattern) {
    if (pattern.pattern.empty() || pattern.fileType.empty()) {
        return Error{ErrorCode::InvalidArgument, "Invalid pattern"};
    }

    std::lock_guard<std::mutex> lock(pImpl->patternsMutex);
    pImpl->patterns.push_back(pattern);
    return {};
}

std::vector<FilePattern> FileTypeDetector::getPatterns() const {
    std::lock_guard<std::mutex> lock(pImpl->patternsMutex);
    return pImpl->patterns;
}

void FileTypeDetector::clearCache() {
    std::lock_guard<std::mutex> lock(pImpl->cacheMutex);
    pImpl->cache.clear();
    pImpl->cacheStats.entries = 0;
    pImpl->cacheStats.hits = 0;
    pImpl->cacheStats.misses = 0;
}

FileTypeDetector::CacheStats FileTypeDetector::getCacheStats() const {
    std::lock_guard<std::mutex> lock(pImpl->cacheMutex);
    return pImpl->cacheStats;
}

std::string FileTypeDetector::getMimeTypeFromExtension(const std::string& extension) {
    const std::string ext = normalizeExtensionCopy(extension);

    const auto& mimeMap = getExtensionMimeMap();
    auto it = mimeMap.find(ext);
    return it != mimeMap.end() ? it->second : "application/octet-stream";
}

bool FileTypeDetector::isTextMimeType(const std::string& mimeType) const {
    std::lock_guard<std::mutex> lock(pImpl->patternsMutex);
    return pImpl->isTextMimeTypeLocked(mimeType);
}

bool FileTypeDetector::isBinaryMimeType(const std::string& mimeType) const {
    std::lock_guard<std::mutex> lock(pImpl->patternsMutex);
    return pImpl->isBinaryMimeTypeLocked(mimeType);
}

std::vector<std::string> FileTypeDetector::getTextExtensions() const {
    std::vector<std::string> textExtensions;

    // Iterate through the extension-to-MIME mapping
    for (const auto& [ext, mime] : getExtensionMimeMap()) {
        if (isTextMimeType(mime)) {
            textExtensions.push_back(ext);
        }
    }

    // Add common code extensions not in the basic map
    const std::vector<std::string> additionalCodeExtensions = {
        ".tsx",        ".jsx",  ".ts",   ".mjs", ".cjs", // Modern JavaScript variants
        ".cc",         ".cxx",  ".hh",   ".hxx",         // C++ variants
        ".kt",         ".kts",                           // Kotlin
        ".swift",                                        // Swift
        ".rb",                                           // Ruby
        ".pl",         ".pm",                            // Perl
        ".php",                                          // PHP
        ".scala",                                        // Scala
        ".cs",                                           // C#
        ".fs",         ".fsx",                           // F#
        ".vb",                                           // Visual Basic
        ".lua",                                          // Lua
        ".r",          ".R",                             // R
        ".m",                                            // Objective-C/MATLAB
        ".mm",                                           // Objective-C++
        ".asm",        ".s",                             // Assembly
        ".sql",                                          // SQL
        ".toml",                                         // TOML config
        ".ini",        ".cfg",  ".conf",                 // Config files
        ".vim",                                          // Vim script
        ".el",                                           // Emacs Lisp
        ".scm",        ".lisp",                          // Lisp variants
        ".clj",        ".cljs",                          // Clojure
        ".erl",        ".hrl",                           // Erlang
        ".ex",         ".exs",                           // Elixir
        ".hs",         ".lhs",                           // Haskell
        ".ml",         ".mli",                           // OCaml
        ".tcl",                                          // Tcl
        ".awk",                                          // AWK
        ".sed",                                          // sed
        ".make",       ".mk",                            // Makefile variants
        ".cmake",                                        // CMake
        ".dockerfile",                                   // Dockerfile
        ".proto",                                        // Protocol Buffers
        ".graphql",    ".gql",                           // GraphQL
        ".rst",                                          // reStructuredText
        ".adoc",                                         // AsciiDoc
        ".tex",        ".bib",                           // LaTeX
        ".org"                                           // Org-mode
    };

    for (const auto& ext : additionalCodeExtensions) {
        // Only add if not already in the list
        if (std::find(textExtensions.begin(), textExtensions.end(), ext) == textExtensions.end()) {
            textExtensions.push_back(ext);
        }
    }

    return textExtensions;
}

std::string FileTypeDetector::getFileTypeCategory(const std::string& mimeType) const {
    std::lock_guard<std::mutex> lock(pImpl->patternsMutex);
    return pImpl->getFileTypeCategoryLocked(mimeType);
}

std::string FileTypeDetector::bytesToHex(std::span<const std::byte> data, size_t maxLength) {
    std::stringstream ss;
    size_t length = std::min(data.size(), maxLength);

    for (size_t i = 0; i < length; ++i) {
        ss << std::setfill('0') << std::setw(2) << std::hex << static_cast<int>(data[i]);
    }

    return ss.str();
}

Result<std::vector<std::byte>> FileTypeDetector::hexToBytes(const std::string& hex) {
    if (hex.length() % 2 != 0) {
        return Error{ErrorCode::InvalidArgument, "Hex string must have even length"};
    }

    auto decodeNibble = [](unsigned char c) noexcept -> int {
        if (c >= '0' && c <= '9')
            return c - '0';
        if (c >= 'a' && c <= 'f')
            return 10 + (c - 'a');
        if (c >= 'A' && c <= 'F')
            return 10 + (c - 'A');
        return -1;
    };

    std::vector<std::byte> bytes;
    bytes.reserve(hex.length() / 2);

    for (size_t i = 0; i < hex.length(); i += 2) {
        const int hi = decodeNibble(static_cast<unsigned char>(hex[i]));
        const int lo = decodeNibble(static_cast<unsigned char>(hex[i + 1]));
        if (hi < 0 || lo < 0) {
            return Error{ErrorCode::InvalidArgument, "Invalid hex string"};
        }
        bytes.push_back(static_cast<std::byte>((hi << 4) | lo));
    }

    return bytes;
}

std::vector<FilePattern> getDefaultPatterns() {
    std::vector<FilePattern> patterns;

#if YAMS_HAS_CONSTEXPR_CONTAINERS
    // C++23: Use compile-time magic numbers
    const auto& magic_patterns = yams::magic::get_magic_patterns();
    patterns.reserve(magic_patterns.size());

    for (const auto& magic_pat : magic_patterns) {
        FilePattern pattern;
        // Convert our magic pattern format to FilePattern format
        pattern.offset = magic_pat.offset;
        pattern.fileType = std::string(magic_pat.file_type);
        pattern.mimeType = std::string(magic_pat.mime_type);
        pattern.description = std::string(magic_pat.description);
        pattern.confidence = magic_pat.confidence;

        // Convert hex bytes to pattern
        pattern.pattern.reserve(magic_pat.length);
        for (size_t i = 0; i < magic_pat.length; ++i) {
            pattern.pattern.push_back(static_cast<std::byte>(magic_pat.bytes[i]));
        }

        // Build hex string for compatibility
        std::ostringstream hex_stream;
        hex_stream << std::hex << std::uppercase << std::setfill('0');
        for (size_t i = 0; i < magic_pat.length; ++i) {
            hex_stream << std::setw(2) << static_cast<int>(magic_pat.bytes[i]);
        }
        pattern.patternHex = hex_stream.str();

        patterns.push_back(std::move(pattern));
    }

    // Info: Loaded patterns from compile-time database
    return patterns;

#else
    // C++20: Runtime fallback with smaller hardcoded set
    // Define common file signatures
    struct PatternDef {
        const char* hex;
        size_t offset;
        const char* type;
        const char* mime;
        const char* desc;
        float confidence;
    };

    static const PatternDef patternDefs[] = {
        // Images
        {"FFD8FF", 0, "image", "image/jpeg", "JPEG image", 1.0f},
        {"89504E470D0A1A0A", 0, "image", "image/png", "PNG image", 1.0f},
        {"474946383761", 0, "image", "image/gif", "GIF87a image", 1.0f},
        {"474946383961", 0, "image", "image/gif", "GIF89a image", 1.0f},
        {"424D", 0, "image", "image/bmp", "BMP image", 1.0f},
        {"52494646", 0, "image", "image/webp", "WebP image",
         0.8f}, // RIFF header, needs more checking

        // Documents
        {"255044462D", 0, "document", "application/pdf", "PDF document", 1.0f},
        {"D0CF11E0A1B11AE1", 0, "document", "application/vnd.ms-office",
         "Microsoft Office document", 1.0f},
        {"504B0304", 0, "document", "application/vnd.openxmlformats", "Office Open XML", 0.9f},

        // Archives
        {"504B0304", 0, "archive", "application/zip", "ZIP archive", 1.0f},
        {"504B0506", 0, "archive", "application/zip", "ZIP archive (empty)", 1.0f},
        {"504B0708", 0, "archive", "application/zip", "ZIP archive (spanned)", 1.0f},
        {"1F8B", 0, "archive", "application/gzip", "GZIP archive", 1.0f},
        {"425A68", 0, "archive", "application/x-bzip2", "BZIP2 archive", 1.0f},
        {"377ABCAF271C", 0, "archive", "application/x-7z-compressed", "7-Zip archive", 1.0f},
        {"52617221", 0, "archive", "application/x-rar-compressed", "RAR archive", 1.0f},
        {"7573746172", 257, "archive", "application/x-tar", "TAR archive", 1.0f},

        // Executables
        {"4D5A", 0, "executable", "application/x-msdownload", "Windows/DOS executable", 1.0f},
        {"7F454C46", 0, "executable", "application/x-executable", "ELF executable", 1.0f},
        {"CAFEBABE", 0, "executable", "application/java-vm", "Java class file", 1.0f},
        {"FEEDFACE", 0, "executable", "application/x-mach-binary", "Mach-O binary (32-bit)", 1.0f},
        {"FEEDFACF", 0, "executable", "application/x-mach-binary", "Mach-O binary (64-bit)", 1.0f},
        {"CEFAEDFE", 0, "executable", "application/x-mach-binary", "Mach-O binary (reverse)", 1.0f},

        // Audio/Video
        {"494433", 0, "audio", "audio/mpeg", "MP3 with ID3v2", 1.0f},
        {"FFFB", 0, "audio", "audio/mpeg", "MP3 audio", 0.9f},
        {"52494646", 0, "multimedia", "audio/wav", "WAV audio", 0.8f}, // RIFF header
        {"4F676753", 0, "multimedia", "application/ogg", "OGG container", 1.0f},
        {"664C6143", 0, "audio", "audio/flac", "FLAC audio", 1.0f},
        {"0000001466747970", 4, "video", "video/mp4", "MP4 video", 1.0f},
        {"1A45DFA3", 0, "video", "video/x-matroska", "Matroska video", 1.0f},

        // Text formats (usually don't have magic numbers, but some do)
        {"3C3F786D6C20", 0, "text", "application/xml", "XML document", 0.9f},
        {"EFBBBF", 0, "text", "text/plain", "UTF-8 BOM text", 0.8f},
        {"FFFE", 0, "text", "text/plain", "UTF-16 LE BOM text", 0.8f},
        {"FEFF", 0, "text", "text/plain", "UTF-16 BE BOM text", 0.8f}};

    for (const auto& def : patternDefs) {
        FilePattern pattern;
        pattern.patternHex = def.hex;
        pattern.offset = def.offset;
        pattern.fileType = def.type;
        pattern.mimeType = def.mime;
        pattern.description = def.desc;
        pattern.confidence = def.confidence;

        auto bytesResult = FileTypeDetector::hexToBytes(pattern.patternHex);
        if (bytesResult) {
            pattern.pattern = bytesResult.value();
            patterns.push_back(pattern);
        }
    }

    return patterns;
#endif
}

bool isBinaryData(std::span<const std::byte> data) {
    if (data.empty())
        return false;

    const auto* rawBytes = reinterpret_cast<const unsigned char*>(data.data());
    size_t checkLength = std::min(data.size(), size_t(512));
    size_t nullBytes = 0;
    size_t controlChars = 0;
    size_t printableChars = 0;

    for (size_t i = 0; i < checkLength; ++i) {
        unsigned char c = rawBytes[i];

        if (c == 0) {
            nullBytes++;
        } else if (c < 32 && c != '\t' && c != '\n' && c != '\r') {
            controlChars++;
        } else if (c >= 32 && c < 127) {
            printableChars++;
        } else if (c >= 0x80) {
            // Count a well-formed UTF-8 sequence as printable text.
            const size_t len = yams::common::wellFormedUtf8Length(rawBytes, i, checkLength);
            if (len > 0) {
                printableChars += len;
                i += len - 1;
            }
        }
    }

    // If we have null bytes, it's likely binary
    if (nullBytes > 0)
        return true;

    // If control characters exceed 10% of checked bytes, likely binary
    if (controlChars > checkLength / 10)
        return true;

    // If printable characters are less than 70%, likely binary
    if (static_cast<double>(printableChars) < static_cast<double>(checkLength) * 0.7)
        return true;

    return false;
}

std::string extractMagicNumber(std::span<const std::byte> data, size_t length) {
    return FileTypeDetector::bytesToHex(data, std::min(length, data.size()));
}

} // namespace yams::detection
