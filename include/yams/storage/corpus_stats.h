#pragma once

#include <nlohmann/json_fwd.hpp>
#include <chrono>
#include <cstdint>
#include <limits>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

namespace yams::storage {

/**
 * @brief Corpus-level statistics for adaptive search tuning.
 *
 * These metrics characterize the indexed corpus to inform the SearchTuner FSM
 * about optimal parameter selection (RRF k, component weights, etc.).
 *
 * Metrics are computed from database queries and cached with a configurable TTL.
 */
struct CorpusStats {
    // --- Size metrics ---
    int64_t docCount{0};           // Total documents indexed
    int64_t totalSizeBytes{0};     // Sum of all document sizes (file_size)
    double avgDocLengthBytes{0.0}; // Average document size in bytes

    // --- Content type ratios ---
    // Based on file extension classification
    double codeRatio{0.0};   // Fraction of code files (.cpp, .py, .js, .rs, .go, etc.)
    double proseRatio{0.0};  // Fraction of prose files (.md, .txt, .rst, .doc, etc.)
    double binaryRatio{0.0}; // Fraction of binary files (images, archives, executables, etc.)

    // --- Feature coverage ---
    int64_t embeddingCount{0};     // Documents with embeddings (has_embedding=1)
    double embeddingCoverage{0.0}; // embeddingCount / docCount

    int64_t tagCount{0};     // Total tag assignments (metadata key='tag' or 'tag:*')
    int64_t docsWithTags{0}; // Documents with at least one tag
    double tagCoverage{0.0}; // docsWithTags / docCount

    int64_t symbolCount{0};    // Total KG entities (from kg_doc_entities, all extractors)
    double symbolDensity{0.0}; // symbolCount / docCount (entities per document)

    // Entity counts split by extractor source.
    // nativeSymbolCount: legacy code symbols (extractor = 'symbol_extractor_v1', removed v0.20)
    // nerEntityCount: GLiNER NER annotations (extractor LIKE 'gliner%')
    // Keeping symbolCount as the unfiltered total so hasKnowledgeGraph() still works.
    int64_t nativeSymbolCount{0};
    double nativeSymbolDensity{0.0};
    int64_t nerEntityCount{0};
    double nerEntityDensity{0.0};

    // --- Path structure ---
    double pathDepthAvg{0.0};         // Average absolute path depth (number of '/' segments)
    double pathDepthMax{0.0};         // Maximum absolute path depth
    double pathRelativeDepthAvg{0.0}; // AVG(depth) - MIN(depth): nesting within corpus root

    // --- Extraction / retrieval readiness ---
    int64_t contentExtractedCount{0};
    double contentExtractedCoverage{0.0};
    int64_t ftsIndexedCount{0};
    double ftsIndexedCoverage{0.0};

    // --- Title coverage ---
    int64_t titleCount{0};
    double titleCoverage{0.0};

    // --- Language coverage ---
    int64_t docsWithLanguage{0};
    double languageCoverage{0.0};

    // --- KG topology richness ---
    int64_t kgEdgeCount{0};
    double kgEdgeDensity{0.0};
    // Relational edges only: excludes embedding kNN (semantic_neighbor), file lineage and
    // layout, text segments, entity-to-document attachments, and materialized topology
    // clusters, which exist on any indexed corpus and say nothing about knowledge-graph
    // structure.
    int64_t kgRelationalEdgeCount{0};
    double kgRelationalEdgeDensity{0.0};
    int64_t kgAliasCount{0};
    double kgAliasDensity{0.0};

    // --- Entity vectors (vector database, not the metadata DB) ---
    // Rows in entity_vectors. -1 means unknown: getCorpusStats() reads only the metadata DB,
    // so the count is filled in by callers that hold the vector database (SearchEngineBuilder).
    int64_t entityVectorCount{-1};

    // --- Language distribution (optional, for future use) ---
    std::unordered_map<std::string, int64_t> extensionCounts; // extension -> count

    // --- Timestamps ---
    int64_t computedAtMs{0}; // When these stats were computed (unix ms)
    int64_t ttlMs{60000};    // Cache TTL (default 60s)
    bool usedOnlineOverlay{false};
    int64_t reconciledComputedAtMs{0};
    bool pathDepthMaxApproximate{false};

    // --- Helpers ---
    [[nodiscard]] bool isExpired(int64_t nowMs) const noexcept {
        // Non-positive TTL means the snapshot should not be reused.
        if (ttlMs <= 0) {
            return true;
        }
        // Future/equal computed timestamps are not expired. This also avoids subtracting values
        // with opposite signs, which can overflow for corrupted/deserialized timestamps.
        if (nowMs <= computedAtMs) {
            return false;
        }
        // If computedAtMs + ttlMs would overflow int64_t, the expiration deadline is beyond any
        // representable nowMs and the snapshot cannot be considered expired by this clock value.
        if (computedAtMs > (std::numeric_limits<int64_t>::max() - ttlMs)) {
            return false;
        }
        return nowMs > (computedAtMs + ttlMs);
    }

    [[nodiscard]] bool isEmpty() const noexcept { return docCount == 0; }

    [[nodiscard]] bool isCodeDominant() const noexcept { return codeRatio > 0.7; }
    [[nodiscard]] bool isProseDominant() const noexcept { return proseRatio > 0.7; }
    [[nodiscard]] bool isMixed() const noexcept { return !isCodeDominant() && !isProseDominant(); }

    [[nodiscard]] bool hasKnowledgeGraph() const noexcept {
        return symbolDensity > 0.1 || nerEntityDensity > 0.1;
    }
    [[nodiscard]] bool hasPaths() const noexcept { return pathDepthAvg > 1.0; }
    [[nodiscard]] bool hasTags() const noexcept { return tagCoverage > 0.1; }
    [[nodiscard]] bool hasEmbeddings() const noexcept { return embeddingCoverage > 0.5; }
    [[nodiscard]] bool hasExtractedContent() const noexcept {
        return contentExtractedCoverage > 0.5;
    }
    [[nodiscard]] bool hasFtsIndexing() const noexcept { return ftsIndexedCoverage > 0.5; }
    [[nodiscard]] bool hasTitles() const noexcept { return titleCoverage > 0.1; }
    // Known-empty only; an unknown count (-1) is not treated as absent.
    [[nodiscard]] bool hasNoEntityVectors() const noexcept { return entityVectorCount == 0; }
    [[nodiscard]] bool hasRichGraphTopology() const noexcept {
        return kgRelationalEdgeDensity > 2.0 || kgAliasDensity > 1.0;
    }

    // Size classification for FSM
    [[nodiscard]] bool isMinimal() const noexcept { return docCount < 100; }
    [[nodiscard]] bool isSmall() const noexcept { return docCount < 1000; }
    [[nodiscard]] bool isLarge() const noexcept { return docCount >= 10000; }

    // Scientific corpus detection (benchmark-like prose corpora with weak structure)
    //
    // Uses pathRelativeDepthAvg (nesting depth within the corpus root) to avoid false
    // negatives from deep absolute filesystem paths — a corpus at /Users/x/papers/ with
    // all files in one folder has pathDepthAvg≈10 but pathRelativeDepthAvg≈0.
    //
    // Uses nativeSymbolDensity (native code-symbol entities only) rather than all KG entities
    // so GLiNER NER annotations, which are expected to be high in scientific prose corpora,
    // are not conflated with code structure signals. No in-tree extractor has produced native
    // code symbols since v0.20, so this term is zero unless a corpus predates that release.
    [[nodiscard]] bool isScientific() const noexcept {
        const bool flatPaths = pathRelativeDepthAvg < 1.5;
        const bool lowCodeStructure = tagCoverage < 0.1 && nativeSymbolDensity < 0.1;
        return isProseDominant() && (flatPaths || lowCodeStructure);
    }

    /**
     * @brief Serialize to JSON for daemon status / CLI output.
     */
    [[nodiscard]] nlohmann::json toJson() const;

    /**
     * @brief Create from JSON (for deserialization).
     */
    static CorpusStats fromJson(const nlohmann::json& j);
};

// File extension classification sets (used by getCorpusStats implementation)
namespace detail {

// Code file extensions
inline const std::unordered_set<std::string> kCodeExtensions = {
    // C/C++
    ".c",
    ".cc",
    ".cpp",
    ".cxx",
    ".h",
    ".hpp",
    ".hxx",
    ".hh",
    // Rust
    ".rs",
    // Go
    ".go",
    // Python
    ".py",
    ".pyw",
    ".pyi",
    // JavaScript/TypeScript
    ".js",
    ".jsx",
    ".ts",
    ".tsx",
    ".mjs",
    ".cjs",
    // Java/Kotlin/Scala
    ".java",
    ".kt",
    ".kts",
    ".scala",
    // C#/F#
    ".cs",
    ".fs",
    ".fsx",
    // Ruby
    ".rb",
    ".rake",
    // PHP
    ".php",
    // Swift
    ".swift",
    // Shell
    ".sh",
    ".bash",
    ".zsh",
    ".fish",
    // SQL
    ".sql",
    // Zig/Nim/V
    ".zig",
    ".nim",
    ".v",
    // Lua
    ".lua",
    // Perl
    ".pl",
    ".pm",
    // Assembly
    ".asm",
    ".s",
    // Web
    ".html",
    ".htm",
    ".css",
    ".scss",
    ".sass",
    ".less",
    // Config as code
    ".json",
    ".yaml",
    ".yml",
    ".toml",
    ".ini",
    ".xml",
    // Build files
    ".cmake",
    ".meson",
    ".gradle",
};

// Prose/documentation file extensions
inline const std::unordered_set<std::string> kProseExtensions = {
    ".md",   ".markdown", ".txt", ".text", ".rst", ".asciidoc", ".adoc", ".doc",
    ".docx", ".odt",      ".rtf", ".pdf",  ".tex", ".latex",    ".org",  ".wiki",
};

// Binary file extensions (non-text)
inline const std::unordered_set<std::string> kBinaryExtensions = {
    // Images
    ".png",
    ".jpg",
    ".jpeg",
    ".gif",
    ".bmp",
    ".ico",
    ".svg",
    ".webp",
    ".tiff",
    // Audio/Video
    ".mp3",
    ".mp4",
    ".wav",
    ".avi",
    ".mkv",
    ".mov",
    ".flac",
    ".ogg",
    // Archives
    ".zip",
    ".tar",
    ".gz",
    ".bz2",
    ".xz",
    ".7z",
    ".rar",
    // Executables
    ".exe",
    ".dll",
    ".so",
    ".dylib",
    ".a",
    ".o",
    ".obj",
    // Databases
    ".db",
    ".sqlite",
    ".sqlite3",
    // Fonts
    ".ttf",
    ".otf",
    ".woff",
    ".woff2",
    // Other binary
    ".bin",
    ".dat",
    ".iso",
    ".img",
};

} // namespace detail

} // namespace yams::storage
