// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright 2026 YAMS Contributors

// End-to-end ingestion surface fuzzer:
// - MIME / magic-byte detection (FileTypeDetector, isBinaryData, hex helpers)
// - Metadata & path normalization/sanitization (computePathDerivedValues,
// populatePathDerivedFields)
// - Built-in extractors & format handlers (TextExtractorFactory, HtmlTextExtractor,
//   PlainTextExtractor, TextBasicHandler, EncodingDetector, title/section detection)
// - Content-defined (RabinChunker) and text-level (DocumentChunker) chunking boundaries
//
// Strict input cap: 256 KiB per input so long server fuzz campaigns remain fast and leak-free.

#include <spdlog/spdlog.h>

#include <yams/chunking/chunker.h>
#include <yams/common/utf8_utils.h>
#include <yams/detection/file_type_detector.h>
#include <yams/extraction/format_handlers/text_basic_handler.hpp>
#include <yams/extraction/html_text_extractor.h>
#include <yams/extraction/plain_text_extractor.h>
#include <yams/extraction/text_extractor.h>
#include <yams/extraction/title_util.h>
#include <yams/metadata/document_metadata.h>
#include <yams/metadata/path_utils.h>
#include <yams/vector/document_chunker.h>

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <span>
#include <string>
#include <string_view>
#include <vector>

namespace {

constexpr std::size_t kMaxInputBytes = std::size_t{256} * 1024;
constexpr std::size_t kMaxTextChunkBytes = std::size_t{16} * 1024;

void fuzzRequire(bool condition) {
    if (!condition) {
        __builtin_trap();
    }
}

bool isValidUtf8(std::string_view text) {
    return yams::common::sanitizeUtf8Strict(text) == text;
}

yams::detection::FileTypeDetector& initializedDetector() {
    static auto& detector = []() -> yams::detection::FileTypeDetector& {
        spdlog::set_level(spdlog::level::off);
        auto& inst = yams::detection::FileTypeDetector::instance();
        yams::detection::FileTypeDetectorConfig cfg;
        cfg.useLibMagic = false;
        cfg.useBuiltinPatterns = true;
        cfg.useCustomPatterns = false;
        cfg.cacheResults = false;
        cfg.maxBytesToRead = 512;
        (void)inst.initialize(cfg);
        return inst;
    }();
    return detector;
}

std::string pickExtension(std::uint8_t selector, std::string_view rawTail) {
    static constexpr std::array<std::string_view, 12> kKnownExts = {
        ".txt", ".html", ".htm", ".md",  ".json", ".xml",
        ".pdf", ".epub", ".zip", ".csv", ".cpp",  ".bin",
    };
    if ((selector & 0x0FU) < kKnownExts.size()) {
        return std::string(kKnownExts[selector & 0x0FU]);
    }
    const std::size_t len = std::min<std::size_t>(rawTail.size(), 16);
    return "." + std::string(rawTail.substr(0, len));
}

void fuzzDetection(std::span<const std::byte> payload, const std::string& ext,
                   std::string_view rawPrefix) {
    auto& detector = initializedDetector();

    if (auto detected = detector.detectFromBuffer(payload); detected.has_value()) {
        const auto& sig = detected.value();
        fuzzRequire(!sig.mimeType.empty());
        fuzzRequire(sig.confidence >= 0.0f && sig.confidence <= 1.0f);
        (void)detector.isTextMimeType(sig.mimeType);
        (void)detector.isBinaryMimeType(sig.mimeType);
        (void)detector.getFileTypeCategory(sig.mimeType);
    }

    (void)yams::detection::isBinaryData(payload);
    (void)yams::detection::extractMagicNumber(payload, 8);

    const std::string extMime = yams::detection::FileTypeDetector::getMimeTypeFromExtension(ext);
    fuzzRequire(!extMime.empty());
    (void)detector.isTextMimeType(extMime);
    (void)detector.isBinaryMimeType(extMime);
    (void)detector.getFileTypeCategory(extMime);

    // bytesToHex -> hexToBytes round-trip invariant on bounded prefix.
    const std::size_t hexSliceLen = std::min<std::size_t>(payload.size(), 16);
    const std::string hex =
        yams::detection::FileTypeDetector::bytesToHex(payload.first(hexSliceLen), hexSliceLen);
    if (hexSliceLen > 0) {
        auto decoded = yams::detection::FileTypeDetector::hexToBytes(hex);
        fuzzRequire(decoded.has_value());
        fuzzRequire(decoded.value().size() == hexSliceLen);
        fuzzRequire(std::equal(decoded.value().begin(), decoded.value().end(), payload.begin()));
    }

    // Exercise hexToBytes on untrusted text.
    const std::size_t untrustedHexLen = std::min<std::size_t>(rawPrefix.size(), 64);
    (void)yams::detection::FileTypeDetector::hexToBytes(
        std::string(rawPrefix.substr(0, untrustedHexLen)));
}

void fuzzPathAndMetadata(std::string_view candidatePath, const std::string& ext) {
    const std::string boundedPath(
        candidatePath.substr(0, std::min<std::size_t>(512, candidatePath.size())));
    const auto derived = yams::metadata::computePathDerivedValues(boundedPath);
    fuzzRequire(derived.pathDepth >= 0);

    yams::metadata::DocumentInfo info;
    info.filePath = boundedPath;
    info.fileName = "fuzz_doc" + ext;
    info.fileExtension = ext;
    info.mimeType = yams::detection::FileTypeDetector::getMimeTypeFromExtension(ext);
    yams::metadata::populatePathDerivedFields(info);

    fuzzRequire(info.filePath == derived.normalizedPath);
    fuzzRequire(info.pathHash == derived.pathHash);
    fuzzRequire(info.pathDepth == derived.pathDepth);
}

std::string fuzzExtractors(std::span<const std::byte> payload, const std::string& ext,
                           std::uint8_t modeByte, std::string_view querySlice) {
    const std::string_view payloadText(reinterpret_cast<const char*>(payload.data()),
                                       payload.size());
    const bool inputValidUtf8 = isValidUtf8(payloadText);

    yams::extraction::ExtractionConfig cfg;
    cfg.maxFileSize = kMaxInputBytes;
    cfg.detectLanguage = payload.size() <= 4096;
    cfg.extractMetadata = true;
    cfg.preserveFormatting = (modeByte & 0x01U) != 0U;

    std::string extractedText;

    // 1. Factory-selected extractor for the chosen extension.
    if (auto factoryExtractor = yams::extraction::TextExtractorFactory::instance().create(ext);
        factoryExtractor != nullptr) {
        auto res = factoryExtractor->extractFromBuffer(payload, cfg);
        if (res.has_value() && res.value().success && !res.value().text.empty()) {
            extractedText = res.value().text;
        }
    }

    // 2. HTML extractor + UTF-8 and size bound oracles.
    {
        yams::extraction::HtmlTextExtractor html;
        auto htmlRes = html.extractFromBuffer(payload, cfg);
        fuzzRequire(htmlRes.has_value());
        if (htmlRes.value().success) {
            const auto tagCount =
                static_cast<std::size_t>(std::count(payloadText.begin(), payloadText.end(), '<'));
            fuzzRequire(htmlRes.value().text.size() <= payload.size() + tagCount + 1);
            fuzzRequire(!inputValidUtf8 || isValidUtf8(htmlRes.value().text));
            if (extractedText.empty()) {
                extractedText = htmlRes.value().text;
            }
        }
    }

    // 3. Plain-text extractor.
    {
        yams::extraction::PlainTextExtractor plain;
        auto plainRes = plain.extractFromBuffer(payload, cfg);
        fuzzRequire(plainRes.has_value());
        if (extractedText.empty() && plainRes.value().success) {
            extractedText = plainRes.value().text;
        }
    }

    // 4. Format handler (TextBasicHandler) with fuzzed query parameters.
    {
        yams::extraction::format::TextBasicHandler handler;
        yams::extraction::format::ExtractionQuery query;
        static constexpr std::array<const char*, 3> kFormats = {"text", "markdown", "json"};
        query.format = kFormats[(modeByte >> 1U) % kFormats.size()];
        query.scope = ((modeByte & 0x08U) != 0U) ? yams::extraction::format::Scope::Range
                                                 : yams::extraction::format::Scope::All;
        if (query.scope == yams::extraction::format::Scope::Range) {
            query.range =
                std::string(querySlice.substr(0, std::min<std::size_t>(querySlice.size(), 32)));
        }
        if ((modeByte & 0x10U) != 0U && !querySlice.empty()) {
            query.search =
                std::string(querySlice.substr(0, std::min<std::size_t>(querySlice.size(), 16)));
            query.maxMatches = 16;
        }
        (void)handler.supports(yams::detection::FileTypeDetector::getMimeTypeFromExtension(ext),
                               ext);
        (void)handler.extract(payload, query);
    }

    // 5. Encoding, title, and section helpers.
    (void)yams::extraction::EncodingDetector::detectEncoding(payload);
    (void)yams::extraction::util::extractHtmlTitle(payloadText);
    (void)yams::extraction::util::detectDocumentSections(payloadText);

    if (extractedText.empty()) {
        extractedText = yams::common::sanitizeUtf8Strict(payloadText);
    } else {
        extractedText = yams::common::sanitizeUtf8Strict(extractedText);
    }
    return extractedText;
}

void fuzzChunking(std::span<const std::byte> payload, const std::string& text,
                  std::uint8_t chunkByte, std::uint8_t sizeByte) {
    // 1. Content-defined chunking (RabinChunker) with exact byte-coverage oracle.
    {
        yams::chunking::ChunkingConfig cdcCfg;
        cdcCfg.minChunkSize = std::size_t{64} + (static_cast<std::size_t>(sizeByte) * 16);
        cdcCfg.targetChunkSize = cdcCfg.minChunkSize * 2;
        cdcCfg.maxChunkSize = cdcCfg.targetChunkSize * 2;

        yams::chunking::RabinChunker chunker(cdcCfg);
        auto chunks = chunker.chunkDataLazy(payload);
        std::size_t covered = 0;
        for (const auto& chunk : chunks) {
            fuzzRequire(chunk.offset == covered);
            fuzzRequire(chunk.size > 0);
            fuzzRequire(chunk.offset + chunk.size <= payload.size());
            covered += chunk.size;
        }
        fuzzRequire(covered == payload.size());
    }

    // 2. Document-level text chunking strategies on bounded sanitized UTF-8 text.
    if (text.empty()) {
        return;
    }
    const std::string boundedText =
        text.size() > kMaxTextChunkBytes ? text.substr(0, kMaxTextChunkBytes) : text;

    yams::vector::ChunkingConfig docCfg;
    docCfg.min_chunk_size = std::size_t{16} + (static_cast<std::size_t>(sizeByte & 0x3FU) * 4);
    docCfg.target_chunk_size = docCfg.min_chunk_size + 64;
    docCfg.max_chunk_size = docCfg.target_chunk_size + 128;
    docCfg.overlap_size = std::min<std::size_t>(docCfg.min_chunk_size / 2, 32);
    docCfg.use_token_count = (chunkByte & 0x10U) != 0U;

    std::unique_ptr<yams::vector::DocumentChunker> docChunker;
    switch (chunkByte & 0x07U) {
        case 0:
            docCfg.strategy = yams::vector::ChunkingStrategy::FIXED_SIZE;
            docChunker = std::make_unique<yams::vector::FixedSizeChunker>(docCfg);
            break;
        case 1:
            docCfg.strategy = yams::vector::ChunkingStrategy::SENTENCE_BASED;
            docChunker = std::make_unique<yams::vector::SentenceBasedChunker>(docCfg);
            break;
        case 2:
            docCfg.strategy = yams::vector::ChunkingStrategy::PARAGRAPH_BASED;
            docChunker = std::make_unique<yams::vector::ParagraphBasedChunker>(docCfg);
            break;
        case 3:
            docCfg.strategy = yams::vector::ChunkingStrategy::RECURSIVE;
            docChunker = std::make_unique<yams::vector::RecursiveTextSplitter>(docCfg);
            break;
        default:
            docCfg.strategy = yams::vector::ChunkingStrategy::MARKDOWN_AWARE;
            docChunker = std::make_unique<yams::vector::MarkdownChunker>(docCfg);
            break;
    }

    auto chunks = docChunker->chunkDocument(boundedText, "fuzz-doc-hash");
    for (const auto& chunk : chunks) {
        fuzzRequire(chunk.start_offset <= chunk.end_offset);
    }
}

} // namespace

extern "C" int LLVMFuzzerTestOneInput(const std::uint8_t* data, std::size_t size) {
    if (data == nullptr || size < 4 || size > kMaxInputBytes) {
        return 0;
    }

    const std::uint8_t extSelector = data[0];
    const std::uint8_t modeByte = data[1];
    const std::uint8_t chunkByte = data[2];
    const std::uint8_t sizeByte = data[3];

    const std::uint8_t* body = data + 4;
    const std::size_t bodySize = size - 4;
    const std::string_view bodyText(reinterpret_cast<const char*>(body), bodySize);

    // Split optional NUL-delimited path prefix from document payload when present.
    std::string_view candidatePath = bodyText;
    std::size_t payloadOffset = 0;
    if (const std::size_t nulPos = bodyText.find('\0');
        nulPos != std::string_view::npos && nulPos < 512) {
        candidatePath = bodyText.substr(0, nulPos);
        payloadOffset = nulPos + 1;
    }

    const auto payloadBytes = std::span<const std::byte>(
        reinterpret_cast<const std::byte*>(body + payloadOffset), bodySize - payloadOffset);
    const std::string ext = pickExtension(extSelector, candidatePath);

    fuzzDetection(payloadBytes, ext, candidatePath);
    fuzzPathAndMetadata(candidatePath, ext);
    const std::string extracted = fuzzExtractors(payloadBytes, ext, modeByte, candidatePath);
    fuzzChunking(payloadBytes, extracted, chunkByte, sizeByte);
    return 0;
}
