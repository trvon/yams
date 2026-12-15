#include <spdlog/spdlog.h>
#include <yams/extraction/text_extractor.h>
#include <yams/ingest/ingest_helpers.h>
#include <yams/metadata/metadata_repository.h>
#include <yams/profiling.h>

namespace yams::ingest {

namespace {
constexpr size_t kMaxLanguageDetectSampleBytes = 64ULL * 1024;
}

Result<void> persist_content_and_index(metadata::IMetadataRepository& meta, int64_t docId,
                                       const std::string& title, const std::string& text,
                                       const std::string& mime, const std::string& method) {
    YAMS_ZONE_SCOPED_N("ingest::persist_content_and_index");
    try {
        metadata::BatchContentEntry entry;
        entry.documentId = docId;
        entry.title = title;
        entry.contentText = text;
        entry.mimeType = mime;
        entry.extractionMethod = method;
        double langConfidence = 0.0;
        const std::string langSample = text.size() > kMaxLanguageDetectSampleBytes
                                           ? text.substr(0, kMaxLanguageDetectSampleBytes)
                                           : text;
        entry.language =
            yams::extraction::LanguageDetector::detectLanguage(langSample, &langConfidence);

        // Single atomic BEGIN IMMEDIATE transaction covering document_content, documents_fts,
        // and extraction_status (replaces 3 separate write-pool transactions).
        return meta.batchInsertContentAndIndex({std::move(entry)});
    } catch (const std::exception& e) {
        return Result<void>(Error{ErrorCode::InternalError, e.what()});
    } catch (...) {
        return Result<void>(Error{ErrorCode::InternalError, "persist_content_and_index: unknown"});
    }
}

} // namespace yams::ingest
