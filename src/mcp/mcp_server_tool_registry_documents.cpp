// SPDX-License-Identifier: GPL-3.0-or-later
#include <yams/mcp/error_handling.h>
#include <yams/mcp/mcp_server.h>

#include <optional>
#include <sstream>
#include <string>

namespace yams::mcp {

void MCPServer::registerDocumentToolRegistry() {
    ToolAnnotation readOnlyAnnotation{.readOnlyHint = true,
                                      .destructiveHint = false,
                                      .idempotentHint = true,
                                      .openWorldHint = false};
    ToolAnnotation addAnnotation{.readOnlyHint = false,
                                 .destructiveHint = false,
                                 .idempotentHint = false,
                                 .openWorldHint = false};
    ToolAnnotation deleteAnnotation{.readOnlyHint = false,
                                    .destructiveHint = true,
                                    .idempotentHint = false,
                                    .openWorldHint = false};
    ToolAnnotation updateAnnotation{.readOnlyHint = false,
                                    .destructiveHint = true,
                                    .idempotentHint = true,
                                    .openWorldHint = false};

    toolRegistry_->registerTool<MCPDownloadRequest, MCPDownloadResponse>(
        "download", [this](const MCPDownloadRequest& req) { return handleDownload(req); },
        json{
            {"type", "object"},
            {"properties",
             {{"url", {{"type", "string"}, {"description", "URL to download"}}},
              {"headers",
               {{"type", "array"},
                {"items", {{"type", "string"}}},
                {"description", "HTTP headers"}}},
              {"checksum", {{"type", "string"}, {"description", "Expected checksum (algo:hex)"}}},
              {"concurrency",
               {{"type", "integer"},
                {"description", "Number of concurrent connections"},
                {"default", 4}}},
              {"chunk_size_bytes",
               {{"type", "integer"}, {"description", "Chunk size in bytes"}, {"default", 8388608}}},
              {"timeout_ms",
               {{"type", "integer"},
                {"description", "Per-connection timeout in milliseconds"},
                {"default", 60000}}},
              {"resume",
               {{"type", "boolean"},
                {"description", "Attempt to resume interrupted downloads"},
                {"default", true}}},
              {"proxy", {{"type", "string"}, {"description", "Proxy URL (optional)"}}},
              {"follow_redirects",
               {{"type", "boolean"}, {"description", "Follow HTTP redirects"}, {"default", true}}},
              {"store_only",
               {{"type", "boolean"},
                {"description", "Store only in CAS without writing export path"},
                {"default", true}}},
              {"export_path",
               {{"type", "string"}, {"description", "Export path (when store_only is false)"}}},
              {"overwrite",
               {{"type", "string"},
                {"description", "Overwrite policy: never|if-different-etag|always"},
                {"default", "never"}}},
              {"post_index",
               {{"type", "boolean"},
                {"description", "Index the downloaded artifact after storing"},
                {"default", true}}},
              {"tags",
               {{"type", "array"},
                {"items", {{"type", "string"}}},
                {"description", "Tags to apply when indexing"}}},
              {"metadata",
               {{"type", "object"}, {"description", "Metadata key/value pairs for indexing"}}},
              {"collection", {{"type", "string"}, {"description", "Collection name for indexing"}}},
              {"snapshot_id", {{"type", "string"}, {"description", "Snapshot ID for indexing"}}},
              {"snapshot_label",
               {{"type", "string"}, {"description", "Snapshot label for indexing"}}}}},
            {"required", json::array({"url"})}},
        "Download files from URLs and store them in YAMS content-addressed storage; optionally "
        "post-index the artifact.",
        "Download Files", addAnnotation);

    toolRegistry_->registerTool<MCPDownloadJobsRequest, MCPDownloadJobsResponse>(
        "download_jobs",
        [this](const MCPDownloadJobsRequest& req) { return handleDownloadJobs(req); },
        json{{"type", "object"},
             {"properties",
              {{"action",
                {{"type", "string"},
                 {"enum", json::array({"status", "list", "cancel"})},
                 {"default", "status"}}},
               {"job_id", {{"type", "string"}, {"description", "Job id for status/cancel"}}}}}},
        "Manage daemon download jobs (status, list, or cancel)", "Download Jobs",
        readOnlyAnnotation);

    toolRegistry_->registerTool<MCPStoreDocumentRequest, MCPStoreDocumentResponse>(
        "add", [this](const MCPStoreDocumentRequest& req) { return handleStoreDocument(req); },
        json{{"type", "object"},
             {"properties",
              {{"path",
                {{"type", "string"},
                 {"description", "Single file or directory path for this add call"}}},
               {"content", {{"type", "string"}, {"description", "Inline document content"}}},
               {"name", {{"type", "string"}, {"description", "Document name (for stdin/content)"}}},
               {"mime_type", {{"type", "string"}, {"description", "MIME type override"}}},
               {"disable_auto_mime",
                {{"type", "boolean"}, {"description", "Disable automatic MIME detection"}}},
               {"no_embeddings",
                {{"type", "boolean"},
                 {"description", "Disable automatic embedding generation"},
                 {"default", false}}},
               {"collection", {{"type", "string"}, {"description", "Collection name"}}},
               {"snapshot_id", {{"type", "string"}, {"description", "Snapshot ID"}}},
               {"snapshot_label", {{"type", "string"}, {"description", "Snapshot label"}}},
               {"recursive",
                {{"type", "boolean"},
                 {"description", "Recursively add files from directories"},
                 {"default", false}}},
               {"include",
                {{"type", "array"},
                 {"items", {{"type", "string"}}},
                 {"description", "Include patterns for recursive adds"}}},
               {"exclude",
                {{"type", "array"},
                 {"items", {{"type", "string"}}},
                 {"description", "Exclude patterns for recursive adds"}}},
               {"tags",
                {{"type", "array"},
                 {"items", {{"type", "string"}}},
                 {"description", "Document tags"}}},
               {"metadata", {{"type", "object"}, {"description", "Metadata key/value pairs"}}},
               {"expect_hash",
                {{"type", "string"},
                 {"description",
                  "CAS precondition: expected current head SHA-256 hash (or 'none' to require "
                  "non-existence)"}}},
               {"if_not_exists",
                {{"type", "boolean"},
                 {"description",
                  "CAS precondition: fail if a document with the same name already exists "
                  "(mutually exclusive with expect_hash)"},
                 {"default", false}}}}}},
        "Store one file or one directory per call with deduplication; for multiple files use "
        "repeated add calls or a recursive directory path; mirrors CLI add",
        "Add Documents", addAnnotation);

    toolRegistry_->registerTool<MCPRetrieveDocumentRequest, MCPRetrieveDocumentResponse>(
        "get",
        [this](const MCPRetrieveDocumentRequest& req) { return handleRetrieveDocument(req); },
        json{{"type", "object"},
             {"properties",
              {{"hash", {{"type", "string"}, {"description", "Document hash"}}},
               {"name", {{"type", "string"}, {"description", "Document name (optional)"}}},
               {"output_path", {{"type", "string"}, {"description", "Output file path"}}},
               {"include_content",
                {{"type", "boolean"},
                 {"description", "Include content in response"},
                 {"default", true}}},
               {"use_session",
                {{"type", "boolean"},
                 {"description", "Use current session scope for name resolution"},
                 {"default", true}}},
               {"session", {{"type", "string"}, {"description", "Session name override"}}},
               {"version",
                {{"type", "integer"},
                 {"minimum", 1},
                 {"description", "1-based version number for a named document"}}}}}},
        "Retrieve documents from storage by hash with optional knowledge graph expansion",
        "Get Documents", readOnlyAnnotation);

    toolRegistry_->registerRawTool(
        "list",
        [this](const json& args) mutable -> boost::asio::awaitable<json> {
            try {
                auto req = MCPListDocumentsRequest::fromJson(args);
                auto result = co_await handleListDocuments(req);

                if (!result) {
                    co_return yams::mcp::wrapToolResultStructured(
                        json::array(
                            {content::text(std::string("Error: ") + result.error().message)}),
                        std::nullopt, true);
                }

                const auto& out = result.value();
                std::ostringstream summary;
                summary << "List documents";
                if (!req.pattern.empty()) {
                    summary << " (pattern='" << req.pattern << "')";
                } else if (!req.name.empty()) {
                    summary << " (name='" << req.name << "')";
                }
                summary << ": total=" << out.total << ", returned=" << out.documents.size();
                if (req.limit > 0) {
                    summary << ", limit=" << req.limit;
                }
                if (req.offset > 0) {
                    summary << ", offset=" << req.offset;
                }

                std::optional<json> structured;
                if (negotiatedProtocolVersion_ >= "2024-11-05") {
                    structured = json{{"type", "tool_result"}, {"data", out.toJson()}};
                }
                co_return yams::mcp::wrapToolResultStructured(
                    json::array({content::text(summary.str())}), std::move(structured),
                    /*is_error=*/false);
            } catch (const json::exception& e) {
                co_return yams::mcp::wrapToolResultStructured(
                    json::array({content::text(std::string("JSON error: ") + e.what())}),
                    std::nullopt, true);
            } catch (const std::exception& e) {
                co_return yams::mcp::wrapToolResultStructured(
                    json::array({content::text(std::string("Error: ") + e.what())}), std::nullopt,
                    true);
            }
        },
        json{
            {"type", "object"},
            {"properties",
             {{"pattern", {{"type", "string"}, {"description", "Name pattern filter"}}},
              {"name", {{"type", "string"}, {"description", "Exact name filter (optional)"}}},
              {"tags",
               {{"type", "array"},
                {"items", {{"type", "string"}}},
                {"description", "Filter by tags"}}},
              {"match_all_tags",
               {{"type", "boolean"},
                {"description", "Require all tags to match (AND logic)"},
                {"default", false}}},
              {"type",
               {{"type", "string"},
                {"description", "Filter by file type (e.g., text, binary, code)"}}},
              {"mime", {{"type", "string"}, {"description", "Filter by MIME type"}}},
              {"extension",
               {{"type", "string"}, {"description", "Filter by file extension (e.g., .cpp, md)"}}},
              {"binary",
               {{"type", "boolean"},
                {"description", "Include only binary documents"},
                {"default", false}}},
              {"text",
               {{"type", "boolean"},
                {"description", "Include only text documents"},
                {"default", false}}},
              {"recent", {{"type", "integer"}, {"description", "Show N most recent documents"}}},
              {"sort_by",
               {{"type", "string"},
                {"description", "Sort field (e.g., modified, indexed, created, size, name)"},
                {"default", "modified"}}},
              {"sort_order",
               {{"type", "string"},
                {"enum", json::array({"asc", "desc"})},
                {"description", "Sort direction"},
                {"default", "desc"}}},
              {"paths_only",
               {{"type", "boolean"},
                {"description", "Output only file paths"},
                {"default", false}}},
              {"include_diff",
               {{"type", "boolean"},
                {"description", "Include structured diff when 'name' is a local file"},
                {"default", false}}},
              {"include_metadata",
               {{"type", "boolean"},
                {"description", "Include document metadata key/value pairs in each result item"},
                {"default", false}}},
              {"collection",
               {{"type", "string"},
                {"description", "Filter by collection name (always ANDed with other filters)"}}},
              {"use_session",
               {{"type", "boolean"},
                {"description", "Scope listing to the active or named session"},
                {"default", true}}},
              {"session", {{"type", "string"}, {"description", "Session name override"}}},
              {"changes",
               {{"type", "boolean"},
                {"description", "Show recent document changes within change_window"},
                {"default", false}}},
              {"change_window",
               {{"type", "string"},
                {"description", "Time window for change tracking (e.g., 24h, 7d)"}}},
              {"since",
               {{"type", "string"},
                {"description", "Filter changes since an ISO 8601 or relative timestamp"}}},
              {"metadata_filters",
               {{"type", "object"}, {"description", "Metadata key/value filters (AND semantics)"}}},
              {"limit",
               {{"type", "integer"},
                {"description", "Maximum number of results"},
                {"default", 100}}},
              {"offset",
               {{"type", "integer"}, {"description", "Offset for pagination"}, {"default", 0}}}}}},
        "List documents with filtering by pattern, tags, type, or recency", "List Documents",
        readOnlyAnnotation);

    toolRegistry_->registerTool<MCPFileHistoryRequest, MCPFileHistoryResponse>(
        "file_history", [this](const MCPFileHistoryRequest& req) { return handleFileHistory(req); },
        json{{"type", "object"},
             {"properties",
              {{"filepath",
                {{"type", "string"},
                 {"description", "Document path or name to inspect version history for"}}},
               {"name",
                {{"type", "string"},
                 {"description", "Alias for filepath: document name or path"}}}}}},
        "List indexed version history for a document across snapshots", "File History",
        readOnlyAnnotation);

    toolRegistry_->registerTool<MCPDiffRequest, MCPDiffResponse>(
        "diff", [this](const MCPDiffRequest& req) { return handleDiff(req); },
        json{{"type", "object"},
             {"properties",
              {{"name",
                {{"type", "string"},
                 {"description", "Document name or path for version-to-version diff"}}},
               {"from_version",
                {{"type", "integer"},
                 {"minimum", 1},
                 {"description", "1-based source version number (document mode)"}}},
               {"to_version",
                {{"type", "integer"},
                 {"minimum", 1},
                 {"description", "1-based target version number (document mode)"}}},
               {"hash_a",
                {{"type", "string"}, {"description", "Source document SHA-256 hash (hash mode)"}}},
               {"hash_b",
                {{"type", "string"}, {"description", "Target document SHA-256 hash (hash mode)"}}},
               {"context_lines",
                {{"type", "integer"},
                 {"minimum", 0},
                 {"maximum", 10000},
                 {"description", "Unified diff context lines"},
                 {"default", 3}}},
               {"max_bytes",
                {{"type", "integer"},
                 {"minimum", 1},
                 {"description", "Maximum bytes for the unified diff text before truncation"},
                 {"default", 32768}}}}}},
        "Compute a unified diff between two document hashes or two versions of a document",
        "Diff Documents", readOnlyAnnotation);

    toolRegistry_->registerTool<MCPStatusRequest, MCPStatusResponse>(
        "status", [this](const MCPStatusRequest& req) { return handleGetStatus(req); },
        json{{"type", "object"},
             {"properties",
              {{"detailed",
                {{"type", "boolean"},
                 {"description", "Include verbose metrics"},
                 {"default", false}}}}}},
        "Get daemon status, readiness, and metrics", "Get Status", readOnlyAnnotation);

    toolRegistry_->registerTool<MCPDoctorRequest, MCPDoctorResponse>(
        "doctor", [this](const MCPDoctorRequest& req) { return handleDoctor(req); },
        json{{"type", "object"},
             {"properties",
              {{"verbose",
                {{"type", "boolean"},
                 {"description", "Include detailed subsystem diagnostics"},
                 {"default", true}}}}}},
        "Diagnose daemon IPC connectivity, socket path, and readiness", "Doctor",
        readOnlyAnnotation);

    toolRegistry_->registerTool<MCPDeleteByNameRequest, MCPDeleteByNameResponse>(
        "delete_by_name",
        [this](const MCPDeleteByNameRequest& req) { return handleDeleteByName(req); },
        json{
            {"type", "object"},
            {"properties",
             {{"name", {{"type", "string"}, {"description", "Single document name to delete"}}},
              {"names",
               {{"type", "array"},
                {"items", {{"type", "string"}}},
                {"description", "Multiple document names to delete"}}},
              {"pattern", {{"type", "string"}, {"description", "Glob pattern for matching names"}}},
              {"dry_run",
               {{"type", "boolean"},
                {"description", "Preview what would be deleted"},
                {"default", false}}}}}},
        "Delete documents by name, names array, or pattern", "Delete Documents", deleteAnnotation);

    toolRegistry_->registerTool<MCPUpdateMetadataRequest, MCPUpdateMetadataResponse>(
        "update", [this](const MCPUpdateMetadataRequest& req) { return handleUpdateMetadata(req); },
        json{{"type", "object"},
             {"properties",
              {{"hash", {{"type", "string"}, {"description", "Document hash"}}},
               {"name", {{"type", "string"}, {"description", "Document name"}}},
               {"path", {{"type", "string"}, {"description", "Explicit path to match"}}},
               {"names",
                {{"type", "array"},
                 {"items", {{"type", "string"}}},
                 {"description", "Multiple document names to update"}}},
               {"pattern", {{"type", "string"}, {"description", "Glob-like pattern"}}},
               {"latest",
                {{"type", "boolean"},
                 {"description", "Select newest when ambiguous"},
                 {"default", false}}},
               {"oldest",
                {{"type", "boolean"},
                 {"description", "Select oldest when ambiguous"},
                 {"default", false}}},
               {"metadata",
                {{"type", "object"}, {"description", "Metadata key-value pairs to update"}}},
               {"tags",
                {{"type", "array"},
                 {"items", {{"type", "string"}}},
                 {"description", "Tags to add"}}},
               {"remove_tags",
                {{"type", "array"},
                 {"items", {{"type", "string"}}},
                 {"description", "Tags to remove"}}},
               {"dry_run",
                {{"type", "boolean"},
                 {"description", "Preview changes only"},
                 {"default", false}}}}}},
        "Update metadata/tags by hash, name, path, names[], or pattern", "Update Metadata",
        updateAnnotation);
}
} // namespace yams::mcp
