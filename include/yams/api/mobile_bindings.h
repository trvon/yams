#pragma once

#ifdef __cplusplus
#include <cstddef>
#include <cstdint>
extern "C" {
#else
#include <stddef.h>
#include <stdint.h>
#endif

#define YAMS_MOBILE_API_VERSION_MAJOR 1U
#define YAMS_MOBILE_API_VERSION_MINOR 0U
#define YAMS_MOBILE_API_VERSION_PATCH 0U

#define YAMS_MOBILE_MAKE_VERSION(major, minor, patch)                                              \
    ((((uint32_t)(major)) << 16U) | (((uint32_t)(minor)) << 8U) | ((uint32_t)(patch)))

#define YAMS_MOBILE_API_VERSION                                                                    \
    YAMS_MOBILE_MAKE_VERSION(YAMS_MOBILE_API_VERSION_MAJOR, YAMS_MOBILE_API_VERSION_MINOR,         \
                             YAMS_MOBILE_API_VERSION_PATCH)

#ifndef YAMS_MOBILE_API
#if defined(_WIN32) && !defined(YAMS_STATIC)
#ifdef yams_mobile_EXPORTS
#define YAMS_MOBILE_API __declspec(dllexport)
#else
#define YAMS_MOBILE_API __declspec(dllimport)
#endif
#else
#define YAMS_MOBILE_API __attribute__((visibility("default")))
#endif
#endif

/**
 * ABI version for mobile bindings. Increment MAJOR on breaking changes.
 */
typedef struct yams_mobile_version_info {
    uint16_t major;
    uint16_t minor;
    uint16_t patch;
} yams_mobile_version_info;

/**
 * Status codes returned by the mobile bindings.
 */
typedef enum yams_mobile_status {
    YAMS_MOBILE_STATUS_OK = 0,
    YAMS_MOBILE_STATUS_INVALID_ARGUMENT = 1,
    YAMS_MOBILE_STATUS_NOT_INITIALIZED = 2,
    YAMS_MOBILE_STATUS_INTERNAL_ERROR = 3,
    YAMS_MOBILE_STATUS_TIMEOUT = 4,
    YAMS_MOBILE_STATUS_UNAVAILABLE = 5,
    YAMS_MOBILE_STATUS_NOT_FOUND = 6,
    YAMS_MOBILE_STATUS_UNKNOWN = 255
} yams_mobile_status;

/**
 * Opaque context handle representing a configured search/grep environment.
 */
typedef struct yams_mobile_context_t yams_mobile_context_t;

typedef enum yams_mobile_backend_mode {
    YAMS_MOBILE_BACKEND_EMBEDDED = 0,
    YAMS_MOBILE_BACKEND_DAEMON = 1
} yams_mobile_backend_mode;

/** Feature toggle bit for `yams_mobile_context_config.flags`: enable group-commit WAL `.ypk`
 * packed storage engine for small objects in `YAMS_MOBILE_BACKEND_EMBEDDED` mode.
 *
 * One-way compatibility: a packed context reads legacy loose CAS objects transparently, but once
 * objects are written to `.ypk` packs under `working_directory/storage/packs/`, subsequent opens
 * of that directory must continue passing `YAMS_MOBILE_FLAG_PACKED_STORAGE` (reopening with
 * `flags = 0` uses loose-only CAS and will not see packed objects). Rejected in daemon mode. */
#define YAMS_MOBILE_FLAG_PACKED_STORAGE ((uint32_t)1U << 0U)

typedef struct yams_mobile_context_config {
    uint32_t struct_size; /**< Size of this struct for forward compatibility (set to sizeof). */
    uint32_t version;     /**< Packed API version from `YAMS_MOBILE_API_VERSION`. */
    uint32_t reserved;    /**< Reserved for future use; set to 0. */
    const char* working_directory;  /**< Root path for metadata/storage; UTF-8, nullable */
    const char* cache_directory;    /**< Optional cache directory override */
    const char* telemetry_sink;     /**< Optional sink identifier ("console", "stderr", "noop", or
                                       "file:/path") */
    uint32_t max_worker_threads;    /**< 0 => auto */
    uint32_t flags;                 /**< Bitmask of `YAMS_MOBILE_FLAG_*` toggles (0 => defaults) */
    uint32_t backend_mode;          /**< 0 => embedded (default), 1 => daemon */
    const char* daemon_socket_path; /**< Optional daemon socket override when backend_mode=daemon */
} yams_mobile_context_config;

/**
 * Basic request envelope shared by grep and search flows.
 */
typedef struct yams_mobile_request_header {
    uint32_t struct_size;       /**< Size of this struct (set to sizeof). */
    uint32_t version;           /**< Packed API version from `YAMS_MOBILE_API_VERSION`. */
    uint32_t flags;             /**< Reserved flags for request-specific toggles; set to 0. */
    const char* correlation_id; /**< Optional identifier for tracing */
    uint32_t timeout_ms;        /**< 0 => default */
} yams_mobile_request_header;

/**
 * Represents a UTF-8 string slice owned by the callee.
 */
typedef struct yams_mobile_string_view {
    const char* data;
    size_t length;
} yams_mobile_string_view;

/**
 * Grep parameters (subset of CLI options).
 */
typedef struct yams_mobile_grep_request {
    yams_mobile_request_header header;
    const char* pattern;
    uint8_t literal;
    uint8_t ignore_case;
    uint8_t word_boundary;
    uint32_t max_matches;
} yams_mobile_grep_request;

/**
 * Grep result handle; caller must dispose via `yams_mobile_grep_result_destroy`.
 */
typedef struct yams_mobile_grep_result_t yams_mobile_grep_result_t;

/**
 * Search parameters (hybrid/semantic options to be expanded).
 */
typedef struct yams_mobile_search_request {
    yams_mobile_request_header header;
    const char* query;
    uint32_t limit;
    const char** tags;
    size_t tag_count;
    uint8_t paths_only;
    uint8_t semantic;
} yams_mobile_search_request;

typedef struct yams_mobile_search_result_t yams_mobile_search_result_t;

typedef struct yams_mobile_document_store_request {
    yams_mobile_request_header header;
    const char* path;
    const char** tags;
    size_t tag_count;
    uint8_t sync_now;
} yams_mobile_document_store_request;

typedef struct yams_mobile_download_request {
    yams_mobile_request_header header;
    const char* url;
    const char** tags;
    size_t tag_count;
    const char** metadata_keys;
    const char** metadata_values;
    size_t metadata_count;
    uint32_t timeout_ms;
    uint8_t overwrite;
} yams_mobile_download_request;

typedef struct yams_mobile_metadata_request {
    yams_mobile_request_header header;
    const char* document_hash;
    const char* path;
} yams_mobile_metadata_request;

typedef struct yams_mobile_metadata_result_t yams_mobile_metadata_result_t;

typedef struct yams_mobile_vector_status_request {
    yams_mobile_request_header header;
    /* Deprecated no-op retained for ABI compatibility. */
    uint8_t warmup;
} yams_mobile_vector_status_request;

typedef struct yams_mobile_vector_status_result_t yams_mobile_vector_status_result_t;

typedef struct yams_mobile_list_request {
    yams_mobile_request_header header;
    const char* pattern;
    const char** tags;
    size_t tag_count;
    uint32_t limit;
    uint32_t offset;
    uint8_t match_all_tags;
    uint8_t paths_only;
} yams_mobile_list_request;

typedef struct yams_mobile_list_result_t yams_mobile_list_result_t;

typedef struct yams_mobile_update_request {
    yams_mobile_request_header header;
    const char* hash;
    const char* name;
    const char** add_tags;
    size_t add_tag_count;
    const char** remove_tags;
    size_t remove_tag_count;
    const char** metadata_keys;
    const char** metadata_values;
    size_t metadata_count;
} yams_mobile_update_request;

typedef struct yams_mobile_update_result_t yams_mobile_update_result_t;

typedef struct yams_mobile_delete_request {
    yams_mobile_request_header header;
    const char* hash;
    const char* name;
    const char* pattern;
    uint8_t dry_run;
} yams_mobile_delete_request;

typedef struct yams_mobile_delete_result_t yams_mobile_delete_result_t;

typedef struct yams_mobile_graph_query_request {
    yams_mobile_request_header header;
    const char* document_hash;
    const char* document_name;
    const char* snapshot_id;
    int64_t node_id;
    const char** relation_filters;
    size_t relation_filter_count;
    int32_t max_depth;
    uint32_t max_results;
    uint32_t offset;
    uint32_t limit;
    uint8_t reverse_traversal;
    uint8_t include_edge_properties;
    uint8_t include_node_properties;
} yams_mobile_graph_query_request;

typedef struct yams_mobile_graph_query_result_t yams_mobile_graph_query_result_t;

typedef struct yams_mobile_document_get_request {
    yams_mobile_request_header header;
    const char* document_hash;
    const char* name;
    uint8_t metadata_only;
    uint8_t include_content;
    uint8_t include_extracted_text;
    uint8_t raw;
    uint8_t latest;
    uint8_t oldest;
    uint64_t max_bytes;
} yams_mobile_document_get_request;

typedef struct yams_mobile_document_get_result_t yams_mobile_document_get_result_t;

/**
 * Retrieve the compiled ABI version.
 */
YAMS_MOBILE_API yams_mobile_version_info yams_mobile_get_version(void);

/**
 * Create/destroy the shared mobile context.
 */
YAMS_MOBILE_API yams_mobile_status yams_mobile_context_create(
    const yams_mobile_context_config* config, yams_mobile_context_t** out_context);

YAMS_MOBILE_API void yams_mobile_context_destroy(yams_mobile_context_t* ctx);

/**
 * Execute grep/search operations. Results require explicit destroy calls.
 */
YAMS_MOBILE_API yams_mobile_status yams_mobile_grep_execute(yams_mobile_context_t* ctx,
                                                            const yams_mobile_grep_request* request,
                                                            yams_mobile_grep_result_t** out_result);

YAMS_MOBILE_API void yams_mobile_grep_result_destroy(yams_mobile_grep_result_t* result);

YAMS_MOBILE_API yams_mobile_status
yams_mobile_search_execute(yams_mobile_context_t* ctx, const yams_mobile_search_request* request,
                           yams_mobile_search_result_t** out_result);

YAMS_MOBILE_API void yams_mobile_search_result_destroy(yams_mobile_search_result_t* result);

/* Stores a document on disk. When out_hash is non-null, it receives a
 * thread-local UTF-8 view of the resulting SHA-256 hash valid until the next
 * yams_mobile_store_document or yams_mobile_download call on the same thread.
 * Copy the bytes before making another call; do NOT pass out_hash to
 * yams_mobile_string_view_destroy. */
YAMS_MOBILE_API yams_mobile_status yams_mobile_store_document(
    yams_mobile_context_t* ctx, const yams_mobile_document_store_request* request,
    yams_mobile_string_view* out_hash);

/* Downloads a URL and stores it. When out_hash is non-null, it receives a
 * thread-local UTF-8 view of the resulting SHA-256 hash valid until the next
 * yams_mobile_store_document or yams_mobile_download call on the same thread.
 * Copy the bytes before making another call; do NOT pass out_hash to
 * yams_mobile_string_view_destroy. */
YAMS_MOBILE_API yams_mobile_status yams_mobile_download(yams_mobile_context_t* ctx,
                                                        const yams_mobile_download_request* request,
                                                        yams_mobile_string_view* out_hash);

YAMS_MOBILE_API yams_mobile_status
yams_mobile_update_document(yams_mobile_context_t* ctx, const yams_mobile_update_request* request,
                            yams_mobile_update_result_t** out_result);

YAMS_MOBILE_API void yams_mobile_update_result_destroy(yams_mobile_update_result_t* result);

YAMS_MOBILE_API yams_mobile_string_view
yams_mobile_update_result_json(const yams_mobile_update_result_t* result);

YAMS_MOBILE_API yams_mobile_status
yams_mobile_delete_by_name(yams_mobile_context_t* ctx, const yams_mobile_delete_request* request,
                           yams_mobile_delete_result_t** out_result);

YAMS_MOBILE_API void yams_mobile_delete_result_destroy(yams_mobile_delete_result_t* result);

YAMS_MOBILE_API yams_mobile_string_view
yams_mobile_delete_result_json(const yams_mobile_delete_result_t* result);

YAMS_MOBILE_API yams_mobile_status
yams_mobile_graph_query(yams_mobile_context_t* ctx, const yams_mobile_graph_query_request* request,
                        yams_mobile_graph_query_result_t** out_result);

YAMS_MOBILE_API void
yams_mobile_graph_query_result_destroy(yams_mobile_graph_query_result_t* result);

YAMS_MOBILE_API yams_mobile_string_view
yams_mobile_graph_query_result_json(const yams_mobile_graph_query_result_t* result);

YAMS_MOBILE_API yams_mobile_status yams_mobile_remove_document(yams_mobile_context_t* ctx,
                                                               const char* document_hash);

YAMS_MOBILE_API yams_mobile_status
yams_mobile_get_metadata(yams_mobile_context_t* ctx, const yams_mobile_metadata_request* request,
                         yams_mobile_metadata_result_t** out_result);

YAMS_MOBILE_API void yams_mobile_metadata_result_destroy(yams_mobile_metadata_result_t* result);

YAMS_MOBILE_API yams_mobile_status yams_mobile_get_vector_status(
    yams_mobile_context_t* ctx, const yams_mobile_vector_status_request* request,
    yams_mobile_vector_status_result_t** out_result);

YAMS_MOBILE_API void
yams_mobile_vector_status_result_destroy(yams_mobile_vector_status_result_t* result);

YAMS_MOBILE_API yams_mobile_string_view
yams_mobile_metadata_result_json(const yams_mobile_metadata_result_t* result);

YAMS_MOBILE_API yams_mobile_string_view
yams_mobile_vector_status_result_json(const yams_mobile_vector_status_result_t* result);

/* Returned views are owned by `result` and remain valid until the
 * corresponding `*_result_destroy` call (simultaneous json + stats_json views
 * are safe in both embedded and daemon modes). */
YAMS_MOBILE_API yams_mobile_string_view
yams_mobile_grep_result_stats_json(const yams_mobile_grep_result_t* result);

YAMS_MOBILE_API yams_mobile_string_view
yams_mobile_search_result_stats_json(const yams_mobile_search_result_t* result);

YAMS_MOBILE_API yams_mobile_string_view
yams_mobile_search_result_json(const yams_mobile_search_result_t* result);

YAMS_MOBILE_API yams_mobile_string_view
yams_mobile_grep_result_json(const yams_mobile_grep_result_t* result);

YAMS_MOBILE_API yams_mobile_status
yams_mobile_list_documents(yams_mobile_context_t* ctx, const yams_mobile_list_request* request,
                           yams_mobile_list_result_t** out_result);

YAMS_MOBILE_API void yams_mobile_list_result_destroy(yams_mobile_list_result_t* result);

YAMS_MOBILE_API yams_mobile_string_view
yams_mobile_list_result_json(const yams_mobile_list_result_t* result);

YAMS_MOBILE_API yams_mobile_status yams_mobile_get_document(
    yams_mobile_context_t* ctx, const yams_mobile_document_get_request* request,
    yams_mobile_document_get_result_t** out_result);

YAMS_MOBILE_API void
yams_mobile_document_get_result_destroy(yams_mobile_document_get_result_t* result);

YAMS_MOBILE_API yams_mobile_string_view
yams_mobile_document_get_result_json(const yams_mobile_document_get_result_t* result);

YAMS_MOBILE_API yams_mobile_string_view
yams_mobile_document_get_result_content(const yams_mobile_document_get_result_t* result);

/**
 * Fetch extended error information for the last API call on the invoking thread.
 * Returns a pointer valid until the next API invocation on the same thread.
 */
YAMS_MOBILE_API const char* yams_mobile_last_error_message(void);

// --- Repair / Doctor / Diff / Cat / Restore / Model (mobile extensions) ---

typedef struct yams_mobile_repair_request {
    yams_mobile_request_header header;
    const char* embedding_model; // optional: model name for embedding repair
    uint32_t repair_embeddings : 1;
    uint32_t repair_fts5 : 1;
    uint32_t repair_graph : 1;
    uint32_t repair_orphans : 1;
    uint32_t repair_all : 1;
    uint32_t dry_run : 1;
    uint32_t reserved : 26;
    int32_t max_retries; // default 3
} yams_mobile_repair_request;

typedef struct yams_mobile_repair_result {
    yams_mobile_request_header header;
    uint64_t embeddings_generated;
    uint64_t embeddings_skipped;
    uint64_t fts5_cleaned;
    uint64_t graph_repaired;
    uint64_t orphans_removed;
    uint32_t operation_count;
} yams_mobile_repair_result;

typedef struct yams_mobile_diff_request {
    yams_mobile_request_header header;
    const char* hash_a; // first document hash
    const char* hash_b; // second document hash (or nullptr for latest)
} yams_mobile_diff_request;

/* Version history of one logical document (path series). Give either the
 * exact stored path or a document hash; the hash resolves its path. */
typedef struct yams_mobile_versions_request {
    yams_mobile_request_header header;
    const char* path;          // exact stored path (preferred), or nullptr
    const char* document_hash; // any version's hash, or nullptr
    uint32_t limit;            // 0 = default (200)
} yams_mobile_versions_request;

/* Word geometry for one page of a PDF on disk. */
typedef struct yams_mobile_pdf_layout_request {
    yams_mobile_request_header header;
    const char* path; // PDF file on disk
    int32_t page;     // 0-based page
} yams_mobile_pdf_layout_request;

/* Full-text indexing of a stored PDF's text. */
typedef struct yams_mobile_pdf_index_request {
    yams_mobile_request_header header;
    const char* document_hash; // stored PDF
    uint32_t force;            // 1 = re-extract even when text is already indexed
} yams_mobile_pdf_index_request;

typedef struct yams_mobile_cat_request {
    yams_mobile_request_header header;
    const char* hash; // document hash to retrieve raw content
} yams_mobile_cat_request;

typedef struct yams_mobile_restore_request {
    yams_mobile_request_header header;
    const char* collection;       // collection name
    const char* snapshot_id;      // snapshot id
    const char* output_directory; // where to write restored files
    uint32_t overwrite : 1;
    uint32_t dry_run : 1;
    uint32_t reserved : 30;
} yams_mobile_restore_request;

typedef struct yams_mobile_model_info {
    const char* name;
    const char* path;
    uint32_t dim;
    uint32_t is_loaded;
} yams_mobile_model_info;

typedef struct yams_mobile_model_list_result {
    yams_mobile_model_info* models;
    uint32_t count;
} yams_mobile_model_list_result;

typedef struct yams_mobile_embedding_info {
    uint32_t available : 1;
    uint32_t dim;
    uint32_t reserved;
} yams_mobile_embedding_info;

YAMS_MOBILE_API yams_mobile_status yams_mobile_repair(yams_mobile_context_t* ctx,
                                                      const yams_mobile_repair_request* request,
                                                      yams_mobile_repair_result** out_result);
YAMS_MOBILE_API void yams_mobile_repair_result_destroy(yams_mobile_repair_result* result);

YAMS_MOBILE_API yams_mobile_status yams_mobile_diff(yams_mobile_context_t* ctx,
                                                    const yams_mobile_diff_request* request,
                                                    yams_mobile_string_view* out_diff);
YAMS_MOBILE_API void yams_mobile_string_view_destroy(yams_mobile_string_view* sv);

/* Lists every stored version of a document, oldest first, as a JSON array of
 * {id, path, name, hash, size, mime, version, indexedTime, isLatest}. Embedded
 * mode only (UNAVAILABLE through a daemon). Free with
 * yams_mobile_metadata_result_destroy; read with yams_mobile_metadata_result_json. */
YAMS_MOBILE_API yams_mobile_status
yams_mobile_list_versions(yams_mobile_context_t* ctx, const yams_mobile_versions_request* request,
                          yams_mobile_metadata_result_t** out_result);

/* Page geometry and words of one PDF page, as JSON:
 *   {"pageCount":N,"page":P,"mediaBox":[x0,y0,x1,y1],"cropBox":[...],
 *    "rotation":0|90|180|270,"words":[[x0,y0,x1,y1,emSize,"text"],...]}
 * Boxes are in PDF user space (y up); the visible page is the crop box turned
 * clockwise by rotation. ctx may be NULL: the call reads only the file and is
 * safe from any thread. UNAVAILABLE when the library was built without PDF
 * support. Free with yams_mobile_metadata_result_destroy. */
YAMS_MOBILE_API yams_mobile_status
yams_mobile_pdf_layout(yams_mobile_context_t* ctx, const yams_mobile_pdf_layout_request* request,
                       yams_mobile_metadata_result_t** out_result);

/* Extracts a stored PDF's text and adds it to the full-text index (and the
 * content used for embeddings). Embedded mode only. out_text_bytes, when not
 * null, receives the indexed text length: 0 for a PDF with no text layer.
 * Storing a PDF with yams_mobile_store_document already does this; call it to
 * index PDFs stored before the library had PDF support. */
YAMS_MOBILE_API yams_mobile_status
yams_mobile_pdf_index_text(yams_mobile_context_t* ctx, const yams_mobile_pdf_index_request* request,
                           uint64_t* out_text_bytes);

YAMS_MOBILE_API yams_mobile_status yams_mobile_cat(yams_mobile_context_t* ctx,
                                                   const yams_mobile_cat_request* request,
                                                   yams_mobile_string_view* out_content);
YAMS_MOBILE_API void yams_mobile_cat_result_destroy(yams_mobile_string_view* content);

/* Streams a stored document's raw bytes directly to `dest_path` without
 * buffering the full document in memory. Writes to a sibling temporary file
 * and atomically renames to `dest_path` on success, cleaning up the temporary
 * file on failure. Embedded mode only (UNAVAILABLE through a daemon). */
YAMS_MOBILE_API yams_mobile_status yams_mobile_export_document_to_file(yams_mobile_context_t* ctx,
                                                                       const char* hash,
                                                                       const char* dest_path);

YAMS_MOBILE_API yams_mobile_status yams_mobile_restore(yams_mobile_context_t* ctx,
                                                       const yams_mobile_restore_request* request,
                                                       yams_mobile_string_view* out_summary);
YAMS_MOBILE_API void yams_mobile_restore_result_destroy(yams_mobile_string_view* summary);

YAMS_MOBILE_API yams_mobile_status
yams_mobile_list_models(yams_mobile_context_t* ctx, yams_mobile_model_list_result** out_result);
YAMS_MOBILE_API void yams_mobile_model_list_result_destroy(yams_mobile_model_list_result* result);

YAMS_MOBILE_API yams_mobile_status yams_mobile_set_model(yams_mobile_context_t* ctx,
                                                         const char* model_name);
YAMS_MOBILE_API yams_mobile_status
yams_mobile_get_embedding_info(yams_mobile_context_t* ctx, yams_mobile_embedding_info* out_info);

YAMS_MOBILE_API yams_mobile_status yams_mobile_doctor(yams_mobile_context_t* ctx,
                                                      yams_mobile_string_view* out_report);
YAMS_MOBILE_API void yams_mobile_doctor_result_destroy(yams_mobile_string_view* report);

/* --- Sync (pairing invites, peer trust, status, trigger) --- */

/* Current sync state for this context, as JSON:
 *   {"protocolVersion":1,"corpusId":"...","localNodeId":"...","localRole":"writer|reader",
 *    "onDeviceOnly":false,"peers":[...],"pendingDeltas":0,"lastSyncUnixSec":0}
 * Free out_json with yams_mobile_string_view_destroy. */
YAMS_MOBILE_API yams_mobile_status yams_mobile_sync_status(yams_mobile_context_t* ctx,
                                                           yams_mobile_string_view* out_json);

/* Generate a single-use pairing invite and yams:// URI.
 * request_json: {"host":"...","port":8443,"corpusId":"...","epoch":1,
 *                "role":"writer|reader","ttlSec":600}
 * out_json: {"uri":"yams://...","token":"...","nonceHex":"...",
 *            "expiresAtUnixSec":...,"role":"...","corpusId":"...","epoch":...}
 * Free out_json with yams_mobile_string_view_destroy. */
YAMS_MOBILE_API yams_mobile_status yams_mobile_sync_generate_invite(
    yams_mobile_context_t* ctx, const char* request_json, yams_mobile_string_view* out_json);

/* Preview or accept a pairing invite URI, computing the 6-digit SAS code.
 * request_json: {"uri":"yams://...","confirmedSas":"..."} or
 *               {"uri":"yams://...","confirm":false}
 * out_json: {"enrolled":true|false,"peerNodeId":"...","role":"...",
 *            "sasCode":"123456","corpusId":"...","epoch":...}
 * Free out_json with yams_mobile_string_view_destroy. */
YAMS_MOBILE_API yams_mobile_status yams_mobile_sync_accept_invite(
    yams_mobile_context_t* ctx, const char* request_json, yams_mobile_string_view* out_json);

/* Revoke an enrolled peer after a monotonic counter threshold.
 * request_json: {"nodeId":"...","revokedAfterCounter":N}
 * out_json: {"revoked":true,"nodeId":"...","revokedAfterCounter":N}
 * Free out_json with yams_mobile_string_view_destroy. */
YAMS_MOBILE_API yams_mobile_status yams_mobile_sync_revoke_peer(yams_mobile_context_t* ctx,
                                                                const char* request_json,
                                                                yams_mobile_string_view* out_json);

/* Trigger a sync cycle (auto or lan). Returns UNAVAILABLE when
 * onDeviceOnly is active.
 * request_json: {"mode":"auto|lan","dryRun":true|false}
 * out_json: {"triggered":true,"mode":"...","peerCount":N,"syncedAtUnixSec":...}
 * Free out_json with yams_mobile_string_view_destroy. */
YAMS_MOBILE_API yams_mobile_status yams_mobile_sync_trigger(yams_mobile_context_t* ctx,
                                                            const char* request_json,
                                                            yams_mobile_string_view* out_json);

/* Execute a read-only remote search over an authenticated P2P query session.
 * request_json: {"query":"...","limit":20,"tags":[...],"searchType":"hybrid",
 *                "peerNodeId":"...","timeoutMs":15000}
 * out_json: {"type":"remote_search_result","ok":true,"query":"...","total":N,
 *            "results":[...],"peerNodeId":"..."}
 * Free out_json with yams_mobile_string_view_destroy. */
YAMS_MOBILE_API yams_mobile_status yams_mobile_sync_remote_search(
    yams_mobile_context_t* ctx, const char* request_json, yams_mobile_string_view* out_json);

/* Fetch a document by SHA-256 hash over an authenticated P2P query session,
 * verifying SHA-256 and optionally persisting it offline.
 * request_json: {"hash":"<64-hex>","maxBytes":16777216,"saveOffline":false,
 *                "tempPath":"...","peerNodeId":"...","timeoutMs":15000}
 * out_json: {"hash":"...","title":"...","path":"...","mime_type":"...","size":N,
 *            "tags":[...],"savedOffline":true|false,"text":"..."|"base64":"..."|"tempPath":"..."}
 * Free out_json with yams_mobile_string_view_destroy. */
YAMS_MOBILE_API yams_mobile_status yams_mobile_sync_remote_fetch(yams_mobile_context_t* ctx,
                                                                 const char* request_json,
                                                                 yams_mobile_string_view* out_json);

#ifdef __cplusplus
} // extern "C"
#endif

#ifdef __cplusplus
static inline yams_mobile_context_config yams_mobile_context_config_default() {
    yams_mobile_context_config config{};
    config.struct_size = sizeof(yams_mobile_context_config);
    config.version = YAMS_MOBILE_API_VERSION;
    config.reserved = 0U;
    config.backend_mode = YAMS_MOBILE_BACKEND_EMBEDDED;
    config.daemon_socket_path = nullptr;
    return config;
}

static inline yams_mobile_request_header yams_mobile_request_header_default() {
    yams_mobile_request_header header{};
    header.struct_size = sizeof(yams_mobile_request_header);
    header.version = YAMS_MOBILE_API_VERSION;
    header.flags = 0U;
    header.correlation_id = nullptr;
    header.timeout_ms = 0U;
    return header;
}

#else
static inline yams_mobile_context_config yams_mobile_context_config_default(void) {
    yams_mobile_context_config config;
    config.struct_size = sizeof(yams_mobile_context_config);
    config.version = YAMS_MOBILE_API_VERSION;
    config.reserved = 0U;
    config.working_directory = NULL;
    config.cache_directory = NULL;
    config.telemetry_sink = NULL;
    config.max_worker_threads = 0U;
    config.flags = 0U;
    config.backend_mode = YAMS_MOBILE_BACKEND_EMBEDDED;
    config.daemon_socket_path = NULL;
    return config;
}

static inline yams_mobile_request_header yams_mobile_request_header_default(void) {
    yams_mobile_request_header header;
    header.struct_size = sizeof(yams_mobile_request_header);
    header.version = YAMS_MOBILE_API_VERSION;
    header.flags = 0U;
    header.correlation_id = NULL;
    header.timeout_ms = 0U;
    return header;
}
#endif
