// SPDX-License-Identifier: GPL-3.0-or-later
#include <yams/mcp/error_handling.h>
#include <yams/mcp/mcp_server.h>

#include <optional>
#include <string>

namespace yams::mcp {

void MCPServer::registerSessionAndGraphToolRegistry() {
    ToolAnnotation readOnlyAnnotation{.readOnlyHint = true,
                                      .destructiveHint = false,
                                      .idempotentHint = true,
                                      .openWorldHint = false};
    ToolAnnotation deleteAnnotation{.readOnlyHint = false,
                                    .destructiveHint = true,
                                    .idempotentHint = false,
                                    .openWorldHint = false};
    ToolAnnotation updateAnnotation{.readOnlyHint = false,
                                    .destructiveHint = true,
                                    .idempotentHint = true,
                                    .openWorldHint = false};
    ToolAnnotation sessionAnnotation{.readOnlyHint = false,
                                     .destructiveHint = false,
                                     .idempotentHint = false,
                                     .openWorldHint = false};

    // Session start/stop (simplified)
    // YAMS-specific session management tools
    if (areYamsExtensionsEnabled()) {
        // session_start
        toolRegistry_->registerTool<MCPSessionStartRequest, MCPSessionStartResponse>(
            "session_start",
            [this](const MCPSessionStartRequest& req) { return handleSessionStart(req); },
            json{{"type", "object"},
                 {"properties",
                  {{"name", {{"type", "string"}, {"description", "Session name (optional)"}}},
                   {"description", {{"type", "string"}, {"description", "Session description"}}},
                   {"warm", {{"type", "boolean"}, {"default", true}}},
                   {"limit", {{"type", "integer"}, {"default", 200}}},
                   {"snippet_len", {{"type", "integer"}, {"default", 160}}},
                   {"cores", {{"type", "integer"}, {"default", -1}}},
                   {"memory_gb", {{"type", "integer"}, {"default", -1}}},
                   {"time_ms", {{"type", "integer"}, {"default", -1}}},
                   {"aggressive", {{"type", "boolean"}, {"default", false}}}}}},
            "Start (and optionally warm) a session with default budgets", "Start Session",
            sessionAnnotation);

        // session_stop
        toolRegistry_->registerTool<MCPSessionStopRequest, MCPSessionStopResponse>(
            "session_stop",
            [this](const MCPSessionStopRequest& req) { return handleSessionStop(req); },
            json{{"type", "object"},
                 {"properties",
                  {{"name", {{"type", "string"}, {"description", "Session name (optional)"}}},
                   {"clear", {{"type", "boolean"}, {"default", true}}}}}},
            "Stop session (clear materialized cache)", "Stop Session", sessionAnnotation);

        // session_pin
        toolRegistry_->registerTool<MCPSessionPinRequest, MCPSessionPinResponse>(
            "session_pin",
            [this](const MCPSessionPinRequest& req) { return handleSessionPin(req); },
            json{
                {"type", "object"},
                {"properties",
                 {{"path", {{"type", "string"}, {"description", "Path glob pattern to pin"}}},
                  {"tags",
                   {{"type", "array"},
                    {"items", {{"type", "string"}}},
                    {"description", "Additional tags"}}},
                  {"metadata", {{"type", "object"}, {"description", "Metadata key/value pairs"}}}}},
                {"required", json::array({"path"})}},
            "Pin documents by path pattern (adds 'pinned' tag and updates repo)", "Pin Documents",
            sessionAnnotation);

        // session_unpin
        toolRegistry_->registerTool<MCPSessionUnpinRequest, MCPSessionUnpinResponse>(
            "session_unpin",
            [this](const MCPSessionUnpinRequest& req) { return handleSessionUnpin(req); },
            json{{"type", "object"},
                 {"properties",
                  {{"path", {{"type", "string"}, {"description", "Path glob pattern to unpin"}}}}},
                 {"required", json::array({"path"})}},
            "Unpin documents by path pattern by removing 'pinned' tag", "Unpin Documents",
            sessionAnnotation);

        // session_watch
        toolRegistry_->registerTool<MCPSessionWatchRequest, MCPSessionWatchResponse>(
            "watch", [this](const MCPSessionWatchRequest& req) { return handleSessionWatch(req); },
            json{{"type", "object"},
                 {"properties",
                  {{"session", {{"type", "string"}, {"description", "Session name override"}}},
                   {"root", {{"type", "string"}, {"description", "Project root to watch"}}},
                   {"interval_ms", {{"type", "integer"}, {"description", "Polling interval (ms)"}}},
                   {"enable",
                    {{"type", "boolean"},
                     {"description", "Enable watch (false disables)"},
                     {"default", true}}},
                   {"add_selector",
                    {{"type", "boolean"},
                     {"description", "Add root as a session selector"},
                     {"default", true}}},
                   {"set_current",
                    {{"type", "boolean"},
                     {"description", "Set session as current"},
                     {"default", true}}},
                   {"allow_create",
                    {{"type", "boolean"},
                     {"description", "Create session if missing"},
                     {"default", true}}}}}},
            "Enable or disable auto-ingest for a project session", "Watch Project",
            sessionAnnotation);
    }

    // Collection/Snapshot tools (consider these as standard or extension based on use case)
    toolRegistry_->registerTool<MCPRestoreRequest, MCPRestoreResponse>(
        "restore", [this](const MCPRestoreRequest& req) { return handleRestore(req); },
        json{{"type", "object"},
             {"properties",
              {{"collection", {{"type", "string"}, {"description", "Collection name"}}},
               {"snapshot_id", {{"type", "string"}, {"description", "Snapshot ID"}}},
               {"snapshot_label",
                {{"type", "string"},
                 {"description", "Snapshot label (alternative to snapshot_id)"}}},
               {"output_directory", {{"type", "string"}, {"description", "Output directory"}}},
               {"layout_template",
                {{"type", "string"},
                 {"description", "Layout template (e.g., {collection}/{path})"},
                 {"default", "{path}"}}},
               {"include_patterns",
                {{"type", "array"},
                 {"items", {{"type", "string"}}},
                 {"description", "Only restore files matching these patterns"}}},
               {"exclude_patterns",
                {{"type", "array"},
                 {"items", {{"type", "string"}}},
                 {"description", "Exclude files matching these patterns"}}},
               {"overwrite",
                {{"type", "boolean"},
                 {"description", "Overwrite existing files"},
                 {"default", false}}},
               {"create_dirs",
                {{"type", "boolean"},
                 {"description", "Create parent directories if needed"},
                 {"default", true}}},
               {"dry_run",
                {{"type", "boolean"},
                 {"description", "Preview without writing"},
                 {"default", false}}}}},
             {"required", json::array({"output_directory"})}},
        "Restore documents from a collection or snapshot", "Restore Documents", updateAnnotation);

    if (areYamsExtensionsEnabled()) {
        toolRegistry_->registerTool<MCPListCollectionsRequest, MCPListCollectionsResponse>(
            "list_collections",
            [this](const MCPListCollectionsRequest& req) { return handleListCollections(req); },
            json{{"type", "object"}}, "List available collections", "List Collections",
            readOnlyAnnotation);

        toolRegistry_->registerTool<MCPListSnapshotsRequest, MCPListSnapshotsResponse>(
            "list_snapshots",
            [this](const MCPListSnapshotsRequest& req) { return handleListSnapshots(req); },
            json{{"type", "object"},
                 {"properties",
                  {{"collection", {{"type", "string"}, {"description", "Filter by collection"}}},
                   {"with_labels",
                    {{"type", "boolean"},
                     {"description", "Include snapshot labels"},
                     {"default", true}}}}}},
            "List available snapshots", "List Snapshots", readOnlyAnnotation);

        toolRegistry_->registerTool<MCPSuggestContextRequest, MCPSuggestContextResponse>(
            "suggest_context",
            [this](const MCPSuggestContextRequest& req) { return handleSuggestContext(req); },
            json{{"type", "object"},
                 {"properties",
                  {{"query", {{"type", "string"}, {"description", "Draft topic or query"}}},
                   {"limit",
                    {{"type", "integer"},
                     {"description", "Maximum snapshot suggestions"},
                     {"default", 5}}},
                   {"use_session",
                    {{"type", "boolean"},
                     {"description", "Scope to the current or provided session"},
                     {"default", false}}},
                   {"session",
                    {{"type", "string"},
                     {"description", "Specific session name when use_session is enabled"}}},
                   {"global_search",
                    {{"type", "boolean"},
                     {"description", "Bypass session isolation when session scoping is used"},
                     {"default", false}}}}},
                 {"required", json::array({"query"})}},
            "Suggest relevant snapshots for a draft topic", "Suggest Context", readOnlyAnnotation);

        toolRegistry_->registerTool<MCPSemanticDedupeRequest, MCPSemanticDedupeResponse>(
            "semantic_dedupe",
            [this](const MCPSemanticDedupeRequest& req) { return handleSemanticDedupe(req); },
            json{{"type", "object"},
                 {"properties",
                  {{"group_key",
                    {{"type", "string"}, {"description", "Specific semantic group key"}}},
                   {"document_ids",
                    {{"type", "array"},
                     {"items", {{"type", "integer"}}},
                     {"description", "Filter groups by member document ids"}}},
                   {"limit",
                    {{"type", "integer"},
                     {"description", "Maximum groups to return"},
                     {"default", 25}}}}}},
            "Inspect persisted semantic duplicate groups", "Semantic Dedupe", readOnlyAnnotation);

        toolRegistry_->registerTool<MCPGraphRequest, MCPGraphResponse>(
            "graph", [this](const MCPGraphRequest& req) { return handleGraphQuery(req); },
            json{
                {"type", "object"},
                {"properties",
                 {{"action",
                   {{"type", "string"},
                    {"description",
                     "Operation: 'query' (default) to traverse/explore the graph, 'ingest' to "
                     "upsert nodes/edges/aliases, 'lookup' to resolve a graph node by label or "
                     "alias, 'trace' for a path between two nodes. Removal is the separate "
                     "'graph_remove' tool. lookup and trace fail on stores with only file nodes "
                     "(no ingested nodes and no pre-v0.20 code symbols)"},
                    {"enum", json::array({"query", "ingest", "lookup", "trace"})},
                    {"default", "query"}}},
                  // ── Navigation parameters (lookup/trace) ──
                  {"symbol",
                   {{"type", "string"}, {"description", "Target symbol for action=lookup"}}},
                  {"file",
                   {{"type", "string"},
                    {"description", "File path substring to disambiguate action=lookup"}}},
                  {"line",
                   {{"type", "integer"},
                    {"description", "Line number to disambiguate action=lookup"}}},
                  {"from", {{"type", "string"}, {"description", "Source symbol for action=trace"}}},
                  {"to", {{"type", "string"}, {"description", "Target symbol for action=trace"}}},
                  // ── Query parameters ──
                  {"hash", {{"type", "string"}, {"description", "Document hash to query from"}}},
                  {"name", {{"type", "string"}, {"description", "Document name to query from"}}},
                  {"node_key",
                   {{"type", "string"},
                    {"description", "Direct node key lookup (e.g., fn:abc:0x1000)"}}},
                  {"node_id", {{"type", "integer"}, {"description", "Direct node ID lookup"}}},
                  {"list_types",
                   {{"type", "boolean"},
                    {"description", "List available node types with counts"},
                    {"default", false}}},
                  {"list_type",
                   {{"type", "string"},
                    {"description", "List nodes of specific type (e.g., binary.function)"}}},
                  {"isolated",
                   {{"type", "boolean"},
                    {"description",
                     "Find isolated nodes (no incoming edges of `relation`). Node type comes "
                     "from list_type (default document); relation defaults to "
                     "semantic_neighbor"},
                    {"default", false}}},
                  {"relation",
                   {{"type", "string"},
                    {"description",
                     "Filter by relation type (e.g., semantic_neighbor, co_mentioned_with)"}}},
                  {"depth",
                   {{"type", "integer"},
                    {"description", "BFS traversal depth (1-5)"},
                    {"default", 1},
                    {"minimum", 1},
                    {"maximum", 5}}},
                  {"limit",
                   {{"type", "integer"}, {"description", "Maximum results"}, {"default", 100}}},
                  {"offset",
                   {{"type", "integer"}, {"description", "Pagination offset"}, {"default", 0}}},
                  {"reverse",
                   {{"type", "boolean"},
                    {"description", "Traverse incoming edges instead of outgoing"},
                    {"default", false}}},
                  {"include_properties",
                   {{"type", "boolean"},
                    {"description", "Include node and edge properties"},
                    {"default", false}}},
                  {"scope_snapshot",
                   {{"type", "string"}, {"description", "Scope results to specific snapshot"}}},
                  // ── Ingest parameters (used when action == "ingest") ──
                  {"nodes",
                   {{"type", "array"},
                    {"description", "Nodes to ingest (action=ingest)"},
                    {"items",
                     {{"type", "object"},
                      {"properties",
                       {{"node_key",
                         {{"type", "string"},
                          {"description",
                           "Unique logical key (e.g., 'strongs:H1234', 'lemma:λόγος')"}}},
                        {"label", {{"type", "string"}, {"description", "Human-readable name"}}},
                        {"type",
                         {{"type", "string"},
                          {"description",
                           "Node type (e.g., 'token', 'strongs', 'lemma', 'verse')"}}},
                        {"properties",
                         {{"type", "object"},
                          {"description", "Arbitrary properties as JSON object"}}}}},
                      {"required", json::array({"node_key", "type"})}}}}},
                  {"edges",
                   {{"type", "array"},
                    {"description", "Edges/relationships to ingest (action=ingest)"},
                    {"items",
                     {{"type", "object"},
                      {"properties",
                       {{"src_node_key", {{"type", "string"}, {"description", "Source node key"}}},
                        {"dst_node_key",
                         {{"type", "string"}, {"description", "Destination node key"}}},
                        {"relation",
                         {{"type", "string"},
                          {"description",
                           "Relation type (e.g., 'HAS_STRONGS', 'HAS_LEMMA', 'CONTAINS')"}}},
                        {"weight",
                         {{"type", "number"}, {"description", "Edge weight"}, {"default", 1.0}}},
                        {"properties",
                         {{"type", "object"}, {"description", "Arbitrary edge properties"}}}}},
                      {"required", json::array({"src_node_key", "dst_node_key", "relation"})}}}}},
                  {"aliases",
                   {{"type", "array"},
                    {"description", "Aliases/surface forms to ingest (action=ingest)"},
                    {"items",
                     {{"type", "object"},
                      {"properties",
                       {{"node_key",
                         {{"type", "string"}, {"description", "Node key to attach alias to"}}},
                        {"alias",
                         {{"type", "string"}, {"description", "Surface form / alias text"}}},
                        {"source",
                         {{"type", "string"},
                          {"description", "Origin system (e.g., 'symphony', 'manual')"}}},
                        {"confidence",
                         {{"type", "number"},
                          {"description", "Confidence [0,1]"},
                          {"default", 1.0}}}}},
                      {"required", json::array({"node_key", "alias"})}}}}},
                  {"skip_existing_nodes",
                   {{"type", "boolean"},
                    {"description",
                     "Leave nodes that already exist by node_key untouched and count them as "
                     "skipped; default upserts them (action=ingest)"},
                    {"default", false}}},
                  {"skip_existing_edges",
                   {{"type", "boolean"},
                    {"description",
                     "Leave edges that already exist by src/dst/relation untouched and count "
                     "them as skipped; default upserts them (action=ingest)"},
                    {"default", false}}},
                  {"ns",
                   {{"type", "string"},
                    {"description",
                     "Namespace this ingest acts for (action=ingest). Aliases may only be "
                     "added to nodes it owns; without it, only to un-namespaced nodes"}}},
                  {"strict",
                   {{"type", "boolean"},
                    {"description",
                     "Report failure when any row was refused for ownership (ns_conflicts) or "
                     "any edge was unresolved (action=ingest). Written rows stay written"},
                    {"default", false}}}}}},
            "Query the knowledge graph, or upsert nodes, edges and aliases with "
            "action='ingest'. Rows carrying properties.ns are owned by that namespace: ingest "
            "never changes an existing row's owner (refused rows are listed in ns_conflicts).",
            "Knowledge Graph", updateAnnotation);

        // Removal is its own tool so hosts see it as destructive; it is never reachable
        // through the read-only query surface.
        toolRegistry_->registerTool<MCPGraphRequest, MCPGraphResponse>(
            "graph_remove", [this](const MCPGraphRequest& req) { return handleKgRemove(req); },
            json{{"type", "object"},
                 {"properties",
                  {{"ns",
                    {{"type", "string"},
                     {"description", "Namespace to remove (matches properties.ns); required"}}},
                   {"relation",
                    {{"type", "string"},
                     {"description",
                      "Only remove the namespace's edges of this relation; nodes are kept"}}},
                   {"dry_run",
                    {{"type", "boolean"},
                     {"description", "Report counts without deleting"},
                     {"default", false}}},
                   {"include_foreign_edges",
                    {{"type", "boolean"},
                     {"description",
                      "Also delete edges owned by others (or by nobody) that touch the "
                      "namespace's nodes. Without it a removal that would do so is refused"},
                     {"default", false}}}}},
                 {"required", json::array({"ns"})}},
            "Delete knowledge-graph rows owned by one namespace (properties.ns). Never removes "
            "by relation alone.",
            "Remove Graph Namespace", deleteAnnotation);
    }
}
} // namespace yams::mcp
