# Changelog

## 0.26.0 (2026-12-20)

<!-- Release notes generated using configuration in .github/release.yml at main -->

## What's Changed
### Other Changes
* chore: back-merge main (v0.25.0) into experimental by @trvon in https://github.com/trvon/yams/pull/713
* chore(release): use GitHub PR-based changelog notes in Release Please by @trvon in https://github.com/trvon/yams/pull/711
* fix(versioning): use explicit --name as canonical filePath/series_key for file adds by @trvon in https://github.com/trvon/yams/pull/712
* test(search): omit explicit name override for file-backed adds in hybrid_search_integration by @trvon in https://github.com/trvon/yams/pull/718
* docs(agents): codify readability, intent expression, and debloat guidance by @trvon in https://github.com/trvon/yams/pull/720
* test(daemon,ipc): expand ProtoSerializer round-trip and error coverage by @trvon in https://github.com/trvon/yams/pull/714
* perf(services,cli): batch hydration, stats scan dedup, and cleanup by @trvon in https://github.com/trvon/yams/pull/715
* test(search): expand Catch2 coverage for graph_expansion by @trvon in https://github.com/trvon/yams/pull/716
* test(vector): expand Catch2 coverage for VectorDatabase edge and entity paths by @trvon in https://github.com/trvon/yams/pull/717
* test(mcp): expand Catch2 coverage for tool_registry DTOs and wrappers by @trvon in https://github.com/trvon/yams/pull/719
* chore: remove dead internal methods and undefined declarations by @trvon in https://github.com/trvon/yams/pull/721
* chore: consolidate duplicated common utilities by @trvon in https://github.com/trvon/yams/pull/722
* fix(ci): grant contents:write to release-candidate for generate-notes preview by @trvon in https://github.com/trvon/yams/pull/725
* refactor(cli,daemon): reland db_repair and TuningManager::tick_once cleanup (#724) by @trvon in https://github.com/trvon/yams/pull/726
* fix(tests): clear vector disable env vars in StatsService::getStats test by @trvon in https://github.com/trvon/yams/pull/727
* test(ci): accept contents:write in release-candidate permission guard by @trvon in https://github.com/trvon/yams/pull/731
* fix(daemon): include <sys/sysctl.h> at file scope in gpu_info.h by @trvon in https://github.com/trvon/yams/pull/729
* refactor(daemon): extract FairWriter; fix mux drain double-count by @trvon in https://github.com/trvon/yams/pull/728
* feat(mobile): upgrade yams_mobile_diff to Myers unified diff engine by @trvon in https://github.com/trvon/yams/pull/730
* refactor(daemon): unify RequestHandler write paths onto FairWriter by @trvon in https://github.com/trvon/yams/pull/733
* feat(list): populate JSON metadata by default, add --no-truncate, --collection, and -m filters by @trvon in https://github.com/trvon/yams/pull/734
* feat(graph): add yams graph link subcommand and surface custom typed edges by @trvon in https://github.com/trvon/yams/pull/735
* feat(config): add optional schemas.toml metadata validation profiles by @trvon in https://github.com/trvon/yams/pull/736
* chore(debloat): remove dead IPC binary templates, tl-expected, modules infra, and legacy shims (-7.1k LOC) by @trvon in https://github.com/trvon/yams/pull/738
* perf(core,metadata,daemon): C++20/23 hot-path efficiency pack (std::invocable, TransparentStringHash, byteswap/to_underlying, std::span) by @trvon in https://github.com/trvon/yams/pull/739
* refactor(debloat): remove obsolete ML provider registry, duplicate glob/await helpers, and dead storage/concept shims (-724 LOC) by @trvon in https://github.com/trvon/yams/pull/740
* fix(daemon,vector,metadata,search): eliminate 3x VectorInit BLOB scan, chunk KG batch lookups, and bound simeon-lexical concept-mining RAM by @trvon in https://github.com/trvon/yams/pull/741
* fix(daemon): avoid WAL TRUNCATE stall during CheckpointManager::stop() by @trvon in https://github.com/trvon/yams/pull/742
* fix(cli,doctor,vector): make dim-check, model/health checks, and vector repair Simeon & ONNX Runtime aware by @trvon in https://github.com/trvon/yams/pull/743
* refactor(topology): split TopologyManager::runRebuild phases and enforce inter-phase pressure yields by @trvon in https://github.com/trvon/yams/pull/745
* refactor(vector): split SqliteVecBackend::Impl across 4 cohesive TUs by @trvon in https://github.com/trvon/yams/pull/746
* refactor(daemon): extract EmbedJobChunkPlanner and EmbedResultFlusher from EmbeddingService by @trvon in https://github.com/trvon/yams/pull/747
* refactor(search): extract search_fusion_stage and search_rerank_stage from SearchEngine by @trvon in https://github.com/trvon/yams/pull/748
* fix(vector): harden SqliteVecBackend locking, error propagation, and legacy dim handling by @trvon in https://github.com/trvon/yams/pull/749
* refactor(search): extract search_fanout_executor, harden async lifetimes, and make KGScorer per-call thread-safe by @trvon in https://github.com/trvon/yams/pull/751
* refactor(daemon,vector): dedup embed chunk selection, conserve mid-stop accounting, and harden dropTableGroups rollback by @trvon in https://github.com/trvon/yams/pull/752
* fix(storage,daemon): protect shared hashes on prune, fix multi-chunk manifest leak, and sync KG delete caches by @trvon in https://github.com/trvon/yams/pull/753
* perf(metadata,daemon): eliminate full-table scans in lineage, CAS versioning, and retention by @trvon in https://github.com/trvon/yams/pull/754
* perf(diff,metadata,prune): optimize unified diff, recursive TreeDiffer, and SQL prune filtering by @trvon in https://github.com/trvon/yams/pull/755
* fix(metadata): sync document_path_heads in updateDocument by @trvon in https://github.com/trvon/yams/pull/758
* perf(search): fix prose code-routing tail spike, FTS5 NL-OR fusion, and redundant Simeon rerank by @trvon in https://github.com/trvon/yams/pull/757
* feat(cli,daemon): add fast status --probe and ETag short-circuit on list by @trvon in https://github.com/trvon/yams/pull/760
* feat(list): reactive long-poll --wait and --after-seq cursor by @trvon in https://github.com/trvon/yams/pull/761
* feat(metadata): reserved yams:* guard, --immutable heads, --lock-meta, and --max-active lease cap by @trvon in https://github.com/trvon/yams/pull/762
* chore: bump yams-repo to origin/main; register mux_writer on Windows by @trvon in https://github.com/trvon/yams/pull/764
* docs: add YAMS Cloud coming-soon page with email waitlist by @trvon in https://github.com/trvon/yams/pull/765
* fix(daemon): pick the reranker from the embedding provider, and fix shutdown use-after-free by @trvon in https://github.com/trvon/yams/pull/767
* fix(cli): give write-guard refusals their own hint and class by @trvon in https://github.com/trvon/yams/pull/768
* fix(client): queue the socket close instead of waiting on an I/O thread by @trvon in https://github.com/trvon/yams/pull/769
* Land #771 and #772 on experimental by @trvon in https://github.com/trvon/yams/pull/773
* Merge main into experimental by @trvon in https://github.com/trvon/yams/pull/774
* ci(tests): fix ccache stats, collect sanitizer miss data; bump zpdf by @trvon in https://github.com/trvon/yams/pull/775
* fix(metadata,ipc): unblock portability_policy and stabilize macOS mux_writer test by @trvon in https://github.com/trvon/yams/pull/776
* fix(mobile): harden PDF layout/text extraction and batch list_versions metadata by @trvon in https://github.com/trvon/yams/pull/777
* ci(tests): drop sanitizer CCACHE_DEBUG and enable ccache on linux-arm64 and Windows by @trvon in https://github.com/trvon/yams/pull/782
* Add sync invite tokens, runtime trust store, counter revocation, and reader role by @trvon in https://github.com/trvon/yams/pull/780
* Add Hybrid PQNoise (PQKK), SealedBackend, MailboxHttpBackend, and memory_sync fetch cache by @trvon in https://github.com/trvon/yams/pull/779
* Add capability-token HTTP MailboxServer with byte quotas and ETag/304 by @trvon in https://github.com/trvon/yams/pull/784
* Add MailboxBridge and multi-writer causal delta relay by @trvon in https://github.com/trvon/yams/pull/781
* feat(p2p): split standalone yams_p2p library with client-only mode by @trvon in https://github.com/trvon/yams/pull/785
* feat(p2p): add multi-corpus ring router, per-ring policies, and fork-preserving portable series by @trvon in https://github.com/trvon/yams/pull/787
* Add yams_mobile_sync_* C ABI for pairing, runtime trust, status, and sync trigger by @trvon in https://github.com/trvon/yams/pull/783
* feat(mobile): bump Conan OpenSSL to 3.5.10 and add streaming file export ABI by @trvon in https://github.com/trvon/yams/pull/786
* fix(memory_sync): guard non-UTF-8 strings in SyncInviteToken JSON serialization by @trvon in https://github.com/trvon/yams/pull/790
* feat(cli): add yams p2p pair QR/URI, pause/resume, doctor --sync, and status sync summary by @trvon in https://github.com/trvon/yams/pull/788
* feat(fuzz): add P2P invite/trust and ingestion fuzz harnesses, dicts, seeds, and campaign runner by @trvon in https://github.com/trvon/yams/pull/789
* feat(p2p,mobile): wire P2pManager MultiCorpusRouter and live mobile sync via EmbeddedSyncClient and MailboxBridge by @trvon in https://github.com/trvon/yams/pull/793
* fix(mobile): harden C ABI exception guards, eliminate g_temp_string UAF, and fix FFI seams by @trvon in https://github.com/trvon/yams/pull/794
* fix(crypto): harden SHA256Hasher, PqNoise TransportState, ScopedCleanse, and WriterAuth by @trvon in https://github.com/trvon/yams/pull/795
* fix(extraction): fix HTML entity O(N^2) DoS, signed-char UB, int overflow, and PluginProcess/JsonRpcClient seams by @trvon in https://github.com/trvon/yams/pull/796
* fix(compression,detection): cap zstd decompression allocations, fix libmagic nullptr/races, and harden file detection by @trvon in https://github.com/trvon/yams/pull/797
* fix(storage): harden URL/Filesystem/Mailbox/GC/ReferenceCounter seams and deduplicate atomic/sync helpers by @trvon in https://github.com/trvon/yams/pull/798
* feat(cli): mint signed yams-invite-v1 tokens and extend QR capacity in yams p2p pair by @trvon in https://github.com/trvon/yams/pull/799
* feat(formal): add TLA+ models for MailboxBridge, TrustRevocationRing, and StorageGcReplace by @trvon in https://github.com/trvon/yams/pull/801
* chore(tests): skip unregistered diag/bench builds by default and split search_submodule by @trvon in https://github.com/trvon/yams/pull/802
* feat(formal): add TLA+ models for GovernorShutdownDrain and MobileSyncPairing by @trvon in https://github.com/trvon/yams/pull/803
* refactor(common,tests): deduplicate protected file/atomic replace/TempDirGuard, split daemon test bundles, and fix P2pManager::stop lost wakeup by @trvon in https://github.com/trvon/yams/pull/804
* refactor(crypto,tests): consolidate Ed25519 helpers, deduplicate TempDirGuard, and align ReferenceCounter restore tests by @trvon in https://github.com/trvon/yams/pull/805
* refactor: consolidate fsync, hex encoding, and test TempDirGuard helpers by @trvon in https://github.com/trvon/yams/pull/806
* docs: update p2p pairing commands and trim stale governor notes by @trvon in https://github.com/trvon/yams/pull/808
* perf(memory_sync): avoid duplicate payload copies in mailbox pull and p2p receive by @trvon in https://github.com/trvon/yams/pull/809
* fix(fuzzing,metadata): fix FTS5 NEAR sanitization, handshake memcpy UB, and fuzz sqlite3 dep by @trvon in https://github.com/trvon/yams/pull/811
* fix(common): include <fstream> in fs_utils.h for Windows readProtectedFile by @trvon in https://github.com/trvon/yams/pull/812
* chore(build): default plugin-onnx option to false to match enable-onnx=disabled by @trvon in https://github.com/trvon/yams/pull/813
* refactor(search): decompose searchInternal post-rerank telemetry and trace phases by @trvon in https://github.com/trvon/yams/pull/814
* refactor(search): prune 15 dead/constant knobs from SearchEngineConfig and TunedParams by @trvon in https://github.com/trvon/yams/pull/815
* feat(search): replace legacy SearchEngine with corpus-adaptive convex engine (-14k LOC) by @trvon in https://github.com/trvon/yams/pull/817
* fix(p2p,mobile,cli): E2E mobile LAN sync materialization and pair --watch TUI by @trvon in https://github.com/trvon/yams/pull/818
* refactor(daemon,formal): clean-room PostIngestQueue with dynamic ExtractionRouter and TLA+ specs by @trvon in https://github.com/trvon/yams/pull/819
* fix(daemon,metadata): prevent SQLite WAL/SHM sidecar unlinking and merge series metadata on add by @trvon in https://github.com/trvon/yams/pull/820
* refactor(metadata,ingest): clean-room CoalescedBatchLane, single-txn DocumentService store, canonical PathProtection, and SqliteWriteLane TLA+ by @trvon in https://github.com/trvon/yams/pull/821
* refactor(metadata): zero-alloc prepareCached(string_view), DocumentCommitPipeline, and snapshot_ops extraction by @trvon in https://github.com/trvon/yams/pull/823
* fix(p2p): validate untrusted JSON field types in delta and handshake control frames by @trvon in https://github.com/trvon/yams/pull/825
* fix(daemon): preserve PostIngestQueue capacity, stage mask, and in-flight drain lease by @trvon in https://github.com/trvon/yams/pull/824
* fix(ci,search,metadata): stabilize configuration policy, mobile build, v2 corpus stats tests, and extraction counter clamp by @trvon in https://github.com/trvon/yams/pull/826
* refactor(search): remove 8.5k LOC of unreachable legacy search modules and dead tests by @trvon in https://github.com/trvon/yams/pull/827
* refactor(daemon,formal): C++23 RepairTaskRegistry, PeriodicMaintenanceScheduler, and RepairPipeline TLA+ spec by @trvon in https://github.com/trvon/yams/pull/828
* refactor(daemon,formal): C++23 EmbedStagePipeline, InferBatchTracker, micro-TU fold, and EmbeddingPipeline TLA+ spec by @trvon in https://github.com/trvon/yams/pull/829
* build(deps): refresh core Conan packages (spdlog, sqlite3, zstd, json, cli11, curl, libarchive, catch2) by @trvon in https://github.com/trvon/yams/pull/833
* build(deps): upgrade protobuf to 7.36.2 and link libprotobuf-lite by @trvon in https://github.com/trvon/yams/pull/834
* refactor(ipc): clean-room proto_serializer decode dispatch and status/graph bindings (-775 LOC) by @trvon in https://github.com/trvon/yams/pull/835
* refactor(ipc,formal): clean-room RequestHandler streaming/timeout/lease paths and IpcSessionLifecycle TLA+ spec (-394 prod LOC) by @trvon in https://github.com/trvon/yams/pull/836
* fix(topology): validate JSON unsigned and float ranges in topology_codec by @trvon in https://github.com/trvon/yams/pull/830
* refactor(daemon): unify semantic neighbor graph, AdaptiveBatchPolicy, and shutdown mutex safety in EmbeddingService by @trvon in https://github.com/trvon/yams/pull/831
* refactor(daemon): unify SqliteMaintenanceHandle, RepairEvent emission, and fold repair_health_probe TU by @trvon in https://github.com/trvon/yams/pull/832
* feat(p2p,mobile): add authenticated remote query RPC and selective publish_tags sync by @trvon in https://github.com/trvon/yams/pull/838
* fix(p2p): require operator pins and fail-closed query tag scope by @trvon in https://github.com/trvon/yams/pull/839
* fix(memory_sync): harden publish_tags configuration and selective sync by @trvon in https://github.com/trvon/yams/pull/840
* fix(p2p): propagate query deadlines and bound remote fetch budgets by @trvon in https://github.com/trvon/yams/pull/841
* fix(mobile): validate remote query options and harden offline saves by @trvon in https://github.com/trvon/yams/pull/842
* fix(p2p,mobile): harden P2P lifecycle, query cancellation, tag matching, and mobile offline sync by @trvon in https://github.com/trvon/yams/pull/844
* refactor(p2p,storage,mobile): remove unwired multi-corpus/mailbox stacks and allow sync-pinned queries by @trvon in https://github.com/trvon/yams/pull/845
* fix(memory_sync): reject JSON floats and out-of-range ints in sync_trust by @trvon in https://github.com/trvon/yams/pull/847
* feat(graph): add graph link and unlink daemon IPC by @trvon in https://github.com/trvon/yams/pull/848
* fix(grep): let callers set the daemon's cross-file result window by @trvon in https://github.com/trvon/yams/pull/850
* chore(deps): bump opencode-blackboard submodule to v2.0.0 by @trvon in https://github.com/trvon/yams/pull/849
* fix(mcp): honor dry_run for update by hash and name by @trvon in https://github.com/trvon/yams/pull/852
* fix(mcp): trim oversized responses instead of failing with -32603 by @trvon in https://github.com/trvon/yams/pull/853
* fix(cli): fail nonzero to stderr on plugin command errors by @trvon in https://github.com/trvon/yams/pull/854
* fix(config): preserve TOML formatting/types in set and unify validate by @trvon in https://github.com/trvon/yams/pull/855
* fix(daemon): offload search execution off the IPC request executor by @trvon in https://github.com/trvon/yams/pull/856
* fix(daemon): scale grep admission with workers and raise list admission wait by @trvon in https://github.com/trvon/yams/pull/857
* fix(daemon): enforce write admission and batch cap on graph RPCs by @trvon in https://github.com/trvon/yams/pull/858
* fix(daemon): gate full-corpus repair scans on ResourceGovernor and host pressure by @trvon in https://github.com/trvon/yams/pull/859
* fix(mcp): lazily initialize local MCPServer services and harden restore safety by @trvon in https://github.com/trvon/yams/pull/860
* fix(cli): honor --json on config/plugin commands and unify stderr error output by @trvon in https://github.com/trvon/yams/pull/861
* fix(mcp,daemon,cli): harden MCPServer lifetime/restore safety, repair scan governance, and CLI hints by @trvon in https://github.com/trvon/yams/pull/865
* feat(search,cli,daemon): land stacked PRs #866, #867, #869, #870, #871, #872 onto experimental by @trvon in https://github.com/trvon/yams/pull/873
* fix(tests): land stranded PR #864 (unblock macOS/Windows CI in request handler IPC tests) by @trvon in https://github.com/trvon/yams/pull/874
* fix(tests): resolve post-merge CI drift in policy allowlist, graph smoke stderr, and MCP resource isolation by @trvon in https://github.com/trvon/yams/pull/875
* perf(cli,daemon): harden profiling infrastructure and cut CLI/daemon hot-path latency by @0xkite in https://github.com/trvon/yams/pull/876
* perf(daemon,metadata): out-of-line DaemonClient, cache countDocuments, align FSM shards by @0xkite in https://github.com/trvon/yams/pull/877
* perf(search,grep,storage): consolidate search_engine, quarantine json.hpp, and speed up grep/CAS reads by @0xkite in https://github.com/trvon/yams/pull/878
* perf(search,kg,build): quarantine daemon headers, optimize query snippets, and batch KG relation lookups by @trvon in https://github.com/trvon/yams/pull/879
* perf(build,cli): zero-warning Release build, hidden inline exports, single-pass CLI parse, and fast socket preflight by @trvon in https://github.com/trvon/yams/pull/881
* perf(daemon,grep,client): close profiling gaps and scale single-daemon multi-agent capacity 4x by @trvon in https://github.com/trvon/yams/pull/882
* perf(grep,metadata): match-jump LF scans and cache unfiltered grep candidates to pass 64-agent SLO by @trvon in https://github.com/trvon/yams/pull/883
* perf(build,grep,mcp): slim services.hpp, split MCP tool registry, and vectorize NEON grep/snippet paths by @trvon in https://github.com/trvon/yams/pull/885
* perf(build): slim yams_cli.h and ServiceManager.h and split dispatcher/client critical-path TUs by @trvon in https://github.com/trvon/yams/pull/886
* perf(daemon,concurrency): add RTT-gradient adaptive foreground concurrency limiters by @trvon in https://github.com/trvon/yams/pull/887
* perf(build): out-of-line CLI daemon helpers and prune ServiceManager headers by @trvon in https://github.com/trvon/yams/pull/888
* perf(grep,metadata): optimize prune category, path compare, and path metadata lookup by @trvon in https://github.com/trvon/yams/pull/889
* docs(agents): adopt YAMS CAS+TTL multi-agent coordination protocol by @trvon in https://github.com/trvon/yams/pull/890
* perf(build): layer ccache for Conan native builds, extern-template DaemonClient::call, and split request_handler by @trvon in https://github.com/trvon/yams/pull/891
* perf(search,metadata): cache KG relation summaries, batch search history, and scale read pool by @trvon in https://github.com/trvon/yams/pull/892
* perf(build): split status_command render helpers and prune ServiceManager json/memory_sync includes by @trvon in https://github.com/trvon/yams/pull/893
* perf(metadata,grep): omit empty path-CTE branches, coalesce count/grep refreshes, and streamline grep hot path by @trvon in https://github.com/trvon/yams/pull/894
* perf(build): prune unused headers in doctor, RepairService, daemon_command, and metadata_repository by @trvon in https://github.com/trvon/yams/pull/895
* perf(grep,list,store): shared-lock blob cache, fused list hydration, and fast-path store checks by @trvon in https://github.com/trvon/yams/pull/896
* perf(build): prune MCP, request_handler, CLI, and public header umbrella includes by @trvon in https://github.com/trvon/yams/pull/897
* perf(cache,store,search,grep): user-space blob RW lock, direct inline storeBytes, and cached FTS5 queries by @trvon in https://github.com/trvon/yams/pull/898
* fix(ci,cli,metadata): fix LP64 MetadataValue cast, completion registration, and blob cache test by @trvon in https://github.com/trvon/yams/pull/899
* chore: promote experimental to main (v0.26.0 candidate) by @trvon in https://github.com/trvon/yams/pull/900
* fix(docker): upgrade Conan to 2.34.0 in Dockerfile for libcurl 8.24.0 by @trvon in https://github.com/trvon/yams/pull/901


**Full Changelog**: https://github.com/trvon/yams/compare/v0.25.0...v0.26.0

## [0.25.0](https://github.com/trvon/yams/compare/v0.24.0...v0.25.0) (2026-12-04)

### Added

* **diff,cli,mcp:** linear-space Myers unified diff engine (`yams_diff`) powering `yams diff` across document versions (`--from`/`--to`, `--stats`, `--json`, `-U`), hash prefixes, and Merkle snapshot-to-snapshot diffs (`TreeBuilder` wired into directory indexing and KG context), plus MCP `diff` and `file_history` read-only ops (#696, #698, #699, #703).
* **versioning,cli:** full CAS version lineage (`--expect-hash` / `--if-not-exists`), full `FileHistory` support for slash-qualified logical names, and `--version N` retrieval on `yams cat`, `yams get`, and MCP `get` (#695, #698, #699).
* **scratchpad,cas,ttl:** atomic CAS/TTL scratchpad coordination (`--if-not-exists`, `--expect-hash`, `--expect-meta`, `--ttl`, `--latest-per-name`), structured CAS conflict head-state JSON (`current_hash`, `current_version`, `current_metadata`), and MCP `add` CAS (`expect_hash`/`if_not_exists`) (#662, #689, #703).
* **cli:** uniform `--format json` and `--hash-only`, shared comma-aware `-m`/`--expect-meta` parsing, true `yams list` pagination (`total`, `has_more`, `next_offset`, `--compact`), `--sort size|hash|name`, `--changes`/`--change-window`, `--snapshot-id`/`--compare-to`, and `yams cat --format raw|text|json` (#687, #688, #699).
* **cli:** shared text-output budgets, compact retrieval, inclusive content slices, global grep result caps (see [bounded CLI retrieval](docs/cli-retrieval.md)), and Git-worktree freshness checks with incremental ingestion and exact path retirement.
* **mobile:** in-process Simeon embeddings and vector search with mobile SQLite WAL/cache bounds and Zstd level-5 tuning (#667).

### Performance

* **storage,metadata:** contentless-delete FTS5 (`documents_fts` v51) and transparent Zstd compression with inline previews for `document_content` (v52), plus `refs.db` audit-log gating, drop+recreate prune, and incremental vacuum (#670, #675, #677).
* **search,grep:** trigram-first candidate discovery with chunked `documentIds` pushdown in `GrepService` (4–12× faster unscoped `yams grep`) and `list` top-K pushdown (#665, #684).
* **daemon:** idle RSS reduction via SQLite cache release and flat caches, KG batching with topology pressure checks, sync `add` offload to `WorkCoordinator` with `PostIngestQueue` enqueue, and skipping eager `kgStore_->healthCheck()` on CLI startup (#661, #681, #694, #700).

### Changed

* **mcp:** split monolithic `mcp_server_handlers.cpp` into 4 domain translation units (`query`, `write`, `graph_session`, `ops`), derived code-mode `describeOp` schemas directly from `internalRegistry_`, exposed `suggest_context`/`semantic_dedupe` and full `list` filters, and added socket-free `IClientTransport` handler tests (#702, #703).

### Fixed

* **cli,update:** fixed `yams update --name --latest` executor hang / eager local storage init, forwarded `--tags`/`--remove-tags` in `executeAsync()` with tag counts in JSON output, and deleted removed `tag:<name>` rows from `metadata` with exact tag-delta accounting (#706).
* **versioning:** fixed alias `resolveNameToHash` to consult `document_path_heads` first, cleared stale `is_latest=true` on prior canonical rows on alias writes, serialized concurrent non-CAS versioning per path, and reconciled path-head revisions after head deletes (#698, #701, #707).
* **daemon,doctor:** surfaced vector/model dimension mismatches in `yams status`/`daemon status`, added PID-aware `--stop-daemon` to `yams doctor --recreate-vectors`, guarded `requestExecutor_` reset on abandoned-worker shutdown, and fixed `daemon start --socket`/`--data-dir` isolation (#683, #686, #692, #694, #698).
* **storage,repair,search:** hardened CNRK frame integrity and manifest-aware ref rebuilds, fixed KG orphan cleanup cursor, FTS5 cache invalidation, lexical delta publish on commit, and Windows atomic replace retries (#654, #657, #664, #676).

## [0.24.0](https://github.com/trvon/yams/compare/v0.23.1...v0.24.0) (2026-11-26)


### Added

* **daemon:** gate BackgroundTaskManager periodic maintenance with ResourceGovernor ([d67c4df](https://github.com/trvon/yams/commit/d67c4df16ae1eeba62f6af4b29aaa8ad27125be0))
* **daemon:** wire built-in Simeon title and entity extractor fallback ([ca20b05](https://github.com/trvon/yams/commit/ca20b0550db7ed333369c63f979528496568e4a4))
* **daemon:** wire built-in Simeon title and entity extractor fallback ([23c9e9c](https://github.com/trvon/yams/commit/23c9e9c88cc325fde901a8dbacc8aa8b513e1d5d))
* **graph:** add --strict and request ns to graph ingest (CLI, MCP) ([e4a1bc3](https://github.com/trvon/yams/commit/e4a1bc32b98809ef70bb182cedd6e8c0eddb6e26))
* **graph:** expand file explore to related files, rank query explore by score ([473fe4a](https://github.com/trvon/yams/commit/473fe4ac26bb64414bf40eaf07e8f8783d2734ec))
* **graph:** external graph ingest CLI, truthful counts, namespace removal ([442cbf4](https://github.com/trvon/yams/commit/442cbf454fefd08ad6aa4e1efe0d888d2a330b3c))
* **graph:** external graph ingest CLI, truthful counts, ns removal ([bec0880](https://github.com/trvon/yams/commit/bec08801790ef96c701bf0a6b7a6ab3185128bd6))
* **p2p:** consult ResourceGovernor in acceptLoop and reconnectLoop ([1c2ab21](https://github.com/trvon/yams/commit/1c2ab213194a31867ab71b7efe9beb2c4e01269f))
* **repair:** drive RepairFsm from the repair loop ([efc6a1e](https://github.com/trvon/yams/commit/efc6a1e1b8a1caa23f30f2d309539e0a9d64dcbf))
* **search:** add ConvexMinMax fusion strategy and typed rerank window config ([3e729b2](https://github.com/trvon/yams/commit/3e729b237249831a3b1ed7fab69a14c7a79670d4))
* **search:** expose lexical_floor_top_n/vector_weight config and avoid double BM25 pass ([0e46569](https://github.com/trvon/yams/commit/0e465696899d2686476faf868b112e0aaa2abafb))
* **search:** fill underfilled lexical pools with Simeon and tune SCIENTIFIC rerank ([4d0cbca](https://github.com/trvon/yams/commit/4d0cbca00f921bb6521047e633d0e91f2d8f21ff))
* **topology:** add mid-rebuild ResourceGovernor checks, Tracy zones, and epoch postcondition ([d527fec](https://github.com/trvon/yams/commit/d527fec61fbc8e90776a2f79cda9df2315478018))


### Fixed

* **client:** check for a pending reset before taking the IO guard ([2ec5ba2](https://github.com/trvon/yams/commit/2ec5ba25e6a1777e9cff4dd46eb598bc796afde0))
* **cli:** stop graph ingest at the first failed chunk and report progress ([d6b25e4](https://github.com/trvon/yams/commit/d6b25e4c73b9966f38c958ec1c3591f013551004))
* **conan:** drop the unpublished ONNX Runtime mirror from the recipe ([deeff97](https://github.com/trvon/yams/commit/deeff979aee38ca6249a7460a063fdf167bb66f0))
* **conan:** try a YAMS mirror before NuGet for ONNX Runtime ([1f15436](https://github.com/trvon/yams/commit/1f15436ad7f7ccd412d7bd63de53a225f0105bab))
* **daemon:** decouple WriteCoordinator pressure check from ResourceGovernor link dep ([a44f639](https://github.com/trvon/yams/commit/a44f63981eb5152dc251f29091fe2592b27f2b09))
* **daemon:** fail once on a store from a newer YAMS ([ce614bc](https://github.com/trvon/yams/commit/ce614bc31164a35c6954c16d73e45317357de07d))
* **daemon:** keep scratch daemon starts off the default daemon ([814eab9](https://github.com/trvon/yams/commit/814eab978529086f59dae9526ba18f1f6d56d0d0))
* **daemon:** keep scratch daemon starts off the default daemon ([55ece98](https://github.com/trvon/yams/commit/55ece98201f1bd1c7a7956e96aef3a5de7433859))
* **daemon:** name the failed migration when the metadata database cannot open ([af5583e](https://github.com/trvon/yams/commit/af5583ed28c722dcc2b6d2de15c0bd9963594904))
* **graph:** close ownership and coordinator gaps from re-review ([48b6bbc](https://github.com/trvon/yams/commit/48b6bbcb7173ad0a39c7d48416e4a69ad494960f))
* **graph:** enforce ns ownership, settle graph writes after commit ([c40d959](https://github.com/trvon/yams/commit/c40d959956f02ed4456551bea193f0eb79deab82))
* **graph:** fail lookup and trace on stores without symbol nodes ([317545d](https://github.com/trvon/yams/commit/317545ded82de0dc57b92f4cc34c42e51b307d47))
* **graph:** keep graph op failures contained and removal atomic ([f568417](https://github.com/trvon/yams/commit/f568417402fd9ed72be63dc3ac61ad586317eb52))
* **graph:** let lookup and trace resolve ingested nodes ([257461a](https://github.com/trvon/yams/commit/257461a54e6b8306534835f58a0944ce72fc9958))
* **graph:** stop minting path versions for unchanged re-ingest ([93007c5](https://github.com/trvon/yams/commit/93007c5bf169e16a0d2255836943a5afb5e7b36d))
* **mcp:** make graph removal a destructive tool; keep writes off query ([c4c69be](https://github.com/trvon/yams/commit/c4c69bed4c682d458ae1d8d8f90cae3fd3448895))
* **metadata,search,repair:** fix LIKE pattern prefix misparse and SearchService coroutine lifetime ([ac385de](https://github.com/trvon/yams/commit/ac385de9ebea9675cda5b3c5508d3eee148269b4))
* **metadata:** drop unreadable topology snapshots before migration 47 ([9bec95a](https://github.com/trvon/yams/commit/9bec95a2d194dc0611b1fc1b3261e146c4199d57))
* **policy:** list Catch2 cases without ASan container-overflow checks ([b316ec1](https://github.com/trvon/yams/commit/b316ec1bb8aeb58e0f14607af95fb8a026765487))
* **search,vector:** dynamic BM25 divisor, normalized_v2 simeon profile, preserve simeonText on community blend ([c0f18ce](https://github.com/trvon/yams/commit/c0f18ce0b60258d38a2197e619c58f0d42e71bf7))
* **search:** keep the short-query budget off prose sentences ([88ce018](https://github.com/trvon/yams/commit/88ce018c49aef19c635bf34557a339d0925dc31e))
* **search:** name the edges the no_kg gate ignores ([616fb97](https://github.com/trvon/yams/commit/616fb9744f8780c959ba151a54f9d60570f4c046))
* **search:** preserve fusionStrategy and rerank config across SearchTuner replacement ([d8956b9](https://github.com/trvon/yams/commit/d8956b9f0b0f2c25c39f18382675bdbdf95f4faf))
* **search:** read YAMS_SEARCH_FUSION_CANDIDATE_LIMIT ([c0b17c8](https://github.com/trvon/yams/commit/c0b17c8cc080441bc08b03741ed6d047da378200))
* **search:** report zero-weight sources as skipped ([707ae49](https://github.com/trvon/yams/commit/707ae4964f969a94ebd5ce89dd7c9cfbdebcf92b))
* **search:** rerun short natural-language keyword AND as ranked OR ([15130fa](https://github.com/trvon/yams/commit/15130fae73cb542b331f31830ef65dcbd299a879))
* **search:** rerun short natural-language keyword AND as ranked OR ([e6ef27d](https://github.com/trvon/yams/commit/e6ef27de6270f3a7b9bd34b3811ceae91213d1a8))
* **search:** zero entity_vector weight when the store has none ([861304f](https://github.com/trvon/yams/commit/861304faf49dfc5003fe01b71a0b2d49408670a7))
* **test:** isolate Windows APPDATA/LOCALAPPDATA/USERPROFILE in IsolatedDaemonEnv ([b418347](https://github.com/trvon/yams/commit/b418347a181b895d557cf96e6456aedeaa351d72))
* **tests:** add missing spdlog.h include in metadata_repository_catch2_test ([ff32924](https://github.com/trvon/yams/commit/ff3292454798fc3fc539a6b2b63071b9e2554af3))
* **tests:** restore mock_plugin fixture and update SPQ materialized_rows characterization ([b7b337e](https://github.com/trvon/yams/commit/b7b337ebd8425062d5c86096e6a1aaea62a4163b))
* **topology:** build the whole corpus when no snapshot exists ([3418647](https://github.com/trvon/yams/commit/341864724a183c29676733766a8a7220a3a4306d))
* **topology:** close dirty regions over prior clusters in every mode ([6d23317](https://github.com/trvon/yams/commit/6d233173079e8e4eac26df46af5cddbdcc023e3e))
* **topology:** require both directions for reciprocal edges ([ec1eb06](https://github.com/trvon/yams/commit/ec1eb06194a65f64e6ef0c8a5a48d679447924fc))
* **topology:** store snapshot payloads in bounded chunks ([bd1770f](https://github.com/trvon/yams/commit/bd1770fd523d966aac891c2f5233f1aca2cbcb42))
* **topology:** store snapshot payloads in bounded chunks ([c70fc61](https://github.com/trvon/yams/commit/c70fc61869d22e225dbdf23b096f827b0eff5234))


### Performance

* **compression,daemon,metadata:** reuse thread-local Zstd contexts, batch title updates, and widen SymSpell chunks ([379744c](https://github.com/trvon/yams/commit/379744c2041ed9d52d306afbb2336f6d26fcb047))
* **daemon,search,vector:** dead-code cleanup, ResourceGovernor coverage, batched 2-phase SPQ rerank, and retrieval quality foundations ([2a21e58](https://github.com/trvon/yams/commit/2a21e581982791a9f4037c9d5b426d5a9e9486bd))
* **daemon:** batch document lookups in EmbeddingService and SearchService ([44f20ac](https://github.com/trvon/yams/commit/44f20ac700ef914d3d53bc8d77729e280ed2469f))
* **daemon:** batch WriteCoordinator KG acks and RepairService N+1 queries ([190cc08](https://github.com/trvon/yams/commit/190cc082dabe0f58a8f6d94d9819fd77e3a5694e))
* **daemon:** enable batch coalescing and per-batch limiter in KG poller ([7943a97](https://github.com/trvon/yams/commit/7943a974f9b5e99e957360d1236bfefe68971536))
* **daemon:** preserve topology snapshot cache across SearchEngine rebuilds ([49a0720](https://github.com/trvon/yams/commit/49a0720bf9a9db1871c4f1475d44bd06fd389b2a))
* **daemon:** use O(1) deque and ResourceGovernor batch capping in WriteCoordinator ([4a27e66](https://github.com/trvon/yams/commit/4a27e667292856a81a854040e9cddd13465a416c))
* **grep,storage,metadata:** optimize prune classification, direct-first CAS reads, and batch path-tree upserts ([4367d63](https://github.com/trvon/yams/commit/4367d63d939ebd7b25a3fb6fc37066de8ea4807d))
* **metadata:** batch document path head writes in DocumentService::storeBatch ([f330613](https://github.com/trvon/yams/commit/f330613f34ad95e4c81132585c7476ab9d5607a3))
* **metadata:** use indexed path-head lookup and batch KG enrichment acks ([e4a85f3](https://github.com/trvon/yams/commit/e4a85f353cf7d806a6195ff1e729aed3b2db7ee5))
* **search,metadata:** avoid query-cache deep copies, skip candidate COUNT(*), and overlap vector retrieval with text ([4bbfd2f](https://github.com/trvon/yams/commit/4bbfd2fcd4f310e7732c93496520540883f09d3b))
* **search,metadata:** use 5-column FTS5 candidate projection and skip aggressive FTS5 fallback when Simeon populates the pool ([5e46493](https://github.com/trvon/yams/commit/5e46493b1530434f780c8b0d8527fdac64f76106))
* **search,vector:** batched lexical hydration, collapsed FTS5 tiers, snippet-only deduped SPQ, and in-RAM Simeon lexical rerank ([91c8413](https://github.com/trvon/yams/commit/91c84130df8f0598468dec302cf502dfb62be369))
* **search:** avoid deep-copying postFusionSnapshot when stage tracing is off ([cc7937c](https://github.com/trvon/yams/commit/cc7937c71566856f21d7ae9146c448a3764a09f9))
* **search:** batch Simeon lexical hydration, collapse aggressive FTS5 tiers, and raise vector SQLite cache ([3f49d2b](https://github.com/trvon/yams/commit/3f49d2b2ac0a2148fc36c2b9e7af1a2d3e909c35))
* **search:** propagate documentId through fusion, gate trace JSON/debugInfo, and remove lexical/tuner bloat ([7051625](https://github.com/trvon/yams/commit/705162598a6b2dbe104ec666a42cc5e17325d697))
* **search:** score lexical_rerank via in-RAM SimeonLexicalBackend with FTS5 fallback ([b1a4851](https://github.com/trvon/yams/commit/b1a48510588405e160602692feea3de8178e83e7))
* **storage,vector:** single-alloc CAS reads, lock-free read stats, SQLITE_STATIC vector binds, and O(N) chunker ([0540746](https://github.com/trvon/yams/commit/0540746bb4839a43bb261b2d929b4c3a16b04c70))
* **topology:** batch KG node, metadata, and neighbor queries in input extraction ([1ddde91](https://github.com/trvon/yams/commit/1ddde91abe1d1bcbec761f7724eccffdacd1089a))
* **vector,search:** batch final VectorRecord materialization and expose lexical_rerank config ([4fc579d](https://github.com/trvon/yams/commit/4fc579dab6309944ad738747008d2e18fce4794b))
* **vector:** add snippet-only search projection and single-pass SPQ document dedup ([7802da5](https://github.com/trvon/yams/commit/7802da5083ab48258d35fc0f93304267f719e53c))
* **vector:** batch SPQ two-phase rerank lookups in sorted 64-rowid chunks ([cfb5454](https://github.com/trvon/yams/commit/cfb5454df3692b0b0688b6c4221ff9969d1426a6))
* **vector:** tune compact centroid HNSW config and instrument route index build ([b7ae3c0](https://github.com/trvon/yams/commit/b7ae3c08ddd5a13851e18cada2ee5bfd409d37ec))
* **vector:** two-phase SPQ exact rerank avoiding full-row materialization ([7725d6d](https://github.com/trvon/yams/commit/7725d6dbda0764468e2355a38eef2fdbf33b5c5b))


### Changed

* **compression:** remove unused CompressionMonitor and expose engine stats via IContentStore ([e26b886](https://github.com/trvon/yams/commit/e26b886662c4f00b54d53e8151b40289ef269d22))
* **daemon:** remove the unused client CircuitBreaker ([33eeec7](https://github.com/trvon/yams/commit/33eeec71da3c7cc75b8221ed6f28292fac81a39f))
* **daemon:** route worker sizing via TuneAdvisor and outline metadata_trace_enabled ([0e23323](https://github.com/trvon/yams/commit/0e2332384a38430498900ca1fbc95345bc8c2d9d))
* **debloat:** remove dead CLI/API helpers and trim header includes ([6c49870](https://github.com/trvon/yams/commit/6c49870141f1d2240e7776803c874de44f01a9c2))
* **debloat:** remove unused content, integrity, benchmarks, and dead modules ([f42f2c9](https://github.com/trvon/yams/commit/f42f2c9077f941e1485b6fde58d1ca7a0ebd57f3))
* **debloat:** remove unused wal library and unify bool/env parsing ([18e8236](https://github.com/trvon/yams/commit/18e823680eebc82faac37d41e6aec0c74edeac5f))
* **formal:** admit capped lexical evidence in semantic mode ([ed8f957](https://github.com/trvon/yams/commit/ed8f95787084d92b1fd4f342c1d1e7208c371ee0))
* **formal:** let edges cross clusters inside a split component ([85dc372](https://github.com/trvon/yams/commit/85dc372d54760e4ba0d3fbaeddc9f0dcde070cc9))
* **formal:** make WellFormedBatch overlap-aware ([4340e75](https://github.com/trvon/yams/commit/4340e757a2e3bb94f43a4a07a45b8c06be06368f))
* **formal:** read route limit 0 as unlimited ([a3b5b21](https://github.com/trvon/yams/commit/a3b5b215d96018d5c315f6ad6a16d5a065ab6ffd))
* **headers,storage,daemon:** remove dead ScopedLogLevel, trim heavy includes, cache fixed regexes ([d3ef8d9](https://github.com/trvon/yams/commit/d3ef8d9579936e70d31837981f7fb1349b170e03))
* **headers,storage,daemon:** remove dead ScopedLogLevel, trim heavy includes, cache fixed regexes ([60a74d2](https://github.com/trvon/yams/commit/60a74d292aa9e15b46d5823548c5d8a18358a6c4))
* **headers:** decouple spdlog from WriteBatchCoalescer.h and time_filters.h ([6ea1643](https://github.com/trvon/yams/commit/6ea1643602327e7f38939f5b7c5c36023b193830))
* **metadata:** remove unused MetadataQueryBuilder and decouple spdlog from metadata_repository.h ([46b35c2](https://github.com/trvon/yams/commit/46b35c24eb080888b1191046ef7bcb25fd721159))
* **search:** drop the never-invoked Simeon concept callback ([a478541](https://github.com/trvon/yams/commit/a4785411842b1a3e86106d9a4b1aef9448f1cdd9))

## [0.23.1](https://github.com/trvon/yams/compare/v0.23.0...v0.23.1) (2026-11-20)

Fixes on top of 0.23.0.

### Fixed

* **metadata:** deleting a document no longer scans the whole knowledge graph (about 25 s to under 1 ms per document on a 45M-edge graph). Databases created before schema v37 rebuild four graph indexes once, at the first daemon start (about 30 s for 45M edges); each rebuild is logged. ([d1cb494](https://github.com/trvon/yams/commit/d1cb4941a75640e706fe806e479a07da986a4fde))
* **client:** a daemon that closes mid-read or mid-write is reported as a closed connection, and a reconnect during a client reset fails fast instead of blocking an IO thread. ([63fb1cf](https://github.com/trvon/yams/commit/63fb1cf68c765ca5d2b3039bea4900c2f297a660), [566708e](https://github.com/trvon/yams/commit/566708efff9fb75d4bf23e396114db239dc9a22f), [6d5c951](https://github.com/trvon/yams/commit/6d5c9510a50c9864e070fe60c0e5384f8b21370b))
* **daemon:** a request that reaches the daemon while it starts gets "Daemon not ready yet (status=initializing)". Before, `yams cat` and `get` at that moment reported "Document content not found" for a stored document. Clients also report a not-ready error when an older daemon answers with its status.
* **build:** ONNX Runtime, including the macOS CoreML build, is fetched from NuGet when the GitHub release asset is gone; the Conan recipe's `generate()` takes effect; the Linux clang host profile is detected. ([0ff5238](https://github.com/trvon/yams/commit/0ff5238334feddfa74cc303761b63bd34e86b690), [c95d097](https://github.com/trvon/yams/commit/c95d097bb3b817793bb84241ff35d57ba4708f96), [3f730eb](https://github.com/trvon/yams/commit/3f730eb543fcb8c1e78c05984841ba7151d7926c))
* **packaging:** the Arch aarch64 package builds; Arch nightly and lane builds are versioned after the last release tag; oneTBB IPO is off through its recipe option. ([5f89682](https://github.com/trvon/yams/commit/5f89682d6594f301b9bd6d1efa60fd0ae0cced11), [fb46a10](https://github.com/trvon/yams/commit/fb46a10d5f0e923ac272d3998ffcad48faa12453), [488cf09](https://github.com/trvon/yams/commit/488cf09a79d755ad6b53cee1d325d934179f289f))

## [0.23.0](https://github.com/trvon/yams/compare/v0.22.1...v0.23.0) (2026-11-15)


### Added

* **chunking:** default to 64 KB chunks (4 KB min, 256 KB max) ([e505d72](https://github.com/trvon/yams/commit/e505d72b5339701ecb744ff6e4d6349a7c3a31bd))
* **cli:** add JSON retrieval and research reports ([b27a410](https://github.com/trvon/yams/commit/b27a41018acc82a53d81321b7fa699bcb086cfcd))
* **common:** add an exclusive file lock and a parent for createTempDirectory ([a4cbb6a](https://github.com/trvon/yams/commit/a4cbb6a20f94fa554a13d8bc34dc73ffb79acb7c))
* **daemon:** fill the grep trigram index in the background ([dc3bc9d](https://github.com/trvon/yams/commit/dc3bc9ddcf64437db47620482cef1b132badcebf))
* **daemon:** fill the grep trigram index in the background ([f0150c8](https://github.com/trvon/yams/commit/f0150c8861b446dd1a199a02a963207dc3ae1cd3))
* **daemon:** resolve path-tree repair maintenance keys from config ([342981c](https://github.com/trvon/yams/commit/342981c2b19106eaca6aa6b53643802a373e73eb))
* **daemon:** run path-tree repair as governed repair maintenance ([2817dcc](https://github.com/trvon/yams/commit/2817dccecfea5d9f713e71b9de64511396a642b7))
* **grep:** skip documents the trigram index rules out ([4663702](https://github.com/trvon/yams/commit/46637021b26a42373a0a18a660c23cf3a89ac9aa))
* **grep:** skip documents the trigram index rules out ([ee2387e](https://github.com/trvon/yams/commit/ee2387e66a77ad100e47aeaed49bfee8363f01d2))
* **metadata:** let a path-tree repair window stop between documents ([12c190e](https://github.com/trvon/yams/commit/12c190e1124335e428e409bb1088eb9d394013d6))
* **metadata:** store a trigram index of grep-scanned bytes ([37e3473](https://github.com/trvon/yams/commit/37e34738ec7a6c36a7a6179e3b16ccea42bc71aa))
* **search:** record queries in a local, capped query log ([a2f0647](https://github.com/trvon/yams/commit/a2f064739b9ce60e84f180fc58eaa71e321da92c))
* **topology:** adopt a route fit only when it clears a minimum held-out gain ([54f6a04](https://github.com/trvon/yams/commit/54f6a04592fbecce5431a143bd5edb4b8a38cd64))
* **topology:** bound the route fit's work and train only on real questions ([3014835](https://github.com/trvon/yams/commit/3014835f8d341e46b4eeb7d4e31fb26681f8dcc0))
* **topology:** fit only clusters with enough documents; route per cluster ([65aa2e9](https://github.com/trvon/yams/commit/65aa2e9b3888d63cf54cb345d862defe57fde1e8))
* **topology:** fit route vectors during full rebuilds, off by default ([7605860](https://github.com/trvon/yams/commit/760586071c3575e26d2ca97d2d42b149f9acfee5))
* **topology:** fit routing vectors to cluster support functions ([2bb440f](https://github.com/trvon/yams/commit/2bb440fbec245d82e4f266fedc55cdc84989083f))
* **topology:** make the route fit run in normal operation, bounded and on real questions ([6fe4947](https://github.com/trvon/yams/commit/6fe4947818e88c0c127fb1772ccda54cc564aea9))
* **topology:** persist fitted route vectors in a snapshot sidecar ([239d45b](https://github.com/trvon/yams/commit/239d45b4cd4774925f49bb1861c26529c4d6e16b))
* **topology:** report held-out recall from the route fit even when it is not adopted ([49a0cf6](https://github.com/trvon/yams/commit/49a0cf61086bbb850c65d39e4b2f5f9f22b37101))
* **watch:** persist what was seen, back off, wait before removing, read every .gitignore ([0ed36e8](https://github.com/trvon/yams/commit/0ed36e85319253ca5e5d106d54ff64711635ebd2))


### Fixed

* **app:** report prune query failures and match extensions without case ([0a9c758](https://github.com/trvon/yams/commit/0a9c75829b0de41b1dde09c2dc7c87e140a82427))
* **bench:** judge corpus readiness by distinct document contents ([827b775](https://github.com/trvon/yams/commit/827b77548cbdbd26f7b798adacd14fcc73a1ae3c))
* **chunking:** gear-hash content-defined boundaries, 64 KB default chunks ([f6ec38e](https://github.com/trvon/yams/commit/f6ec38e458ce189af016c62e997782672a4c44e7))
* **chunking:** use a gear hash so text gets content-defined boundaries ([387d44e](https://github.com/trvon/yams/commit/387d44e055739815bf43afdd2d850bbe22aefcee))
* **cli:** close the remaining gaps in daemon lifecycle scoping and start reporting ([a367739](https://github.com/trvon/yams/commit/a367739753507983655d66d61722aac7b0040b32))
* **client:** close off-strand only once the caller's executor threads are joined ([8e86ad2](https://github.com/trvon/yams/commit/8e86ad299a2f253a8fd210be514c24c918b085c3))
* **cli:** exit non-zero on every plugin install, update and uninstall failure ([b44a3f7](https://github.com/trvon/yams/commit/b44a3f729772f4999e9019d3b1750541ebefedfc))
* **cli:** exit non-zero when plugin repo list, info or versions fail ([c95ab15](https://github.com/trvon/yams/commit/c95ab15220dc2f0c80b1d58c8acaa5ab53764bcd))
* **cli:** keep daemon stop, restart and start on the daemon they were pointed at ([f859a91](https://github.com/trvon/yams/commit/f859a91461843f22ca00c89c8c580ca73d4bf676))
* **cli:** keep JSON get whole, and enforce the report window in the script ([3e4c778](https://github.com/trvon/yams/commit/3e4c778ad9012a21add3dfc031f396b9c32c3f3e))
* **cli:** report plugin install and update failures with an exit code ([d02c377](https://github.com/trvon/yams/commit/d02c3774eda2133070170e94c113593725033e7b))
* **common:** never hand out an existing directory from createTempDirectory ([ae9214a](https://github.com/trvon/yams/commit/ae9214a6bce8c104ceada87e9ef6478385db4a77))
* **config:** decode the TOML escapes YAMS writes when reading config values ([724f6f6](https://github.com/trvon/yams/commit/724f6f6956f414f32295de8b6fb042c6c16671b3))
* **config:** escape values when rewriting the config ([e3e59a2](https://github.com/trvon/yams/commit/e3e59a2d3aaa5d0a1f28268308c995ff46a03f68))
* **content-store:** reuse the existing manifest in batch stores ([d397f01](https://github.com/trvon/yams/commit/d397f010a58f3d6504105193a3a1c0bf3f9eba30))
* **content-store:** serialize store and remove per content hash ([796cd19](https://github.com/trvon/yams/commit/796cd19970ab7f49e6e0fc7f4a7c8bd317fec2c4))
* **content-store:** store known content against its existing manifest ([6d37435](https://github.com/trvon/yams/commit/6d3743520507390783e541a91f025928ce3fcaff))
* **coverage:** report from clang builds and long-lived build dirs ([cde8292](https://github.com/trvon/yams/commit/cde8292343d4a992839af249ec166f752a94def2))
* **coverage:** report from clang builds and long-lived build dirs ([be3cec0](https://github.com/trvon/yams/commit/be3cec071523facb807a99a5bc202189eb92aa40))
* **coverage:** stop when the build's compiler cannot be read ([500373d](https://github.com/trvon/yams/commit/500373d5146fc9a8ce15175b2d4a713562fbe1b3))
* **daemon:** abort a path-tree batch only when the service is stopping ([4cfb8f4](https://github.com/trvon/yams/commit/4cfb8f458826141a8aaca825ff942e911237ad22))
* **daemon:** back off the prune delete loop under governor pressure ([329ab31](https://github.com/trvon/yams/commit/329ab310ca062150996267507f3ce827c6831c19))
* **daemon:** clamp path_tree_repair_interval_hours to a year ([d33b247](https://github.com/trvon/yams/commit/d33b247cb02fe9b64e42896a865a903d48a7bf65))
* **daemon:** enable embeddings by default and rebuild topology after neighbour backfill ([582405a](https://github.com/trvon/yams/commit/582405a7c72c919aa9dc7afab5179b490d4bbe72))
* **daemon:** enable embeddings by default and rebuild topology after neighbour backfill ([374a2d3](https://github.com/trvon/yams/commit/374a2d38a33de4ac1d376f67966e90efd7a2c7fd))
* **daemon:** include the timer header ServiceManager.h now names ([70b5f86](https://github.com/trvon/yams/commit/70b5f86d0b3f39e9e26ca3c51fdcdcf1c02a7c41))
* **daemon:** portable walk prefixes and no partial storage fingerprints ([4708f36](https://github.com/trvon/yams/commit/4708f3689431f2a5e71bedaa0f4d73bb94473342))
* **daemon:** read directory mtimes directly for the storage fingerprint ([add2b08](https://github.com/trvon/yams/commit/add2b086235c3b21eec11cd6bb4c8f8fa7b88aed))
* **daemon:** report a daemon that fails to start to the process that launched it ([15613c5](https://github.com/trvon/yams/commit/15613c542c716b7eeb3d64eddbb4d04a97ba4ff7))
* **daemon:** report only linked documents from the backfill; check the provider on every repair path ([324cbf4](https://github.com/trvon/yams/commit/324cbf49a5ccb7becc7d3291ac0e91ea84b220bb))
* **daemon:** reserve the repair gate for background path-tree batches ([724538d](https://github.com/trvon/yams/commit/724538dd600817a9c599fc93f4f1a218970461d5))
* **daemon:** run prune candidate scan on the worker pool ([12e5658](https://github.com/trvon/yams/commit/12e56581e9df66bdd97ec391523ca7787b75c4fa))
* **daemon:** skip dot-prefixed directories in the external plugin scan ([3f2dd69](https://github.com/trvon/yams/commit/3f2dd69a3422c910ab063b60f3c94f73a4c04f78))
* **daemon:** skip dot-prefixed directories when scanning for plugins ([4c4d70b](https://github.com/trvon/yams/commit/4c4d70b5436c372a91c7657972086eb80330bde4))
* **daemon:** stop reporting optional extractors as readiness ([16ba160](https://github.com/trvon/yams/commit/16ba160b31489a6e785cedaec57e11390c7f925c))
* **downloader:** name the macOS CA bundle so TLS works on Intel Macs ([457d8fc](https://github.com/trvon/yams/commit/457d8fce100511d366341e9ad030c0860a2e5f4c))
* **grep:** answer files-only and count requests; say when the time budget cut a scan ([b7cbc47](https://github.com/trvon/yams/commit/b7cbc475f6705cefc492faef883637645cbad78c))
* **grep:** answer files-only and count requests; say when the time budget cut a scan ([6b66529](https://github.com/trvon/yams/commit/6b66529211d58ccae798974c580595c1d6673a55))
* **grep:** consume multi-character escapes whole when extracting literals ([daf0fce](https://github.com/trvon/yams/commit/daf0fce4e8a747f1f5983dc63a80455e4d44d40b))
* **grep:** count lines not occurrences, keep semantic records, and name the budget precisely ([d12cb8f](https://github.com/trvon/yams/commit/d12cb8fad5974c8d248dc7d7d8139313356b11f9))
* **grep:** extract only literals every match must contain ([e6fe880](https://github.com/trvon/yams/commit/e6fe880f310f167b38bfa0969b87c26d75b71acd))
* **init:** keep an existing config when setting up another data directory ([0b09c21](https://github.com/trvon/yams/commit/0b09c21d00d9e786f919cfd941fbf44b21048c98))
* **init:** report where the additional store actually is ([983c6b2](https://github.com/trvon/yams/commit/983c6b2783bb82ea9004c66fc54b9c5247e80821))
* **integrity:** let BlockRepairer replace a corrupt stored block ([8da88af](https://github.com/trvon/yams/commit/8da88af3b51f3da19dd06b0547be59787e7dbb2b))
* **list:** apply the time filters list accepts ([8264648](https://github.com/trvon/yams/commit/8264648d9579c0f4f9e36a6084c1c12df695f1c2))
* **list:** apply the time filters list accepts ([10c68a1](https://github.com/trvon/yams/commit/10c68a167bef91b72e0cbd88e98f7cfc5821d8eb))
* macos compat fix ([c1a2922](https://github.com/trvon/yams/commit/c1a2922a2de79111b8331258a5a1342ee11fcf74))
* **memory-sync:** grow the sweep budget only for a full workspace ([65afd87](https://github.com/trvon/yams/commit/65afd87c68bab1bfdafed3a297871734d168b83a))
* **memory-sync:** grow the sweep budget when the store outgrows it ([3202730](https://github.com/trvon/yams/commit/3202730a835dd31877f1004c2e70d9caa1a50e3d))
* **memory-sync:** grow the sweep budget when the store outgrows it ([a5c32b3](https://github.com/trvon/yams/commit/a5c32b3b99ac6b6556dc16cc45c182123b19d52b))
* **memory-sync:** log failed sync cycles and show the last error ([949e5f9](https://github.com/trvon/yams/commit/949e5f9d247fb6f8532e74e28aa0dcd393b3d507))
* **metadata:** fill indexedTime in the default candidate projection and test it ([c923d48](https://github.com/trvon/yams/commit/c923d48d32a39c9efc9d2742dea59f430af46b9c))
* **metadata:** include the PathTreeNode definition in path_tree_write ([6b9f623](https://github.com/trvon/yams/commit/6b9f623165d686a6a71ca89b20add9e76f46f4af))
* **metadata:** index grep trigrams past NUL bytes ([730c335](https://github.com/trvon/yams/commit/730c3358f3839161ebb71a04bc6bc658d6565616))
* **metadata:** keep literal % and _ exact in contains and wildcard-free globs ([ad5aded](https://github.com/trvon/yams/commit/ad5aded6ffcbc287d9537b3e3b40997e9408f56c))
* **metadata:** match globs that contain a literal underscore ([47779c2](https://github.com/trvon/yams/commit/47779c2b48cfb921f9cd14e779ba9b409502e3c8))
* **metadata:** match path-tree repair on the normalized, linked leaf ([2d7ae90](https://github.com/trvon/yams/commit/2d7ae90789614b074caff79d5fc9c02b8c216758))
* **mobile:** build an embedded search engine; keep downloads in the working dir ([09e92e1](https://github.com/trvon/yams/commit/09e92e18d1a69bd21e84fa0d5d7bcca82b96d6fd))
* **mobile:** build an embedded search engine; keep downloads in the working dir ([cc59128](https://github.com/trvon/yams/commit/cc591281c5660ddf5664eaccf545ddd9293ff936))
* **plugins:** accept directory and ./ entries in plugin archives ([6d91bf7](https://github.com/trvon/yams/commit/6d91bf7ce8935708cfcdaa2549598b2c9d4bd40e))
* **plugins:** allow leading ".." in archive symlink targets ([40fc1de](https://github.com/trvon/yams/commit/40fc1de823f910815ad871d75714200ce121b781))
* **plugins:** close symlink, upgrade and checksum gaps in the installer ([6fc267b](https://github.com/trvon/yams/commit/6fc267b5208da99b1b3cffee229db67781642fe1))
* **plugins:** do not follow redirects when TLS verification is off ([a0be9d7](https://github.com/trvon/yams/commit/a0be9d7fd73e599f1693b67786f632e6f46ef373))
* **plugins:** harden plugin archive extraction ([e246586](https://github.com/trvon/yams/commit/e246586f7fe36f09b9429c5d12fe2812b4709d76))
* **plugins:** hold the install lock only while the target directory changes ([cc7d206](https://github.com/trvon/yams/commit/cc7d2060beab8151a3714f48116f11d73364b2ab))
* **plugins:** keep upgrade backups out of the installed plugin list ([5d9f951](https://github.com/trvon/yams/commit/5d9f9513356a53cd36898ec10c28cba2ad4b3deb))
* **plugins:** match loopback on the parsed URL host before disabling TLS verification ([5b69a61](https://github.com/trvon/yams/commit/5b69a61fb03aa8e303dea8cd5c820b56b8c3955c))
* **plugins:** recreate Windows file symlinks to directories as directory symlinks ([097a75c](https://github.com/trvon/yams/commit/097a75ca4c21ae47405e9782d73e58353c8277ed))
* **plugins:** refuse a symlinked staging directory ([bacef38](https://github.com/trvon/yams/commit/bacef38431260de85a19427d0855f078facf55a9))
* **plugins:** refuse to install a plugin without a checksum ([6d5a384](https://github.com/trvon/yams/commit/6d5a3844300d23ec830e8fd6f631f6a61a3b299e))
* **plugins:** serialize plugin installs per target directory ([551b783](https://github.com/trvon/yams/commit/551b7835b8b29fa7d088040f55edaa0444c29430))
* **plugins:** stage plugin installs next to the install directory ([7a9e555](https://github.com/trvon/yams/commit/7a9e55555e76765d6e7dc10530ad533f5e4bc92f))
* **plugins:** tighten installer target, layout and permission handling ([01ca5e4](https://github.com/trvon/yams/commit/01ca5e4d95443e936c4d6d25af4920432674d2cb))
* **policy:** put each test's DLL directories on PATH on Windows ([df78cf9](https://github.com/trvon/yams/commit/df78cf98cee3e2af1a3268243e671b54f8610834))
* **release:** unblock the Arch aarch64 package and stop it blocking releases ([8110c98](https://github.com/trvon/yams/commit/8110c98f34611185cfb474b8a650af92c68803b9))
* **release:** unblock the Arch aarch64 package and stop it blocking releases ([851aa36](https://github.com/trvon/yams/commit/851aa3698ce5435ee71094a51c584c9569972a03))
* **search:** keep concept text retention inside an exception boundary ([fa98285](https://github.com/trvon/yams/commit/fa98285b17647348443067dce71fa1d438c4b403))
* **search:** keep root files and caller path patterns in scoped search ([d196c32](https://github.com/trvon/yams/commit/d196c32d83ffd404bc07725bdd9ad43dbc507130))
* **search:** keep root files and caller path patterns in scoped search ([ef2a2b2](https://github.com/trvon/yams/commit/ef2a2b2787b90f2c4acab924db90d0b52b8f0e6f))
* **search:** tighten the query log's ordering, counts and cap handling ([1fe1408](https://github.com/trvon/yams/commit/1fe1408651457c0a5f1eb25631443a0deeb4c5bd))
* **services:** resolve in-scope paths too, and share one scope in hybrid search ([d04f44e](https://github.com/trvon/yams/commit/d04f44e4610a77bae463dc92802f5dc5660d7c7a))
* **storage:** make block reference repair transactional and cancellable ([795de44](https://github.com/trvon/yams/commit/795de44daee6d85333bb213fd48a107b9b4b8678))
* **storage:** skip unreadable objects and always refresh ref_statistics ([c3eaf73](https://github.com/trvon/yams/commit/c3eaf737cd701a171e00ea05540dad2b63339317))
* **topology:** fit route vectors on the first snapshot too ([74d9ad1](https://github.com/trvon/yams/commit/74d9ad15a1b7e0d933c8f9e935b01c6449e0ae72))
* **topology:** treat ? as a glob wildcard when filtering route-fit queries ([bdb412a](https://github.com/trvon/yams/commit/bdb412afd325b0c4624a5f8cde53a06dea12fad1))
* **vector:** cheap, error-checked schema probe and backend group drop ([4e266b3](https://github.com/trvon/yams/commit/4e266b3dff86c7cb4351555841c246b1bd67eac6))
* **vector:** log vector schema alignment failures in EmbeddingService ([411d9c2](https://github.com/trvon/yams/commit/411d9c269857df78c0b6a1ae8741bfa93c7f9c24))
* **vector:** probe every vector table when aligning the schema dimension ([f45978a](https://github.com/trvon/yams/commit/f45978ae968c897c9ac2b7f80469415d123d8f14))
* **vector:** recreate only the stale vector table groups on mismatch ([84e05a3](https://github.com/trvon/yams/commit/84e05a34ad859b3d6b39db404d50242d96f07ce1))
* **vector:** stop pretending to align a mismatched DB in EmbeddingService ([0f77d72](https://github.com/trvon/yams/commit/0f77d722b3dca5e366f1bf104e675a9669790e11))
* **watch:** do not walk past a .gitignore that cannot be read ([468a463](https://github.com/trvon/yams/commit/468a46354d11cac2b2a96510ea58104ef56d44d3))
* **watch:** honour stop on every platform; contain explicit files; cheaper session lookup ([addc534](https://github.com/trvon/yams/commit/addc534902ec2239324f238746b0f7af3b7932cc))
* **watch:** index exactly the changed files, and refuse oversized trees ([b516575](https://github.com/trvon/yams/commit/b516575ab31fb51232c34fcadfbcc627be5822bc))
* **watch:** index exactly the changed files, and refuse oversized trees ([d1252df](https://github.com/trvon/yams/commit/d1252df9dfc2d046e2719394e0248c00c1dc672b))
* **watch:** make session watching work, cheap and safe to leave on ([23c2d73](https://github.com/trvon/yams/commit/23c2d73fc0f4f8ae474be53afa0d05506deed5f1))
* **watch:** serialize the shutdown wake-up with the watcher on a strand ([85530e3](https://github.com/trvon/yams/commit/85530e382c69d657cd4bf43c8f26c7b39142c9b0))
* **watch:** wake the watcher on shutdown; walk without listing; tighten the path check ([9fea409](https://github.com/trvon/yams/commit/9fea409e86410bbda084c4a15ff0a49218ccf092))
* **watch:** watch every enabled session, cut the cost of a pass, and stop promptly ([2465056](https://github.com/trvon/yams/commit/2465056550234e636e80417fa1b875fcc2e31047))


### Performance

* **client:** close a socket at once when its executor is already stopped ([0b96c9f](https://github.com/trvon/yams/commit/0b96c9f33a98b61caf2f9b9bfe17319c9dd2bb74))
* **cli:** read the repo index through the lightweight candidate projection ([b2753d9](https://github.com/trvon/yams/commit/b2753d9ac4247f1aeb3bd4276ac40916bb0d7425))
* **cli:** skip hashing unchanged files in the repo freshness check ([3ecd44e](https://github.com/trvon/yams/commit/3ecd44e7b788c3a4754575be3df994d1adc0059b))
* **common:** compute CRC32 with carry-less multiply where the CPU has it ([908898a](https://github.com/trvon/yams/commit/908898a1cd1792edc8dd7427dd197a98f459e592))
* **daemon:** one wakeup per idle repair loop iteration ([833fed6](https://github.com/trvon/yams/commit/833fed6dc72333d08431238d26034e7bfdb3f563))
* **daemon:** skip the storage walk while the content store is unchanged ([2544705](https://github.com/trvon/yams/commit/25447059624a30091def4f138bc410ee6e24549f))
* **extraction:** detect language in one pass over the text ([4cdfaf0](https://github.com/trvon/yams/commit/4cdfaf070f78d46acc882d6e8716951e3c5144a2))
* **extraction:** detect language in one pass over the text ([1c723f1](https://github.com/trvon/yams/commit/1c723f11ddfff1f270e41d5ba891f4e3778f9bcf))
* **manifest:** evict from the manifest cache in constant time ([389c70e](https://github.com/trvon/yams/commit/389c70e190dd93efb2eff334a8904db1377f45fa))
* **manifest:** skip the cache lock at zero capacity; compare restored bytes in tests ([c1ea0a5](https://github.com/trvon/yams/commit/c1ea0a5392099cbe09460bea5b32832e27abf9b7))
* **metadata:** stop the pool maintenance thread without waiting out its sleep ([5f372ac](https://github.com/trvon/yams/commit/5f372ac8ff3070eaa83a750a1d078367d2014aa5))
* **search:** mine lexical concepts from the text BM25 indexed ([689fb11](https://github.com/trvon/yams/commit/689fb119a00d7006dcc8977e91515de1b3fab188))
* **search:** mine lexical concepts from the text BM25 indexed ([2ccfe14](https://github.com/trvon/yams/commit/2ccfe14d3d2325653f3153bea43346baa37e8598))
* **services:** check grep and search scope once per directory, not per document ([db2e8b0](https://github.com/trvon/yams/commit/db2e8b0e801e7adbc9e1b222a47bd744a3b948a7))
* **topology:** stop copying the centroid matrix twice per route-index build ([cad14e5](https://github.com/trvon/yams/commit/cad14e58fc8e8eaf4c347220332c3cb31935289c))
* **topology:** stop copying the centroid matrix twice per route-index build ([0ffa842](https://github.com/trvon/yams/commit/0ffa842fe25d5f0473468ef7287a61cf31d0a184))
* **vector:** normalize each ANN vector once, not twice ([8a37633](https://github.com/trvon/yams/commit/8a37633bfbb95504a554463143e1badfe22e7943))
* **vector:** normalize each ANN vector once, not twice ([7b56c69](https://github.com/trvon/yams/commit/7b56c6978e39754b0ac4f0c7d5f11d144f9cb837))
* **vector:** stream vectors through the Simeon PQ rebuild ([c799d31](https://github.com/trvon/yams/commit/c799d310dbd9770818b5a1d791f0cfe237997dd2))


### Maintenance

* re-cut release 0.23.0 ([ccfe576](https://github.com/trvon/yams/commit/ccfe5766d1c72e82dc8e34ffa7d2c23fd6f1145b))
* release 0.24.0 ([461fa5b](https://github.com/trvon/yams/commit/461fa5b0402e46c3aca9f67220b816ee1c1a3909))


### Changed

* **app:** move prune planning out of RepairManager ([5d69295](https://github.com/trvon/yams/commit/5d69295da5a3332bc3806359f794079d018c6466))
* **cli:** derive every status capability flag from its count ([a541859](https://github.com/trvon/yams/commit/a5418595bea0f145feb8f6d830bccbe5d760de59))
* **cli:** remove uncalled list helpers and their reimplementation test ([ab5ddf4](https://github.com/trvon/yams/commit/ab5ddf481c7186ef562ab2dc96ccbf5e5124223d))
* **common:** keep platform headers out of file_lock.h ([6fdeca4](https://github.com/trvon/yams/commit/6fdeca445630c6dbd32da978fdf5113fed4c2f11))
* **common:** remove unused delete_resolver header and its test ([30b964a](https://github.com/trvon/yams/commit/30b964a2b92cda50103a834cc6dda4f7f2b3746e))
* **compression:** remove unused recovery, transaction, error-handler and validator subsystems ([9ca0948](https://github.com/trvon/yams/commit/9ca09484c3c17977a5198799e15dd5868033c2d2))
* **daemon:** remove dead repair plumbing ([4a80e18](https://github.com/trvon/yams/commit/4a80e18c5784196f472af6203f5102b5446c9313))
* **integrity:** remove unused ChunkValidator ([7334c28](https://github.com/trvon/yams/commit/7334c285b54c9e1698fb77194286d9caf45e22e4))
* **integrity:** rename RepairManager to BlockRepairer ([893ca75](https://github.com/trvon/yams/commit/893ca75f3fdabe1b1a82ad355715da7379ad386b))
* **metadata:** move path-tree repair out of RepairManager ([16d2caf](https://github.com/trvon/yams/commit/16d2caf8735a675d69c44959865fe75cc447e802))
* **plugins:** share the reserved plugin directory name rule ([61c1dff](https://github.com/trvon/yams/commit/61c1dff23ed9156c1adf024349fb3cc382ccbb42))
* **storage:** move block reference repair out of RepairManager ([87cc341](https://github.com/trvon/yams/commit/87cc341353c8b4b18204d1d5caff3a31733fb8d3))
* **storage:** share the object-path storage key rules ([b35e0ed](https://github.com/trvon/yams/commit/b35e0edf8e60cc9c6e189ad512f823390df9587f))
* **vector:** move vector schema repair out of the integrity module ([eca6d13](https://github.com/trvon/yams/commit/eca6d137cf719d299ad9e06c2d2e7a7b058a63bc))

## [0.22.1](https://github.com/trvon/yams/compare/v0.22.0...v0.22.1) (2026-11-08)

0.22.0 was tagged but never published: its packaging failed on macOS x86_64 and Windows. This is the first published release with the 0.22.0 changes; the full list is under [0.22.0 in CHANGELOG.md](https://github.com/trvon/yams/blob/v0.22.1/CHANGELOG.md#0220-2026-11-07).

### Fixed

* **release:** fetch the static-embedding table without the built CLI ([3e359a3](https://github.com/trvon/yams/commit/3e359a3806982ae2aa406737468005253c7e3b5e))

## [0.22.0](https://github.com/trvon/yams/compare/v0.21.1...v0.22.0) (2026-11-07)


### Added

* **cli:** bound retrieval output and track worktree freshness ([e9b6178](https://github.com/trvon/yams/commit/e9b61780a867f7d09568c99d82e6d2ed54ca7362))
* **cli:** bounded retrieval output and worktree freshness [1/5] ([f81cadc](https://github.com/trvon/yams/commit/f81cadc19a5d1b0d536b941d3f962008f7a45c1a))
* **cli:** catalog the yams-static-bge-c4-256 static table ([9d2bd0f](https://github.com/trvon/yams/commit/9d2bd0f7ad83739b1cdaf608e6f0a7d832b9dfda))
* **cli:** persist validated static model selections before success ([3ab6fe8](https://github.com/trvon/yams/commit/3ab6fe8a68fb77c69df3cafcd22a2cb7972235fd))
* **cli:** yams init installs the static-embedding table ([591704a](https://github.com/trvon/yams/commit/591704aa04561fbb997621a30c09132b67cb50b3))
* **daemon:** drop semantic_neighbor edges and rebuild topology after an embedding-space migration ([c20d1d3](https://github.com/trvon/yams/commit/c20d1d3f64503b7eae90282a35c44bad4a0380d3))
* **daemon:** migrate on a space-identity change and rescan until re-embedded ([c236857](https://github.com/trvon/yams/commit/c236857f09d461b20baac6ad623f358b68a0ba40))
* **daemon:** recreate vector tables when the embedding space changes dim ([d9d65b9](https://github.com/trvon/yams/commit/d9d65b98a61b0e8cca09de476b3b6fc0e4fb983d))
* **daemon:** static embeddings by default, auto-migrate existing data dirs ([0aec0ad](https://github.com/trvon/yams/commit/0aec0ad44b17b07582e976d0e6b63a0cea6d50f0))
* **ipc:** add typed exact-location unlink with capability checks ([35b7e72](https://github.com/trvon/yams/commit/35b7e72f8361baa5cef421c5b8dfc5e93b7faeb1))
* **search:** report lexical_hits in search --json ([2672027](https://github.com/trvon/yams/commit/267202756399450f10c162c50cb581f3bec5ec2c))
* **search:** rerank the fused top-20 by full-document FTS5 bm25 ([3bee8b7](https://github.com/trvon/yams/commit/3bee8b7dc70ceebc22b5f2f5267dbceb8178ca0c))
* **search:** static-embedding term in the deep rerank ([e903fcf](https://github.com/trvon/yams/commit/e903fcf91d79643a46963ab6d6547e12c116d097))
* **vector:** static embeddings are the default when a table is installed ([e1b68e0](https://github.com/trvon/yams/commit/e1b68e0eec38f1e36c45f2bb2b2f450a39aafe9a))
* **vector:** static-embedding encoder profile for the dense leg ([6b43dd5](https://github.com/trvon/yams/commit/6b43dd5994117dce1438e0b8f6e37ac09cd36ea5))


### Fixed

* **bench:** compile the pipeline-timeout clamp on Linux ([e0daca9](https://github.com/trvon/yams/commit/e0daca91601eda99fc9776efee5e9735651c70dc))
* **bench:** fail setup when the index is not fully ready ([#474](https://github.com/trvon/yams/issues/474)) ([5a8a8fa](https://github.com/trvon/yams/commit/5a8a8fa491ab16c39c8384b23fb53c0aefa77322))
* **bench:** read and write soak and mesh harness files as UTF-8 ([4694fdc](https://github.com/trvon/yams/commit/4694fdc18dc066fd3326d20de2d76c1f9bd3a1ff))
* **bench:** sample BEIR subsets by query with a seed ([#473](https://github.com/trvon/yams/issues/473)) ([d78d3d6](https://github.com/trvon/yams/commit/d78d3d6cc787eb2a805f2c2c499fb54a667938f6))
* **bench:** score retrieval with trec_eval metric definitions ([#472](https://github.com/trvon/yams/issues/472)) ([8b1302d](https://github.com/trvon/yams/commit/8b1302dc70e87b156167d219d350b43722d5caef))
* **bench:** use platform.node() for the soak host name ([3942df1](https://github.com/trvon/yams/commit/3942df145477c375d92d21353691873ccd3e3632))
* **ci:** keep the native Linux lane on the offline Conan cache ([c2bb275](https://github.com/trvon/yams/commit/c2bb2757bed020659486d5e32c0e17cfac4b6f25))
* **cli:** dispatch the stats and plugins aliases ([e566917](https://github.com/trvon/yams/commit/e5669174c54e1efd7333c315153ee833e024ab75))
* **cli:** exit non-zero when a command did not do what was asked ([05549d3](https://github.com/trvon/yams/commit/05549d3526868f26a2515221f5ac94a5bad84367))
* **cli:** local status output also names the data dir ([8de4a5f](https://github.com/trvon/yams/commit/8de4a5f49ceb39d2cc3e4d1fc210753254df730b))
* **cli:** match drive-less retrieval exclude paths on any Windows drive ([fa6809e](https://github.com/trvon/yams/commit/fa6809eb3113001d8388107a2dd9d413fbc989d3))
* **cli:** one error format; usage errors exit 2 ([3e4ec54](https://github.com/trvon/yams/commit/3e4ec5410c94dff7e9ef163923e0554a100b150e))
* **cli:** quote the -F hint pattern; name the right command in parse hints ([91095d9](https://github.com/trvon/yams/commit/91095d94b66cab3022a4b22c52e9071e4452c028))
* **cli:** reject unknown options before any command runs ([f59f5f1](https://github.com/trvon/yams/commit/f59f5f19859bcf2e0309bf8e36ce154e6facbd25))
* **cli:** require typed unlink for incremental worktree ingestion ([4348bb9](https://github.com/trvon/yams/commit/4348bb95eb748601a66a9f6fce089253c2a8c6e0))
* **cli:** retire missing paths without deleting shared content ([238547b](https://github.com/trvon/yams/commit/238547b169c39c6cd298250a1bb069ec075b9172))
* **cli:** show "never" before the first memory sync succeeds ([2a66934](https://github.com/trvon/yams/commit/2a6693468d3d922faf36672d6702ede0fca1bad0))
* **cli:** status names its data dir and fails without a store ([2d83f83](https://github.com/trvon/yams/commit/2d83f8351a75672fac78a047e5a660ffcc8e46f2))
* close racy start/stop and state transitions ([1697382](https://github.com/trvon/yams/commit/1697382fdb331888b6333b9263eab104df899259))
* **completion:** rm, ls and stats complete with their command's options ([cdfd6cd](https://github.com/trvon/yams/commit/cdfd6cd849a570634fdeda1a67f83f01a165371c))
* **config:** require an explicit static embedding table selection ([58e475b](https://github.com/trvon/yams/commit/58e475bf2f86ed9863419f180d4e9526961c88d3))
* **core:** restore Task's coroutine promise members ([6af6043](https://github.com/trvon/yams/commit/6af604367da925480c8e38b0df4f7e57b5b70e27))
* **daemon:** account memory pressure on anonymous RSS; report anon vs file-backed in status ([5585397](https://github.com/trvon/yams/commit/55853971f693f6bee3532959a95e58021c64ac70))
* **daemon:** bound WorkCoordinator::stop() on busy strands and yield in prune ([060dbee](https://github.com/trvon/yams/commit/060dbee9fbd4f4446749599d88cbc50ff9f447f8))
* **daemon:** check main-loop entry and stop completion at exit ([6284cbf](https://github.com/trvon/yams/commit/6284cbfe873fe5a13f39f55487f69b46d043f2df))
* **daemon:** contain P2P recovery exceptions and bound declined prefixes ([5bef34a](https://github.com/trvon/yams/commit/5bef34a42f491fa82c8400225803ae434d194f08))
* **daemon:** give every daemon FSM its own state ([ec95fa3](https://github.com/trvon/yams/commit/ec95fa31c4d384826ee5f5a679db4c8ef987c880))
* **daemon:** idle main loop waits the idle tick instead of polling the shutdown flag at 20 Hz ([69752f8](https://github.com/trvon/yams/commit/69752f8c1f59d396b04c3bffc9109d3e788a73da))
* **daemon:** idle post-ingest pollers and ingest loop follow the tuning cadence ([baebaaa](https://github.com/trvon/yams/commit/baebaaa7eb095df9a2ce9f290aa1a450af00dbb1))
* **daemon:** init-waiter ownership and checked shutdown [5/5] ([f3e483a](https://github.com/trvon/yams/commit/f3e483a96c0fbdc7b6dd3dd452bd4870148d545e))
* **daemon:** let remote shutdown wait for an in-flight close ([93ab9f7](https://github.com/trvon/yams/commit/93ab9f71bd934558ce63dfd3f8c8ea6f8196effe))
* **daemon:** poll the shutdown flag every 200 ms while idle ([8f0bb45](https://github.com/trvon/yams/commit/8f0bb45e4a6c0df8de38b545802f7d9d724f0b9c))
* **daemon:** RAII exit paths for the metrics and pressure-limited pollers ([c5a10a2](https://github.com/trvon/yams/commit/c5a10a269e1e2ff8f5132b30d1a05656985c57db))
* **daemon:** read PSS from smaps_rollup at most every 5-10 s, not on every metrics poll ([58cdc1f](https://github.com/trvon/yams/commit/58cdc1f5c69798a7402bab1dae46da0d7295ec72))
* **daemon:** run direct P2P recovery off the startup path ([4ab5ff8](https://github.com/trvon/yams/commit/4ab5ff82de6b523eba25ff0f83447ee22f3927dc))
* **daemon:** serialize init-waiter ownership with start and stop ([60b3863](https://github.com/trvon/yams/commit/60b386311c157245b644c42003339bd0fecdd5b5))
* **daemon:** size embed_jobs once and keep connection counters on ([d3be318](https://github.com/trvon/yams/commit/d3be3186cea488bde8ae9e33776be77c997958bf))
* **daemon:** skip constinit on the lifecycle snapshot under MSVC debug ([78b2458](https://github.com/trvon/yams/commit/78b24588be3542aa338b72330a7f8b2bcb1c97fe))
* **daemon:** stop the idle search-rebuild probe and slow metrics polling when idle ([39768e0](https://github.com/trvon/yams/commit/39768e02920b955366d4790e364b85eb776b7628))
* **daemon:** stop WorkCoordinator's context when stop() throws in the destructor ([1279926](https://github.com/trvon/yams/commit/12799263bc2238ff7f2674c459b86d9e82a433e3))
* **db-salvage:** copy salvaged documents by column, not by id ([9eda389](https://github.com/trvon/yams/commit/9eda38965262dd709914a65feb2b7f174853c217))
* **detection:** classify mbox and PEM through the shared text predicate ([91cd0dd](https://github.com/trvon/yams/commit/91cd0ddc536ce82cd8175ba92ff238664bd6e5fb))
* **detection:** classify valid UTF-8 as text without libmagic ([db1d666](https://github.com/trvon/yams/commit/db1d666f35e13b7d8cfbcf8b96c1c85313e4bb04))
* **detection:** reject weak-text binary classifications ([552b889](https://github.com/trvon/yams/commit/552b889cff87c08f5b26a06c4702e56854d87634))
* **detection:** treat JSON Lines and mbox as text ([1ecf48d](https://github.com/trvon/yams/commit/1ecf48d9cc47345fd07c970b5ef7c004237689d9))
* **detection:** treat PEM files as text ([913c6bf](https://github.com/trvon/yams/commit/913c6bfd6191d00255297cf6b278ce6b0d1212a4))
* **diagnostics:** report current RSS on Linux and drop a dead metrics registry ([357fb9b](https://github.com/trvon/yams/commit/357fb9baf0cd8a0e51f9bd21a33b319443ff5462))
* **dispatch:** reject synchronous adds before deferred queue acceptance ([c75afe2](https://github.com/trvon/yams/commit/c75afe2c52d3609d1f32aa626bfc55fc40de0f66))
* **dispatch:** retain caller work through worker completion cleanup ([d866f44](https://github.com/trvon/yams/commit/d866f44a703c9b313712118771cb0775cbd280ba))
* **downloader:** exported files are writable and get no sidecar by default ([cbdf2d1](https://github.com/trvon/yams/commit/cbdf2d15ed156a0251ed827a83e8dc088ffb015b))
* **downloader:** give each durable copy its own temp file ([6bd2b70](https://github.com/trvon/yams/commit/6bd2b70f9ca764367c9c476596659d16f9091130))
* **downloader:** never leave a partial object at a content-addressed path ([415ca7d](https://github.com/trvon/yams/commit/415ca7d9fae22f60a995482a3b047cdcad652d96))
* **downloader:** refuse a durable copy that read less than the source ([6be1456](https://github.com/trvon/yams/commit/6be1456b32585b64d2a4db3e1cb09257d983b856))
* **embedding:** enforce the prepared payload budget ([a90b653](https://github.com/trvon/yams/commit/a90b6538b7b794ce264b87e9a3091d3e059aaa87))
* **embedding:** fence repair work and bound prepared payloads [2/5] ([2dffe16](https://github.com/trvon/yams/commit/2dffe1644b82d06ee146acf8902acdb891afd9fa))
* **embedding:** fence repair work per document ([c6fd5e5](https://github.com/trvon/yams/commit/c6fd5e58416d624b682c8a05f3b7e2508239a6a0))
* **embedding:** harden prepared dispatch accounting ([ce244f0](https://github.com/trvon/yams/commit/ce244f0434b47bfef669128e882b2f1440dd73dd))
* **embedding:** settle failed derivation attempts ([68d2bb4](https://github.com/trvon/yams/commit/68d2bb4ff3645813f505d174e43507141b82de18))
* **embeddings:** purge legacy vectors of documents that lost their text ([deb4642](https://github.com/trvon/yams/commit/deb4642dafd67bb48ff162bfc42e141e249f5733))
* **fuzz:** stop setting removed request-handler options ([8850bc3](https://github.com/trvon/yams/commit/8850bc37d03aadf2eb8b712df765c546305d2101))
* **governor:** confirm IO pressure with disk busy time and gate repair on requests ([5f690cb](https://github.com/trvon/yams/commit/5f690cb4027b541158654db7d67b28ec181baf43))
* **governor:** keep extraction grants inside the pool and harden the shim ([73e08c3](https://github.com/trvon/yams/commit/73e08c3cd7b851840eb5aaca4f17f2bf423b6ecc))
* **governor:** scale host pressure thresholds by tuning profile ([b6b5d43](https://github.com/trvon/yams/commit/b6b5d436a6c15c97026f25afe186db718760725c))
* **graph:** look up path history by the normalized path ([e34551b](https://github.com/trvon/yams/commit/e34551b9d88d832dc2c987ebb3286bbf2f489368))
* **grep:** print real line numbers, flag the per-file cap, keep full paths ([54e90af](https://github.com/trvon/yams/commit/54e90afccfc6bcb93bed720266aeadcd9f8c09d7))
* **grep:** project shared content onto current scoped locations ([efc63e0](https://github.com/trvon/yams/commit/efc63e08b0bd564d5a500f4417f660392326ee77))
* **grep:** report the daemon result window, not an inferred cap ([ac2072f](https://github.com/trvon/yams/commit/ac2072f655979ced82bce7a0a0da370c8b20819b))
* **init:** explicit static model selection; reject sync adds under pressure [4/5] ([5f31cd3](https://github.com/trvon/yams/commit/5f31cd32576893bf3e7dd4e4b890bfeee3486281))
* **init:** headless --auto installs only the static table; static-table downloads fail safe ([80a9d6f](https://github.com/trvon/yams/commit/80a9d6f2f31990054bae03db49bd38a052c9c532))
* **init:** keep automatic model setup offline and default to no ([7cb5952](https://github.com/trvon/yams/commit/7cb5952e7ac6c9f8eea67749870a2ac49773168a))
* **ipc:** carry GetResponse size, type and timestamps over the socket ([#283](https://github.com/trvon/yams/issues/283)) ([235b2f8](https://github.com/trvon/yams/commit/235b2f885942ba071bbcfcd7839f2f9d0b812352))
* **ipc:** make socket cleanup and analyzer qualifications explicit ([fb9f378](https://github.com/trvon/yams/commit/fb9f378f78d29b6f653dd131166ac6f90f9c2c26))
* memory-sync listing/workspace cleanups and RSS diagnostics [stack 2/5] ([981444d](https://github.com/trvon/yams/commit/981444d47f5bd3d23aa3261f4075c9ed67911c5a))
* **memory-sync:** move the full-pass deadline when the profile changes ([955097f](https://github.com/trvon/yams/commit/955097fbaacdd55754a730b5fa0f61b04b8c6186))
* **memory-sync:** page over-budget listings through bounded windows ([17aacb0](https://github.com/trvon/yams/commit/17aacb0091e40b0991ba5951a64b819fa268de13))
* **memory-sync:** read the graph baseline before the apply stages run ([84c81f5](https://github.com/trvon/yams/commit/84c81f5ce57a0f6b85ba8382d51c528c8815660d))
* **memory-sync:** retry deferred topology when the local graph changes ([9d6e47e](https://github.com/trvon/yams/commit/9d6e47e6b5ffc4cd6f737a48afa0adb8653a679e))
* **memory-sync:** scale the full apply interval by tuning profile ([f72e77e](https://github.com/trvon/yams/commit/f72e77e1ec915328b1dca1c57f6cff02dc62068c))
* **memory-sync:** skip inbound apply when only this node's own records changed ([fd104b3](https://github.com/trvon/yams/commit/fd104b3fd0fac9d8e9e823447693fed5cd6a88a2))
* **memory-sync:** skip oversized blobs in the backfill ([47a8c20](https://github.com/trvon/yams/commit/47a8c20582188ba439174c053ee3570ecdd59d5c))
* **memory-sync:** skip unchanged apply passes that only deferred records ([92355ff](https://github.com/trvon/yams/commit/92355ff46756ef90c502e61a0cd3502a7a0060c1))
* **memory-sync:** stop backfill wedging on records that can never publish ([399c92b](https://github.com/trvon/yams/commit/399c92b78a8ccf8bac8c24c519bfa5f9f54261fa))
* **memory-sync:** stop re-applying the whole corpus when only topology records are deferred ([649474c](https://github.com/trvon/yams/commit/649474c7d2a67235aaea366bfc398f5d8d5c8d3b))
* **memory-sync:** stop re-probing declined listings and remove legacy workspaces ([f3d7c13](https://github.com/trvon/yams/commit/f3d7c13f24aa6280be3a59b5418759987c1cad58))
* **metadata:** do not reconcile documents without text as embedded ([f0834a3](https://github.com/trvon/yams/commit/f0834a3b1666a72b52a8441380e8b7a5bd35929e))
* **metadata:** mirror metadata updates onto every live document location ([4a7b053](https://github.com/trvon/yams/commit/4a7b053a89dee59b8dca544360bb721f13fb1405))
* **migrate:** crash-safe, fallback-proof embedding-space migration; complete repair re-embed ([6796541](https://github.com/trvon/yams/commit/6796541dab2eafa312267860fa227eee492a64f9))
* **plugins:** give PDF extraction a governor grant through the host ABI ([9681056](https://github.com/trvon/yams/commit/96810569b5553ba8425452e99993a8b0e2b45cf3))
* **policy:** keep reader and portability ratchets precise ([5257e47](https://github.com/trvon/yams/commit/5257e478e16faa8014e2d49c5b787f467e91d245))
* **repair:** count embeddings that background repair commits ([cebb143](https://github.com/trvon/yams/commit/cebb14308790c2f2f136f48e113afab5321f918b))
* **repair:** count repaired documents so progress advances ([0c8f054](https://github.com/trvon/yams/commit/0c8f054498372def3e575f274f922fd9ecf31690))
* **repair:** count the scan backlog as it is queued ([ce8483e](https://github.com/trvon/yams/commit/ce8483e310d29fcff90f8ed067fc2f424081b2b4))
* **repair:** delete a document's vectors when MIME repair clears its text ([ee2187f](https://github.com/trvon/yams/commit/ee2187f8a336cabb09f02335e302b5d3d1753432))
* **repair:** gate the auto-repair coroutine on executing requests ([6ca8994](https://github.com/trvon/yams/commit/6ca8994870133e4696fe49718f3976ac5140e014))
* **repair:** keep the finished sweep's progress when a retry finds nothing ([6dddc9a](https://github.com/trvon/yams/commit/6dddc9a92e8c248c899e3a8d1fbe13b1e49fa970))
* **repair:** keep URL paths unique when repairing downloads ([4185405](https://github.com/trvon/yams/commit/4185405dced68256668ee5c7be7bd1fb5a6b8b60))
* **repair:** mark a download repaired only after its updates succeed ([a815360](https://github.com/trvon/yams/commit/a8153606b48a9ff5d208a3486f6cb59c0b434a81))
* **repair:** never delete chunks a manifest still references ([5cfef6d](https://github.com/trvon/yams/commit/5cfef6de45a07ac1c19af83adce08728959105fa))
* **repair:** never delete metadata when the content check itself fails ([57b0083](https://github.com/trvon/yams/commit/57b00831a93c5d4a6f0ccd34502cb13825d57d5d))
* **repair:** re-embed documents whose embedding derivation is open ([adba570](https://github.com/trvon/yams/commit/adba570e5ca57fdb4b98a2b4fb6ccc9514ec7a19))
* **repair:** record the extractor set only after a finished sweep ([7386415](https://github.com/trvon/yams/commit/7386415ba69d1eab14172843842dc19738b3192a))
* **repair:** requeue stalled embedding attempts on idle ([7edf0b4](https://github.com/trvon/yams/commit/7edf0b41b4d50cbd6b5de761ed26a992f3213a6d))
* **repair:** retry terminal documents once after an extraction policy change ([5cbd830](https://github.com/trvon/yams/commit/5cbd830b330767bd18ad592f94f7be8191cd2868))
* **repair:** stop re-queuing documents that can never be embedded ([2d8a8a3](https://github.com/trvon/yams/commit/2d8a8a3b717460358b8673203988d4c6a3658fc1))
* **repair:** stop re-queuing unextracted documents repair gave up on ([533eb67](https://github.com/trvon/yams/commit/533eb6717513fdc991f37b4c1a79bfee2685acb4))
* **repair:** stop the KG orphan scan looping on a full page of orphans ([e22071f](https://github.com/trvon/yams/commit/e22071f14bb2b24d049a8a6da8d8bc247993f2d6))
* resolve clang-tidy correctness findings ([#475](https://github.com/trvon/yams/issues/475)) ([e3d7a7e](https://github.com/trvon/yams/commit/e3d7a7e4964c277fcee00be678688107e6c48415))
* **retrieval:** a document stored at several paths is one hash-prefix match ([2e09896](https://github.com/trvon/yams/commit/2e098969c24142f4931aaeaaa1c2d145ab25573f))
* **retrieval:** apply literal-safe basename globs before pagination ([583d265](https://github.com/trvon/yams/commit/583d265389b99ea7e9613158294a3ab116f342ee))
* **retrieval:** close the remaining ways a name picks one of several documents ([b2c9da7](https://github.com/trvon/yams/commit/b2c9da7501d519a11bce9ea4bcf02ce848f6cb4d))
* **retrieval:** fail closed when a name matches no document ([831f833](https://github.com/trvon/yams/commit/831f8333905fb19dfdb6ccfb2d6799b60f170539))
* **runtime:** make host validation deterministic ([fc696e9](https://github.com/trvon/yams/commit/fc696e9cd331b2c29ae586e0e33eace3fe7803ce))
* **search:** count every lexical match and keep grouped JSON parseable ([78cb3ab](https://github.com/trvon/yams/commit/78cb3ab747137f9ae697b32b92b7c65f8148169a))
* **search:** fetch cross-rerank content by hash for hits without an id ([9019539](https://github.com/trvon/yams/commit/9019539427e6f030c5a9e59d7d4c56f0eee86488))
* **search:** give the Simeon lexical index its own governor grant ([4a19d13](https://github.com/trvon/yams/commit/4a19d13e12758b80f8608087e423af6f957160cf))
* **search:** judge semantic-budget KG skip on raw lexical scores ([379ba7b](https://github.com/trvon/yams/commit/379ba7bb73db3ac420b8edcd8ea003ff76befd71))
* **search:** measure the rerank score gap when all scores are negative ([f850bf0](https://github.com/trvon/yams/commit/f850bf04873364eeb95a6f6730376e6b39c3606a))
* **search:** spend the rerank text budget on content, not the path ([1e414ce](https://github.com/trvon/yams/commit/1e414ce0eeaf42b9fda788c6d50e4baccff5d5e3))
* **search:** split the lexical grant across indexes and restore grace in tests ([53ddee9](https://github.com/trvon/yams/commit/53ddee9d15072226f3bdbeae28e2b8448e546b29))
* **service:** bind fallible ingestion and metadata results ([bf8a452](https://github.com/trvon/yams/commit/bf8a452e2cca300e62331e35220157e9cc6bda4f))
* **service:** keep shared-content locations independent; typed path unlink [3/5] ([c72ccb4](https://github.com/trvon/yams/commit/c72ccb41b5d87ad4e4d8ed82618a293c0d2f6ae5))
* **service:** preserve live locations during retirement and retention ([794bb50](https://github.com/trvon/yams/commit/794bb5079db91e3475f017fb6f4897d3fa26cece))
* **storage:** list filesystem prefixes without walking every object ([55d0e30](https://github.com/trvon/yams/commit/55d0e302c822c56113dccc9ef70c909dfa6995aa))
* **storage:** make the namespaced-layout migration fail safe ([7d0d180](https://github.com/trvon/yams/commit/7d0d18059d866197d487030a78dfd986f8212506))
* **storage:** stop oversized optional listing probes early ([90f47b1](https://github.com/trvon/yams/commit/90f47b103d4afb81d46f8ed79673983c9c8d5731))
* **tests:** link protobuf into the daemon_protocol test target ([9b31098](https://github.com/trvon/yams/commit/9b31098296f50a8da9bdd4d4c7efc8d210768b4d))
* **vector:** append inserts to the Simeon PQ index instead of retraining per search ([331c440](https://github.com/trvon/yams/commit/331c4404d495290d27d670dc08867e88337e4b62))
* **wal:** sync thread waits the idle timeout when no entry is pending ([d422f0f](https://github.com/trvon/yams/commit/d422f0f2abf31d2f29f03160f97b6bfa15eb5d28))


### Performance

* **bench:** measure prepared dispatch memory bound ([cbc41a2](https://github.com/trvon/yams/commit/cbc41a203b21517053c8df11369f9af984d9fa5e))
* **daemon:** name every thread and size pools through TuneAdvisor ([a138203](https://github.com/trvon/yams/commit/a138203e895e6e3a6e0cc11ce0afef7e7c4506bb))
* **daemon:** name threads, size pools via TuneAdvisor, stop per-cycle snapshot copies ([a9758fe](https://github.com/trvon/yams/commit/a9758fed9dd7683c5defe9ab9019e0d24dd82cbc))
* **embedding:** account retained host bytes per job ([a1ead83](https://github.com/trvon/yams/commit/a1ead83a3583d813fc788204821e52233d066ebe))
* **embedding:** bound prepared payload per dispatched job ([d5c6bec](https://github.com/trvon/yams/commit/d5c6bec8504df637404bae0a5336c542a5ea9203))
* **memory-sync:** keep the committed snapshot across unchanged cycles ([9b1b221](https://github.com/trvon/yams/commit/9b1b2213569bf54de46bb65901bb4e465709c0fe))
* **search:** score the static term concurrently with bm25 ([07107f7](https://github.com/trvon/yams/commit/07107f7be6a0906a8ebab33669a9fc57ba7ca111))


### Changed

* **api:** remove unused AsyncContentStore and SemanticSearchApi ([ba6f638](https://github.com/trvon/yams/commit/ba6f638a4322cf07e9c7f220b1b16ef8301ea47a))
* **cli:** own model environment snapshots and error unwinding ([4200dd7](https://github.com/trvon/yams/commit/4200dd7bf4e994258acec0295c5fca712310aaa1))
* **daemon:** drop request-handler modes nothing can enable ([7c53e54](https://github.com/trvon/yams/commit/7c53e547f1a4f5a5f6a320ffd531b4d937c0e288))
* **daemon:** share one init-waiter body between runLoop and test helper ([05c62e8](https://github.com/trvon/yams/commit/05c62e89552014292d2626adc188355e4b0b6508))
* **ipc:** remove IPC messages no client sends ([3a1f092](https://github.com/trvon/yams/commit/3a1f09205f56a2ad44d636d162729ab66d130bce))
* remove 374 functions nothing calls ([832dd11](https://github.com/trvon/yams/commit/832dd1128a6759316dd4f273ca9a83c12f369653))
* remove the 20 functions whose only callers were just removed ([4a9618d](https://github.com/trvon/yams/commit/4a9618d531b8db2480b62818a217530c497168f8))
* remove unreachable code (complexity audit tier 1) ([d538072](https://github.com/trvon/yams/commit/d5380728fac40979a26ea33624e6a168f444ffd3))
* remove unused MetadataApi and single-hash FTS removal ([93968b1](https://github.com/trvon/yams/commit/93968b1f3c023afa268501ad6964faaf2a904039))
* **search:** remove hotzone boosting ([e0e94b6](https://github.com/trvon/yams/commit/e0e94b682e838e0feceadf646deb9d152e9e5fa1))
* **search:** remove search options with no product effect ([7f8a1fa](https://github.com/trvon/yams/commit/7f8a1fa7e517b051a4070dfc67feccbe2a1d7229))
* **search:** remove the Symbol and Anchor result sources ([6fea181](https://github.com/trvon/yams/commit/6fea18134b9cc4021d954342350ad85490be6a4b))
* **services:** remove service interfaces that were never implemented ([28b6a56](https://github.com/trvon/yams/commit/28b6a56d3ded5209f52ff328cfc08b2ebc3860a9))
* **vector:** remove placeholder chunkers and uncalled methods ([bae3938](https://github.com/trvon/yams/commit/bae393819b87ebe551873c084325661721a7d513))

## [0.21.1](https://github.com/trvon/yams/compare/v0.21.0...v0.21.1) (2026-10-27)


### Fixed

* **packaging:** compare upgrade bodies without cmp ([#378](https://github.com/trvon/yams/issues/378)) ([6d26203](https://github.com/trvon/yams/commit/6d26203140ffac4dfe0a3e36e9f0d49957eb4531))

## [0.21.0](https://github.com/trvon/yams/compare/v0.20.5...v0.21.0) (2026-10-27)


### Added

* **memory-sync:** add pinned adapter views and callback drains ([#329](https://github.com/trvon/yams/issues/329)) ([3b5d4cb](https://github.com/trvon/yams/commit/3b5d4cbc12e44a293a396ba0bf4b792610f1b5cc))
* **memory-sync:** apply paged winners through bounded adapters ([#330](https://github.com/trvon/yams/issues/330)) ([604e68e](https://github.com/trvon/yams/commit/604e68e17baab76867a33c5b42b56779f68c3561))
* **memory-sync:** serve complete winners from bounded disk generations ([#328](https://github.com/trvon/yams/issues/328)) ([43adae9](https://github.com/trvon/yams/commit/43adae99911bda2d0ee441081a9d305c49bfcec4))
* **profiling:** Tracy for every library, zones on p2p and memory-sync, per-test CPU/RSS ([#294](https://github.com/trvon/yams/issues/294)) ([777e35a](https://github.com/trvon/yams/commit/777e35adae837d72ecce3bd3bdc1ff8be8114134))
* **search:** road beam in RouteOnly/Augment ([#304](https://github.com/trvon/yams/issues/304)) ([f91cd85](https://github.com/trvon/yams/commit/f91cd85e1321919cd10737840c630ba29ac67c6a))
* **search:** RouteOnly policy behind an evaluation gate ([#300](https://github.com/trvon/yams/issues/300)) ([db53357](https://github.com/trvon/yams/commit/db5335746283871280c03c30ebe684a886960ea7))
* **search:** walk along roads ([#307](https://github.com/trvon/yams/issues/307)) ([81a051f](https://github.com/trvon/yams/commit/81a051fc2e783ef024d9be800aa8227c6ef018e8))
* **topology:** accumulate roads at build (in memory) ([#301](https://github.com/trvon/yams/issues/301)) ([dcdeaa8](https://github.com/trvon/yams/commit/dcdeaa81d0173fb61659b511570c6ffc7196a045))
* **topology:** incremental roads ([#303](https://github.com/trvon/yams/issues/303)) ([f7f1a09](https://github.com/trvon/yams/commit/f7f1a098659f81cdfcebc212accb6756de2d0679))
* **topology:** opt-in medoid representative and BQ rotation ([#277](https://github.com/trvon/yams/issues/277)) ([c26294a](https://github.com/trvon/yams/commit/c26294a93877654f3bb6b131fdc81d364d81667d))
* **topology:** ordered members ([#306](https://github.com/trvon/yams/issues/306)) ([cfb70f7](https://github.com/trvon/yams/commit/cfb70f7bb9a14c573b17021e071ab7bfc78f9058))
* **topology:** road sidecar persistence ([#302](https://github.com/trvon/yams/issues/302)) ([e84ced2](https://github.com/trvon/yams/commit/e84ced261bfdf866fc27f2453fc8f3f3fe991ef5))
* **topology:** typed event time and session for topology inputs ([#305](https://github.com/trvon/yams/issues/305)) ([111988c](https://github.com/trvon/yams/commit/111988c6e4d01dcd4f1fb24b2add32830dceffed))


### Fixed

* **build:** build libsql into the meson build tree ([#324](https://github.com/trvon/yams/issues/324)) ([a1cb2ed](https://github.com/trvon/yams/commit/a1cb2ed643671f785ea9f5823eb2dc71a6fe2762))
* **build:** let the compiler select the TSan runtime ([#326](https://github.com/trvon/yams/issues/326)) ([95fb407](https://github.com/trvon/yams/commit/95fb407c0c8fa433114caceb28cd28265d41186d))
* **build:** OpenSSL 4 certificate names and Boost 1.92 timer cancel ([#337](https://github.com/trvon/yams/issues/337)) ([731c1f5](https://github.com/trvon/yams/commit/731c1f5c0ffa96876963f3b986602f3b6ae7de77))
* **client:** drop a retried attempt's EOF from streaming handlers ([#315](https://github.com/trvon/yams/issues/315)) ([9984c5b](https://github.com/trvon/yams/commit/9984c5bf5d0008d65cf6e3734aec3210badc2668))
* **core:** correct feature-test detection in cpp23_features.hpp ([#278](https://github.com/trvon/yams/issues/278)) ([c248863](https://github.com/trvon/yams/commit/c248863b769ef66c9ec50af838e9dbe55d3c97fd))
* **daemon:** admit cold reads and preserve sync deferral accounting ([#331](https://github.com/trvon/yams/issues/331)) ([60dd2c9](https://github.com/trvon/yams/commit/60dd2c9afefda7e2b509a2f7df835f119c869dfd))
* **daemon:** bound semantic neighbor scores and report startup phase ([#334](https://github.com/trvon/yams/issues/334)) ([211db15](https://github.com/trvon/yams/commit/211db156069b4b4d5b2288318dad839648b2c339))
* **daemon:** count active requests, not connections, for idle detection ([#289](https://github.com/trvon/yams/issues/289)) ([2d16279](https://github.com/trvon/yams/commit/2d162793cba6670a0a413a9acaa8f3fa16c016cb))
* **daemon:** give each ServiceManagerFsm its own state ([0ebe9c5](https://github.com/trvon/yams/commit/0ebe9c5c9aff87c4e7b110a11380274d6bfbb45b))
* **daemon:** mark the vector DB ready once its first vectors commit ([#348](https://github.com/trvon/yams/issues/348)) ([4f6534f](https://github.com/trvon/yams/commit/4f6534f65a9efb7dab1354f9742957ee889f76e8))
* **daemon:** run memory_sync catch-up sweeps only when a store changed ([#295](https://github.com/trvon/yams/issues/295)) ([f7ca954](https://github.com/trvon/yams/commit/f7ca95427d7a7acf619dc90e70000eaa41bd5706))
* **daemon:** synchronize metrics completion and data-root snapshots ([#327](https://github.com/trvon/yams/issues/327)) ([59d11a1](https://github.com/trvon/yams/commit/59d11a1504fb00c75fef8c7e452346f5399f4862))
* **daemon:** take the cancellation slot before moving its signal ([#350](https://github.com/trvon/yams/issues/350)) ([774cba8](https://github.com/trvon/yams/commit/774cba8b0da8472cd3204c490c9e73f25ffaba15))
* **daemon:** wake paused post-ingest pollers on resume and capability changes ([#290](https://github.com/trvon/yams/issues/290)) ([de84edd](https://github.com/trvon/yams/commit/de84edde1a8975b8984053a4f71fafbea915ef2f))
* **graph:** --scope-cwd clusters, --name lookup, --limit ([#280](https://github.com/trvon/yams/issues/280) follow-ups) ([#284](https://github.com/trvon/yams/issues/284)) ([52aa700](https://github.com/trvon/yams/commit/52aa700144ca8b9147e6e65260c800de81d0f265))
* **graph:** document lookup and --scope-cwd ([#280](https://github.com/trvon/yams/issues/280)) ([#282](https://github.com/trvon/yams/issues/282)) ([44b2f4f](https://github.com/trvon/yams/commit/44b2f4f04639839fbae279968f69be12d8d5fb99))
* **graph:** rank explore targets and stop version crowding ([#322](https://github.com/trvon/yams/issues/322)) ([c3acf80](https://github.com/trvon/yams/commit/c3acf80bc44d16eb4a4334954cf1872fea769ad6))
* **ipc:** preserve search stats in streamed responses ([#287](https://github.com/trvon/yams/issues/287)) ([01fe25f](https://github.com/trvon/yams/commit/01fe25f1ab53143eed45f38c135fef772f13181d))
* **memory-sync:** bound complete sweeps and cancel filesystem walks ([#321](https://github.com/trvon/yams/issues/321)) ([31c9e57](https://github.com/trvon/yams/commit/31c9e574476ffb56a37c3c986e815294b966a8bb))
* **memory-sync:** bound direct quarantine invalidations ([#338](https://github.com/trvon/yams/issues/338)) ([21ddb19](https://github.com/trvon/yams/commit/21ddb19cf7f5564175deb0a0063d9bcfd19bcfe4))
* **memory-sync:** stop re-walking the op store on every publish ([#319](https://github.com/trvon/yams/issues/319)) ([33243d8](https://github.com/trvon/yams/commit/33243d8472a175105f31d4bb0b1070c7dfc7d4af))
* **memory-sync:** stop re-walking the op store when a sweep cannot fit ([#325](https://github.com/trvon/yams/issues/325)) ([11b8443](https://github.com/trvon/yams/commit/11b8443bc4a6501d6f3917dd52db7e428b5a6320))
* **profiling:** keep Tracy zones off coroutine suspension points ([#343](https://github.com/trvon/yams/issues/343)) ([ea8120b](https://github.com/trvon/yams/commit/ea8120bb5a4b867b9d895fa3a97ae38ddc399608))
* **search:** count augment route members as added candidates ([#276](https://github.com/trvon/yams/issues/276)) ([1d1e8de](https://github.com/trvon/yams/commit/1d1e8def4defa5293d0f7bc537a0e947cd557bf4))
* **search:** gate lexical status and fragment state on publication ([#340](https://github.com/trvon/yams/issues/340)) ([8bb6f39](https://github.com/trvon/yams/commit/8bb6f397489f06005d5ed61b2a84108c723a5d01))
* **search:** restore measured scientific ranking ([#318](https://github.com/trvon/yams/issues/318)) ([3272367](https://github.com/trvon/yams/commit/3272367ea2d00a72f6e1c6ad9ab2e7e26e0eb51f))
* **search:** skip per-hash score lists under MAX chunk aggregation ([#293](https://github.com/trvon/yams/issues/293)) ([d225287](https://github.com/trvon/yams/commit/d2252877ad4c3404c7943b402ab931ca573576ef))
* **search:** vector-stage lifetime on component timeout ([#299](https://github.com/trvon/yams/issues/299)) ([2ba8cb4](https://github.com/trvon/yams/commit/2ba8cb4a86be694a9f1718eb9f4c0add05922309))
* **storage:** cache reference counter stats per SQLite generation ([#291](https://github.com/trvon/yams/issues/291)) ([6039a36](https://github.com/trvon/yams/commit/6039a3695bd15b781f2462291067d0d46db9d05d))
* **tests:** replace frozen expectations and harden release gates ([#323](https://github.com/trvon/yams/issues/323)) ([d398556](https://github.com/trvon/yams/commit/d398556ee554d2c2afa999660ac70b70fa8f58fe))
* **test:** use the daemon timeout variable for the harness isolation test ([#273](https://github.com/trvon/yams/issues/273)) ([e48d9f8](https://github.com/trvon/yams/commit/e48d9f8d1f29a6a3382616aa1ff427a4220a38bd))
* **topology:** full rebuild when louvain/kmeans need a wider region ([#285](https://github.com/trvon/yams/issues/285)) ([3f3f3b6](https://github.com/trvon/yams/commit/3f3f3b613eaf2912cf3ae6bedaa3df78a3228cd1))
* **topology:** make louvain moves independent of hash order ([#313](https://github.com/trvon/yams/issues/313)) ([b6e6cd3](https://github.com/trvon/yams/commit/b6e6cd38f8f087f05b3e668be40f9a657a960235))
* **vector:** prepare backend statements only once per connection ([#351](https://github.com/trvon/yams/issues/351)) ([47f14f5](https://github.com/trvon/yams/commit/47f14f509396b51ce3794b9a048139635a17fde5))
* **vector:** rank vec0 by cosine on unit-normalized copies ([#275](https://github.com/trvon/yams/issues/275)) ([4ec044a](https://github.com/trvon/yams/commit/4ec044afd69d878b7d69c372083ccf3df744d483))
* **wal:** encode the entry header field by field, never via padding ([#274](https://github.com/trvon/yams/issues/274)) ([8000226](https://github.com/trvon/yams/commit/8000226a4cf217391b045c4f27c15d3b10dcc98c))
* Windows and macOS CI failures on experimental ([#370](https://github.com/trvon/yams/issues/370)) ([5b0985f](https://github.com/trvon/yams/commit/5b0985f0a7e56b539a376a8b77675fc574492810))


### Performance

* **memory_sync:** skip idle rescans and listings of a direct op store ([#311](https://github.com/trvon/yams/issues/311)) ([8881e0b](https://github.com/trvon/yams/commit/8881e0b3e9630baed76c24fd2f56db6d03ff0c3e))
* **memory-sync:** reuse certified filesystem listings during recovery ([#339](https://github.com/trvon/yams/issues/339)) ([a8bf856](https://github.com/trvon/yams/commit/a8bf85613c0bd432368b6b28984ff4db525b7d75))
* **memory-sync:** skip inbound apply when replicated inputs are unchanged ([#344](https://github.com/trvon/yams/issues/344)) ([d59db71](https://github.com/trvon/yams/commit/d59db71d868c665e91c50c969661c9d06d815043))
* **memory-sync:** stop the idle re-verify loop ([#320](https://github.com/trvon/yams/issues/320)) ([8d439db](https://github.com/trvon/yams/commit/8d439db6082ec12e38fcfad6a67808821ed4c47c))
* **profiling:** name metadata write-pool waits by caller ([#347](https://github.com/trvon/yams/issues/347)) ([4f5241c](https://github.com/trvon/yams/commit/4f5241c085ffd49704d054bfad1c54745204fd59))
* **search:** build the topology route index off the query path ([#346](https://github.com/trvon/yams/issues/346)) ([6ea1135](https://github.com/trvon/yams/commit/6ea11353ecf11e8083eb62b6a34d5e302e4f5ed8))


### Changed

* **search:** extract runVectorCandidateStage ([#298](https://github.com/trvon/yams/issues/298)) ([78b5440](https://github.com/trvon/yams/commit/78b5440186a2cf30b20d608602a8b308647ec18a))

## [0.20.5](https://github.com/trvon/yams/compare/v0.20.4...v0.20.5) (2026-10-03)


### Fixed

* **memory-sync:** publish committed vectors and wrap the vector sweep ([#266](https://github.com/trvon/yams/issues/266)) ([1b66715](https://github.com/trvon/yams/commit/1b6671528d2a27271d9e43b9aa9d17d272a7aef6))
* **memory-sync:** skip bad vector records instead of stalling the stage ([#265](https://github.com/trvon/yams/issues/265)) ([44daa47](https://github.com/trvon/yams/commit/44daa47b94a47e9e603b28ec423ce1040a06ec70))
* **test:** make Tests green on every platform ([#264](https://github.com/trvon/yams/issues/264)) ([1701bca](https://github.com/trvon/yams/commit/1701bcab66a46ce298e75c05550e99db63a416e8))
* unblock the 0.20.5 release (aarch64 budget, MSVC linkage, mobile configure, Windows MSI) ([#263](https://github.com/trvon/yams/issues/263)) ([dc7a4fb](https://github.com/trvon/yams/commit/dc7a4fb499af8a0d8461faefac40792c0e8daea4))

## [0.20.4](https://github.com/trvon/yams/compare/v0.20.3...v0.20.4) (2026-10-02)


### Added

* **cli:** drive the packaged systemd user unit when it is installed ([a8f8918](https://github.com/trvon/yams/commit/a8f891879f7701785386cb39d84cf36a3c2da386))
* **packaging:** ship the daemon as a systemd user unit ([e389e38](https://github.com/trvon/yams/commit/e389e384b1de0036b2b41832ea1301b91b584235))
* **plugins:** prefer a system ONNX Runtime, fall back to a bundled copy ([fe07469](https://github.com/trvon/yams/commit/fe074696201a5e0c775666221a6b66031834f65f))


### Fixed

* **build:** install the bundled ONNX Runtime symlinks target-first ([e9d19ab](https://github.com/trvon/yams/commit/e9d19abd45cf64dac173093e1a23ce04329af5e5))
* **ci:** add the Arch repository to pacman.conf in the usage text ([091cfe0](https://github.com/trvon/yams/commit/091cfe00483118c06626129187fef675208b63b2))
* **ci:** Arch usage snippet and publication sanity check (follow-up to [#233](https://github.com/trvon/yams/issues/233)) ([4afb779](https://github.com/trvon/yams/commit/4afb779d512a51c5af82d19900a1ac4ba9cbfed0))
* **ci:** drop --force from wrangler r2 object put ([a04c30c](https://github.com/trvon/yams/commit/a04c30cbd9f20cc20142ad3280dcc8b2d5c4b775))
* **ci:** point stable YUM and Arch usage at the stable repository ([1df92a3](https://github.com/trvon/yams/commit/1df92a3801d41869d4e24d6e2e3e8c5fcbf593d2))
* **cli:** create the data directory before installing a per-user unit ([647a34c](https://github.com/trvon/yams/commit/647a34cc42811bfca0c95cef6572bc78041273ff))
* **config:** stop pinning the daemon socket and PID file to shared /tmp paths ([9af33b6](https://github.com/trvon/yams/commit/9af33b6b05e25dc1ed74a4d9d87b86f9c9c75782))
* **extraction:** build TextBasicHandler capabilities from one extension set ([8a1f753](https://github.com/trvon/yams/commit/8a1f753ba3e7eef246630bc438838d2ea13d50bd))
* **extraction:** stop the Windows lines: hang from a mismatched iterator range ([992b746](https://github.com/trvon/yams/commit/992b746b003d8219b0475651c67c7ebae27c916a))
* **glint:** load ONNX Runtime at runtime instead of linking it ([cf02477](https://github.com/trvon/yams/commit/cf02477125389b36c96ed1d52b1ac616f0e52667))
* **init:** fresh-install dimension alignment, sentinel, and single tuning prompt ([#247](https://github.com/trvon/yams/issues/247)) ([77ead04](https://github.com/trvon/yams/commit/77ead04ae33ea371e9eb16aa5aa4272c8a9149b0))
* **memory-sync:** publish topology edge endpoints and retract deleted topology ([#250](https://github.com/trvon/yams/issues/250)) ([8aa2a33](https://github.com/trvon/yams/commit/8aa2a33720e148d4a4d320f41a756654e7856568))
* **onnx:** keep one CoreML model cache per ONNX Runtime version ([7755f3e](https://github.com/trvon/yams/commit/7755f3e2b2b925408136468419205d628491a2a7))
* **p2p:** stop quarantining honest writers for concurrent-session races ([#245](https://github.com/trvon/yams/issues/245)) ([e0d15dc](https://github.com/trvon/yams/commit/e0d15dc680fbb169390bb0fedcb717eeb6a3d3d8))
* **p2p:** stop the memory-sync apply/publish deadlock and report apply health ([#243](https://github.com/trvon/yams/issues/243)) ([7be908e](https://github.com/trvon/yams/commit/7be908e5b7e32a0dee3a2031dcaead20666af65e))
* **packaging:** escape rpm macro names in spec comments ([3c64e1f](https://github.com/trvon/yams/commit/3c64e1fb8f42b10d3b1ff0c9001dc1ef98b4cd0b))
* **packaging:** reach running user managers without a D-Bus user bus ([999cafc](https://github.com/trvon/yams/commit/999cafc64ae15d4adf98ff56a38c035a2642a065))
* **release:** ship the daemon in the MSI, unblock experimental publishing, find the Windows hang ([#238](https://github.com/trvon/yams/issues/238)) ([d0b8610](https://github.com/trvon/yams/commit/d0b86106d26e0f0f80451757bd87caf1c7d8fa16))
* **storage:** give the compressed-storage wrapper a per-user scratch path ([1231b4c](https://github.com/trvon/yams/commit/1231b4c505b0da5d1c282a0d980d4f05757b953a))

## [0.20.3](https://github.com/trvon/yams/compare/v0.20.2...v0.20.3) (2026-09-30)


### Added

* **daemon:** expire idle session files from repair maintenance ([f87b64e](https://github.com/trvon/yams/commit/f87b64eb40739c97701d698966a3a17a79a2efc5))
* **daemon:** vacuum vectors.db from idle repair maintenance ([6a71e79](https://github.com/trvon/yams/commit/6a71e79a47133a287aa4f79e0dd70cacb3f667d4))


### Fixed

* **cli:** decode compressed content in yams get ([73e5d38](https://github.com/trvon/yams/commit/73e5d3831c03bb93b600c61e5fb61eea208ab13d))
* **client:** decode compressed transfers for every client ([fb38c7c](https://github.com/trvon/yams/commit/fb38c7c0910ff0c6ecf484cdccc8ce3f1d4ee306))
* **cli:** show vector index as pending until vectors initialize ([86699d8](https://github.com/trvon/yams/commit/86699d80f5d730fef21d84820f89b58ef80b74f0))
* **daemon:** break the connection lifetime timer reference cycle ([b421c12](https://github.com/trvon/yams/commit/b421c126ac8fe57c18a5914c968807ce8ad45359))
* **daemon:** cancel in-flight request work when shutdown begins ([6aacda7](https://github.com/trvon/yams/commit/6aacda7913f186e080d80427be15135cdc030086))
* **daemon:** delete corrupt DB copies only after confirmed salvage ([8da4df3](https://github.com/trvon/yams/commit/8da4df3568f6ecd22088bd5099b15687ef682ff9))
* **daemon:** destroy the SocketServer only after its handlers are gone ([f8fce1d](https://github.com/trvon/yams/commit/f8fce1db18fb611c2ea03c80aafdca199610cbe5))
* **daemon:** keep the session watcher progressing past a failing path ([4f5d77e](https://github.com/trvon/yams/commit/4f5d77e31be326976411518dcdc19386a577c8b1))
* **daemon:** let connection handlers co-own the slot semaphore ([037a33b](https://github.com/trvon/yams/commit/037a33be807d5d3b57b521febfdbde4d3e1a39e5))
* **daemon:** name in-flight worker jobs in shutdown join diagnostics ([df8097a](https://github.com/trvon/yams/commit/df8097abbbb8cfabbd52481cad5f55966774f7d1))
* **daemon:** quarantine malformed WAL/SHM instead of deleting them ([fb3ed28](https://github.com/trvon/yams/commit/fb3ed2877da9c2d917e3962bb705ef1ecd45f43f))
* **daemon:** rate-limit repeating warnings that flood the daemon log ([bbec409](https://github.com/trvon/yams/commit/bbec4093cd03d8d9e03c93d6a9cfd70cd2647a60))
* **daemon:** report the startup integrity check as its own phase ([0b1b162](https://github.com/trvon/yams/commit/0b1b162e2a39fbe8dfaf541ee6b2dea6abb857b8))
* **daemon:** show host pressure and deferred work in daemon status ([1fa2e92](https://github.com/trvon/yams/commit/1fa2e92510fad99ba58856a047da9d4f3963eec1))
* **daemon:** stop topology rebuild requests from spinning workers ([8c24821](https://github.com/trvon/yams/commit/8c24821c96b002746698ee97c289857a38d69ecc))
* **daemon:** sweep stale integrity-stamp temp and claim files ([344f3c5](https://github.com/trvon/yams/commit/344f3c588f0aa13eb6a8ef964f629cf83c05e4b1))
* **lint:** update RequestDispatcher allowlist lines after the p2p and shutdown merges ([d32c9b6](https://github.com/trvon/yams/commit/d32c9b669bfdfd484020350429b6806fdad9b340))
* **metadata:** name the pool in slow connection-hold warnings ([2ecdaef](https://github.com/trvon/yams/commit/2ecdaefa90fdd094168fdaa247559ee23158c667))
* **metadata:** record snapshot membership in its own table ([3637567](https://github.com/trvon/yams/commit/3637567512a46865ddc7eb1d10b558bd7c614618))
* **metadata:** summarize snapshots from membership ([a57889e](https://github.com/trvon/yams/commit/a57889e783574b68a654e815d8f4caff64db98ca))
* **mobile:** export only the yams_mobile_* C ABI from libyams_mobile ([015a01b](https://github.com/trvon/yams/commit/015a01b7f445fb3c5a55cdab8e1821eb6fdde2c2))
* **mobile:** port bindings to current service APIs ([c597f99](https://github.com/trvon/yams/commit/c597f99d4435ec0f43a1590009a3cb9a954297d6))
* **p2p:** count sessions the transport refuses as inbound failures ([f72abc7](https://github.com/trvon/yams/commit/f72abc7cc71329d0133ea91cd40387e94d067201))
* **p2p:** record and report inbound session failures ([bda974f](https://github.com/trvon/yams/commit/bda974f261ef87a88fbb68819e00f2581173b481))
* **search:** stop the simeon-lexical build when shutdown begins ([8aae924](https://github.com/trvon/yams/commit/8aae9245ef5aec918d57c6ef20967402079eb0b9))


### Performance

* **daemon:** defer background work while the host is busy ([963d9bd](https://github.com/trvon/yams/commit/963d9bdbe4573b6b31c6b924b544422a4f6e16e0))
* **daemon:** sample host pressure in the resource governor ([52545d3](https://github.com/trvon/yams/commit/52545d3f614477526c118122f1d5602546ae4414))


### Maintenance

* **release:** pin the next release to 0.20.3 ([f21f7b2](https://github.com/trvon/yams/commit/f21f7b24f8f1f1ffe6708867d1cbd55a4c385d08))


### Changed

* **cli:** handle SessionCommand Mode::None explicitly ([7f91141](https://github.com/trvon/yams/commit/7f9114101450a30ced701ce2699969b3460534e9))
* **daemon:** remove unused ClientConfig::acceptCompressed ([17591fc](https://github.com/trvon/yams/commit/17591fc3fd406f3f8a3e351e631ca3412a6fb487))
* **graph:** drop --impact and --affected-tests ([79232e5](https://github.com/trvon/yams/commit/79232e54717b05cd93494a07141d5daa806568be))
* **ipc:** route Connected-&gt;ReadingHeader through state impl ([4be7145](https://github.com/trvon/yams/commit/4be71457d01e989f4a9a853d2a22c4011b0e890f))
* **services:** drop unused RetrievalService::cat ([0d4e649](https://github.com/trvon/yams/commit/0d4e649c3d93a7a1842a3060f9995b6d6096c003))

## [0.20.2](https://github.com/trvon/yams/compare/v0.20.1...v0.20.2) (2026-09-25)


### Added

* **search:** apply lines: qualifiers to result snippets ([8eae143](https://github.com/trvon/yams/commit/8eae143259f7c23b1a7326f2f062ff6c0a885030))
* **topology:** select the dirty-region expansion mode from config ([39af8df](https://github.com/trvon/yams/commit/39af8dfc3589727352c0d3bc9425fc5f3a86cb57))


### Fixed

* **build:** map aarch64/arm64 to Conan's armv8 arch setting ([2ef70a6](https://github.com/trvon/yams/commit/2ef70a69073007836368d970645bae599883a129))
* cancel reporting, download progress stages, topology expansion config, lines: search qualifier ([9d88fbd](https://github.com/trvon/yams/commit/9d88fbde3b171d08574303f5a3dfa96df55c9dda))
* **downloader:** emit the Resolving and Verifying progress stages ([9ca69d4](https://github.com/trvon/yams/commit/9ca69d42a1633d108cb651080c0248411b9d9df0))
* **downloader:** report a user cancel as OperationCancelled ([322c908](https://github.com/trvon/yams/commit/322c908d3adc460d677f13dccdf58dccac0579bb))
* **release:** build the Arch aarch64 lane end to end ([4d262dd](https://github.com/trvon/yams/commit/4d262dd8db18eabf1d3a367a239aeff5e0a6fe41))
* **release:** let clang find Arch ARM's GCC for Boost's arm64 target ([721965b](https://github.com/trvon/yams/commit/721965bd6efb9e27774c7bf9042104d637aa9e99))


### Maintenance

* release 0.20.2 ([698c3cb](https://github.com/trvon/yams/commit/698c3cb5fa2cef93daa61c0d9196b88384d0f789))

## [0.20.1](https://github.com/trvon/yams/compare/v0.20.0...v0.20.1) (2026-09-25)


### Fixed

* **ci:** build aarch64 Arch packages on an Arch Linux ARM base image ([e167498](https://github.com/trvon/yams/commit/e167498be43deb3a499cfbb42505b58458a40de9))
* **ci:** repair Arch x86_64 and aarch64 release lanes ([9bbcacf](https://github.com/trvon/yams/commit/9bbcacf6bc6301bd7ecb3240819af88ce1333652))
* **ci:** stop package-validate from exiting silently on a missing build dir ([89bf716](https://github.com/trvon/yams/commit/89bf7165b793220abd372b4ea55500435264e2c9))

## [0.20.0](https://github.com/trvon/yams/compare/v0.19.0...v0.20.0) (2026-09-24)


### ⚠ BREAKING CHANGES

* **plugins:** code-symbol extraction is gone. Removed: the symbol_extractor_v1 plugin ABI, `yams config grammar` (list, download, path, auto-enable, auto-disable), the grammar steps in `yams init`, the meson option `plugin-symbols`, the conan option `enable_symbol_extraction`, and the Windows installer SymbolPlugin component. Databases migrate to schema 41; a v0.19 binary refuses to open them, and symbol data dropped by migration 40 cannot be recovered.

### Added

* **cli:** add yams p2p publish/read/status ([ed87781](https://github.com/trvon/yams/commit/ed8778163ecb9e41447921394cfc16faeeff3545))
* **cli:** install daemon as systemd service ([d192a72](https://github.com/trvon/yams/commit/d192a726448781aa5ca10bf053273dd363ea8e63))
* **daemon:** wire bounded sync lifecycle ([780c602](https://github.com/trvon/yams/commit/780c602d5007f914de0ac93f64a3521d44a085c8))
* **graph:** mutual-kNN semantic edges, topology clusters in the KG, relational richness gate ([b0ffee7](https://github.com/trvon/yams/commit/b0ffee74c5c9cf57a68399dc27944760c445cb94))
* **memory-sync:** add backend-agnostic sync loop ([24a15e6](https://github.com/trvon/yams/commit/24a15e67d330599a2ddbd089653a551c00751856))
* **memory-sync:** add daemon config + service factory ([347da90](https://github.com/trvon/yams/commit/347da90df4e796b46003d3f0168f193fe5c0b6fc))
* **memory-sync:** add metadata adapters ([e3ce449](https://github.com/trvon/yams/commit/e3ce4496f54c5698d5c04ef9e204f51f85607ac4))
* **memory-sync:** add periodic sync service ([b5d50bf](https://github.com/trvon/yams/commit/b5d50bf9e6c8d265553fd26224f7fcf964d0e40f))
* **memory-sync:** add vector adapter ([9fdf75e](https://github.com/trvon/yams/commit/9fdf75eb60cd035508f00f0a2eb1fc306607b727))
* **memory-sync:** add version-vector + LWW data model ([91c64d6](https://github.com/trvon/yams/commit/91c64d61929cf9191493c85d41502e06c9c56026))
* **memory-sync:** authenticate records ([4340a24](https://github.com/trvon/yams/commit/4340a24bee738adf798e2188517cdef882656316))
* **memory-sync:** log quarantine reasons and config summary ([eea06a5](https://github.com/trvon/yams/commit/eea06a55d6f401a3954323b38f850f1383298e4a))
* **memory-sync:** manage session lifecycle ([86fe2ff](https://github.com/trvon/yams/commit/86fe2ff6c932d27225f006c6eb3bf9f109fb66c9))
* **memory-sync:** validate traceable record-only task revisions ([7900979](https://github.com/trvon/yams/commit/7900979345591d844f28eb829c0cadb0e740462b))
* **memory-sync:** wire service into daemon config + lifecycle ([bdc181b](https://github.com/trvon/yams/commit/bdc181b9c63d4497cee30b498c25d09f54e36522))
* **metadata:** add local embedding derivation tokens ([cbc4959](https://github.com/trvon/yams/commit/cbc4959c7473133ac19b8b4bdefb688a00062264))
* **metrics:** surface WAL data-system optics in daemon status ([5d967b9](https://github.com/trvon/yams/commit/5d967b9708c16b05d50b47545b1cd911821228d8))
* **p2p:** add authenticated direct replication ([#68](https://github.com/trvon/yams/issues/68)) ([5a53cdf](https://github.com/trvon/yams/commit/5a53cdfa901a4c3cf773aa09c439486a0153ec71))
* **p2p:** expose sync protocol status ([9b10917](https://github.com/trvon/yams/commit/9b1091757b68e564dd01bb16b0c4a4b4429f5deb))
* **retrieval:** SGC topology smoothing, Matryoshka BQ prefix, and fragment outer-MaxSim ([c3b667e](https://github.com/trvon/yams/commit/c3b667ee401550f674a8affa59f0fd1e8d49613b))
* **search:** optional graph-rerank community signal from topology ([e3f7e42](https://github.com/trvon/yams/commit/e3f7e424928db76f022622644f42d788d322cd38))
* **storage:** add sync backend primitives ([2261019](https://github.com/trvon/yams/commit/2261019ee9f84c3bd2e6a2ad459adf4534c092ab))
* **storage:** expose typed disk pressure policy ([05202d4](https://github.com/trvon/yams/commit/05202d49a3a8e38e72b8c4e10c439325b5e929d0))
* **topology:** binary snapshot serialization and zstd compression ([8fdb4df](https://github.com/trvon/yams/commit/8fdb4df27e8923e4016b8e0ab1cca874f2b835f8))
* **topology:** materialize clusters in the knowledge graph ([14057af](https://github.com/trvon/yams/commit/14057afbf85f502bc458e0c4787ca3017e1fc68a))
* **topology:** wire SGC smoothing and BQ routing through typed config ([b9ec471](https://github.com/trvon/yams/commit/b9ec471c4cd6d9e0d73847e38b84da0022aef6ac))
* **vector:** binary quantization (BQ) pre-filter for cluster routing ([052031a](https://github.com/trvon/yams/commit/052031a48435af5e2aef9d6579c46a5bcacabf19))


### Fixed

* address the review findings from the experimental-&gt;main promotion ([1cfdf13](https://github.com/trvon/yams/commit/1cfdf13e505e3f0b2b920c40af2924501a1fd48b))
* **bench:** drop removed symbolRank option and tolerate duplicate-content corpora ([e7bf9a0](https://github.com/trvon/yams/commit/e7bf9a05beb9300f9d4b7b3c48c37dcede1c187d))
* **bench:** reject unknown arguments ([b1cefa4](https://github.com/trvon/yams/commit/b1cefa4179093ab1592d1551c2e4599da86b3993))
* **build:** include &lt;algorithm&gt; where std algorithms are used ([ac60e84](https://github.com/trvon/yams/commit/ac60e84f57ca65ab8f45e8b78db00898d15576b4))
* **build:** link libFuzzer builds on Linux ([e653b62](https://github.com/trvon/yams/commit/e653b625ba1e122cbf25d44494d992792188bd9a))
* **build:** restore clean test and benchmark links ([7485b48](https://github.com/trvon/yams/commit/7485b482f8f73cd8b2a40b396969a5404b0715e9))
* **bus:** explicitly include &lt;algorithm&gt; for std::erase_if ([fb5270e](https://github.com/trvon/yams/commit/fb5270e5a9e8fcf68b08756de017271ec681981b))
* **bus:** keep the channel-registry mutation off the production API ([cfaff94](https://github.com/trvon/yams/commit/cfaff9480e4689386ffbcf8d176395bee84aaaae))
* **ci:** repair audited platform regressions ([3d4ed8f](https://github.com/trvon/yams/commit/3d4ed8f2b8fda937ef4c8e578b225e4a1dac94c7))
* **ci:** repair audited platform regressions ([09aa7ae](https://github.com/trvon/yams/commit/09aa7aef80b6137cfdef19df774782ebe3805592))
* **ci:** stabilize sanitizer validation ([be24d07](https://github.com/trvon/yams/commit/be24d07c273ecd5f0fd29b29ac3ac3d5c57a92fc))
* **cli:** discover daemon log via status ([788140e](https://github.com/trvon/yams/commit/788140eeee9e7b8434e90bd7f2cdee93baa5279c))
* **cli:** discover live daemon socket for p2p ([9c413d2](https://github.com/trvon/yams/commit/9c413d204b89ce6075d605895b1fba12a9b709b0))
* **cli:** preserve content bytes during hash hydration ([11c3915](https://github.com/trvon/yams/commit/11c391579c971c7a33a376aafff0b8a1c2e6fd56))
* **cli:** render disabled vectors and quiet data-dir alarm ([ca3eb78](https://github.com/trvon/yams/commit/ca3eb78835b48b7adb6d9c111c48c636650cc43d))
* **common:** make the lenient UTF-8 sanitizers emit well-formed UTF-8 ([90dca11](https://github.com/trvon/yams/commit/90dca116901ec606bd29b71c3b9993a91fc88f2e))
* **compression:** check stored zstd sizes against the frame before allocating ([f5e2936](https://github.com/trvon/yams/commit/f5e29366bfb3d51af1c6e407be6389b841847951))
* **config:** distinguish empty from unset env on Windows ([8911c5f](https://github.com/trvon/yams/commit/8911c5fa5e3a8c9e186f12194118571109774a92))
* **config:** preserve empty Windows values ([dd435ef](https://github.com/trvon/yams/commit/dd435efe0b06b704ced16ba24bceaac8830dea36))
* **config:** revoke removed tuning overrides ([45d617d](https://github.com/trvon/yams/commit/45d617d5a3013908320da4d1e6cd1f8c09a4d17f))
* **config:** stack daemon environment leases ([03aed28](https://github.com/trvon/yams/commit/03aed28eda81b72f6143c32149ce02ff5facdaa4))
* **config:** track empty Windows values ([aa8eaf8](https://github.com/trvon/yams/commit/aa8eaf8c27f2393653b817b9ce088d827b2cc9bf))
* **daemon:** bypass strand close during global teardown ([44939e5](https://github.com/trvon/yams/commit/44939e5828484ccacd7cfbd288b0b61f815664bd))
* **daemon:** clarify IPC response mismatches ([f2c051c](https://github.com/trvon/yams/commit/f2c051cf2747755d54eef273e4b908672f12a159))
* **daemon:** complete pool futures on cancellation ([3453db2](https://github.com/trvon/yams/commit/3453db21fe49bc432354f75d2386477c471e8357))
* **daemon:** deliver immediate in-process responses once ([db4df71](https://github.com/trvon/yams/commit/db4df714e80d93c36edcdaf39b5c5b89e273fc81))
* **daemon:** drop stale symbol extractor adapter include ([24b376a](https://github.com/trvon/yams/commit/24b376aa6b8c5783a3608c67c6661e6643930ce9))
* **daemon:** drop stale symbol extractor adapter include ([f9a4ccc](https://github.com/trvon/yams/commit/f9a4ccce57d825d5d8f45c98f0c47a50b7c0fa2b))
* **daemon:** harden async shutdown ([5a24eff](https://github.com/trvon/yams/commit/5a24effbae69c71a2552233f53a4e60f1b62e4b4))
* **daemon:** keep p2p status off sync lock ([f8cb981](https://github.com/trvon/yams/commit/f8cb981e5daceec5c1e05b1f1bbf42d8a596ed3f))
* **daemon:** preserve ingestion admission ([1a2d0f9](https://github.com/trvon/yams/commit/1a2d0f905b90a4dfff581f1fd13a89fc041f8dda))
* **daemon:** preserve stamp claim ownership ([ee41571](https://github.com/trvon/yams/commit/ee41571aefbbfd9faa6d8de4745d04cd6647583b))
* **daemon:** propagate startup failures ([8ed1cc6](https://github.com/trvon/yams/commit/8ed1cc66965087307fb0df5bfb6927f32ca3e5f7))
* **daemon:** retain async initialization completion ownership ([32e1625](https://github.com/trvon/yams/commit/32e162519d9475f5378956626efa74abbf91fd0a))
* **daemon:** serialize socket accept shutdown ([8a097a9](https://github.com/trvon/yams/commit/8a097a93c5e727cca42f1b2e5541f449ae134bfa))
* **embedding:** avoid deferred shutdown access before start ([300695c](https://github.com/trvon/yams/commit/300695c6b720d5d3f3f13b7e92fcf437c1519338))
* **embedding:** reject stale prepared text snapshots ([72a6e91](https://github.com/trvon/yams/commit/72a6e91a6e49fdf451faf36ee63abf17caa315c8))
* **extraction:** keep HTML script/style and tag scans linear ([5899d6f](https://github.com/trvon/yams/commit/5899d6fb44d718f61b575ba2e88ada3bb7f19a8d))
* **extraction:** tighten UTF-8 detection and keep units after bad surrogates ([2d4fca1](https://github.com/trvon/yams/commit/2d4fca1d045e73df77dbe8c53baac29d3bb3f1ee))
* fence enrichment completion and reconcile promotion prerequisites ([#157](https://github.com/trvon/yams/issues/157)) ([e4b32e9](https://github.com/trvon/yams/commit/e4b32e98bdac1e9db0cb855c9d4a8f48cce8ce9a))
* **graph:** make isolated-node queries usable after the symbol graph removal ([af058f1](https://github.com/trvon/yams/commit/af058f1ad28e153ed117d02288294ffd61167ca1))
* **graph:** make semantic_neighbor reciprocity mean mutual kNN ([1a74d4c](https://github.com/trvon/yams/commit/1a74d4c73e7c0e8512c0c687dd20530f5268eb05))
* **graph:** scope health checks to graph data ([#63](https://github.com/trvon/yams/issues/63)) ([291f872](https://github.com/trvon/yams/commit/291f8728f5b08ca8d2d412e841adae9367f00136))
* harden search, UTF-8, extraction and compression parsers; libFuzzer lane on Linux ([bb0be0d](https://github.com/trvon/yams/commit/bb0be0d5878b5464ad4d128a24d9a31d8afbad4b))
* **ingest:** preserve extractor metadata through enrichment ([390431d](https://github.com/trvon/yams/commit/390431dbd6bf28cb12a7dc556406f5f35adc1ebe))
* **ingest:** read shared post-ingest content in place ([5393a5a](https://github.com/trvon/yams/commit/5393a5a87802acd85126fb4ea7030099a6d2329a))
* **integrity:** publish verifier pool shutdown under the queue mutex ([b2a5d61](https://github.com/trvon/yams/commit/b2a5d6131b63f4238a150132c936f8fa178643ec))
* **ipc:** validate memory sync operations against a named wire limit ([41e86a6](https://github.com/trvon/yams/commit/41e86a65641698385927aa643116a7699f143eea))
* **mcp:** preserve embedded stdio buffers ([8055563](https://github.com/trvon/yams/commit/8055563eaa267232d8c867db55dabd3e2f8c47a6))
* **mcp:** restore WASI final linkage ([bdd7281](https://github.com/trvon/yams/commit/bdd7281077ee1974e165a27cd1f939f305da115c))
* **memory-sync:** bound reconciliation ([ccbc7e7](https://github.com/trvon/yams/commit/ccbc7e768efed1b00ab22826b36a59e6f578d37f))
* **memory-sync:** escape acknowledgement keys ([d9f9142](https://github.com/trvon/yams/commit/d9f914267a65cf81ffdee2af8258971591e55c4b))
* **memory-sync:** include spdlog in public header ([b892ddd](https://github.com/trvon/yams/commit/b892dddc49857fef249003b61e04b33a16ae8441))
* **memory-sync:** log quarantine from daemon, not header ([85cd84e](https://github.com/trvon/yams/commit/85cd84e16c792d39760ac8ba8461bb777a967c4a))
* **memory-sync:** parse s3 URL via storage resolver ([5b251a0](https://github.com/trvon/yams/commit/5b251a03377ee155850791f0f234fb970a1d302f))
* **memory-sync:** require explicit shared corpus scope ([94e948c](https://github.com/trvon/yams/commit/94e948c65807a1c147e8f98b81bc3dd7464c8f30))
* **memory-sync:** serialize loop access + resume causal history ([f5ff83d](https://github.com/trvon/yams/commit/f5ff83da203cf09cdb4afb9c7fe37f09cbfa3bb1))
* **metadata:** cancel integrity validation without quarantine ([5a8cc0e](https://github.com/trvon/yams/commit/5a8cc0e53097b3c9c1687444debe55c4650769a9))
* **metadata:** guard snapshot pruning and topology count triggers ([c401e04](https://github.com/trvon/yams/commit/c401e045d0a4a5bb7e4f558a21046df0b7761e1d))
* **metadata:** invalidate embeddings when extracted input changes ([be5c834](https://github.com/trvon/yams/commit/be5c83416df309912c27c6c2fa6bee2053194cfb))
* **metadata:** keep replica derivation readiness local ([fddc257](https://github.com/trvon/yams/commit/fddc2575a51eeec15bc9640f8da03e248b22050a))
* **metadata:** normalize extraction status ([c56cae7](https://github.com/trvon/yams/commit/c56cae7961c90a4f89504e7df5145481a1459b5a))
* **metadata:** reserve pool creation capacity ([9ef69b7](https://github.com/trvon/yams/commit/9ef69b765625815e626088f24ffd4fdd9aeee50e))
* **metadata:** scope migration 40 deletes to symbol extractor output ([5b88c11](https://github.com/trvon/yams/commit/5b88c11e8f8641f0a12b2ffe24ae0b89792b72b8))
* **p2p:** admit only non-negative integers in control frames ([de9e324](https://github.com/trvon/yams/commit/de9e3245f81fdc01a9dd32d0e0e1dee17a219eb6))
* **p2p:** harden bootstrap trust ([#72](https://github.com/trvon/yams/issues/72)) ([1c30839](https://github.com/trvon/yams/commit/1c30839d7fc4b73437ee99b1f7f26b591207a1f2))
* **p2p:** harden CLI status and operator/key-rotation flows ([#76](https://github.com/trvon/yams/issues/76)) ([d012d95](https://github.com/trvon/yams/commit/d012d95b0732d1dd3f841ada5f3dc22c7d3e5631))
* **p2p:** harden direct-P2P framing and ingress admission ([#75](https://github.com/trvon/yams/issues/75)) ([89d9f7c](https://github.com/trvon/yams/commit/89d9f7ca57c4ff008ccf65d9cb45e605359e99e1))
* **p2p:** harden transport availability ([#71](https://github.com/trvon/yams/issues/71)) ([0eac7c2](https://github.com/trvon/yams/commit/0eac7c2fd93c2a0c3d4398dbd01c2812cd9f8b71))
* **p2p:** replicate content deletion ([#69](https://github.com/trvon/yams/issues/69)) ([70a4977](https://github.com/trvon/yams/commit/70a49772491e2ad24c72834e683c32d1bae1b545))
* **p2p:** resume bounded history catch-up ([#70](https://github.com/trvon/yams/issues/70)) ([dbe7aea](https://github.com/trvon/yams/commit/dbe7aea900ed767b96a0051ef2f35e280f95f9f3))
* **p2p:** serialize sync application ([#73](https://github.com/trvon/yams/issues/73)) ([e954c6d](https://github.com/trvon/yams/commit/e954c6da71f26c3b60ff3dcb079f3217b3de70c5))
* **p2p:** validate connection-string hosts ([b702cb4](https://github.com/trvon/yams/commit/b702cb47e109c352c3ef09a70df8f2f3f880cb15))
* **plugins:** honor lifecycle RPC timeout ([4e4c414](https://github.com/trvon/yams/commit/4e4c4142f41f6bc47d4143fcbc43502d73f04ea2))
* preserve cancellation across worker restart ([26a1716](https://github.com/trvon/yams/commit/26a17164001f5be2ccdb42b8d644b3288471bb83))
* **release:** build Arch packages with the ONNX plugin ([0288f02](https://github.com/trvon/yams/commit/0288f027151211b37df905c67c030435e425f878))
* **repair:** refuse embedding repair without a resolved data directory ([d4b4842](https://github.com/trvon/yams/commit/d4b4842559405dbbcc6dac7820f20bc9041d0ca2))
* **rerank:** sample MaxSim fragments across the whole document ([715a042](https://github.com/trvon/yams/commit/715a0428df6f53cfc8eb0d7228806ea0c908e6c7))
* **retrieval:** harden one-shot output ([#64](https://github.com/trvon/yams/issues/64)) ([cb95fef](https://github.com/trvon/yams/commit/cb95feff22857719a0373212b20580e9ddd724e2))
* **retrieval:** preserve content identities in JSON results ([67d2a6a](https://github.com/trvon/yams/commit/67d2a6a9b1a8f1e04c812d937c688bd12ea13d47))
* **retrieval:** propagate metadata lookup failures ([8d7629e](https://github.com/trvon/yams/commit/8d7629ea7e13773b2ada452cee2e6f55edb93ae2))
* **search:** keep operator queries valid FTS5 instead of passing them through ([56fd053](https://github.com/trvon/yams/commit/56fd0535edb31961856db1c5d9ead72863c19051))
* **search:** keep topology cluster edges out of relational graph richness ([b2ee196](https://github.com/trvon/yams/commit/b2ee196c8a3273f7959cf82f8b5f1f702e62bc5b))
* **search:** make grouped FTS5 operator queries explicit (found by fuzzing) ([ccc3104](https://github.com/trvon/yams/commit/ccc310432b8738c6eef030308aa3f3ecf9cf4d56))
* **search:** measure graph richness from relational edges only ([e31eda4](https://github.com/trvon/yams/commit/e31eda4b559e527c6d5d48c163e1032d4bfb33d1))
* **search:** report the scoring mode of the wired cross reranker ([4ff7279](https://github.com/trvon/yams/commit/4ff7279c90133c41cb875fe1b3b334084704d3d0))
* **search:** strip matched XML-style tag pairs in linear time ([466927f](https://github.com/trvon/yams/commit/466927f50292bd3e232c34d218a018732e8c284c))
* **setup:** find the Conan toolchain for Fuzzing builds ([717fd26](https://github.com/trvon/yams/commit/717fd262ce7f001eef28e637f63780b8f6282cdd))
* **storage:** enumerate Windows long paths in the extended namespace ([283148e](https://github.com/trvon/yams/commit/283148e32df1d127d2ab147475491a49fa4d7862))
* **storage:** harden reference-counter schema migration errors ([c37b201](https://github.com/trvon/yams/commit/c37b20170f4d852659f104ce6aab72dfbcce960e))
* **storage:** retry reference counter init on transient DB lock ([dcb6f71](https://github.com/trvon/yams/commit/dcb6f71abad2ed1df710ecd2779fa4eb316d281a))
* **storage:** scope Windows long paths to paths that need them ([2ffe040](https://github.com/trvon/yams/commit/2ffe04080d278e7c0a4916018df9bb75a8f2d174))
* **storage:** scope Windows long paths to paths that need them ([329a602](https://github.com/trvon/yams/commit/329a6022af3ec1e882d8adddd679093b0f218ea2))
* **storage:** sign S3 wire path verbatim ([6372763](https://github.com/trvon/yams/commit/6372763f6edf3eb8b400a191099dafa4034da8ca))
* **topology:** bind calibration to routing policy identity ([07b9f6b](https://github.com/trvon/yams/commit/07b9f6b37b732c302b2e87d875f250f5729f467d))
* **topology:** bind routing calibration to policy identity ([d308932](https://github.com/trvon/yams/commit/d30893295f3f2cea2f1fdc1d60e6b6b9262e450d))
* **topology:** bound snapshot decode against corrupt payloads ([5267b32](https://github.com/trvon/yams/commit/5267b32775f0060a6a0197ca833fc1ddcbedf895))
* **topology:** harden snapshot codec, store, migrations and routing for v0.20 ([21bcd0a](https://github.com/trvon/yams/commit/21bcd0aeed843a1882537ddcaacb150b4d98d5c7))
* **topology:** keep exhaustive routing when BQ cannot score a query ([da3e398](https://github.com/trvon/yams/commit/da3e398b5c5a5f0aa01019c1f0ec66a0bc369e59))
* **topology:** keep rebuilding when the latest snapshot is undecodable ([6e1a526](https://github.com/trvon/yams/commit/6e1a5262b589b00601dd93dba2ad346884c2e73a))
* **topology:** make SGC smoothing deterministic and skip ragged inputs ([c990b48](https://github.com/trvon/yams/commit/c990b4878d4d62e4ba3fd43a7dc20e655f4194cf))
* **topology:** make the latest pointer the storeBatch commit point ([fff2424](https://github.com/trvon/yams/commit/fff24242fdf7218d597810f58b2e70ba264d2497))
* **topology:** rebuild stale memberships ([#114](https://github.com/trvon/yams/issues/114)) ([5ccb46c](https://github.com/trvon/yams/commit/5ccb46ce4ed4e2c4a995c1d75069e1990f69962e))
* **topology:** share one resident snapshot behind a lock ([522c33a](https://github.com/trvon/yams/commit/522c33a9ca45c0c62d79344f33b8cb4c4b87535f))
* v0.20 pre-tag fixes (Arch ONNX packaging, migration 40 scoping, graph/topology defects) ([2a1b5b3](https://github.com/trvon/yams/commit/2a1b5b339ad8b8ae06a1feb6c9f1de72e879a993))
* **vector:** bind rebuild readiness to epochs ([b152429](https://github.com/trvon/yams/commit/b152429229183271c42415d80f08ec305779bc71))
* **vector:** build the topology ANN index with sqlite-vec's SIMD defines ([c74629d](https://github.com/trvon/yams/commit/c74629dd4edd63c73e617985a728bfd13bffd377))
* **vector:** bump sqlite-vec-cpp for safe error formatting ([2cff398](https://github.com/trvon/yams/commit/2cff3982c68445cf90013aa81d056e954bf5d17d))
* **vector:** default the paging capability instead of requiring it ([db6f663](https://github.com/trvon/yams/commit/db6f6630679ecebacef1c9a77585b4986eaf3df2))
* **wal:** keep WAL metrics noexcept and race-free ([be95561](https://github.com/trvon/yams/commit/be95561c1ee1b3b7fbbf412de72a8959ed6cdae7))
* **wal:** preserve damaged zero-prefix segments ([a636204](https://github.com/trvon/yams/commit/a636204f42560304a6102b358303bab0bf16f6cf))
* **wal:** require an explicit WAL directory and prune empty segments ([9dc37e0](https://github.com/trvon/yams/commit/9dc37e0af96b85cc49b48dc930a8d39873d40936))


### Performance

* **bench:** expose BQ routing work and new topology levers to benchmarks ([8912d70](https://github.com/trvon/yams/commit/8912d70e5c721295e2f15e77b112e28b291352b3))
* carry [#187](https://github.com/trvon/yams/issues/187) (SIMD fixes, x86 AVX2 dispatch, opt-in ONNX, Linux fixes) into experimental ([eb9ff8c](https://github.com/trvon/yams/commit/eb9ff8c26a720a693c0dd7af13afcabb19d9c3b2))
* **daemon:** trust clean metadata restarts ([b319f0d](https://github.com/trvon/yams/commit/b319f0de6f824779d890e284d4f882d7956a7924))
* **graph:** stop loading document content for completion-only jobs ([0707331](https://github.com/trvon/yams/commit/0707331a8d993b69f3728bf7f7d1cdfcea3f7b5c))
* **search:** favor lexical mixed defaults ([#65](https://github.com/trvon/yams/issues/65)) ([32c8ccd](https://github.com/trvon/yams/commit/32c8ccdc5fe17805d4e77a5b4fd0d270a3162897))
* **search:** flyweight string interning in TopologyRoutingSnapshotCache ([1550dad](https://github.com/trvon/yams/commit/1550dad3bee4bb402cce8966581f8c0e43c0027c))
* **search:** optimize concept mining warmup ([67b1f89](https://github.com/trvon/yams/commit/67b1f894c1e6d68b20d09cb5e34ede8c7d0ff3a7))
* **search:** refill chunk-crowded vector results ([e4e50dc](https://github.com/trvon/yams/commit/e4e50dc307fdd136492e4c64fb6b63930af1c733))
* **search:** reuse Simeon scores within a request ([62b789a](https://github.com/trvon/yams/commit/62b789af6c715def02cb65bdd9d76386c7df84db))
* SIMD fixes (ARM ODR, x86 AVX2 runtime dispatch), opt-in ONNX, Linux fixes ([14caf49](https://github.com/trvon/yams/commit/14caf491afed3e2923228f1b0694507280388035))
* **storage:** slice-by-8 CRC32 on all crc paths, 13.7x faster ([9ff5aa7](https://github.com/trvon/yams/commit/9ff5aa7ba13d3e00c1d457e9864f8e33043be830))
* **topology:** binary snapshot compression and BQ routing ([3f3b94f](https://github.com/trvon/yams/commit/3f3b94f97222cc80a0dc4d9c32973288752bbf6b))
* **topology:** bypass metadata table triggers during snapshot sync and prune legacy metadata ([dd8105f](https://github.com/trvon/yams/commit/dd8105f25d9a59e4a5300e4f71bdcaee424fc002))
* **topology:** emit profiling zones from topology and vector code ([4bc65fe](https://github.com/trvon/yams/commit/4bc65fe3b894031d3a0555a8443940d02b428435))
* **topology:** streamline artifact construction ([745818e](https://github.com/trvon/yams/commit/745818e67deba3d89096b9633ee0ec18fe3307cb))
* **vector:** harden portable backends ([#66](https://github.com/trvon/yams/issues/66)) ([0effb84](https://github.com/trvon/yams/commit/0effb84a5c3ef48294a6b2377120257fd2a7782c))
* **vector:** persist reusable warm starts ([fbb8fcb](https://github.com/trvon/yams/commit/fbb8fcb9153b834b1de7fe639af8e2accc0d9390))
* **vector:** score Simeon PQ candidates with batched ADC scans ([cddb9e7](https://github.com/trvon/yams/commit/cddb9e728324ea63a1128f5e6eead54314f6b0f9))
* **vector:** use AVX2 on x86 through runtime CPU dispatch ([2824cb8](https://github.com/trvon/yams/commit/2824cb8a4434c8ee561cdd1ef5669c82a409ba30))


### Changed

* **bench:** isolate benchmark controls ([4d7f15d](https://github.com/trvon/yams/commit/4d7f15dd5c6f91a9a3ad2f805d8690a44c3114b4))
* **bench:** type run configuration ([88a77ad](https://github.com/trvon/yams/commit/88a77addd5bfd5bfd19952d6e03d05aa5c993ab2))
* **cli:** extract already-initialized init path ([7ad0418](https://github.com/trvon/yams/commit/7ad04189f5ffe3cf5a423bf4af090a0e25572198))
* **cli:** extract testable post-init guidance ([15bbaa8](https://github.com/trvon/yams/commit/15bbaa8567a39ad01c6b5072ee2ac6ece9b96ac7))
* **cli:** share time filters between get/list ([728a304](https://github.com/trvon/yams/commit/728a304f295130d6e1485ff714ecc9d72a4e0a06))
* **compression:** remove the never-built LZMA compressor ([15f3e3d](https://github.com/trvon/yams/commit/15f3e3db73b483cda6b1a24bb10745bbd32a76ea))
* **config:** centralize runtime paths ([72c8d21](https://github.com/trvon/yams/commit/72c8d21054502c78d9c4d5586853548dfdc581e1))
* **config:** consolidate embedding policy ([8b501a3](https://github.com/trvon/yams/commit/8b501a344ea569ba3cb92e87dd63c41bd40bb158))
* **config:** consolidate runtime tuning ([30618eb](https://github.com/trvon/yams/commit/30618eb113f59f621281c9ae22fa9580c65bbf97))
* **config:** unify environment policy ([34a799d](https://github.com/trvon/yams/commit/34a799d10e8dd202d87c2fe5125913f9c50a9a7b))
* **config:** unify flat TOML lookups ([e85339a](https://github.com/trvon/yams/commit/e85339ac3006450fe8a8f94b6429cf18e8c2f57b))
* **daemon:** apply Brick audit fixes to the PR [#79](https://github.com/trvon/yams/issues/79) decomposition ([#80](https://github.com/trvon/yams/issues/80)) ([901e594](https://github.com/trvon/yams/commit/901e594fc52a85481d040a587ac2b2b979c993d4))
* **daemon:** decompose ServiceManager responsibilities ([#79](https://github.com/trvon/yams/issues/79)) ([6c1846b](https://github.com/trvon/yams/commit/6c1846ba80246f7bb445a117ad8a1896421138e6))
* **daemon:** extract bootstrap status builder ([#87](https://github.com/trvon/yams/issues/87)) ([0148a05](https://github.com/trvon/yams/commit/0148a054566d19b56cacad5058a839f851e06429))
* **daemon:** extract post-ingest NL graph builder ([#88](https://github.com/trvon/yams/issues/88)) ([63390a5](https://github.com/trvon/yams/commit/63390a54a0592b0b8e1f5383dd8e24ac920a55c8))
* **daemon:** narrow checkpoint WAL capability ([#84](https://github.com/trvon/yams/issues/84)) ([2de6d91](https://github.com/trvon/yams/commit/2de6d917e336dc631f76dff0151fba2cf15d05e5))
* **daemon:** remove the symbol_concurrent tuning knob and stage metrics ([66689cd](https://github.com/trvon/yams/commit/66689cd7a3398adb02ba81a561a14a1fde93707e))
* dedup retry helpers + test fixtures ([4c3eb3d](https://github.com/trvon/yams/commit/4c3eb3d018b28c22acfc44afe1fb47f9c1dc4130))
* deduplicate trim/escapeRegex/hasWildcard helpers ([3b1c86f](https://github.com/trvon/yams/commit/3b1c86f490f2835e12989b34094e87159416eb33))
* **graph:** drop helpers orphaned by the code-symbol graph removal ([c42bd41](https://github.com/trvon/yams/commit/c42bd4122102adce2aa3906793e978eda4fc6ff2))
* **graph:** drop helpers orphaned by the code-symbol graph removal ([30d383a](https://github.com/trvon/yams/commit/30d383aebf5d39005ea3b2fb504759d1a75d6a6e))
* **graph:** resolve explore through graph nodes and report removed impact ([ec5b789](https://github.com/trvon/yams/commit/ec5b78980e85c4b7998382df4cb4c6be0ebe7e9f))
* **metadata:** extract content transaction seams ([424d91f](https://github.com/trvon/yams/commit/424d91f771b7b2e691bbe39150b61b21414d3995))
* **p2p:** run handshake and delta exchange over a FrameSource ([dc8dc76](https://github.com/trvon/yams/commit/dc8dc76ce318a8656d7788d4c7f79cf3465c4281))
* **p2p:** tighten tests, share helpers, and guard test hooks ([#77](https://github.com/trvon/yams/issues/77)) ([af609a1](https://github.com/trvon/yams/commit/af609a1e63d4182c70da523abcaa73504bc7c68a))
* **plugins:** centralize lifecycle policy ([d03ffd0](https://github.com/trvon/yams/commit/d03ffd07b32b52f625f9cb73980f4a0a1e63eb5e))
* **plugins:** remove the symbol_extractor_v1 plugin ABI ([c39ed84](https://github.com/trvon/yams/commit/c39ed84bf7e67f9147a04eb90768529b50a10265))
* **repair:** share embedding candidate policy ([#85](https://github.com/trvon/yams/issues/85)) ([dd43bd6](https://github.com/trvon/yams/commit/dd43bd661bbf43a740cd884dd4c1506c003a8c29))
* **search:** extract auxiliary vector merge ([#86](https://github.com/trvon/yams/issues/86)) ([3b22a30](https://github.com/trvon/yams/commit/3b22a30ec5dd3c7e62da607ff8617be49f4d80bb))
* **search:** remove symbol-based result ranking ([ac070d8](https://github.com/trvon/yams/commit/ac070d8d2adacd68440a87645835aabe85021ce6))
* **symbols:** remove in-tree tree-sitter symbol extractor plugin and tests ([ee51abc](https://github.com/trvon/yams/commit/ee51abcb1a5e14ef32ef27a13d2aefa1666bb7c2))
* **symbols:** remove symbol extraction subsystem and add migration 40 ([9c7f780](https://github.com/trvon/yams/commit/9c7f780d4c781fd03917d4f89cea33016402e5ea))
* **symbols:** remove tree-sitter from conan and fix legacy symbol tests ([32e57d7](https://github.com/trvon/yams/commit/32e57d758d206890114fc037c53ee79f2e49db2e))
* **test:** consolidate daemon harness ([9c9e191](https://github.com/trvon/yams/commit/9c9e19199e54baa84e919b6be7422e9a5e50da46))
* **vector:** decouple embedding generator policy ([#83](https://github.com/trvon/yams/issues/83)) ([9883a43](https://github.com/trvon/yams/commit/9883a4382b58b65d375b2b2adbc112f0ec59e628))

## [0.19.0](https://github.com/trvon/yams/compare/v0.18.1...v0.19.0) (2026-07-31)


### ⚠ BREAKING CHANGES

* **ingest:** callers using connectAsync or legacy MessageFramer and FrameReader helpers must migrate to connect, frame_message_into, feed, and get_frame.
* **search:** removes query parser, result ranker, search filter, and SearchResults container APIs from yams_search.

### Added

* **search:** make topology-assisted retrieval the default ([#57](https://github.com/trvon/yams/issues/57)) ([a3d065d](https://github.com/trvon/yams/commit/a3d065dd8d8871a863badfc3fb4443df13cffaf4))
* **search:** trace bounded topology rescue ([9618370](https://github.com/trvon/yams/commit/9618370d1fd9a90c1625a44c7c5b0b63cbcb333d))


### Fixed

* **build:** restore MSVC and Apple libc++ portability ([25bce22](https://github.com/trvon/yams/commit/25bce22f15af44ce079a079f8b0f04ca230b1a10))
* **ci:** preserve staged hook inputs ([7a86afe](https://github.com/trvon/yams/commit/7a86afebbee37bc43d8f96760c21597576cf8f18))
* **ci:** stabilize sanitizer test paths ([75ceff2](https://github.com/trvon/yams/commit/75ceff2975f575736f582eca6e0c35459dd29354))
* **cli:** harden argument count arithmetic ([a6117de](https://github.com/trvon/yams/commit/a6117de7614161e94c24138e3ceecdd8676cbfd5))
* **daemon:** make watcher and restart reliable ([f53d063](https://github.com/trvon/yams/commit/f53d063a5042fb00623fe41311f813aeb28868ff))
* **daemon:** stop shutdown log storm ([bb8fe66](https://github.com/trvon/yams/commit/bb8fe66dece0cabc96747bf2ecb1f2c2df9bb346))
* **daemon:** verify lifecycle process identity ([dabb424](https://github.com/trvon/yams/commit/dabb424596bddb9daaa0730c0d811d3395dd33bc))
* **graph:** improve agent navigation ([11b0241](https://github.com/trvon/yams/commit/11b02411e681ea38abd4a88b049db5c5ee0440bf))
* **graph:** propagate workspace scope through daemon ([0b3317b](https://github.com/trvon/yams/commit/0b3317b757a98772c504f642e27a52ef3297bb44))
* **graph:** scope exploration to workspace ([70d0236](https://github.com/trvon/yams/commit/70d02362b60c643cf409bd43f42cf9a03f3eb943))
* **graph:** scope explore to working tree ([2345462](https://github.com/trvon/yams/commit/2345462016c02e6047478c00cb26be154d213940))
* **grep:** bound final result window ([8d447f1](https://github.com/trvon/yams/commit/8d447f1a89092dada9bdc41fe6d93999663db4b8))
* harden buffer and parser contracts ([4e566f6](https://github.com/trvon/yams/commit/4e566f6387ee16d63f59963a69c91c888f9cc980))
* **prune:** prioritize extensionless signatures ([6e84723](https://github.com/trvon/yams/commit/6e8472382272db40afa7eee02b19452fffa2dc34))
* **release:** harden runtime boundaries ([cee3adc](https://github.com/trvon/yams/commit/cee3adc1cceea4e02ddb79fa45a986ac5895f174))
* **release:** repair package repo publish ([80738eb](https://github.com/trvon/yams/commit/80738eb3e8c5c93374b01b755472e58407665738))
* **rm:** make deletion safe and observable ([91fb1a3](https://github.com/trvon/yams/commit/91fb1a32d91b9919805fac90b7fcce7f83665736))
* **search:** cancel disconnected requests ([10ff335](https://github.com/trvon/yams/commit/10ff33532c3678dea97a787d20e3605e81ce13b2))
* **search:** correct code navigation ([8ad4ab2](https://github.com/trvon/yams/commit/8ad4ab29e0efc7ab47a9e01c2a0203dd41478934))
* **services:** saturate add deadline budget ([8cc1533](https://github.com/trvon/yams/commit/8cc1533fa889efeba767c204b2f31e5c27047e3e))
* **storage:** harden manifest and graph cleanup ([b31de9c](https://github.com/trvon/yams/commit/b31de9ce99db841ad57cbbed31c70d7a4aa7bf0a))
* synchronize daemon service publication ([9855c7b](https://github.com/trvon/yams/commit/9855c7bff83d39ee671b56df9dea02b04a8425bb))
* **test:** use compat jthread shim in deadline test ([4750aa5](https://github.com/trvon/yams/commit/4750aa59c92cd95a8b62625eef0cbd791f2a1d5f))


### Performance

* **ingest:** bound store batching ([ed8492b](https://github.com/trvon/yams/commit/ed8492bb65dbbd3b514a6b6ec1febee189628bf9))
* **ingest:** harden daemon batching and shutdown ([#58](https://github.com/trvon/yams/issues/58)) ([ae15bf3](https://github.com/trvon/yams/commit/ae15bf317a0b7ab5b613bedf58a0b168564a8035))
* **search:** bound topology routing and harden runtime paths ([#59](https://github.com/trvon/yams/issues/59)) ([7df64b1](https://github.com/trvon/yams/commit/7df64b1161ec51743ea6db4e2d69c953957d68c6))

## Changelog

This file is retained for release automation. Published releases and their
generated notes are available at:

- https://github.com/trvon/yams/releases
- https://sr.ht/~trvon/yams/

Curated project updates and benchmark commentary live in
[`docs/newsletter.md`](docs/newsletter.md).
