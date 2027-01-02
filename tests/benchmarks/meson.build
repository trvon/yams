# Build standalone benchmark executables. These are not registered as Meson
# tests; CI invokes them directly to generate JSON/MD reports.

fs = import('fs')
# Benchmarks compile with -DYAMS_TESTING; link TuneAdvisor's testing bodies first (see
# tests/meson.build).
tune_advisor_testing_link = [dependency('yams_tune_advisor_testing')]

# Google Benchmark dependency (library + main entry point)
benchmark_dep = dependency('benchmark', required: false)
benchmark_main_dep = dependency('benchmark', modules: ['benchmark::benchmark_main'], required: false)
if not benchmark_dep.found()
  benchmark_dep = dependency('google-benchmark', required: false)
  benchmark_main_dep = dependency('google-benchmark', modules: ['benchmark::benchmark_main'], required: false)
endif

api_bench = executable('yams_api_benchmarks', files('api_benchmarks.cpp'),
  include_directories: incs,
  dependencies: [test_deps] + yams_tracy_deps,
  cpp_args: ['-DYAMS_TESTING=1'] + yams_tracy_args,
  install: false,
)

search_bench = executable('yams_search_benchmarks', files('search_benchmarks.cpp'),
  include_directories: incs,
  dependencies: [test_deps] + yams_tracy_deps,
  cpp_args: ['-DYAMS_TESTING=1'] + yams_tracy_args,
  install: false,
)

core_bench = executable('yams_core_benchmarks', files('core_benchmarks.cpp'),
  include_directories: incs,
  dependencies: [test_deps] + yams_tracy_deps,
  cpp_args: ['-DYAMS_TESTING=1'] + yams_tracy_args,
  install: false,
)

utf8_ascii_simd_bench = executable('utf8_ascii_simd_bench',
  files('utf8_ascii_simd_bench.cpp'),
  include_directories: incs,
  override_options: ['optimization=3'],
  install: false,
)
alias_target('bench_utf8_ascii_simd', utf8_ascii_simd_bench)

compression_pareto_bench = executable('compression_pareto_bench',
  files('compression_pareto_bench.cpp'),
  include_directories: incs,
  dependencies: tune_advisor_testing_link + [
    dependency('yams_api'),
    dependency('yams_storage_engine'),
    dependency('yams_compression'),
    dependency('spdlog'),
  ] + yams_tracy_deps,
  cpp_args: ['-DYAMS_TESTING=1'] + yams_tracy_args,
  install: false,
)
alias_target('bench_compression_pareto', compression_pareto_bench)

packed_storage_scaling_bench = executable('packed_storage_scaling_bench',
  files('packed_storage_scaling_bench.cpp'),
  include_directories: incs,
  dependencies: tune_advisor_testing_link + [
    dependency('yams_storage_engine'),
    dependency('yams_compression'),
    dependency('yams_crypto'),
    dependency('yams_core'),
    dependency('spdlog'),
  ] + yams_tracy_deps,
  cpp_args: ['-DYAMS_TESTING=1'] + yams_tracy_args,
  install: false,
)
alias_target('bench_packed_storage_scaling', packed_storage_scaling_bench)

topology_build_bench = executable('topology_build_bench', files('topology_build_bench.cpp'),
  include_directories: incs,
  dependencies: tune_advisor_testing_link + [
    dependency('yams_topology'),
    dependency('nlohmann_json'),
  ] + yams_tracy_deps,
  cpp_args: ['-DYAMS_TESTING=1'] + yams_tracy_args,
  install: false,
)
alias_target('bench_topology_build', topology_build_bench)

# Routing recall of cluster scorers (centroid, representative covers, fitted support-function
# corrections, oracle) on one k-means partition of a BEIR-layout corpus. Optimized even in a
# debug tree: it runs exhaustive scans to get exact ground truth.
topology_routing_recall_bench = executable('topology_routing_recall_bench',
  files('topology_routing_recall_bench.cpp'),
  include_directories: incs,
  dependencies: tune_advisor_testing_link + [
    dependency('yams_topology'),
    dependency('yams_vector'),
    dependency('nlohmann_json'),
  ] + yams_tracy_deps,
  cpp_args: ['-DYAMS_TESTING=1'] + yams_tracy_args,
  override_options: ['optimization=3'],
  install: false,
)
alias_target('bench_topology_routing_recall', topology_routing_recall_bench)

grep_bench = executable('yams_grep_benchmarks', files('grep_benchmarks.cpp'),
  include_directories: incs,
  dependencies: [test_deps] + yams_tracy_deps,
  cpp_args: ['-DYAMS_TESTING=1'] + yams_tracy_args,
  install: false,
)

vector_backend_engine_compare = executable('vector_backend_engine_compare',
  files('vector_backend_engine_compare.cpp'),
  include_directories: incs,
  dependencies: tune_advisor_testing_link + [
    dependency('yams_vector'),
    dependency('spdlog'),
  ] + yams_tracy_deps,
  cpp_args: ['-DYAMS_TESTING=1'] + yams_tracy_args,
  install: false,
)

alias_target('bench_vector_backend_engine_compare', vector_backend_engine_compare)

vector_memory_scaling_bench = executable('vector_memory_scaling_bench',
  files('vector_memory_scaling_bench.cpp'),
  include_directories: incs,
  dependencies: tune_advisor_testing_link + [
    dependency('yams_vector'),
    dependency('spdlog'),
  ] + yams_tracy_deps,
  cpp_args: ['-DYAMS_TESTING=1'] + yams_tracy_args,
  install: false,
)

alias_target('bench_vector_memory_scaling', vector_memory_scaling_bench)

vector_persistence_warm_start_bench = executable('vector_persistence_warm_start_bench',
  files('vector_persistence_warm_start_bench.cpp'),
  include_directories: incs,
  dependencies: tune_advisor_testing_link + [
    dependency('yams_vector'),
    dependency('spdlog'),
  ] + yams_tracy_deps,
  cpp_args: yams_tracy_args,
  install: false,
)

alias_target('bench_vector_persistence_warm_start', vector_persistence_warm_start_bench)

vector_stack_bench = executable('vector_stack_bench',
  files('vector_stack_bench.cpp'),
  include_directories: incs,
  dependencies: tune_advisor_testing_link + [
    dependency('yams_vector'),
    dependency('spdlog'),
  ] + yams_tracy_deps,
  cpp_args: ['-DYAMS_TESTING=1'] + yams_tracy_args,
  install: false,
)

alias_target('bench_vector_stack', vector_stack_bench)

# Large-scale ingestion benchmark (requires google-benchmark and provides its own main)
if benchmark_dep.found()
  large_scale_ingestion_bench_deps = tune_advisor_testing_link + [
    test_deps,
    benchmark_dep,
  ] + yams_tracy_deps

  large_scale_ingestion_bench = executable('yams_large_scale_ingestion_bench',
    files('large_scale_ingestion_bench.cpp'),
    include_directories: incs,
    dependencies: large_scale_ingestion_bench_deps,
    cpp_args: ['-DYAMS_TESTING=1'] + yams_tracy_args,
    install: false,
  )

  alias_target('bench_large_scale_ingestion', large_scale_ingestion_bench)
else
  message('Google Benchmark not found; skipping large_scale_ingestion_bench')
endif

if benchmark_dep.found()
  storage_bench_deps = [test_deps, benchmark_dep] + yams_tracy_deps

  storage_bench = executable('yams_storage_throughput_benchmarks',
    files('storage_throughput_bench.cpp'),
    include_directories: incs,
    dependencies: storage_bench_deps,
    cpp_args: ['-DYAMS_TESTING=1'] + yams_tracy_args,
    install: false,
  )
else
  message('Google Benchmark not found; skipping storage throughput benchmark')
endif

if benchmark_dep.found()
  retrieval_bench_deps = [test_deps] + yams_tracy_deps + [benchmark_dep]

  retrieval_bench = executable('yams_retrieval_service_benchmarks',
    files('retrieval_service_benchmarks.cpp'),
    include_directories: incs,
    dependencies: retrieval_bench_deps,
    cpp_args: ['-DYAMS_TESTING=1'] + yams_tracy_args,
    install: false,
  )
else
  message('Google Benchmark not found; skipping retrieval service benchmark')
endif

if benchmark_dep.found()
  metadata_query_bench_deps = tune_advisor_testing_link + [dependency('yams_metadata'), dependency('yams_search'), dependency('yams_daemon'), dependency('spdlog')] + yams_tracy_deps + [benchmark_dep]

  metadata_query_bench = executable('metadata_path_query_bench', files('metadata_path_query_bench.cpp'),
    include_directories: incs,
    dependencies: metadata_query_bench_deps,
    cpp_args: ['-DYAMS_TESTING=1'] + yams_tracy_args,
    install: false,
  )

  # Tree-based list with filters benchmark (v0.7.5)
  tree_list_filter_bench = executable('tree_list_filter_bench', files('tree_list_filter_bench.cpp'),
    include_directories: incs,
    dependencies: metadata_query_bench_deps,
    cpp_args: ['-DYAMS_TESTING=1'] + yams_tracy_args,
    install: false,
  )

  alias_target('bench_tree_list_filter', tree_list_filter_bench)

  # Common dependencies for search-related benchmarks
  search_bench_deps = tune_advisor_testing_link + [
    dependency('yams_metadata'),
    dependency('yams_search'),
    dependency('yams_vector'),
    dependency('yams_daemon'),
    dependency('yams_app_services'),
    dependency('spdlog')
  ] + yams_tracy_deps + [benchmark_dep]

  # RAG retrieval quality benchmark
  retrieval_quality_bench_deps = search_bench_deps + [test_deps, dependency('libcurl'), dependency('nlohmann_json')]
  retrieval_quality_bench_rpath = []
  if host_machine.system() == 'darwin'
    retrieval_quality_bench_rpath += ['/opt/homebrew/lib']
  endif

  retrieval_quality_bench = executable('retrieval_quality_bench',
    files(
      'search/retrieval_quality_bench.cpp',
      'search/retrieval_benchmark_support.cpp',
    ),
    include_directories: incs,
    dependencies: retrieval_quality_bench_deps,
    cpp_args: ['-DYAMS_TESTING=1'] + yams_tracy_args,
    build_rpath: ':'.join(retrieval_quality_bench_rpath),
    install: false,
  )

  alias_target('bench_retrieval_quality', retrieval_quality_bench)

  # Per-arm retrieval-quality bench: scores each SimeonLexicalBackend bandit arm
  # directly over a judged corpus (nDCG/Recall/MRR), deterministic (no bandit
  # exploration). Drives the strategy-router keep/enable/remove decision.
  simeon_arm_quality_bench = executable('simeon_arm_quality_bench',
    files(
      'search/simeon_arm_quality_bench.cpp',
    ),
    include_directories: incs,
    dependencies: search_bench_deps + [test_deps, dependency('nlohmann_json')],
    cpp_args: ['-DYAMS_TESTING=1'] + yams_tracy_args,
    install: false,
  )

  alias_target('bench_simeon_arm_quality', simeon_arm_quality_bench)

  directory_routing_experiment_bench = executable('directory_routing_experiment_bench',
    files(
      'search/directory_routing_experiment_bench.cpp',
    ),
    include_directories: incs,
    dependencies: search_bench_deps + [test_deps, dependency('nlohmann_json')],
    cpp_args: ['-DYAMS_TESTING=1'] + yams_tracy_args,
    install: false,
  )

  alias_target('bench_directory_routing_experiment', directory_routing_experiment_bench)

  entity_extraction_bench = executable('entity_extraction_bench',
    files('entity_extraction_bench.cpp'),
    include_directories: incs,
    dependencies: [benchmark_main_dep, benchmark_dep, dependency('spdlog')] + yams_tracy_deps,
    cpp_args: ['-DYAMS_TESTING=1'] + yams_tracy_args,
    install: false,
  )

  alias_target('bench_entity_extraction', entity_extraction_bench)

  fts5_indexing_bench = executable('fts5_indexing_bench',
    files('fts5_indexing_bench.cpp'),
    include_directories: incs,
    # Keep project/Conan dependencies before benchmark. On macOS runners,
    # benchmark may resolve from Homebrew and add /opt/homebrew/include ahead
    # of Conan's fmt; spdlog then sees the wrong fmt headers and fails to
    # compile fmt::basic_format_string references.
    dependencies: [
      dependency('yams_metadata'),
      dependency('yams_search'),
      dependency('yams_daemon'),
      dependency('spdlog'),
      benchmark_main_dep,
      benchmark_dep,
    ] + yams_tracy_deps,
    cpp_args: ['-DYAMS_TESTING=1'] + yams_tracy_args,
    install: false,
  )

  alias_target('bench_fts5_indexing', fts5_indexing_bench)

  # KG edge/entity insert microbenchmark. Covers addEdgesUnique, addEdges,
  # upsertNodes, and WriteBatch throughput with varying batch sizes.
  # Used as a baseline for the KGWriteBuffer optimization (#2).
  kg_edge_insert_bench = executable('kg_edge_insert_bench',
    files('kg_edge_insert_bench.cpp'),
    include_directories: incs,
    dependencies: [
      dependency('yams_metadata'),
      dependency('spdlog'),
      benchmark_main_dep,
      benchmark_dep,
    ] + yams_tracy_deps,
    cpp_args: ['-DYAMS_TESTING=1'] + yams_tracy_args,
    install: false,
  )

  alias_target('bench_kg_edge_insert', kg_edge_insert_bench)

else
  message('Google Benchmark not found; skipping service and metadata benchmark executables')
endif

# Isolated builder publication vs asynchronous Simeon lexical readiness. This
# target provides its own main and does not depend on optional Google Benchmark.
# getrusage is needed for CPU/RSS metrics; the Windows lane has no equivalent here.
if host_machine.system() != 'windows'
  search_build_phase_bench = executable('search_build_phase_bench',
    files('search/search_build_phase_bench.cpp'),
    include_directories: incs,
    dependencies: tune_advisor_testing_link + [
      dependency('yams_metadata'),
      dependency('yams_search'),
      dependency('yams_vector'),
      dependency('yams_daemon'),
      dependency('spdlog'),
      dependency('nlohmann_json'),
    ] + yams_tracy_deps,
    cpp_args: yams_tracy_args,
    install: false,
  )
  alias_target('bench_search_build_phase', search_build_phase_bench)
  test('search_build_phase_smoke', search_build_phase_bench,
    args: ['--docs', '5', '--deadline-ms', '15000'],
    suite: ['bench', 'search-build'],
    is_parallel: false,
    timeout: 60,
  )
endif

# PBI-004: End-to-end ingestion pipeline benchmark. It provides its own main
# and must remain buildable when the optional Google Benchmark dependency is absent.
ingestion_e2e_bench = executable('ingestion_e2e_bench',
  files('search/ingestion_e2e_bench.cpp'),
  include_directories: incs,
  dependencies: [
    test_deps,
    dependency('yams_metadata'),
    dependency('yams_search'),
    dependency('yams_vector'),
    dependency('yams_daemon'),
    dependency('yams_app_services'),
    dependency('spdlog'),
    dependency('nlohmann_json'),
  ] + yams_tracy_deps,
  cpp_args: ['-DYAMS_TESTING=1', '-DYAMS_TEST_PROVIDER_CONTROLS=1'] + yams_tracy_args,
  install: false,
)

alias_target('bench_ingestion_e2e', ingestion_e2e_bench)

# KPI 4: repair ability (standalone main, no Google Benchmark dependency)
repair_ability_bench = executable('repair_ability_bench',
  files('repair_ability_bench.cpp'),
  include_directories: incs,
  dependencies: [
    test_deps,
    dependency('nlohmann_json'),
    dependency('spdlog'),
  ] + yams_tracy_deps,
  cpp_args: ['-DYAMS_TESTING=1'] + yams_tracy_args,
  install: false,
)
alias_target('bench_repair_ability', repair_ability_bench)

ingestion_bench = executable('ingestion_throughput_bench', files('ingestion_throughput_bench.cpp'),
  include_directories: incs,
  dependencies: [
    boost_dep,
    dependency('yams_api'),
    dependency('yams_app_services'),
    dependency('yams_metadata'),
    dependency('yams_daemon'),
    dependency('yams_storage_engine'),
    dependency('nlohmann_json'),
    dependency('spdlog'),
  ] + yams_tracy_deps,
  cpp_args: ['-DYAMS_TESTING=1'] + yams_tracy_args,
  install: false,
)

alias_target('bench_ingest', ingestion_bench)

# PBI-043 Tree-diff benchmarks
tree_diff_bench = executable('tree_diff_benchmarks', files('tree_diff_benchmarks.cpp'),
  include_directories: incs,
  dependencies: [
    dependency('yams_metadata'),
    dependency('yams_storage_engine'),
    dependency('nlohmann_json'),
  ] + yams_tracy_deps,
  cpp_args: ['-DYAMS_TESTING=1'] + yams_tracy_args,
  install: false,
)

alias_target('bench_tree_diff', tree_diff_bench)

tree_build_bench = executable('tree_build_bench', files('tree_build_bench.cpp'),
  include_directories: incs,
  dependencies: [
    dependency('yams_metadata'),
    dependency('yams_storage_engine'),
    dependency('nlohmann_json'),
    dependency('spdlog'),
  ] + yams_tracy_deps,
  cpp_args: ['-DYAMS_TESTING=1'] + yams_tracy_args,
  install: false,
)

alias_target('bench_tree_build', tree_build_bench)

ipc_stream_bench = executable('ipc_stream_bench', files('ipc_streaming_bench.cpp'),
  include_directories: incs,
  dependencies: [
    dependency('yams_daemon'),
    dependency('nlohmann_json'),
  ] + yams_tracy_deps,
  cpp_args: ['-DYAMS_TESTING=1'] + yams_tracy_args,
  install: false,
)

alias_target('bench_ipc_stream', ipc_stream_bench)

mcp_stream_dispatch_bench = executable('mcp_stream_dispatch_bench',
  files('mcp_stream_dispatch_bench.cpp'),
  include_directories: incs,
  dependencies: [
    boost_dep,
    dependency('yams_daemon'),
    dependency('yams_daemon_client'),
    dependency('yams_mcp'),
    dependency('nlohmann_json'),
    dependency('spdlog'),
  ] + yams_tracy_deps,
  cpp_args: ['-DYAMS_TESTING=1'] + yams_tracy_args,
  build_rpath: ':'.join(_test_rpaths),
  install: false,
)

alias_target('bench_mcp_stream_dispatch', mcp_stream_dispatch_bench)

ipc_proto_serializer_bench = executable('ipc_proto_serializer_bench',
  files('ipc_proto_serializer_bench.cpp'),
  include_directories: incs,
  dependencies: [
    dependency('yams_daemon'),
    dependency('spdlog'),
  ] + yams_tracy_deps,
  cpp_args: ['-DYAMS_TESTING=1'] + yams_tracy_args,
  build_rpath: ':'.join(_test_rpaths),
  install: false,
)

alias_target('bench_ipc_proto_serializer', ipc_proto_serializer_bench)

topology_codec_bench = executable('topology_codec_bench',
  files('topology_codec_bench.cpp'),
  include_directories: incs,
  dependencies: [
    dependency('yams_topology'),
    dependency('spdlog'),
  ] + yams_tracy_deps,
  cpp_args: ['-DYAMS_TESTING=1'] + yams_tracy_args,
  build_rpath: ':'.join(_test_rpaths),
  install: false,
)

alias_target('bench_topology_codec', topology_codec_bench)

sqlite_runtime_bench = executable('sqlite_runtime_bench',
  files('sqlite_runtime_bench.cpp'),
  include_directories: incs,
  dependencies: [
    dependency('yams_metadata'),
    dependency('yams_reference_counter'),
    dependency('nlohmann_json'),
    dependency('spdlog'),
  ] + yams_tracy_deps,
  cpp_args: ['-DYAMS_TESTING=1'] + yams_tracy_args,
  build_rpath: ':'.join(_test_rpaths),
  install: false,
)

alias_target('bench_sqlite_runtime', sqlite_runtime_bench)

refcount_content_store_bench = executable('refcount_content_store_bench',
  files('refcount_content_store_bench.cpp'),
  include_directories: incs,
  dependencies: [
    dependency('yams_api'),
    dependency('yams_storage_engine'),
    dependency('yams_reference_counter'),
    dependency('nlohmann_json'),
    dependency('spdlog'),
  ] + yams_tracy_deps,
  cpp_args: ['-DYAMS_TESTING=1'] + yams_tracy_args,
  build_rpath: ':'.join(_test_rpaths),
  install: false,
)

alias_target('bench_refcount_content_store', refcount_content_store_bench)

# Socket accept and metrics performance benchmark (Catch2-based)
_catch2_with_main_dep_bench = dependency('catch2-with-main', required: false)
if _catch2_with_main_dep_bench.found()
  daemon_socket_accept_bench = executable('daemon_socket_accept_bench', files('daemon_socket_accept_bench.cpp'),
    include_directories: incs,
    dependencies: [
      _catch2_with_main_dep_bench,
      test_deps,
        dependency('yams_daemon'),
      dependency('nlohmann_json'),
    ] + yams_tracy_deps,
    cpp_args: ['-DYAMS_TESTING=1'] + yams_tracy_args,
    install: false,
  )

  alias_target('bench_socket_accept', daemon_socket_accept_bench)
else
  message('GTest not found; skipping daemon_socket_accept_bench.')
endif

# Catch2-based benchmarks. Only built when Catch2 is available (build_tests=true in conan).
catch2_with_main_dep = dependency('catch2-with-main', required: false)
if catch2_with_main_dep.found()
  write_coordinator_bench = executable('write_coordinator_bench',
    files('write_coordinator_bench.cpp'),
    include_directories: incs,
    dependencies: [
      catch2_with_main_dep,
      test_deps,
      dependency('nlohmann_json'),
      dependency('spdlog'),
    ] + yams_tracy_deps,
    cpp_args: ['-DYAMS_TESTING=1'] + yams_tracy_args,
    install: false,
  )

  write_coordinator_bench_env = {
    'YAMS_TESTING': '1',
    'YAMS_DISABLE_VECTORS': '1',
    'YAMS_DISABLE_SESSION_WATCHER': '1',
    'YAMS_SKIP_MODEL_LOADING': '1',
    'LD_LIBRARY_PATH': _test_env_ld_library_path,
  }

  test('write_coordinator_bench', write_coordinator_bench,
       args: ['--allow-running-no-tests'],
       suite: ['bench', 'write-coordinator'],
       is_parallel: false,
       timeout: 600,
       env: write_coordinator_bench_env)

  simeon_lexical_score_bench = executable('simeon_lexical_score_bench',
    files('simeon_lexical_score_bench.cpp'),
    include_directories: incs,
    dependencies: [
      catch2_with_main_dep,
      test_deps,
      dependency('nlohmann_json'),
      dependency('spdlog'),
    ] + yams_tracy_deps,
    cpp_args: ['-DYAMS_TESTING=1'] + yams_tracy_args,
    install: false,
  )
  alias_target('bench_simeon_lexical_score', simeon_lexical_score_bench)

  test('simeon_lexical_score_bench', simeon_lexical_score_bench,
       args: ['--allow-running-no-tests'],
       suite: ['bench', 'simeon'],
       is_parallel: false,
       timeout: 600,
       env: write_coordinator_bench_env)

  alias_target('bench_write_coordinator', write_coordinator_bench)

  metadata_contention_bench = executable('metadata_contention_bench',
    files('metadata_contention_bench.cpp'),
    include_directories: incs,
    dependencies: [
      catch2_with_main_dep,
      test_deps,
      dependency('nlohmann_json'),
      dependency('spdlog'),
    ] + yams_tracy_deps,
    cpp_args: ['-DYAMS_TESTING=1'] + yams_tracy_args,
    install: false,
  )

  metadata_contention_bench_env = {
    'YAMS_TESTING': '1',
    'YAMS_DISABLE_VECTORS': '1',
    'YAMS_DISABLE_SESSION_WATCHER': '1',
    'YAMS_SKIP_MODEL_LOADING': '1',
    'LD_LIBRARY_PATH': _test_env_ld_library_path,
  }

  test('metadata_contention_bench', metadata_contention_bench,
       args: ['--allow-running-no-tests'],
       suite: ['bench', 'metadata-contention'],
       is_parallel: false,
       timeout: 600,
       env: metadata_contention_bench_env)

  alias_target('bench_metadata_contention', metadata_contention_bench)

  # HNSW Entity Search benchmark (Catch2-based)
  # Benchmarks HNSW search performance with various corpus sizes, dimensions, and k values
  hnsw_entity_search_bench = executable('hnsw_entity_search_bench',
    files('hnsw_entity_search_bench.cpp'),
    include_directories: incs,
    dependencies: [
      catch2_with_main_dep,
      dependency('nlohmann_json'),
      dependency('yams_vector'),
      dependency('spdlog'),
    ] + yams_tracy_deps,
    cpp_args: ['-DYAMS_TESTING=1'] + yams_tracy_args,
    install: false,
  )

  # Register as Catch2 test (not a standard test, only run manually or in nightly CI)
  # Tests are tagged [!benchmark] so won't run by default
  test('hnsw_entity_search_bench', hnsw_entity_search_bench,
       args: ['--allow-running-no-tests'],
       suite: ['bench', 'hnsw'],
       is_parallel: false,
       timeout: 300,
       env: {
         'YAMS_SKIP_MODEL_LOADING': '1',
         'LD_LIBRARY_PATH': _test_env_ld_library_path,
       })

  alias_target('bench_hnsw', hnsw_entity_search_bench)

  # Multi-client ingestion & concurrent access benchmark (Catch2-based)
  # Measures ingestion throughput, latency, and fairness under multi-client load.
  # Tagged [!benchmark] so won't run by default - invoke manually or in nightly CI.
  multi_client_ingestion_bench = executable('multi_client_ingestion_bench',
    files('multi_client_ingestion_bench.cpp'),
    include_directories: incs,
    dependencies: [
      catch2_with_main_dep,
      test_deps,
      dependency('nlohmann_json'),
      dependency('spdlog'),
    ] + yams_tracy_deps,
    cpp_args: ['-DYAMS_TESTING=1'] + yams_tracy_args,
    install: false,
  )

  # Single-client pipelining benchmark: in-flight window scaling on one
  # client process. Quantifies the solo-vs-concurrent per-client throughput
  # gap found in the 2026-06 scaling curve. Tagged [!benchmark].
  single_client_pipeline_bench = executable('single_client_pipeline_bench',
    files('single_client_pipeline_bench.cpp'),
    include_directories: incs,
    dependencies: [
      catch2_with_main_dep,
      test_deps,
      dependency('nlohmann_json'),
      dependency('spdlog'),
    ] + yams_tracy_deps,
    cpp_args: ['-DYAMS_TESTING=1'] + yams_tracy_args,
    install: false,
  )
  alias_target('bench_single_client_pipeline', single_client_pipeline_bench)

  multi_client_bench_env = {
    'YAMS_TESTING': '1',
    'YAMS_DISABLE_VECTORS': '1',
    'YAMS_DISABLE_SESSION_WATCHER': '1',
    'YAMS_SKIP_MODEL_LOADING': '1',
    'YAMS_TEST_SAFE_SINGLE_INSTANCE': '1',
    'LD_LIBRARY_PATH': _test_env_ld_library_path,
  }

  if get_option('build-cli') and tests_has_cli
    multi_client_bench_env += { 'YAMS_BENCH_CLI_BIN': yams_cli_exe.full_path() }
  endif

  test('multi_client_ingestion_bench', multi_client_ingestion_bench,
       args: ['--allow-running-no-tests'],
       suite: ['bench', 'multi-client', 'concurrency'],
       is_parallel: false,
       timeout: 600,
       env: multi_client_bench_env)

  alias_target('bench_multi_client', multi_client_ingestion_bench)

  # Standalone multi-agent capacity sweep benchmark: connects N simultaneous persistent
  # DaemonClient agents against a single live yams-daemon instance and reports QPS,
  # per-op p50/p95/p99, rejection rate, Jain's fairness index, and max_agents_within_slo.
  multi_agent_capacity_bench = executable('multi_agent_capacity_bench',
    files('multi_agent_capacity_bench.cpp'),
    include_directories: incs,
    dependencies: [
      dependency('yams_daemon_client'),
      dependency('nlohmann_json'),
      dependency('spdlog'),
      boost_dep,
      threads_dep,
    ] + yams_tracy_deps,
    cpp_args: yams_tracy_args,
    override_options: ['optimization=3'],
    install: false,
  )
  alias_target('bench_multi_agent_capacity', multi_agent_capacity_bench)

  # Topology ablation bench (Catch2-based, component-level)
  # Sweeps router limit and role-score boosts on a synthetic topology batch.
  # Topology ablation benchmark.
  topology_ablation_bench = executable('topology_ablation_bench',
    files('topology_ablation_bench.cpp'),
    include_directories: incs,
    dependencies: [
      catch2_with_main_dep,
      dependency('yams_topology'),
      dependency('nlohmann_json'),
    ] + yams_tracy_deps,
    cpp_args: ['-DYAMS_TESTING=1'] + yams_tracy_args,
    install: false,
  )

  test('topology_ablation_bench', topology_ablation_bench,
       args: ['--allow-running-no-tests'],
       suite: ['bench', 'topology-ablation'],
       is_parallel: false,
       timeout: 300,
       env: {
         'YAMS_TESTING': '1',
         'LD_LIBRARY_PATH': _test_env_ld_library_path,
       })

  alias_target('bench_topology_ablation', topology_ablation_bench)

  # Memory-sync listing cost: one scenario per process, driven by
  # scripts/run_memory_sync_listing_ab.py. Not registered as a Meson test.
  memory_sync_listing_bench = executable('memory_sync_listing_bench',
    files('memory_sync_listing_bench.cpp'),
    include_directories: incs,
    dependencies: [
      dependency('nlohmann_json'),
      dependency('yams_storage_engine'),
      dependency('yams_crypto'),
      dependency('yams_memory_sync'),
      dependency('yams_core'),
    ],
    cpp_args: ['-DYAMS_TESTING=1'],
    build_rpath: ':'.join(_test_rpaths),
    install: false,
  )

  alias_target('bench_memory_sync_listing', memory_sync_listing_bench)

  # Scratchpad CAS/TTL, metadata ingestion, and SessionWatcher hot-path benchmark
  scratchpad_ingest_bench = executable('scratchpad_ingest_bench',
    files('scratchpad_ingest_bench.cpp'),
    include_directories: incs,
    dependencies: tune_advisor_testing_link + [
      dependency('yams_api'),
      dependency('yams_app_services'),
      dependency('yams_metadata'),
      dependency('yams_storage_engine'),
      dependency('spdlog'),
    ] + yams_tracy_deps,
    cpp_args: ['-DYAMS_TESTING=1'] + yams_tracy_args,
    build_rpath: ':'.join(_test_rpaths),
    install: false,
  )
  alias_target('bench_scratchpad_ingest', scratchpad_ingest_bench)

  # Direct-quarantine staging cost; run explicitly, never in the default test lane.
  memory_sync_quarantine_bench = executable('memory_sync_quarantine_bench',
    files('memory_sync_quarantine_bench.cpp'),
    include_directories: incs,
    dependencies: [
      dependency('nlohmann_json'),
      dependency('yams_storage_engine'),
      dependency('yams_crypto'),
      dependency('yams_memory_sync'),
      dependency('yams_core'),
    ],
    build_rpath: ':'.join(_test_rpaths),
    install: false,
  )

  # Direct-P2P handshake, control-frame validation, delta exchange, and query benchmark.
  p2p_protocol_bench = executable('p2p_protocol_bench',
    files('p2p_protocol_bench.cpp'),
    include_directories: incs,
    dependencies: [
      dependency('nlohmann_json'),
      dependency('yams_storage_engine'),
      dependency('yams_crypto'),
      dependency('yams_memory_sync'),
      dependency('yams_p2p'),
      dependency('yams_core'),
      dependency('threads'),
    ],
    cpp_args: ['-DYAMS_TESTING=1'],
    build_rpath: ':'.join(_test_rpaths),
    install: false,
  )
  alias_target('bench_p2p_protocol', p2p_protocol_bench)

  # Clean-room Slice 5 benchmark: MemorySyncLoop publish/sync, delta export/apply,
  # erase outbox, cold bootstrap, and runtime-trust verification.
  memory_sync_core_bench = executable('memory_sync_core_bench',
    files('memory_sync_core_bench.cpp'),
    include_directories: incs,
    dependencies: [
      dependency('nlohmann_json'),
      dependency('spdlog'),
      dependency('yams_storage_engine'),
      dependency('yams_crypto'),
      dependency('yams_memory_sync'),
      dependency('yams_core'),
    ],
    cpp_args: ['-DYAMS_TESTING=1'],
    build_rpath: ':'.join(_test_rpaths),
    install: false,
  )
  alias_target('bench_memory_sync_core', memory_sync_core_bench)

  # Clean-room Slice 6 benchmark: DaemonClientPool concurrency, shared lease, lifecycle & heuristics.
  cli_pool_dispatch_bench = executable('cli_pool_dispatch_bench',
    files('cli_pool_dispatch_bench.cpp'),
    include_directories: incs,
    dependencies: [
      dependency('nlohmann_json'),
      dependency('spdlog'),
      dependency('yams_cli'),
      dependency('yams_daemon_client'),
      dependency('yams_core'),
    ],
    cpp_args: ['-DYAMS_TESTING=1'],
    build_rpath: ':'.join(_test_rpaths),
    install: false,
  )
  alias_target('bench_cli_pool_dispatch', cli_pool_dispatch_bench)

  # Clean-room Slice 8B benchmark: MCP ToolRegistry, ToolWrapper, and DTO JSON codecs.
  mcp_tool_registry_bench = executable('mcp_tool_registry_bench',
    files('mcp_tool_registry_bench.cpp'),
    include_directories: incs,
    dependencies: [
      dependency('nlohmann_json'),
      dependency('boost'),
      dependency('yams_mcp'),
      dependency('yams_core'),
    ],
    cpp_args: ['-DYAMS_TESTING=1'],
    build_rpath: ':'.join(_test_rpaths),
    install: false,
  )
  alias_target('bench_mcp_tool_registry', mcp_tool_registry_bench)
  # TuneAdvisor benchmark: production compatibility-env snapshot & hot-path knob reads (no YAMS_TESTING).
  tune_advisor_bench = executable('tune_advisor_bench',
    files('tune_advisor_bench.cpp'),
    include_directories: incs,
    dependencies: [
      dependency('yams_tune_advisor'),
      dependency('yams_config'),
      dependency('yams_core'),
    ],
    build_rpath: ':'.join(_test_rpaths),
    install: false,
  )
  alias_target('bench_tune_advisor', tune_advisor_bench)

  # Config core & ConfigResolver benchmark: TOML caching, runtime paths, and policy resolution.
  config_core_bench = executable('config_core_bench',
    files('config_core_bench.cpp'),
    include_directories: incs,
    dependencies: [
      dependency('yams_daemon'),
      dependency('yams_config'),
      dependency('yams_core'),
    ],
    build_rpath: ':'.join(_test_rpaths),
    install: false,
  )
  alias_target('bench_config_core', config_core_bench)

  daemon_metrics_status_bench = executable('daemon_metrics_status_bench',
    files('daemon_metrics_status_bench.cpp'),
    include_directories: incs,
    dependencies: [
      dependency('nlohmann_json'),
      dependency('spdlog'),
      dependency('yams_daemon'),
      dependency('yams_core'),
    ],
    cpp_args: ['-DYAMS_TESTING=1'],
    build_rpath: ':'.join(_test_rpaths),
    install: false,
  )
  alias_target('bench_daemon_metrics_status', daemon_metrics_status_bench)

  repair_governed_scan_bench = executable('repair_governed_scan_bench',
    files('repair_governed_scan_bench.cpp'),
    include_directories: incs,
    dependencies: [
      dependency('nlohmann_json'),
      dependency('spdlog'),
      dependency('yams_daemon'),
      dependency('yams_storage_engine'),
      dependency('yams_metadata'),
      dependency('yams_api'),
      dependency('yams_core'),
    ],
    cpp_args: ['-DYAMS_TESTING=1'],
    build_rpath: ':'.join(_test_rpaths),
    install: false,
  )
  alias_target('bench_repair_governed_scan', repair_governed_scan_bench)
else
  message('Catch2 not found, skipping hnsw_entity_search_bench and multi_client_ingestion_bench')
endif
