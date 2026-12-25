fs = import('fs')
yams_daemon_client_dep = dependency('yams_daemon_client')
protobuf_dep = dependency('protobuf-lite', required: false, include_type: 'system')
if not protobuf_dep.found()
  protobuf_dep = dependency('protobuf', include_type: 'system')
endif

#Build yams_onnx_resource shared library first(contains OnnxConcurrencyRegistry)
subdir('resource')
yams_onnx_resource_dep = dependency('yams_onnx_resource')
yams_plugin_runtime_dep = dependency('yams_plugin_runtime')
yams_write_coordinator_dep = dependency('yams_write_coordinator')

daemon_platform_deps = []
if host_machine.system() == 'windows'
  daemon_platform_deps += cpp.find_library('advapi32', required: true)
endif

daemon_testing_cpp_args = []
if get_option('build-tests') or get_option('build-benchmarks')
  daemon_testing_cpp_args += [
    '-DYAMS_TEST_PROVIDER_CONTROLS=1',
    '-DYAMS_TEST_LIFECYCLE_CONTROLS=1',
  ]
endif

nlohmann_json_dep = dependency('nlohmann_json')

cli11_dep = cli11_resolved_dep

yams_p2p_lib = static_library('yams_p2p',
  [
    'p2p/p2p_transport.cpp',
    'p2p/p2p_protocol.cpp',
    'p2p/p2p_delta.cpp',
    'p2p/peer_registry.cpp',
    'p2p/p2p_manager.cpp',
    'p2p/embedded_sync_client.cpp',
  ],
  dependencies: [
    dependency('yams_core'),
    dependency('yams_memory_sync'),
    dependency('yams_metadata'),
    boost_dep,
    dependency('spdlog'),
    dependency('threads'),
    dependency('OpenSSL'),
    nlohmann_json_dep,
  ] + yams_tracy_deps,
  cpp_args: yams_tracy_args + daemon_testing_cpp_args + (cpp.get_id() == 'msvc' ? ['/wd4100'] : ['-Wno-unused-parameter']),
  include_directories: [
    include_directories('../../include'),
    include_directories('p2p'),
  ],
  install: false,
)

yams_p2p_dep = declare_dependency(
  link_with: yams_p2p_lib,
  include_directories: [include_directories('../../include')],
  dependencies: [
    dependency('yams_core'),
    dependency('yams_memory_sync'),
    dependency('yams_metadata'),
    boost_dep,
    dependency('threads'),
    dependency('OpenSSL'),
    nlohmann_json_dep,
  ],
)

meson.override_dependency('yams_p2p', yams_p2p_dep)

yams_daemon_lib = static_library('yams_daemon',
  [
    'daemon.cpp',
    'daemon_lifecycle.cpp',
    'embedded_service_host.cpp',
    'components/BackgroundTaskManager.cpp',
    'components/CheckpointManager.cpp',
    'components/DaemonMetrics.cpp',
    'components/db_integrity_stamp.cpp',
    'components/db_recovery.cpp',
    'components/db_salvage.cpp',
    'components/MetadataWriteFacade.cpp',
    'components/storage_preflight.cpp',
    'components/reranker_selection.cpp',
    'components/dispatch_utils.cpp',
    'components/RequestDispatcher.cpp',
    'components/grep_result_window.cpp',
    'components/dispatcher/request_dispatcher_plugins.cpp',
    'components/dispatcher/request_dispatcher_models.cpp',
    'components/dispatcher/request_dispatcher_embeddings.cpp',
    'components/dispatcher/request_dispatcher_documents.cpp',
    'components/dispatcher/request_dispatcher_downloads.cpp',
    'components/dispatcher/request_dispatcher_list_grep.cpp',
    'components/dispatcher/request_dispatcher_status.cpp',
    'components/dispatcher/request_dispatcher_search.cpp',
    'components/dispatcher/request_dispatcher_misc.cpp',
    'components/dispatcher/request_dispatcher_session.cpp',
    'components/dispatcher/request_dispatcher_prune.cpp',
    'components/dispatcher/request_dispatcher_collections.cpp',
    'components/dispatcher/request_dispatcher_graph.cpp',
    'components/dispatcher/request_dispatcher_graph_maintenance.cpp',
    'components/LifecycleComponent.cpp',
    'components/RequestExecutor.cpp',
    'components/TopologyManager.cpp',
    'components/LifetimeCounters.cpp',
    'components/TopologyTuner.cpp',
    'components/EmbeddingLifecycleManager.cpp',
    'components/WorkCoordinator.cpp',
    'components/ServiceManager.cpp',
    'components/service_manager/bootstrap_status.cpp',
    'components/service_manager/memory_sync.cpp',
    'components/service_manager/p2p_integration.cpp',
    'components/service_manager/session_watcher.cpp',
    'components/service_manager/grep_trigram.cpp',
    'components/SessionWatcher.cpp',
    'components/GrepTrigramIndexer.cpp',
    'components/service_manager/topology_policy.cpp',
    'components/SearchEngineManager.cpp',
    'components/SearchComponent.cpp',
    'components/GraphComponent.cpp',
    'components/metadata_graph_bridge.cpp',
    'components/PostIngestQueue.cpp',
    'components/post_ingest_nl_graph_builder.cpp',
    'components/embed_job_chunk_planner.cpp',
    'components/IOCoordinator.cpp',
    'components/EmbeddingService.cpp',
    'components/TuningManager.cpp',
    'components/HostPressure.cpp',
    'components/ResourceGovernor.cpp',
    'components/LegacyVectorCleanup.cpp',
    'components/RepairService.cpp',
    'components/sqlite_vacuum.cpp',
    'components/VectorIndexCoordinator.cpp',
    'components/EntityGraphService.cpp',
    'components/gliner_query_extractor.cpp',
    'components/SocketServer.cpp',
    'resource/mock_model_provider.cpp',
    'resource/simeon_model_provider.cpp',
    'resource/abi_entity_extractor_adapter.cpp',
    'resource/plugin_host.cpp',
    'resource/external_plugin_host.cpp',
    'resource/plugin_content_extractor_adapter.cpp',
    'resource/external_entity_provider_adapter.cpp',
#IPC objects are now part of the library
    'ipc/fair_writer.cpp',
    'ipc/request_handler.cpp',
    'ipc/request_handler_streaming.cpp',
    'ipc/streaming_processor.cpp',
    'ipc/retrieval_session.cpp',
    'components/DaemonLifecycleFsm.cpp',
    'components/ServiceManagerFsm.cpp',
    'components/SearchEngineFsm.cpp',
    'components/IngestService.cpp',
    'components/ConfigResolver.cpp',
    'components/VectorSystemManager.cpp',
    'components/DatabaseManager.cpp',
    'components/PluginManager.cpp',
  ],
  cpp_pch: 'pch/daemon_pch.hpp',
  dependencies: [
    dependency('yams_core'),
    dependency('yams_search'),
    dependency('yams_vector'),
    simeon_retrieval_dep,
    dependency('yams_ingest'),
    dependency('yams_extraction'),
    dependency('yams_detection'),
    dependency('yams_api'),
    dependency('yams_memory_sync'),
    yams_p2p_dep,
    dependency('yams_downloader'),
    dependency('yams_repair'),
    dependency('yams_app_services'),
    dependency('yams_config'),
    dependency('yams_metadata'),
    dependency('yams_topology'),
    dependency('yams_tune_advisor'),
    yams_daemon_client_dep,
    yams_onnx_resource_dep,
    yams_plugin_runtime_dep,
    yams_write_coordinator_dep,
#Direct Boost dependency required because daemon sources
#various IPC components) include boost / asio headers directly.Relying on the
#daemon_client 's transitive usage isn' t sufficient for include paths at compile time.
    boost_dep,
    dependency('spdlog'),
    dependency('threads'),
    dependency('libcurl', required: false),
    dependency('OpenSSL'),
    dependency('zlib'),
    nlohmann_json_dep,
    protobuf_dep,
    version_generated_dep,
  ] + yams_tracy_deps + daemon_platform_deps,
  cpp_args: yams_tracy_args + daemon_testing_cpp_args + (cpp.get_id() == 'msvc' ? ['/wd4100'] : ['-Wno-unused-parameter']),
  include_directories: [
    include_directories('../../include'),
    include_directories('.'),
    generated_inc,
  ],
  install: false,
)

yams_daemon_dep = declare_dependency(
  link_with: yams_daemon_lib,
  include_directories: [include_directories('../../include'), generated_inc],
  dependencies: [yams_daemon_client_dep, version_generated_dep, dependency('yams_memory_sync'),
                 yams_p2p_dep, dependency('yams_tune_advisor')] +
                daemon_platform_deps,
)

meson.override_dependency('yams_daemon', yams_daemon_dep)

#Optional embedded / in - process daemon client transport.Keep this out of
#yams_daemon_client so CLI / MCP socket clients do not pull the full daemon.
yams_daemon_client_embedded_lib = static_library('yams_daemon_client_embedded',
  [
    'client/in_process_transport.cpp',
    'client/cli_daemon_plan.cpp',
  ],
  dependencies: [
    yams_daemon_client_dep,
    yams_daemon_dep,
    boost_dep,
    dependency('spdlog'),
  ] + yams_tracy_deps,
  include_directories: [include_directories('../../include'), include_directories('.')],
  cpp_args: yams_tracy_args,
  install: false,
)

yams_daemon_client_embedded_dep = declare_dependency(
  link_with: yams_daemon_client_embedded_lib,
  include_directories: [include_directories('../../include'), include_directories('.')],
  dependencies: [yams_daemon_client_dep, yams_daemon_dep],
)

meson.override_dependency('yams_daemon_client_embedded', yams_daemon_client_embedded_dep)

#Set platform - specific rpath for daemon
#macOS uses @executable_path, Linux uses $ORIGIN
if host_machine.system() == 'darwin'
  daemon_install_rpath = '@executable_path/../' + get_option('libdir') / 'yams'
else
  daemon_install_rpath = '$ORIGIN/../' + get_option('libdir') / 'yams'
endif

yams_daemon_exe = executable('yams-daemon',
  ['daemon_main.cpp'] + (yams_tracy_enabled ? ['tracy_memory_hooks.cpp'] : []),
  dependencies: [
    yams_daemon_dep,
    cli11_dep,
    dependency('spdlog'),
    boost_dep,
    dependency('OpenSSL'),
    dependency('threads'),
    dependency('zlib'),
    dependency('nlohmann_json'),
    dependency('yams_config'),
    protobuf_dep,
    dependency('libcurl', required: false),
  ] + yams_tracy_deps,
  cpp_args: yams_tracy_args,
  install: true,
  install_dir: get_option('bindir'),
  install_rpath: daemon_install_rpath,
)

if host_machine.system() == 'linux'
  # Per-user daemon: a systemd user unit plus the user preset that enables it.
  install_data('../../packaging/systemd/yams-daemon.service',
    install_dir: join_paths(get_option('prefix'), 'lib', 'systemd', 'user'),
    install_tag: 'runtime',
  )
  install_data('../../packaging/systemd/80-yams.preset',
    install_dir: join_paths(get_option('prefix'), 'lib', 'systemd', 'user-preset'),
    install_tag: 'runtime',
  )
endif

#-- - Windows : Copy runtime DLLs next to the daemon executable -- -
#Use install : true so DLLs are included in meson install output for MSI packaging
if host_machine.system() == 'windows' and windows_runtime_dlls.length() > 0
  daemon_build_dir = meson.current_build_dir()
  
  foreach dll_info : windows_runtime_dlls
    dll_name = dll_info[0]
    dll_src = dll_info[1]
    fs.copyfile(dll_src, dll_name, install: true, install_dir: get_option('bindir'), install_tag: 'runtime')
  endforeach
endif
