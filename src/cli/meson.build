yams_cli_sources = [
  'yams_cli.cpp',
  'command_registry.cpp',
  'session_store.cpp',
  'time_parser.cpp',
  'repo_files.cpp',
  'live_grep.cpp',
  'progress_indicator.cpp',
  'graph_explore_presenter.cpp',
  'graph_helpers.cpp',
  'graph_ingest_support.cpp',
  'graph_query_execution.cpp',
  'graph_query_presenter.cpp',
  'graph_scope_support.cpp',
  'graph_topology_presenter.cpp',
  'graph_topology_support.cpp',
  'vector_db_util.cpp',
  'plugin_util.cpp',
  'doctor_checks.cpp',
  'init_assets.cpp',
  'static_tables.cpp',
  'static_table_selection.cpp',
  'tune_runner.cpp',
  'commands/add_command.cpp',
  'commands/get_command.cpp',
  'commands/restore_command.cpp',
  'commands/cat_command.cpp',
  'commands/init_command.cpp',
  'commands/search_command.cpp',
  'search_runner.cpp',
  'commands/grep_command.cpp',
  'commands/config_command.cpp',
  'commands/auth_command.cpp',
  'commands/delete_command.cpp',
  'commands/list_command.cpp',
  'commands/status_command.cpp',
  'commands/status_command_render.cpp',
  'commands/update_command.cpp',
  'commands/session_command.cpp',
  'commands/completion_command.cpp',
  'commands/repair_command.cpp',
  'commands/model_command.cpp',
  'commands/daemon_command.cpp',
  'commands/daemon_status_render.cpp',
  'commands/pipeline_stage_render.cpp',
  'commands/download_command.cpp',
  'commands/watch_command.cpp',
  'commands/plugin_command.cpp',
  'commands/doctor_command.cpp',
  'commands/doctor/doctor_context.cpp',
  'commands/doctor/checks/db_integrity.cpp',
  'commands/doctor/checks/vec0_check.cpp',
  'commands/doctor/checks/dim_consistency.cpp',
  'commands/doctor/checks/model_check.cpp',
  'commands/doctor/checks/orphan_summary.cpp',
  'commands/doctor/checks/embedding_health.cpp',
  'commands/doctor/checks/storage_blob_check.cpp',
  'commands/doctor/checks/ref_count_check.cpp',
  'commands/doctor/rendering/render.cpp',
  'commands/doctor/rendering/display.cpp',
  'commands/doctor/repairs/vector_fix.cpp',
  'commands/doctor/prune.cpp',
  'commands/doctor/benchmark.cpp',
  'commands/doctor/plugin_trust.cpp',
  'commands/doctor/checks/daemon_check.cpp',
  'commands/doctor/checks/plugin_check.cpp',
  'commands/doctor/repairs/dedupe.cpp',
  'commands/doctor/repairs/db_repair.cpp',
  'commands/graph_command.cpp',
  'commands/diff_command.cpp',
  'commands/tune_command.cpp',
  'commands/p2p_command.cpp',
  'p2p_pair_ux.cpp',
  'commands/grimmory_command.cpp',
  'grimmory_opds.cpp',
]

if get_option('build-mcp-server')
  yams_cli_sources += 'commands/serve_command.cpp'
endif

cli11_dep = cli11_resolved_dep

if not cli11_dep.found()
  if get_option('build-cli')
    message('CLI11 not found; skipping CLI build. Provide -Dcli11-cmake-path=<...>/lib/cmake/CLI11 to enable, or pass -Dbuild-cli=false to silence this message.')
    subdir_done()
  else
    cli11_dep = declare_dependency()
  endif
endif

cli_deps = [
  dependency('yams_api'),
  dependency('yams_app_services'),
  dependency('yams_diff'),
  dependency('yams_vector'),
  dependency('yams_search'),
  dependency('yams_metadata'),
  dependency('yams_detection'),
  dependency('yams_config'),
  dependency('yams_memory_sync'),
  dependency('yams_daemon_client'),
  dependency('yams_daemon_client_embedded'),
  dependency('yams_tune_advisor'),
  dependency('yams_plugin_runtime'),
  dependency('yams_downloader'),
  dependency('yams_plugins_mgmt'),
  dependency('yams_storage_engine'),
  dependency('yams_crypto'),
  dependency('nlohmann_json'),
  dependency('spdlog'),
  dependency('OpenSSL'),
  dependency('sqlite3'),
  version_generated_dep,
  boost_dep,
  cli11_dep,
]

# TUI framework dependencies removed - migrating to Flutter UI

cli_cppargs = []
if get_option('build-mcp-server')
  cli_cppargs += ['-DYAMS_BUILD_MCP_SERVER=1']
endif

# Include both source include dir and builddir for generated headers (version_generated.h)
cli_inc_dirs = [include_directories('../../include'), generated_inc]

yams_cli_lib = static_library('yams_cli',
  yams_cli_sources,
  include_directories: cli_inc_dirs,
  dependencies: cli_deps + yams_tracy_deps,
  cpp_args: cli_cppargs + yams_tracy_args,
  install: false,
)

yams_cli_dep = declare_dependency(
  link_with: yams_cli_lib,
  include_directories: cli_inc_dirs,
  dependencies: cli_deps,
)

meson.override_dependency('yams_cli', yams_cli_dep)

# CLI executable is defined in tools/yams-cli (builds yams-cli and installs a 'yams' symlink)
