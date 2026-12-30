spdlog_dep = dependency('spdlog', required: true)
sqlite_dep = dependency('sqlite3', required: true)
openssl_dep = dependency('openssl', modules: ['crypto'], required: true)
json_dep = dependency('nlohmann_json', required: true)
zstd_dep = dependency('libzstd', required: true)
yams_core = dependency('yams_core', required: false)
yams_config_dep = dependency('yams_config', required: true)
yams_storage_engine_dep = dependency('yams_storage_engine', required: false)

metadata_testing_cpp_args = get_option('build-tests') ? ['-DYAMS_TESTING=1'] : []

yams_metadata = static_library('yams_metadata',
  [
    'database.cpp',
    'connection_pool.cpp',
    'db_lock_telemetry.cpp',
    'migration.cpp',
    'metadata_repository.cpp',
    'metadata_insert_writer.cpp',
    'content_index_writer.cpp',
    'repository/content_batch_ops.cpp',
    'repository/content_ops.cpp',
    'repository/grep_trigram_ops.cpp',
    'repository/document_crud_ops.cpp',
    'repository/document_paths.cpp',
    'repository/document_query_filters.cpp',
    'repository/document_status_ops.cpp',
    'repository/history_ops.cpp',
    'repository/metadata_kv_ops.cpp',
    'repository/metadata_value_count_ops.cpp',
    'repository/metadata_write_helpers.cpp',
    'repository/relationship_ops.cpp',
    'repository/path_tree_ops.cpp',
    'repository/path_tree_write.cpp',
    'repository/search_ops.cpp',
    'repository/search_query_helpers.cpp',
    'repository/snapshot_ops.cpp',
    'query_helpers.cpp',
    'kg_relation_summary.cpp',
    'kg_topology_analysis.cpp',
    'knowledge_graph_store_sqlite.cpp',
    'kg_write_buffer.cpp',
    'path_tree_repair.cpp',
    'path_utils.cpp',
    'tree_builder.cpp',
    'tree_differ.cpp',
    'versioning_util.cpp',
  ],
  include_directories: include_directories('../../include'),
  cpp_pch: 'pch/metadata_pch.hpp',
  dependencies: [spdlog_dep, sqlite_dep, openssl_dep, json_dep, zstd_dep, yams_core, yams_config_dep, yams_storage_engine_dep] + yams_tracy_deps,
  cpp_args: metadata_testing_cpp_args + yams_tracy_args,
  install: false,
)

yams_metadata_dep = declare_dependency(
  link_with: yams_metadata,
  include_directories: include_directories('../../include'),
  dependencies: [sqlite_dep, json_dep, zstd_dep, yams_config_dep],
)
meson.override_dependency('yams_metadata', yams_metadata_dep)
