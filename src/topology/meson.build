nlohmann_json_dep = dependency('nlohmann_json', required: true)
spdlog_dep = dependency('spdlog', required: true)
yams_core = dependency('yams_core', required: true)
yams_metadata = dependency('yams_metadata', required: true)
yams_vector = dependency('yams_vector', required: true)
yams_compression = dependency('yams_compression', required: true)
yams_crypto = dependency('yams_crypto', required: true)

yams_topology = static_library('yams_topology',
  [
    'topology_alternate_engines.cpp',
    'topology_baseline.cpp',
    'topology_codec.cpp',
    'protected_relation_cover.cpp',
    'topology_factory.cpp',
    'topology_input_extractor.cpp',
    'topology_member_order.cpp',
    'topology_metadata_store.cpp',
    'topology_representatives.cpp',
    'topology_route_fit.cpp',
    'topology_route_fit_stage.cpp',
    'topology_sgc.cpp',
  ],
  cpp_pch: 'pch/topology_pch.hpp',
  include_directories: include_directories('../../include'),
  dependencies: [nlohmann_json_dep, spdlog_dep, yams_core, yams_metadata, yams_vector, yams_compression, yams_crypto, simeon_retrieval_dep] + yams_tracy_deps,
  cpp_args: yams_tracy_args,
  install: false,
)

yams_topology_dep = declare_dependency(
  link_with: yams_topology,
  include_directories: include_directories('../../include'),
  dependencies: [nlohmann_json_dep, spdlog_dep, yams_core, yams_metadata, yams_vector, yams_compression, yams_crypto, simeon_retrieval_dep],
)

meson.override_dependency('yams_topology', yams_topology_dep)
