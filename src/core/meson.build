core_inc = include_directories('../../include')

# Isolate version_generated.h to a single TU so post-commit version header updates
# recompile only version_info.cpp instead of every CLI/daemon/MCP translation unit.
yams_core_lib = static_library(
  'yams_core',
  ['version_info.cpp'],
  include_directories: core_inc,
  dependencies: [version_generated_dep],
  install: false,
)

yams_core_dep = declare_dependency(
  include_directories: core_inc,
  link_with: yams_core_lib,
)

# Make available as dependency('yams_core') to other subdirs
meson.override_dependency('yams_core', yams_core_dep)
