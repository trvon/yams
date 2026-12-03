yams_core_dep = dependency('yams_core')

yams_diff_inc = include_directories('../../include')

yams_diff_lib = static_library('yams_diff',
  'unified_diff.cpp',
  include_directories: yams_diff_inc,
  dependencies: [yams_core_dep],
  cpp_args: wasi_cpp_args,
  install: false,
)

yams_diff_dep = declare_dependency(
  link_with: yams_diff_lib,
  include_directories: yams_diff_inc,
  dependencies: [yams_core_dep],
)

meson.override_dependency('yams_diff', yams_diff_dep)
