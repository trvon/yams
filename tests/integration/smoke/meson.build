# Integration smoke tests split into isolated, parallelizable binaries (Catch2-based)

smoke_storage_cli_srcs = []
if tests_has_cli11
  smoke_storage_cli_srcs += files('cli_config_smoke_catch2_test.cpp')
else
  message('CLI11 not detected; skipping cli_config_smoke from integration smoke suite.')
endif

smoke_storage_cli_srcs += files(
  'cli_transport_fallback_smoke_catch2_test.cpp',
  'smoke_link_catch2_test.cpp',
  'storage_compression_policy_builder_smoke_catch2_test.cpp',
  'storage_compression_smoke_catch2_test.cpp',
)

smoke_sandbox_ux_srcs = files(
  'add_command_sandbox_smoke_catch2_test.cpp',
  'daemon_embedded_streaming_smoke_catch2_test.cpp',
  'graph_command_sandbox_smoke_catch2_test.cpp',
  'search_graph_ux_smoke_catch2_test.cpp',
)

dbg = (get_option('buildtype') == 'debug')
if (get_option('enable-integration-tests') or dbg) and catch2_dep.found()
  smoke_common_deps = [catch2_dep, test_deps, dependency('yams_daemon_client_embedded')]
  smoke_common_cpp_args = ['-DYAMS_TESTING=1', _test_timeout_cpp_arg]
  smoke_main_lib = static_library('yams_smoke_test_main',
    files('test_main_smoke_catch2.cpp'),
    include_directories: incs,
    dependencies: [catch2_dep, test_deps],
    cpp_args: smoke_common_cpp_args,
    install: false,
  )
  smoke_main_objs = smoke_main_lib.extract_all_objects(recursive: false)
  smoke_common_env = {
    'YAMS_TEST_SAFE_SINGLE_INSTANCE': '1',
    'YAMS_DISABLE_VECTORS': '1',
    'TSAN_OPTIONS': _test_tsan_options,
    'MESON_BUILD_ROOT': meson.project_build_root(),
  }
  smoke_common_suites = ['catch2', 'integration', 'isolated', 'smoke', 'concurrency']

  # The CLI/daemon subprocess cases locate the built binaries through MESON_BUILD_ROOT and SKIP
  # without it, so the env must carry it and the binaries must be built before the test runs.
  smoke_test_depends = []
  if is_variable('yams_cli_exe')
    smoke_test_depends += [yams_cli_exe]
  endif
  if is_variable('yams_daemon_exe')
    smoke_test_depends += [yams_daemon_exe]
  endif

  smoke_storage_cli_exe = executable('yams_smoke_storage_cli_tests',
    smoke_storage_cli_srcs,
    objects: smoke_main_objs,
    include_directories: incs,
    dependencies: smoke_common_deps,
    cpp_args: smoke_common_cpp_args,
    install: false,
  )

  test('integration_smoke_storage_cli', smoke_storage_cli_exe,
    suite: smoke_common_suites,
    env: smoke_common_env,
    depends: smoke_test_depends,
    is_parallel: true,
    timeout: 180 * _test_timeout_scale,
  )

  smoke_sandbox_ux_exe = executable('yams_smoke_sandbox_ux_tests',
    smoke_sandbox_ux_srcs,
    objects: smoke_main_objs,
    include_directories: incs,
    dependencies: smoke_common_deps,
    cpp_args: smoke_common_cpp_args,
    install: false,
  )

  test('integration_smoke_sandbox_ux', smoke_sandbox_ux_exe,
    suite: smoke_common_suites,
    env: smoke_common_env,
    depends: smoke_test_depends,
    is_parallel: true,
    timeout: 180 * _test_timeout_scale,
  )

  if tests_has_cli
    smoke_mcp_doctor_args = []
    if _test_thread_sanitizer
      smoke_mcp_doctor_args += ['~[mcpdocopsfixture]']
    endif

    smoke_mcp_doctor_exe = executable('yams_smoke_mcp_doctor_tests',
      files('mcp_doctor_positive_smoke_catch2_test.cpp'),
      objects: smoke_main_objs,
      include_directories: incs,
      dependencies: smoke_common_deps,
      cpp_args: smoke_common_cpp_args,
      install: false,
    )

    test('integration_smoke_mcp_doctor', smoke_mcp_doctor_exe,
      suite: smoke_common_suites,
      args: smoke_mcp_doctor_args,
      env: smoke_common_env,
      depends: smoke_test_depends,
      is_parallel: true,
      timeout: 240 * _test_timeout_scale,
    )

    # Both cases in yams_smoke_daemon_cli_tests SKIP unconditionally on Windows
    # (Unix-only subprocess signal & POSIX shell start/status checks); Catch2 v3
    # exits non-zero when every selected case skips, so declare only on POSIX.
    if host_machine.system() != 'windows'
      smoke_daemon_cli_exe = executable('yams_smoke_daemon_cli_tests',
        files(
          'cli_subprocess_segfault_regression_smoke_catch2_test.cpp',
          'daemon_cli_start_status_regression_smoke_catch2_test.cpp',
        ),
        objects: smoke_main_objs,
        include_directories: incs,
        dependencies: smoke_common_deps,
        cpp_args: smoke_common_cpp_args,
        install: false,
      )

      test('integration_smoke_daemon_cli', smoke_daemon_cli_exe,
        suite: smoke_common_suites,
        env: smoke_common_env,
        depends: smoke_test_depends,
        is_parallel: true,
        timeout: 300 * _test_timeout_scale,
      )
    endif

    smoke_daemon_pipeline_exe = executable('yams_smoke_daemon_pipeline_tests',
      files(
        'daemon_embeddings_regression_smoke_catch2_test.cpp',
        'daemon_ingestion_reliability_smoke_catch2_test.cpp',
        'pdf_search_smoke_catch2_test.cpp',
      ),
      objects: smoke_main_objs,
      include_directories: incs,
      dependencies: smoke_common_deps,
      cpp_args: smoke_common_cpp_args,
      install: false,
    )

    test('integration_smoke_daemon_pipeline', smoke_daemon_pipeline_exe,
      suite: smoke_common_suites,
      env: smoke_common_env,
      depends: smoke_test_depends,
      is_parallel: true,
      timeout: 300 * _test_timeout_scale,
    )
  else
    message('yams_cli dependency unavailable; skipping CLI-driven smoke tests.')
  endif
else
  if not catch2_dep.found()
    message('integration_smoke suite disabled (Catch2 not found).')
  else
    message('integration_smoke suite disabled (enable with -Denable-integration-tests=true).')
  endif
endif
