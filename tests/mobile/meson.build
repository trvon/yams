mobile_test_srcs = files(
  'mobile_abi_smoke_test.cpp',
)

mobile_dep = dependency('yams_mobile', required: get_option('enable-mobile-bindings'))

if mobile_dep.found() and catch2_dep.found() and catch2_main_dep.found()
  mobile_test_deps = [dependency('yams_tune_advisor_testing'), catch2_dep, catch2_main_dep,
                      mobile_dep, dependency('nlohmann_json'),
                      dependency('yams_memory_sync'), dependency('yams_storage_engine'),
                      dependency('yams_daemon'), dependency('spdlog'), boost_dep]

  mobile_test = executable('catch2_mobile_abi', mobile_test_srcs,
    include_directories: incs,
    dependencies: mobile_test_deps,
    cpp_args: test_cpp_noerror_args + ['-DYAMS_TESTING=1'],
    install: false,
  )

  test('mobile_abi_smoke', mobile_test,
    suite: ['mobile', 'abi'],
    timeout: 1200,
  )

  mobile_export_test = executable('catch2_mobile_export_document',
    files('../unit/api/mobile_export_document_catch2_test.cpp'),
    include_directories: incs,
    dependencies: [catch2_dep, catch2_main_dep, mobile_dep],
    cpp_args: test_cpp_noerror_args + ['-DYAMS_TESTING=1'],
    install: false,
  )

  test('mobile_export_document', mobile_export_test,
    suite: ['mobile', 'abi', 'unit', 'api'],
    timeout: 180,
  )

  mobile_sync_e2e_test = executable('catch2_mobile_sync_e2e',
    files(
      'mobile_sync_e2e_test.cpp',
      '../../src/mobile/mobile_sync.cpp',
    ),
    include_directories: incs,
    dependencies: [
      catch2_dep, catch2_main_dep,
      mobile_dep,
      dependency('yams_core'),
      dependency('yams_crypto'),
      dependency('yams_api'),
      dependency('yams_metadata'),
      dependency('yams_storage_engine'),
      dependency('yams_memory_sync'),
      dependency('yams_p2p'),
      dependency('yams_daemon'),
      dependency('openssl', modules: ['crypto']),
      dependency('nlohmann_json'),
      dependency('spdlog'),
      boost_dep,
    ],
    cpp_args: test_cpp_noerror_args + ['-DYAMS_TESTING=1'],
    install: false,
  )

  test('mobile_sync_e2e', mobile_sync_e2e_test,
    suite: ['mobile', 'sync', 'p2p', 'e2e'],
    timeout: 180,
  )
else
  message('Catch2 or yams_mobile dependency not found; skipping mobile ABI smoke tests.')
endif
