spdlog_dep = dependency('spdlog', required: true)
threads_dep = dependency('threads')
curl_dep = dependency('libcurl', required: true)
openssl_dep = dependency('openssl', modules: ['crypto'], required: true)
sqlite_dep = dependency('sqlite3', required: true)
openssl_dep = dependency('openssl', modules: ['crypto'], required: true)
json_dep = dependency('nlohmann_json', required: true)
boost_dep = dependency('boost', required: true)
yams_core = dependency('yams_core', required: false)
yams_crypto = dependency('yams_crypto', required: false)
yams_compression = dependency('yams_compression', required: false)
yams_manifest = dependency('yams_manifest', required: false)
yams_config = dependency('yams_config', required: true)

storage_testing_cpp_args = []
if get_option('build-tests') or (get_option('buildtype') == 'debug' and not get_option('build-fuzzers'))
  storage_testing_cpp_args += ['-DYAMS_TESTING=1']
endif

cc = meson.get_compiler('cpp')
dl_dep = cc.find_library('dl', required: host_machine.system() == 'linux')
apple_security_deps = []
if host_machine.system() == 'darwin'
  apple_security_deps += dependency('appleframeworks', modules: ['Security', 'CoreFoundation'])
endif

yams_storage_engine = static_library('yams_storage_engine',
  [
    'storage_engine.cpp',
    'compressed_storage_engine.cpp',
    'storage_backend_factory.cpp',
    'storage_backend_engine_adapter.cpp',
    'storage_runtime_resolver.cpp',
    'url_backend.cpp',
    's3_signer.cpp',
    'sealed_backend.cpp',
    'mailbox_http_backend.cpp',
    'object_storage_plugin_loader.cpp',
    'mailbox_server.cpp',
  ],
  include_directories: include_directories('../../include'),
  dependencies: [
    spdlog_dep,
    threads_dep,
    curl_dep,
    openssl_dep,
    json_dep,
    boost_dep,
    yams_core,
    yams_crypto,
    yams_compression,
    yams_config,
    dl_dep,
  ] + apple_security_deps + yams_tracy_deps,
  cpp_args: storage_testing_cpp_args + yams_tracy_args,
  install: false,
)

yams_reference_counter = static_library('yams_reference_counter',
  [
    'reference_counter.cpp',
    'reference_counter_writer.cpp',
    'reference_db.cpp',
    'garbage_collector.cpp',
    'block_reference_repair.cpp',
  ],
  include_directories: include_directories('../../include'),
  dependencies: [spdlog_dep, threads_dep, yams_core, yams_compression, yams_manifest, sqlite_dep, declare_dependency(link_with: yams_storage_engine)] + yams_tracy_deps,
  cpp_args: storage_testing_cpp_args + yams_tracy_args,
  install: false,
)

yams_storage_engine_dep = declare_dependency(
  link_with: yams_storage_engine,
  include_directories: include_directories('../../include'),
  dependencies: [yams_config, boost_dep, openssl_dep, json_dep],
)
meson.override_dependency('yams_storage_engine', yams_storage_engine_dep)

yams_reference_counter_dep = declare_dependency(
  link_with: yams_reference_counter,
  include_directories: include_directories('../../include'),
  dependencies: [yams_manifest],
)
meson.override_dependency('yams_reference_counter', yams_reference_counter_dep)
