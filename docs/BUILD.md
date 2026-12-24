# Build YAMS

YAMS uses Meson as its canonical build graph. The setup scripts detect the host
toolchain, resolve dependencies with Conan, and configure the build directory.

## Requirements

- C++20 compiler: GCC 11+, Clang 14+, or MSVC 2022+. See [C++ standard](#c-standard)
- Python 3.10+
- Meson, Ninja, CMake 3.23+, and Conan 2
- `pkg-config` on Linux and macOS

## Linux and macOS

```bash
./setup.sh Release
meson compile -C build/release
```

For a development build with tests:

```bash
./setup.sh Debug --with-tests
meson compile -C build/debug -j4
meson test -C build/debug --print-errorlogs
```

Use the build directory printed by `setup.sh`; existing local trees may use
`builddir` instead of `build/debug`.

## Windows

Run from a Visual Studio 2022 developer shell:

```powershell
./setup.ps1 Release
meson compile -C build/release
```

## C++ standard

C++20 is the minimum: code must compile as C++20. On Linux and macOS
`setup.sh` builds as C++23 when the compiler supports it. Windows builds as
C++20.

```bash
scripts/cppstd.sh clang++              # print the standard chosen for a compiler
YAMS_CPPSTD=20 ./setup.sh Debug        # choose it yourself
```

The setup scripts, Conan profiles, Dockerfiles and CI read `YAMS_CPPSTD` or
`scripts/cppstd.sh`. Do not set a standard anywhere else.

## Offline builds

```bash
./setup.sh Release --offline
```

This requires all Conan packages and Meson wraps to exist locally. To prefer
system dependencies:

```bash
YAMS_USE_SYSTEM_DEPS=true ./setup.sh Release --system-deps
```

## Common options

```bash
meson configure build/release
meson configure build/release -Dbuild-tests=true
meson compile -C build/release
meson install -C build/release
```

Run `./setup.sh --help`, `./setup.ps1 -?`, and inspect
[`meson_options.txt`](https://github.com/trvon/yams/blob/main/meson_options.txt) for the current option set.

## Local quality gate

```bash
git config core.hooksPath .githooks
YAMS_PREPUSH_GATE_SELF_TEST=1 git push   # prove the hook wiring without the full gate
```

The default pre-push hook runs the blocking gate for the host: an ASan+UBSan
build and a TSan build, each with the unit and integration tests. Coverage is
explicit:

```bash
YAMS_PREPUSH_COVERAGE=1 git push
```

## Safety checks

| Check | Runs | On a finding |
|-------|------|--------------|
| Dangling references (`-Wdangling`) | every Clang build | build fails |
| Lock use (`-Wthread-safety`) | macOS builds | build fails |
| New unsafe buffer access | macOS ASan lane | lane fails |
| Lifetime (`-Wlifetime-safety`) | by hand, Clang 23+ | report only |
| ASan+UBSan, TSan | pre-push gate | gate fails |
| Slowed, repeated TSan runs | by hand | script fails on races only |

```bash
scripts/check_compile_safety.py --build-dir build/debug
scripts/check_compile_safety.py --build-dir build/debug --update
scripts/check_compile_safety.py --build-dir build/debug --lifetime /path/to/clang++
scripts/local-ci/race-soak.sh \
  build/prepush-tsan/tests/integration/daemon/yams_daemon_shutdown_tests_catch2 '[race]'
```

`--update` rewrites `scripts/compile_safety_baseline.json`. Use it after
removing findings or upgrading the compiler, never to admit a new one.

## Troubleshooting

- Reconfigure after changing compilers or dependency profiles.
- Do not run concurrent Meson compiles against the same build directory.
- If Conan supplies a local Meson wrapper, use the wrapper printed by setup.
- Use `meson test -C <build-dir> --print-errorlogs` for failing tests.
- Use `./setup.sh Debug --offline --with-tests` to validate against the local
  dependency cache.
