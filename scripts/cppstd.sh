#!/usr/bin/env bash
# SPDX-License-Identifier: GPL-3.0-or-later
# Print the C++ standard to build with: 20 or 23.
#
#   scripts/cppstd.sh [compiler]
#
# This is the only place that chooses. setup.sh, the package scripts and CI pass the result to
# Conan (the profiles read YAMS_CPPSTD) and to Meson (-Dcpp_std). C++20 is the minimum, enforced
# by conanfile.py. C++23 is used when the compiler and its standard library pass the probe.
# YAMS_CPPSTD=20|23 overrides the choice.
set -euo pipefail

requested="${YAMS_CPPSTD:-}"
case "${requested#c++}" in
20 | 23)
	echo "${requested#c++}"
	exit 0
	;;
"") ;;
*)
	echo "Unknown C++ standard: ${requested}. Expected 20 or 23." >&2
	exit 1
	;;
esac

# CXX may carry a launcher ("ccache clang++").
read -ra compiler <<<"${1:-${CXX:-c++}}"
if ! command -v "${compiler[0]}" >/dev/null 2>&1; then
	echo "Compiler not found: ${compiler[0]}" >&2
	exit 1
fi
if "${compiler[@]}" -std=c++23 -fsyntax-only -x c++ - >/dev/null 2>&1 <<'EOF'; then
#include <vector>
#if __cplusplus < 202302L || !defined(__cpp_lib_constexpr_vector)
#error "no C++23 with constexpr containers"
#endif
EOF
	echo 23
else
	echo 20
fi
