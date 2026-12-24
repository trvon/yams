#!/usr/bin/env bash
# Run a TSan test binary repeatedly at background priority and fail on race reports only.
#
# A race shows up when threads interleave in an unusual order. Copies that compete for the slow
# cores reach orders that one run at full speed does not; one slowed copy alone is not enough.
# Timeouts and failed assertions are expected on a starved process: they are counted, not fatal.
# The regular TSan lane judges those.

set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
RUNS=12
JOBS=4
RUN_TIMEOUT=300

usage() {
	cat <<'USAGE'
Usage: race-soak.sh [--runs N] [--jobs N] [--timeout SECONDS] BINARY [CATCH2 ARGS...]

  scripts/local-ci/race-soak.sh \
    build/prepush-tsan/tests/integration/daemon/yams_daemon_shutdown_tests_catch2 '[race]'

Exit codes: 0 no reports, 1 race reported, 2 usage, 3 no run completed a test (nothing was checked).
USAGE
}

while [ "$#" -gt 0 ]; do
	case "$1" in
	--runs) RUNS="${2:?}"; shift 2 ;;
	--jobs) JOBS="${2:?}"; shift 2 ;;
	--timeout) RUN_TIMEOUT="${2:?}"; shift 2 ;;
	-h | --help) usage; exit 0 ;;
	-*) usage >&2; exit 2 ;;
	*) break ;;
	esac
done
if [ "$#" -eq 0 ] || [ ! -x "$1" ]; then
	usage >&2
	exit 2
fi
# grep -c reads everything, so pipefail cannot see a closed pipe.
if [ "$(nm "$1" 2>/dev/null | grep -c '__tsan_')" -eq 0 ]; then
	echo "not a ThreadSanitizer build: $1" >&2
	exit 2
fi

background=(nice -n 19)
if command -v taskpolicy >/dev/null 2>&1; then
	background=(taskpolicy -b nice -n 19)
fi

logs="$(mktemp -d "${TMPDIR:-/tmp}/yams-race-soak.XXXXXX")"
export TSAN_OPTIONS="suppressions=${REPO_ROOT}/tsan.suppressions:second_deadlock_stack=1:history_size=7:exitcode=66:log_path=${logs}/race"
export YAMS_TESTING=1 YAMS_TEST_SAFE_SINGLE_INSTANCE=1 YAMS_DISABLE_VECTORS=1
export YAMS_DISABLE_SESSION_WATCHER=1

soak_one() {
	local rc=0
	"${background[@]}" perl -e 'alarm shift; exec @ARGV or exit 127' "${RUN_TIMEOUT}" "${@:2}" \
		>"${logs}/run-$1.log" 2>&1 || rc=$?
	echo "${rc}" >"${logs}/run-$1.rc"
}

run=0
while [ "${run}" -lt "${RUNS}" ]; do
	for _ in $(seq "${JOBS}"); do
		[ "${run}" -lt "${RUNS}" ] || break
		run=$((run + 1))
		soak_one "${run}" "$@" &
	done
	wait
	reports="$(find "${logs}" -name 'race.*' -size +0 | wc -l | tr -d ' ')"
	printf 'run %s/%s reports=%s\n' "${run}" "${RUNS}" "${reports}"
done
passed="$(cat "${logs}"/run-*.rc | grep -cx 0 || true)"
failed=$((RUNS - passed))
ran="$(grep -lE '^(All tests passed|test cases:)' "${logs}"/run-*.log | wc -l | tr -d ' ' || true)"

echo "passed=${passed} failed=${failed} logs=${logs}"
if [ "${reports}" -gt 0 ]; then
	echo "Races:" >&2
	find "${logs}" -name 'race.*' -exec cat {} + | grep '^SUMMARY:' | sort | uniq -c | sort -rn >&2
	exit 1
fi
if [ "${ran}" -eq 0 ]; then
	echo "no run finished a test; see ${logs}" >&2
	exit 3
fi
