#!/usr/bin/env bash
# yams/scripts/local-ci/pre-push-ci-gate.sh
#
# Blocking pre-push CI gate. Runs host sanitizer builds (ASan+UBSan and TSan)
# before push proceeds. Use --self-test to prove dispatch/host wiring without
# running the expensive build/test work.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/../.." && pwd)"
LOG_ROOT_DEFAULT="${REPO_ROOT}/build/local-ci/pre-push-ci-gate"

LOG_ROOT="${LOG_ROOT_DEFAULT}"
SELF_TEST=0
DRY_RUN=0
FAST_MODE=0
ASAN_ONLY=0
TSAN_ONLY=0
ROOM_BASE_REF="${YAMS_PREPUSH_ROOM_BASE:-}"
RUN_TAG="$(date -u +%Y%m%dT%H%M%SZ)-$$"

usage() {
	cat <<'USAGE'
Usage: pre-push-ci-gate.sh [options]

Runs the blocking pre-push CI gate on the native host lane (macOS or Linux).
In --fast mode (default via .githooks/pre-push):
  1. Diff-scoped `room review` blast-radius compilation (when `room` + compile_commands.json exist).
  2. Fast Python CI/tooling unit tests.
  3. Optional `meson test --no-rebuild --suite sanitizer-core` (YAMS_PREPUSH_RUN_TESTS=1).
  4. Optional `room bench --compare <baseline> --fail-on-regression` (YAMS_PREPUSH_BENCH_CMD + YAMS_PREPUSH_BENCH_BASELINE).

In full mode (default here, or YAMS_PREPUSH_MODE=full via .githooks/pre-push):
  1. Native ASan+UBSan Debug build + unit/integration tests.
  2. Native TSan Debug build + unit/integration tests.
Other hosts fail closed.

Options:
  --fast             Run the fast room-backed push gate instead of full ASan+TSan rebuilds.
  --room-base REF    Git base ref for `room review` in --fast mode (default: origin/experimental or HEAD~1).
  --self-test        Verify gate dispatch without expensive builds.
  --dry-run          Print commands without executing them.
  --asan-only        Run only the ASan+UBSan host lane (full mode).
  --tsan-only        Run only the TSan host lane (full mode).
  --log-root DIR     Log directory (default: build/local-ci/pre-push-ci-gate)
  -h, --help         Show this help
USAGE
}

log() { printf '\033[1;34m[pre-push-ci]\033[0m %s\n' "$*"; }
ok() { printf '\033[1;32m[ ok ]\033[0m %s\n' "$*"; }
fail() { printf '\033[1;31m[fail]\033[0m %s\n' "$*" >&2; }

while [ "$#" -gt 0 ]; do
	case "$1" in
	--fast)
		FAST_MODE=1
		shift
		;;
	--room-base)
		ROOM_BASE_REF="${2:-}"
		shift 2
		;;
	--self-test)
		SELF_TEST=1
		shift
		;;
	--dry-run)
		DRY_RUN=1
		shift
		;;
	--asan-only)
		ASAN_ONLY=1
		shift
		;;
	--tsan-only)
		TSAN_ONLY=1
		shift
		;;
	--log-root)
		LOG_ROOT="${2:-}"
		shift 2
		;;
	-h | --help)
		usage
		exit 0
		;;
	*)
		fail "unknown argument: $1"
		usage
		exit 2
		;;
	esac
done

if [ "${ASAN_ONLY}" -eq 1 ] && [ "${TSAN_ONLY}" -eq 1 ]; then
	fail "--asan-only and --tsan-only are mutually exclusive"
	exit 2
fi

mkdir -p "${LOG_ROOT}"
SUMMARY="${LOG_ROOT}/summary-${RUN_TAG}.md"
: >"${SUMMARY}"
FAILURES=()

record_summary() { printf '%s\n' "$*" >>"${SUMMARY}"; }

run_step() {
	local name="$1"
	shift
	local log_file="${LOG_ROOT}/${RUN_TAG}-${name//[^A-Za-z0-9_.-]/_}.log"
	log "${name}"
	record_summary "## ${name}"
	record_summary ""
	record_summary '```sh'
	printf '%q ' "$@" >>"${SUMMARY}"
	record_summary ""
	record_summary '```'
	if [ "${DRY_RUN}" -eq 1 ]; then
		echo "DRY-RUN: $*" | tee "${log_file}"
		record_summary "- Result: dry-run"
		record_summary "- Log: ${log_file#"${REPO_ROOT}"/}"
		record_summary ""
		return 0
	fi
	set +e
	"$@" > >(tee "${log_file}") 2> >(tee -a "${log_file}" >&2)
	local rc=$?
	set -e
	if [ "${rc}" -eq 0 ]; then
		ok "${name}"
		record_summary "- Result: pass"
	elif [ "${rc}" -eq 77 ]; then
		fail "${name} infra-retry (${rc}); log: ${log_file}"
		record_summary "- Result: infra-retry (transient network failure)"
		FAILURES+=("${name} infra-retry (${rc})")
	else
		fail "${name} failed (${rc}); log: ${log_file}"
		record_summary "- Result: fail (${rc})"
		FAILURES+=("${name} (${rc})")
	fi
	record_summary "- Log: ${log_file#"${REPO_ROOT}"/}"
	record_summary ""
}

record_summary "# YAMS pre-push CI gate"
record_summary ""
record_summary "- Started: ${RUN_TAG}"
record_summary "- Host: $(uname -s)/$(uname -m)"
record_summary "- Mode: $([ "${FAST_MODE}" -eq 1 ] && echo fast || echo full)"
record_summary "- Self-test: ${SELF_TEST}"
record_summary ""

resolve_compile_db() {
	if [ -n "${YAMS_ROOM_COMPILE_DB:-}" ] && [ -f "${YAMS_ROOM_COMPILE_DB}" ]; then
		printf '%s\n' "${YAMS_ROOM_COMPILE_DB}"
		return 0
	fi
	# Pick the newest compile_commands.json across build dirs (matching room's own auto-discovery)
	# so a stale build/debug never shadows a freshly reconfigured build dir.
	local best=""
	for candidate in \
		"${REPO_ROOT}/compile_commands.json" \
		"${REPO_ROOT}"/build/*/compile_commands.json; do
		if [ -f "${candidate}" ]; then
			if [ -z "${best}" ] || [ "${candidate}" -nt "${best}" ]; then
				best="${candidate}"
			fi
		fi
	done
	if [ -n "${best}" ]; then
		printf '%s\n' "${best}"
		return 0
	fi
	return 1
}

resolve_room_base_ref() {
	if [ -n "${ROOM_BASE_REF}" ]; then
		printf '%s\n' "${ROOM_BASE_REF}"
		return 0
	fi
	for candidate in origin/experimental origin/main HEAD~1; do
		if git -C "${REPO_ROOT}" rev-parse --verify --quiet "${candidate}" >/dev/null 2>&1; then
			printf '%s\n' "${candidate}"
			return 0
		fi
	done
	printf 'HEAD\n'
}

if [ "${FAST_MODE}" -eq 1 ]; then
	if [ "${SELF_TEST}" -eq 1 ]; then
		run_step "fast-gate-self-test" bash -lc "command -v python3 >/dev/null && echo 'fast room pre-push gate wired'"
	else
		if command -v room >/dev/null 2>&1; then
			if compile_db="$(resolve_compile_db)"; then
				base_ref="$(resolve_room_base_ref)"
				room_cert="/tmp/yams-prepush-room-${RUN_TAG}.json"
				room_md="/tmp/yams-prepush-room-${RUN_TAG}.md"
				run_step "room-review" room review \
					--json \
					--compile-commands "${compile_db}" \
					--git-ref "${base_ref}" \
					--tracked-only \
					--exclude-path tools/fuzzing \
					--cert "${room_cert}" \
					--summary "${room_md}"
			else
				log "no compile_commands.json found; skipping room review (run ./setup.sh Debug to enable)"
			fi
		else
			log "room not found on PATH; skipping room review"
		fi

		run_step "python-ci-script-tests" bash -lc "
			set -euo pipefail
			cd '${REPO_ROOT}'
			python3 tests/scripts/test_resolve_suite_targets.py -v
			python3 tests/scripts/test_render_coverage_summary.py -v
			python3 tests/scripts/test_extract_release_notes.py -v
			python3 tests/scripts/test_rerun_failed_tests.py -v
			python3 tests/scripts/test_package_upgrade_validation.py -v
		"

		if [ "${YAMS_PREPUSH_RUN_TESTS:-0}" = "1" ]; then
			test_bd="${YAMS_PREPUSH_BUILD_DIR:-}"
			if [ -z "${test_bd}" ]; then
				for cand in build/debug build/prepush-tsan; do
					if [ -f "${REPO_ROOT}/${cand}/build.ninja" ]; then
						test_bd="${cand}"
						break
					fi
				done
			fi
			if [ -n "${test_bd}" ]; then
				run_step "fast-sanitizer-core-tests" meson test -C "${REPO_ROOT}/${test_bd}" --no-rebuild --suite sanitizer-core --print-errorlogs --timeout-multiplier 2
			else
				log "YAMS_PREPUSH_RUN_TESTS=1 set, but no local debug build dir found; skipping"
			fi
		fi

		if [ -n "${YAMS_PREPUSH_BENCH_CMD:-}" ] && [ -n "${YAMS_PREPUSH_BENCH_BASELINE:-}" ]; then
			if command -v room >/dev/null 2>&1; then
				bench_cert="/tmp/yams-prepush-bench-${RUN_TAG}.json"
				bench_md="/tmp/yams-prepush-bench-${RUN_TAG}.md"
				# shellcheck disable=SC2206
				bench_cmd=(${YAMS_PREPUSH_BENCH_CMD})
				run_step "room-bench-gate" room bench \
					--json \
					--compare "${YAMS_PREPUSH_BENCH_BASELINE}" \
					--fail-on-regression \
					--cert "${bench_cert}" \
					--summary "${bench_md}" \
					-- "${bench_cmd[@]}"
			else
				fail "YAMS_PREPUSH_BENCH_CMD set but room is not on PATH"
				FAILURES+=("room-bench-unavailable (1)")
			fi
		fi
	fi

	if [ "${#FAILURES[@]}" -gt 0 ]; then
		record_summary "## Failures"
		for failure in "${FAILURES[@]}"; do
			record_summary "- ${failure}"
		done
		fail "${#FAILURES[@]} step(s) failed. Summary: ${SUMMARY}"
		exit 1
	fi

	record_summary "## Result"
	record_summary "Fast room pre-push gate passed."
	ok "summary: ${SUMMARY#"${REPO_ROOT}"/}"
	exit 0
fi

asan_profile="asan"
tsan_profile="tsan"
if [ "${SELF_TEST}" -eq 1 ]; then
	asan_profile="self-test"
	tsan_profile="self-test"
fi

# Host-agnostic compile-only cross-compile smoke. Skips cleanly when no cross
# toolchain is installed; compiles a portability probe otherwise.
if [ "${SELF_TEST}" -eq 1 ]; then
	run_step "cross-compile-smoke" bash "${SCRIPT_DIR}/cross-compile-smoke.sh" --self-test
else
	run_step "cross-compile-smoke" bash "${SCRIPT_DIR}/cross-compile-smoke.sh"
fi

host_os="$(uname -s)"
case "${host_os}" in
Darwin) host_lane="native-macos" ;;
Linux) host_lane="native-linux" ;;
*) host_lane="" ;;
esac

if [ -z "${host_lane}" ]; then
	fail "host sanitizer pre-push gate supports Darwin and Linux hosts (got ${host_os})"
	FAILURES+=("host-sanitizer-unavailable (2)")
else
	# A failing ASan lane still runs TSan so one push reports both sanitizer results.
	if [ "${TSAN_ONLY}" -ne 1 ]; then
		run_step "${host_lane}-${asan_profile}" bash "${SCRIPT_DIR}/${host_lane}-lane.sh" --profile "${asan_profile}" --log-root "${LOG_ROOT}/asan"
	fi
	if [ "${ASAN_ONLY}" -ne 1 ]; then
		run_step "${host_lane}-${tsan_profile}" bash "${SCRIPT_DIR}/${host_lane}-lane.sh" --profile "${tsan_profile}" --log-root "${LOG_ROOT}/tsan"
	fi
fi

if [ "${#FAILURES[@]}" -gt 0 ]; then
	record_summary "## Failures"
	for failure in "${FAILURES[@]}"; do
		record_summary "- ${failure}"
	done
	fail "${#FAILURES[@]} step(s) failed. Summary: ${SUMMARY}"
	exit 1
fi

record_summary "## Result"
record_summary "Pre-push CI gate passed."
ok "summary: ${SUMMARY#"${REPO_ROOT}"/}"
