#!/usr/bin/env python3
"""Resolve Meson compile targets dynamically from registered test suites.

Reads `<build-dir>/meson-info/intro-tests.json` and `intro-targets.json` so CI
workflows never hardcode per-lane test target lists: tagging a test with a
Meson `suite:` (e.g. `sanitizer-core`, `mobile`) automatically includes its
build target(s) in `meson compile`.
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path


def _suite_matches(entry_suites: list[str], requested: set[str]) -> bool:
    for suite in entry_suites:
        if suite in requested:
            return True
        if ":" in suite and suite.split(":", 1)[1] in requested:
            return True
    return False


def resolve_targets(
    build_dir: Path,
    suites: list[str],
    extra_targets: list[str] | None = None,
) -> list[str]:
    info_dir = build_dir / "meson-info"
    tests_path = info_dir / "intro-tests.json"
    targets_path = info_dir / "intro-targets.json"

    if not tests_path.is_file() or not targets_path.is_file():
        raise FileNotFoundError(
            f"Meson introspection files missing under {info_dir}; run `meson setup` first."
        )

    tests = json.loads(tests_path.read_text(encoding="utf-8"))
    targets_by_id = {
        t["id"]: t for t in json.loads(targets_path.read_text(encoding="utf-8"))
    }

    requested = set(suites)
    matched_tests = 0
    resolved: set[str] = set()

    for test in tests:
        if not _suite_matches(test.get("suite", []), requested):
            continue
        matched_tests += 1
        for dep_id in test.get("depends", []):
            target = targets_by_id.get(dep_id)
            if target and target.get("name"):
                resolved.add(target["name"])

    if matched_tests == 0:
        raise ValueError(
            f"No Meson tests matched suite(s) {sorted(requested)} in {tests_path}"
        )

    for extra in extra_targets or []:
        if extra:
            resolved.add(extra)

    if not resolved:
        raise ValueError(
            f"Matched {matched_tests} test(s) for suite(s) {sorted(requested)}, "
            "but none declared build target dependencies."
        )

    return sorted(resolved)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Resolve Meson compile target names for one or more test suites."
    )
    parser.add_argument(
        "--build-dir",
        required=True,
        type=Path,
        help="Path to configured Meson build directory",
    )
    parser.add_argument(
        "--suite",
        action="append",
        required=True,
        dest="suites",
        help="Meson test suite name (may be specified multiple times)",
    )
    parser.add_argument(
        "--extra",
        action="append",
        default=[],
        help="Optional extra Meson target name to always include (e.g. yams_mobile)",
    )
    args = parser.parse_args(argv)

    try:
        targets = resolve_targets(args.build_dir, args.suites, args.extra)
    except (FileNotFoundError, ValueError, json.JSONDecodeError) as exc:
        print(f"resolve_suite_targets: {exc}", file=sys.stderr)
        return 1

    for target in targets:
        print(target)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
