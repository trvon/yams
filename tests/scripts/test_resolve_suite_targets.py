#!/usr/bin/env python3
"""Unit tests for scripts/ci/resolve_suite_targets.py."""

from __future__ import annotations

import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]
SCRIPT_PATH = REPO_ROOT / "scripts" / "ci" / "resolve_suite_targets.py"

sys.path.insert(0, str(REPO_ROOT / "scripts" / "ci"))
import resolve_suite_targets  # noqa: E402


def _write_intro_dir(root: Path, tests: list[dict], targets: list[dict]) -> Path:
    info_dir = root / "meson-info"
    info_dir.mkdir(parents=True, exist_ok=True)
    (info_dir / "intro-tests.json").write_text(json.dumps(tests), encoding="utf-8")
    (info_dir / "intro-targets.json").write_text(json.dumps(targets), encoding="utf-8")
    return root


class ResolveSuiteTargetsTest(unittest.TestCase):
    def test_resolves_prefixed_and_unprefixed_suites_with_dedup(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            build_dir = _write_intro_dir(
                Path(tmp),
                tests=[
                    {
                        "name": "kg_store",
                        "suite": ["yams:unit", "yams:sanitizer-core"],
                        "depends": ["t1"],
                    },
                    {
                        "name": "kg_store_extra",
                        "suite": ["sanitizer-core"],
                        "depends": ["t1", "t2"],
                    },
                    {
                        "name": "unrelated",
                        "suite": ["yams:unit"],
                        "depends": ["t3"],
                    },
                ],
                targets=[
                    {"id": "t1", "name": "catch2_kg_store"},
                    {"id": "t2", "name": "catch2_vector_database_edge"},
                    {"id": "t3", "name": "catch2_unrelated"},
                ],
            )
            resolved = resolve_suite_targets.resolve_targets(
                build_dir, ["sanitizer-core"], extra_targets=["yams_mobile"]
            )
            self.assertEqual(
                resolved,
                [
                    "catch2_kg_store",
                    "catch2_vector_database_edge",
                    "yams_mobile",
                ],
            )

    def test_fails_when_suite_matches_no_tests(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            build_dir = _write_intro_dir(
                Path(tmp),
                tests=[{"name": "a", "suite": ["yams:unit"], "depends": ["t1"]}],
                targets=[{"id": "t1", "name": "catch2_a"}],
            )
            with self.assertRaises(ValueError):
                resolve_suite_targets.resolve_targets(build_dir, ["nonexistent"])

    def test_cli_outputs_newline_separated_targets(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            build_dir = _write_intro_dir(
                Path(tmp),
                tests=[
                    {"name": "m1", "suite": ["yams:mobile"], "depends": ["t1"]},
                    {"name": "m2", "suite": ["yams:mobile"], "depends": ["t2"]},
                ],
                targets=[
                    {"id": "t1", "name": "catch2_mobile_abi"},
                    {"id": "t2", "name": "catch2_mobile_sync_e2e"},
                ],
            )
            proc = subprocess.run(
                [
                    sys.executable,
                    str(SCRIPT_PATH),
                    "--build-dir",
                    str(build_dir),
                    "--suite",
                    "mobile",
                    "--extra",
                    "yams_mobile",
                ],
                capture_output=True,
                text=True,
                check=True,
            )
            self.assertEqual(
                proc.stdout.strip().splitlines(),
                ["catch2_mobile_abi", "catch2_mobile_sync_e2e", "yams_mobile"],
            )


if __name__ == "__main__":
    unittest.main()
