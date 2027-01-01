#!/usr/bin/env python3
"""Unit tests for scripts/ci/render_coverage_summary.py."""

from __future__ import annotations

import json
import pathlib
import sys
import tempfile
import unittest

REPO_ROOT = pathlib.Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO_ROOT / "scripts" / "ci"))

import render_coverage_summary as rcs  # noqa: E402


class RenderCoverageSummaryTests(unittest.TestCase):
    def test_classify_subsystem_merges_src_and_headers(self) -> None:
        self.assertEqual(rcs.classify_subsystem("src/search/search_engine.cpp"), "search")
        self.assertEqual(rcs.classify_subsystem("include/yams/search/search_engine.h"), "search")
        self.assertEqual(rcs.classify_subsystem("./src/daemon/daemon.cpp"), "daemon")
        self.assertEqual(rcs.classify_subsystem("plugins/onnx/plugin.cpp"), "plugins/onnx")
        self.assertEqual(rcs.classify_subsystem("src/main.cpp"), "other")
        self.assertEqual(rcs.classify_subsystem("include/yams/version.hpp"), "other")
        self.assertEqual(rcs.classify_subsystem("tools/helper.cpp"), "other")

    def test_render_markdown_aggregates_and_formats_totals(self) -> None:
        sample = {
            "line_covered": 75,
            "line_total": 100,
            "branch_covered": 10,
            "branch_total": 20,
            "files": [
                {
                    "filename": "src/search/engine.cpp",
                    "line_covered": 30,
                    "line_total": 40,
                    "branch_covered": 6,
                    "branch_total": 10,
                },
                {
                    "filename": "include/yams/search/engine.h",
                    "line_covered": 20,
                    "line_total": 20,
                    "branch_covered": 0,
                    "branch_total": 0,
                },
                {
                    "filename": "src/storage/storage_engine.cpp",
                    "line_covered": 25,
                    "line_total": 40,
                    "branch_covered": 4,
                    "branch_total": 10,
                },
            ],
        }
        md = rcs.render_markdown(sample, title="Unit Coverage")
        self.assertIn("## Unit Coverage", md)
        self.assertIn("| `search` | 2 | 50/60 | 83.3% | 6/10 | 60.0% |", md)
        self.assertIn("| `storage` | 1 | 25/40 | 62.5% | 4/10 | 40.0% |", md)
        self.assertIn("| **Total** | **3** | **75/100** | **75.0%** | **10/20** | **50.0%** |", md)

    def test_render_markdown_handles_empty_summary_and_zero_branches(self) -> None:
        md = rcs.render_markdown({"files": []})
        self.assertIn("| **Total** | **0** | **0/0** | **n/a** | **0/0** | **n/a** |", md)

    def test_cli_appends_to_output_file(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = pathlib.Path(tmp)
            summary_path = tmp_path / "summary.json"
            out_path = tmp_path / "step_summary.md"
            summary_path.write_text(
                json.dumps(
                    {
                        "files": [
                            {
                                "filename": "src/vector/sqlite_vec_backend.cpp",
                                "line_covered": 9,
                                "line_total": 10,
                                "branch_covered": 0,
                                "branch_total": 0,
                            }
                        ]
                    }
                ),
                encoding="utf-8",
            )
            rc = rcs.main([str(summary_path), "--title", "Nightly", "--output", str(out_path)])
            self.assertEqual(rc, 0)
            content = out_path.read_text(encoding="utf-8")
            self.assertIn("## Nightly", content)
            self.assertIn("| `vector` | 1 | 9/10 | 90.0% | 0/0 | n/a |", content)


if __name__ == "__main__":
    unittest.main()
