#!/usr/bin/env python3
# SPDX-License-Identifier: GPL-3.0-or-later
"""Unit tests for the unsafe-buffer ratchet."""

import importlib.util
import unittest
from pathlib import Path

SCRIPT = Path(__file__).resolve().parents[2] / "scripts" / "check_compile_safety.py"
SPEC = importlib.util.spec_from_file_location("check_compile_safety", SCRIPT)
ratchet = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(ratchet)

CHECK = "-Wunsafe-buffer-usage"


class CommandTest(unittest.TestCase):
    def test_keeps_build_flags_and_drops_outputs_launcher_and_silencers(self):
        entry = {
            "file": "../src/a.cpp",
            "command": "/x/ccache clang++ -Iinc -std=c++23 -w -MD -MF a.d -o a.o -c ../src/a.cpp",
        }
        command = ratchet.scan_command(entry, "/tmp/planted.cpp")
        self.assertEqual(
            command,
            ["clang++", "-Iinc", "-std=c++23", "/tmp/planted.cpp", *ratchet.EXTRA_FLAGS],
        )


class FindingsTest(unittest.TestCase):
    def test_same_header_line_counts_once_and_foreign_paths_never(self):
        output = (
            "../include/a.h:3:5: warning: unsafe buffer access [-Wunsafe-buffer-usage]\n"
            "../include/a.h:3:5: warning: unsafe buffer access [-Wunsafe-buffer-usage]\n"
            "/usr/include/b.h:1:1: warning: unsafe buffer access [-Wunsafe-buffer-usage]\n"
            "../include/a.h:3:5: note: something\n"
        )
        self.assertEqual(
            ratchet.findings(output, "/repo/build", Path("/repo")),
            {("include/a.h", "3", "5", CHECK)},
        )


class RegressionTest(unittest.TestCase):
    def test_only_growth_is_reported(self):
        baseline = {"src/a.cpp": {CHECK: 2}, "src/gone.cpp": {CHECK: 9}}
        self.assertEqual(ratchet.regressions({"src/a.cpp": {CHECK: 2}}, baseline), [])
        self.assertEqual(ratchet.regressions({"src/a.cpp": {CHECK: 1}}, baseline), [])
        self.assertEqual(len(ratchet.regressions({"src/a.cpp": {CHECK: 3}}, baseline)), 1)

    def test_findings_in_a_new_file_are_new(self):
        self.assertEqual(len(ratchet.regressions({"src/new.cpp": {CHECK: 1}}, {})), 1)


if __name__ == "__main__":
    unittest.main()
