#!/usr/bin/env python3
# SPDX-License-Identifier: GPL-3.0-or-later
"""One script chooses the C++ standard; nothing else may pin it."""

import os
import re
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
SCRIPT = ROOT / "scripts" / "cppstd.sh"
FROM_ENVIRONMENT = 'compiler.cppstd={{ os.getenv("YAMS_CPPSTD", "20") }}'


@unittest.skipIf(sys.platform == "win32", "bash script")
class ChooserTest(unittest.TestCase):
    def choose(self, *args: str, std: str = "") -> subprocess.CompletedProcess:
        env = {k: v for k, v in os.environ.items() if k not in ("YAMS_CPPSTD", "CXX")}
        if std:
            env["YAMS_CPPSTD"] = std
        return subprocess.run(
            ["bash", str(SCRIPT), *args], env=env, capture_output=True, text=True
        )

    def fake_compiler(self, directory: str, exit_code: int) -> str:
        path = Path(directory) / "fake c++"
        path.write_text(f"#!/bin/sh\ncat >/dev/null\nexit {exit_code}\n")
        path.chmod(0o755)
        link = Path(directory) / "fakecxx"
        link.symlink_to(path)
        return str(link)

    def test_probe_result_decides(self):
        with tempfile.TemporaryDirectory() as directory:
            self.assertEqual(self.choose(self.fake_compiler(directory, 0)).stdout, "23\n")
        with tempfile.TemporaryDirectory() as directory:
            self.assertEqual(self.choose(self.fake_compiler(directory, 1)).stdout, "20\n")

    def test_override_wins_and_is_validated(self):
        self.assertEqual(self.choose("no-such-compiler", std="20").stdout, "20\n")
        self.assertEqual(self.choose("no-such-compiler", std="c++23").stdout, "23\n")
        self.assertNotEqual(self.choose(std="17").returncode, 0)

    def test_missing_compiler_is_an_error(self):
        result = self.choose("no-such-compiler")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("not found", result.stderr)


class PinTest(unittest.TestCase):
    def test_host_profiles_read_the_environment(self):
        profiles = [p for p in (ROOT / "conan/profiles").iterdir() if p.name != "build"]
        self.assertTrue(profiles)
        for profile in profiles:
            lines = re.findall(r"^compiler\.cppstd=.*$", profile.read_text(), re.M)
            self.assertEqual(lines, [FROM_ENVIRONMENT], profile.name)

    def test_minimum_is_stated_consistently(self):
        self.assertIn('check_min_cppstd(self, "20")', (ROOT / "conanfile.py").read_text())
        self.assertIn("'cpp_std=c++20'", (ROOT / "meson.build").read_text())


if __name__ == "__main__":
    unittest.main()
