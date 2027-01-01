#!/usr/bin/env python3
"""Unit tests for scripts/ci/extract_release_notes.py."""

from __future__ import annotations

import pathlib
import sys
import tempfile
import unittest

REPO_ROOT = pathlib.Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO_ROOT / "scripts" / "ci"))

import extract_release_notes as ern  # noqa: E402


SAMPLE_CHANGELOG = """# Changelog

## 0.27.0 (2027-01-01)

<!-- Release notes generated using configuration in .github/release.yml at main -->

## What's Changed
### Other Changes
* feat(vector): quantized vec0 by @trvon in https://github.com/trvon/yams/pull/985

## New Contributors
* @carlosqwqqwq made their first contribution in https://github.com/trvon/yams/pull/993

**Full Changelog**: https://github.com/trvon/yams/compare/v0.26.2...v0.27.0

## [0.26.1] - 2026-12-20

### Added
* Older release notes that must not leak into 0.27.0.
"""


class ExtractReleaseNotesTests(unittest.TestCase):
    def test_extracts_release_please_heading_preserving_inner_h2_sections(self) -> None:
        notes = ern.extract_version_notes(SAMPLE_CHANGELOG, "v0.27.0")
        self.assertIsNotNone(notes)
        assert notes is not None
        self.assertIn("## What's Changed", notes)
        self.assertIn("## New Contributors", notes)
        self.assertIn("quantized vec0", notes)
        self.assertNotIn("Older release notes", notes)

    def test_extracts_keep_a_changelog_bracketed_heading(self) -> None:
        notes = ern.extract_version_notes(SAMPLE_CHANGELOG, "0.26.1")
        self.assertIsNotNone(notes)
        assert notes is not None
        self.assertIn("Older release notes", notes)
        self.assertNotIn("quantized vec0", notes)

    def test_normalizes_yams_v_prefixed_tag(self) -> None:
        notes = ern.extract_version_notes(SAMPLE_CHANGELOG, "yams-v0.27.0")
        self.assertIsNotNone(notes)
        assert notes is not None
        self.assertIn("quantized vec0", notes)

    def test_fails_closed_when_version_missing(self) -> None:
        self.assertIsNone(ern.extract_version_notes(SAMPLE_CHANGELOG, "v0.99.0"))

    def test_cli_writes_output_and_reads_real_changelog(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            out = pathlib.Path(tmp) / "notes.md"
            rc = ern.main(
                [
                    "--changelog",
                    str(REPO_ROOT / "CHANGELOG.md"),
                    "--version",
                    "v0.27.0",
                    "--output",
                    str(out),
                ]
            )
            self.assertEqual(rc, 0)
            body = out.read_text(encoding="utf-8")
            self.assertIn("pull/985", body)
            self.assertNotIn("Supersedes the unpublished `v0.26.0` draft", body)


if __name__ == "__main__":
    unittest.main()
