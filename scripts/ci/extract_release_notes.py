#!/usr/bin/env python3
"""Extract release notes for an exact version from CHANGELOG.md.

Supports both Release Please headings (`## 0.27.0 (2027-01-01)`,
`## [0.27.0](https://...) (2027-01-01)`) and Keep-a-Changelog headings
(`## [0.27.0] - 2027-01-01`). Fails closed when the requested version is
not present rather than silently falling back to an older release.
"""

from __future__ import annotations

import argparse
import pathlib
import re
import sys

# Matches top-level release headings like:
#   ## 0.27.0 (2027-01-01)
#   ## [0.27.0] - 2027-01-01
#   ## [v0.27.0](https://...) (2027-01-01)
# Does NOT match inner `## What's Changed` or `## New Contributors` headings.
VERSION_HEADING_RE = re.compile(
    r"^##\s+\[?v?(?P<ver>\d+\.\d+\.\d+(?:-[0-9A-Za-z.-]+)?(?:\+[0-9A-Za-z.-]+)?)\]?(?:$|\s|\()"
)


def normalize_version(version: str) -> str:
    norm = version.strip()
    if norm.lower().startswith("yams-"):
        norm = norm[5:]
    return norm.lstrip("vV")


def extract_version_notes(changelog_text: str, version: str) -> str | None:
    target = normalize_version(version)
    lines = changelog_text.splitlines()
    start_idx: int | None = None
    end_idx: int = len(lines)

    for idx, line in enumerate(lines):
        match = VERSION_HEADING_RE.match(line)
        if not match:
            continue
        found = match.group("ver")
        if start_idx is None:
            if found == target:
                start_idx = idx + 1
        else:
            end_idx = idx
            break

    if start_idx is None:
        return None

    body = "\n".join(lines[start_idx:end_idx]).strip()
    return body + "\n" if body else ""


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Extract exact-version release notes from CHANGELOG.md."
    )
    parser.add_argument("--changelog", type=pathlib.Path, required=True)
    parser.add_argument("--version", required=True, help="Target version or tag (e.g. v0.27.0)")
    parser.add_argument("--output", type=pathlib.Path, default=None)
    args = parser.parse_args(argv)

    if not args.changelog.is_file():
        print(f"error: changelog not found: {args.changelog}", file=sys.stderr)
        return 1

    text = args.changelog.read_text(encoding="utf-8")
    notes = extract_version_notes(text, args.version)
    if notes is None or not notes.strip():
        print(
            f"error: release notes for version '{normalize_version(args.version)}' "
            f"not found in {args.changelog}",
            file=sys.stderr,
        )
        return 1

    if args.output is not None:
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(notes, encoding="utf-8")
    else:
        sys.stdout.write(notes)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
