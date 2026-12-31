#!/usr/bin/env python3
"""Render a per-subsystem Markdown coverage table from gcovr --json-summary output."""

from __future__ import annotations

import argparse
import json
import pathlib
import sys
from collections import defaultdict
from typing import Any


def classify_subsystem(filename: str) -> str:
    """Map a relative source or header path to its top-level YAMS subsystem."""
    norm = filename.replace("\\", "/")
    while norm.startswith("./"):
        norm = norm[2:]
    norm = norm.lstrip("/")
    parts = norm.split("/")
    if len(parts) >= 3 and parts[0] == "src":
        return parts[1]
    if len(parts) >= 4 and parts[0] == "include" and parts[1] == "yams":
        return parts[2]
    if len(parts) >= 3 and parts[0] == "plugins":
        return f"plugins/{parts[1]}"
    return "other"


def format_pct(covered: int, total: int) -> str:
    if total <= 0:
        return "n/a"
    return f"{(100.0 * covered / total):.1f}%"


def render_markdown(summary: dict[str, Any], title: str = "Coverage Summary") -> str:
    buckets: dict[str, dict[str, int]] = defaultdict(
        lambda: {"lc": 0, "lt": 0, "bc": 0, "bt": 0, "files": 0}
    )

    for entry in summary.get("files", []):
        if not isinstance(entry, dict):
            continue
        fname = str(entry.get("filename", ""))
        sub = classify_subsystem(fname)
        b = buckets[sub]
        b["lc"] += int(entry.get("line_covered", 0))
        b["lt"] += int(entry.get("line_total", 0))
        b["bc"] += int(entry.get("branch_covered", 0))
        b["bt"] += int(entry.get("branch_total", 0))
        b["files"] += 1

    total_lc = int(summary.get("line_covered", sum(b["lc"] for b in buckets.values())))
    total_lt = int(summary.get("line_total", sum(b["lt"] for b in buckets.values())))
    total_bc = int(summary.get("branch_covered", sum(b["bc"] for b in buckets.values())))
    total_bt = int(summary.get("branch_total", sum(b["bt"] for b in buckets.values())))
    total_files = sum(b["files"] for b in buckets.values())

    lines = [
        f"## {title}",
        "",
        "| Subsystem | Files | Lines | Line % | Branches | Branch % |",
        "| --- | ---: | ---: | ---: | ---: | ---: |",
    ]
    for sub in sorted(buckets):
        b = buckets[sub]
        lines.append(
            f"| `{sub}` | {b['files']} | {b['lc']}/{b['lt']} | {format_pct(b['lc'], b['lt'])} "
            f"| {b['bc']}/{b['bt']} | {format_pct(b['bc'], b['bt'])} |"
        )
    lines.append(
        f"| **Total** | **{total_files}** | **{total_lc}/{total_lt}** "
        f"| **{format_pct(total_lc, total_lt)}** | **{total_bc}/{total_bt}** "
        f"| **{format_pct(total_bc, total_bt)}** |"
    )
    lines.append("")
    return "\n".join(lines)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Render a per-subsystem Markdown coverage table from gcovr --json-summary."
    )
    parser.add_argument("summary_json", type=pathlib.Path, help="Path to gcovr json-summary file")
    parser.add_argument("--title", default="Coverage Summary", help="Markdown section title")
    parser.add_argument(
        "--output",
        type=pathlib.Path,
        default=None,
        help="Optional file to append the Markdown summary to (e.g. $GITHUB_STEP_SUMMARY)",
    )
    args = parser.parse_args(argv)

    if not args.summary_json.is_file():
        print(f"error: coverage summary not found: {args.summary_json}", file=sys.stderr)
        return 1

    data = json.loads(args.summary_json.read_text(encoding="utf-8"))
    rendered = render_markdown(data, title=args.title)
    if args.output is not None:
        args.output.parent.mkdir(parents=True, exist_ok=True)
        with args.output.open("a", encoding="utf-8") as fh:
            fh.write(rendered)
    else:
        sys.stdout.write(rendered)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
