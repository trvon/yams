#!/usr/bin/env python3
# SPDX-License-Identifier: GPL-3.0-or-later
"""Fail when a source file gains unsafe buffer accesses.

Replays compile_commands.json with Clang's -Wunsafe-buffer-usage and compares the findings per
file and check with scripts/compile_safety_baseline.json. Counts may go down, never up. Before the
scan, a file with one known fault per check goes through the same command line and parser; if a
fault is missed, the result would mean nothing and the script fails.

  scripts/check_compile_safety.py --build-dir build/debug
  scripts/check_compile_safety.py --build-dir build/debug --update   # after removing findings
  scripts/check_compile_safety.py --build-dir build/debug --lifetime clang++   # report only

Exit codes: 0 clean, 1 new findings or a broken check, 77 baseline is for another compiler.
"""

import argparse
import collections
import concurrent.futures
import json
import os
import re
import shlex
import subprocess
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
BASELINE = ROOT / "scripts" / "compile_safety_baseline.json"
SKIP = 77
EXTRA_FLAGS = [
    "-fsyntax-only",
    "-fno-color-diagnostics",
    "-fno-caret-diagnostics",
    "-ferror-limit=0",
    "-Wno-error",
    "-Wunsafe-buffer-usage",
]
FINDING = re.compile(r"^(.+?):(\d+):(\d+): warning: .*\[(-W[\w-]+)\]$")
PLANTED = """\
#include <cstring>
#include <span>
int index(int* p, int i) { return p[i]; }
void copy(char* a, const char* b) { std::memcpy(a, b, 4); }
std::span<int> view(int* p) { return std::span<int>(p, 4); }
"""
PLANTED_CHECKS = {
    "-Wunsafe-buffer-usage",
    "-Wunsafe-buffer-usage-in-libc-call",
    "-Wunsafe-buffer-usage-in-container",
}
Counts = dict[str, dict[str, int]]


def scan_command(
    entry: dict, source: str | None = None, extra: list[str] | None = None
) -> list[str]:
    """The build's own command, without outputs and launcher, with the checks last."""
    args = entry.get("arguments") or shlex.split(entry["command"])
    if Path(args[0]).name in ("ccache", "sccache"):
        args = args[1:]
    kept, skip_next = [], False
    for arg in args:
        if skip_next:
            skip_next = False
        elif arg in ("-o", "-MF", "-MQ", "-MT"):
            skip_next = True
        elif arg in ("-c", "-MD", "-MMD", "-w"):
            continue
        elif source and arg == entry["file"]:
            kept.append(source)
        else:
            kept.append(arg)
    return kept + (EXTRA_FLAGS if extra is None else extra)


def findings(output: str, directory: str, root: Path) -> set[tuple[str, str, str, str]]:
    """Unique (file, line, column, check) under root, with file relative to it."""
    result = set()
    for line in output.splitlines():
        match = FINDING.match(line)
        if not match:
            continue
        path = Path(os.path.normpath(os.path.join(directory, match[1])))
        if path.is_relative_to(root):
            result.add((path.relative_to(root).as_posix(), match[2], match[3], match[4]))
    return result


def regressions(current: Counts, baseline: Counts) -> list[str]:
    out = []
    for file, checks in sorted(current.items()):
        for check, count in sorted(checks.items()):
            allowed = baseline.get(file, {}).get(check, 0)
            if count > allowed:
                out.append(f"{file}: {check}: {count} findings, baseline {allowed}")
    return out


def run(command: list[str], directory: str) -> subprocess.CompletedProcess:
    return subprocess.run(command, cwd=directory, capture_output=True, text=True, check=False)


def planted_faults_found(entry: dict) -> bool:
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp).resolve()
        source = root / "planted.cpp"
        source.write_text(PLANTED)
        result = run(scan_command(entry, str(source)), entry["directory"])
        seen = {check for *_, check in findings(result.stderr, entry["directory"], root)}
    missing = PLANTED_CHECKS - seen
    if missing:
        print(f"planted faults not reported: {', '.join(sorted(missing))}", file=sys.stderr)
        print(result.stderr, file=sys.stderr)
    return not missing


def lifetime_report(entries: dict[Path, dict], compiler: str, jobs: int) -> int:
    """Print Clang's experimental lifetime findings. Never fails on them: most are noise today."""
    flags = [f for f in EXTRA_FLAGS if f != "-Wunsafe-buffer-usage"]
    flags += ["-Wno-everything", "-Wlifetime-safety"]
    if "unknown warning option" in run([compiler, *flags, "-xc++", os.devnull], ".").stderr:
        print(f"{compiler} has no -Wlifetime-safety; use upstream Clang 23 or newer")
        return SKIP

    def scan(entry: dict) -> tuple[dict, subprocess.CompletedProcess]:
        command = [compiler, *scan_command(entry, extra=flags)[1:]]
        return entry, run(command, entry["directory"])

    found, failed = set(), 0
    with concurrent.futures.ThreadPoolExecutor(jobs) as pool:
        for entry, result in pool.map(scan, entries.values()):
            failed += result.returncode != 0
            found |= findings(result.stderr, entry["directory"], ROOT)
    for file, line, column, check in sorted(found, key=lambda f: (f[0], int(f[1]))):
        print(f"{file}:{line}:{column} {check}")
    print(f"lifetime: {len(found)} findings, {len(entries)} sources, {failed} did not compile")
    return 0


def compiler_name(entry: dict) -> str:
    version = run([scan_command(entry)[0], "--version"], entry["directory"]).stdout
    match = re.match(r"(.*?clang) version (\d+)", version)
    return f"{match[1]} {match[2]}" if match else ""


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--build-dir", required=True, type=Path)
    parser.add_argument("--baseline", type=Path, default=BASELINE)
    parser.add_argument("--update", action="store_true", help="rewrite the baseline")
    parser.add_argument("--jobs", type=int, default=max(1, (os.cpu_count() or 2) // 2))
    parser.add_argument("--lifetime", metavar="CLANG", help="print lifetime findings and exit")
    options = parser.parse_args()

    database = json.loads((options.build_dir / "compile_commands.json").read_text())
    entries = {}
    for entry in database:
        path = Path(os.path.normpath(os.path.join(entry["directory"], entry["file"])))
        if path.suffix == ".cpp" and path.is_relative_to(ROOT / "src"):
            entries[path] = entry
    if not entries:
        print(f"no src/ files in {options.build_dir}/compile_commands.json", file=sys.stderr)
        return 1

    if options.lifetime:
        return lifetime_report(entries, options.lifetime, options.jobs)

    first = next(iter(entries.values()))
    compiler = compiler_name(first)
    if not compiler:
        print("compile safety: not a Clang build; skipped")
        return SKIP
    if not planted_faults_found(first):
        return 1

    baseline = {"compiler": "", "files": {}}
    if not options.update:
        baseline = json.loads(options.baseline.read_text())
        if baseline["compiler"] != compiler:
            print(
                f"compile safety: baseline is for {baseline['compiler']}, this is {compiler}; "
                "not compared. After a compiler upgrade, run with --update and review the diff."
            )
            return SKIP

    found, failed = set(), []
    with concurrent.futures.ThreadPoolExecutor(options.jobs) as pool:
        jobs = {
            pool.submit(run, scan_command(entry), entry["directory"]): (path, entry)
            for path, entry in entries.items()
        }
        for job in concurrent.futures.as_completed(jobs):
            path, entry = jobs[job]
            result = job.result()
            if result.returncode:
                failed.append(f"{path.relative_to(ROOT)}\n{result.stderr[-2000:]}")
            found |= findings(result.stderr, entry["directory"], ROOT)
    if failed:
        print("did not compile:\n" + "\n".join(sorted(failed)), file=sys.stderr)
        return 1

    counter: dict[str, collections.Counter] = collections.defaultdict(collections.Counter)
    for file, _, _, check in found:
        if file.startswith(("src/", "include/")):
            counter[file][check] += 1
    current = {file: dict(sorted(counter[file].items())) for file in sorted(counter)}
    total = sum(sum(checks.values()) for checks in current.values())

    if options.update:
        options.baseline.write_text(
            json.dumps({"compiler": compiler, "files": current}, indent=2) + "\n"
        )
        print(f"compile safety: baseline written, {total} findings in {len(entries)} sources")
        return 0

    new = regressions(current, baseline["files"])
    if new:
        print("New unsafe buffer accesses. Use std::span, std::array or a checked helper:")
        print("\n".join(f"  {line}" for line in new))
        wanted = {line.split(":")[0] for line in new}
        for file, line, column, check in sorted(found, key=lambda f: (f[0], int(f[1]))):
            if file in wanted:
                print(f"    {file}:{line}:{column} {check}")
        return 1
    known = sum(sum(checks.values()) for checks in baseline["files"].values())
    print(f"compile safety: {total} findings in {len(entries)} sources, baseline {known}, none new")
    if total < known:
        print("Fewer findings than the baseline: lock it in with --update.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
