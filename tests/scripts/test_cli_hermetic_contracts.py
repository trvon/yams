#!/usr/bin/env python3
"""Hermetic CLI contract tests covering 10 core YAMS command surfaces.

Each test runs in an isolated TemporaryDirectory with a hermetic embedded
environment and asserts both positive controls and fail-closed negative cases
(with exit-code > 0, concrete diagnostics, and post-failure state preservation)
to prevent false-green regressions.
"""

import argparse
import csv
import io
import json
import os
import re
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

CLI_BINARY = None


def _parse_json_output(stdout: str, context: str):
    """Strictly parse JSON from stdout without skipping arbitrary prefix text."""
    text = stdout.strip()
    if not text:
        raise AssertionError(f"Expected JSON output for {context}, got empty stdout")
    try:
        return json.loads(text)
    except json.JSONDecodeError as exc:
        raise AssertionError(
            f"Expected strict JSON for {context}, decode failed ({exc}):\n{stdout}"
        ) from exc


class HermeticCliContractTests(unittest.TestCase):
    def setUp(self):
        if CLI_BINARY is None:
            raise unittest.SkipTest(
                "requires --cli pointing to the built YAMS executable"
            )
        self._tmp = tempfile.TemporaryDirectory(prefix="yams-cli-contract-")
        self.root = Path(self._tmp.name)
        for sub in (
            "data",
            "home",
            "xdg_config",
            "xdg_data",
            "xdg_cache",
            "xdg_runtime",
            "appdata",
            "localappdata",
            "work",
        ):
            (self.root / sub).mkdir(parents=True, exist_ok=True)

        # Strip inherited YAMS_* variables so host/shell state cannot leak in.
        self.env = {
            k: v for k, v in os.environ.items() if not k.startswith("YAMS_")
        }
        self.env.update(
            {
                "YAMS_EMBEDDED": "1",
                "YAMS_DISABLE_VECTORS": "1",
                "YAMS_SKIP_MODEL_LOADING": "1",
                "YAMS_DISABLE_SESSION_WATCHER": "1",
                "YAMS_CLI_DISABLE_DAEMON_AUTOSTART": "1",
                "YAMS_NON_INTERACTIVE": "1",
                "YAMS_CONFIG": str(self.root / "config.toml"),
                "YAMS_DATA_DIR": str(self.root / "data"),
                "YAMS_STORAGE": str(self.root / "data"),
                "HOME": str(self.root / "home"),
                "USERPROFILE": str(self.root / "home"),
                "XDG_CONFIG_HOME": str(self.root / "xdg_config"),
                "XDG_DATA_HOME": str(self.root / "xdg_data"),
                "XDG_CACHE_HOME": str(self.root / "xdg_cache"),
                "XDG_RUNTIME_DIR": str(self.root / "xdg_runtime"),
                "APPDATA": str(self.root / "appdata"),
                "LOCALAPPDATA": str(self.root / "localappdata"),
            }
        )

    def tearDown(self):
        self._tmp.cleanup()

    def run_cli(self, *args, stdin_text=None, timeout=30):
        return subprocess.run(
            [CLI_BINARY, *args],
            env=self.env,
            cwd=str(self.root / "work"),
            input=stdin_text,
            capture_output=True,
            encoding="utf-8",
            errors="replace",
            timeout=timeout,
        )

    def assert_rejected(self, res, expected_substrings, context: str):
        """Assert non-crash failure (rc > 0) with a concrete diagnostic substring."""
        self.assertGreater(
            res.returncode,
            0,
            f"{context}: expected rc > 0 (not success or signal crash), "
            f"got rc={res.returncode} stdout={res.stdout!r} stderr={res.stderr!r}",
        )
        combined = f"{res.stderr}\n{res.stdout}".lower()
        self.assertTrue(
            any(sub.lower() in combined for sub in expected_substrings),
            f"{context}: diagnostic did not match any of {expected_substrings!r}; "
            f"rc={res.returncode} stdout={res.stdout!r} stderr={res.stderr!r}",
        )

    def add_stdin_doc(self, name: str, content: str, extra_args=()):
        res = self.run_cli(
            "add",
            "-",
            "--name",
            name,
            "--hash-only",
            "--sync",
            "--no-embeddings",
            "--no-session",
            *extra_args,
            stdin_text=content,
        )
        self.assertEqual(
            res.returncode,
            0,
            f"add {name} failed: stdout={res.stdout!r} stderr={res.stderr!r}",
        )
        doc_hash = res.stdout.strip().splitlines()[-1].strip()
        self.assertGreaterEqual(len(doc_hash), 12, f"unexpected hash: {doc_hash!r}")
        return doc_hash

    # 1. cat
    def test_01_cat_contracts(self):
        payload = "cat contract payload\nsecond line\n"
        doc_hash = self.add_stdin_doc("notes/cat_target.txt", payload)

        # Positive: --hash <6+prefix> --json
        res = self.run_cli("cat", "--hash", doc_hash[:8], "--json")
        self.assertEqual(res.returncode, 0, res.stderr)
        data = _parse_json_output(res.stdout, "cat --hash prefix --json")
        self.assertEqual(data.get("content"), payload)
        self.assertEqual(data.get("hash"), doc_hash)
        self.assertEqual(data.get("name"), "notes/cat_target.txt")

        # Negative: non-hex --hash zzz
        bad_hex = self.run_cli("cat", "--hash", "zzz")
        self.assert_rejected(
            bad_hex,
            ("hash", "hex", "invalid"),
            "cat --hash zzz",
        )

        # Negative: --hash <hash> --version 1 and positional <hash> --version 1
        hash_with_ver = self.run_cli("cat", "--hash", doc_hash, "--version", "1")
        self.assert_rejected(
            hash_with_ver,
            ("--version", "--hash", "exclude", "cannot"),
            "cat --hash <h> --version 1",
        )
        pos_hash_with_ver = self.run_cli("cat", doc_hash, "--version", "1")
        self.assert_rejected(
            pos_hash_with_ver,
            ("--version", "version", "hash", "not found", "cannot"),
            "cat <h> --version 1",
        )

    # 2. diff
    def test_02_diff_contracts(self):
        h1 = self.add_stdin_doc("versioned.txt", "line one\nline two\n")
        h2 = self.add_stdin_doc(
            "versioned.txt",
            "line one\nline two changed\nline three\n",
            extra_args=("--expect-hash", h1),
        )
        self.assertNotEqual(h1, h2)

        # Positive: <hashA> <hashB> --json
        res_json = self.run_cli("diff", h1, h2, "--json")
        self.assertEqual(res_json.returncode, 0, res_json.stderr)
        diff_data = _parse_json_output(res_json.stdout, "diff <hashA> <hashB> --json")
        self.assertIsInstance(diff_data, dict)
        serialized = json.dumps(diff_data)
        self.assertTrue(
            "line two changed" in serialized or "line three" in serialized,
            f"expected diff JSON to contain changed/added lines, got: {diff_data}",
        )
        self.assertTrue(
            h1[:8] in serialized or h2[:8] in serialized or "hunks" in diff_data or "changes" in diff_data or "diff" in diff_data,
            f"expected diff JSON to contain structured diff fields or hashes, got: {diff_data}",
        )

        # Positive: <docName> --from 1 --to 2 --format unified
        res_ver = self.run_cli(
            "diff", "versioned.txt", "--from", "1", "--to", "2", "--format", "unified"
        )
        self.assertEqual(res_ver.returncode, 0, res_ver.stderr)
        self.assertIn("-line two", res_ver.stdout)
        self.assertIn("+line two changed", res_ver.stdout)
        self.assertIn("+line three", res_ver.stdout)

        # Negative: <hashA> <hashB> --from 1
        bad_combo = self.run_cli("diff", h1, h2, "--from", "1")
        self.assert_rejected(
            bad_combo,
            ("--from", "version", "target", "cannot", "invalid"),
            "diff <hashA> <hashB> --from 1",
        )

        # Negative: missing target
        missing = self.run_cli("diff", "nonexistent_target_abcdef123456")
        self.assert_rejected(
            missing,
            ("not found", "missing", "failed", "error", "require", "target"),
            "diff missing target",
        )

    # 3. restore
    def test_03_restore_contracts(self):
        self.add_stdin_doc(
            "alpha.txt",
            "restore contract body\n",
            extra_args=("--collection", "c1"),
        )
        out_dir = self.root / "restore_out" / "nested"
        escape_dir = self.root / "restore_out" / "escape"

        # Positive: --collection c1 -o <outDir> --create-dirs --dry-run
        dry = self.run_cli(
            "restore",
            "--collection",
            "c1",
            "-o",
            str(out_dir),
            "--create-dirs",
            "--dry-run",
        )
        self.assertEqual(dry.returncode, 0, dry.stderr)
        self.assertEqual(
            list(out_dir.rglob("*")) if out_dir.exists() else [],
            [],
            "dry-run must write zero files or subdirectories under out_dir",
        )

        # Positive: real restore
        real = self.run_cli(
            "restore",
            "--collection",
            "c1",
            "-o",
            str(out_dir),
            "--create-dirs",
        )
        self.assertEqual(real.returncode, 0, real.stderr)
        restored_files = [p for p in out_dir.rglob("*") if p.is_file()]
        self.assertTrue(
            any(
                "restore contract body" in p.read_text(encoding="utf-8")
                for p in restored_files
            ),
            f"expected restored file with payload under {out_dir}, found {restored_files}",
        )

        # Negative: path-traversal --layout "../escape/{name}" must reject the write
        # (never accepting signal crash rc < 0) and write zero files outside or inside outDir.
        trav_out = self.root / "restore_out" / "trav_target"
        trav = self.run_cli(
            "restore",
            "--collection",
            "c1",
            "-o",
            str(trav_out),
            "--create-dirs",
            "--layout",
            "../escape/{name}",
        )
        rejected = trav.returncode > 0 or (
            trav.returncode == 0
            and "Documents restored: 0" in trav.stdout
            and "Documents failed: 1" in trav.stdout
        )
        self.assertTrue(
            rejected,
            f"expected path-traversal layout to be rejected (rc > 0 or 0 restored / 1 failed), "
            f"rc={trav.returncode} stdout={trav.stdout!r} stderr={trav.stderr!r}",
        )
        self.assertFalse(
            escape_dir.exists() and any(escape_dir.rglob("*")),
            f"path traversal wrote files outside output dir: {list(escape_dir.rglob('*')) if escape_dir.exists() else []}",
        )
        self.assertFalse(
            trav_out.exists() and any(p.is_file() for p in trav_out.rglob("*")),
            f"path traversal unexpectedly wrote files in target dir: {list(trav_out.rglob('*')) if trav_out.exists() else []}",
        )

        # Negative: missing scope flag
        no_scope = self.run_cli("restore", "-o", str(out_dir))
        self.assert_rejected(
            no_scope,
            ("collection", "snapshot", "scope", "specify", "must", "required"),
            "restore without scope flag",
        )

    # 4. add
    def test_04_add_contracts(self):
        # Positive: stdin - + --if-not-exists --ttl 30m --hash-only --sync --no-embeddings --no-session
        h1 = self.add_stdin_doc(
            "cas_doc.txt",
            "cas v1\n",
            extra_args=("--if-not-exists", "--ttl", "30m"),
        )

        # Negative: duplicate --if-not-exists (and verify v1 preserved)
        dup = self.run_cli(
            "add",
            "-",
            "--name",
            "cas_doc.txt",
            "--if-not-exists",
            "--ttl",
            "30m",
            "--hash-only",
            "--sync",
            "--no-embeddings",
            "--no-session",
            stdin_text="cas v1 duplicate\n",
        )
        self.assert_rejected(
            dup,
            ("exist", "conflict", "if-not-exists", "already"),
            "add duplicate --if-not-exists",
        )
        check_v1 = self.run_cli("cat", "--name", "cas_doc.txt", "--latest")
        self.assertEqual(check_v1.returncode, 0, check_v1.stderr)
        self.assertEqual(check_v1.stdout, "cas v1\n")

        # Positive: --expect-hash CAS update
        h2 = self.add_stdin_doc(
            "cas_doc.txt",
            "cas v2\n",
            extra_args=("--expect-hash", h1),
        )
        self.assertNotEqual(h1, h2)

        # Negative: mutually-exclusive --if-not-exists --expect-hash (and verify v2 preserved)
        mutex = self.run_cli(
            "add",
            "-",
            "--name",
            "cas_doc.txt",
            "--if-not-exists",
            "--expect-hash",
            h2,
            "--hash-only",
            "--sync",
            "--no-embeddings",
            "--no-session",
            stdin_text="cas conflict\n",
        )
        self.assert_rejected(
            mutex,
            ("expect-hash", "if-not-exists", "mutually", "exclusive", "cannot"),
            "add --if-not-exists --expect-hash",
        )
        check_v2 = self.run_cli("cat", "--name", "cas_doc.txt", "--latest")
        self.assertEqual(check_v2.returncode, 0, check_v2.stderr)
        self.assertEqual(check_v2.stdout, "cas v2\n")

        # Negative: invalid --ttl 0s and bogus (and verify nothing stored)
        for bad_ttl in ("0s", "bogus"):
            with self.subTest(ttl=bad_ttl):
                doc_name = f"ttl_{bad_ttl}.txt"
                res = self.run_cli(
                    "add",
                    "-",
                    "--name",
                    doc_name,
                    "--ttl",
                    bad_ttl,
                    "--hash-only",
                    "--sync",
                    "--no-embeddings",
                    "--no-session",
                    stdin_text="ttl test\n",
                )
                self.assert_rejected(
                    res,
                    ("ttl", "duration", "invalid", "positive"),
                    f"add --ttl {bad_ttl}",
                )
                absent = self.run_cli("cat", "--name", doc_name)
                self.assertGreater(absent.returncode, 0)

        # Negative: add - <file> (and verify extra.txt not stored)
        extra_file = self.root / "work" / "extra.txt"
        extra_file.write_text("file body\n", encoding="utf-8")
        mixed = self.run_cli(
            "add",
            "-",
            str(extra_file),
            "--sync",
            "--no-embeddings",
            "--no-session",
            stdin_text="stdin body\n",
        )
        self.assert_rejected(
            mixed,
            ("stdin", "-", "cannot", "combine", "invalid", "multiple"),
            "add - <file>",
        )
        absent_extra = self.run_cli("list", "--format", "json")
        self.assertEqual(absent_extra.returncode, 0, absent_extra.stderr)
        extra_docs = _parse_json_output(absent_extra.stdout, "list after add - <file>")
        self.assertNotIn(
            "extra.txt",
            json.dumps(extra_docs),
            f"failed `add - <file>` must not store extra.txt: {extra_docs}",
        )

    # 5. update
    def test_05_update_contracts(self):
        doc_hash = self.add_stdin_doc("meta_doc.txt", "metadata update payload\n")

        # Positive: -m status=open --format json
        u1 = self.run_cli(
            "update", "--hash", doc_hash, "-m", "status=open", "--format", "json"
        )
        self.assertEqual(u1.returncode, 0, u1.stderr)
        _parse_json_output(u1.stdout, "update -m status=open --format json")

        # Positive: --expect-meta status=open -m status=closed --format json
        u2 = self.run_cli(
            "update",
            "--hash",
            doc_hash,
            "--expect-meta",
            "status=open",
            "-m",
            "status=closed",
            "--format",
            "json",
        )
        self.assertEqual(u2.returncode, 0, u2.stderr)
        _parse_json_output(u2.stdout, "update --expect-meta status=open")

        # Negative: stale --expect-meta must fail and preserve status=closed
        stale = self.run_cli(
            "update",
            "--hash",
            doc_hash,
            "--expect-meta",
            "status=open",
            "-m",
            "status=reopened",
            "--format",
            "json",
        )
        self.assert_rejected(
            stale,
            ("expect", "conflict", "mismatch", "status", "failed"),
            "update stale --expect-meta",
        )

        # Negative: malformed --expect-meta
        malformed = self.run_cli(
            "update",
            "--hash",
            doc_hash,
            "--expect-meta",
            "malformed_no_equals",
            "-m",
            "status=other",
        )
        self.assert_rejected(
            malformed,
            ("expect-meta", "key=value", "format", "invalid", "malformed", "="),
            "update malformed --expect-meta",
        )

        # Negative: --latest --oldest
        conflict = self.run_cli(
            "update",
            "--name",
            "meta_doc.txt",
            "--latest",
            "--oldest",
            "-m",
            "status=other",
        )
        self.assert_rejected(
            conflict,
            ("--latest", "--oldest", "exclude", "cannot", "conflict"),
            "update --latest --oldest",
        )

        # Verify status=closed was preserved across all three failed updates
        verify_closed = self.run_cli(
            "list", "--format", "json", "--show-metadata", "-m", "status=closed"
        )
        self.assertEqual(verify_closed.returncode, 0, verify_closed.stderr)
        closed_data = _parse_json_output(verify_closed.stdout, "list status=closed")
        self.assertIn("meta_doc.txt", json.dumps(closed_data))
        for bad_val in ("reopened", "other"):
            verify_bad = self.run_cli(
                "list", "--format", "json", "-m", f"status={bad_val}"
            )
            self.assertEqual(verify_bad.returncode, 0, verify_bad.stderr)
            self.assertNotIn("meta_doc.txt", verify_bad.stdout)

    # 6. delete
    def test_06_delete_contracts(self):
        doc_hash = self.add_stdin_doc("delete_me.txt", "ephemeral payload\n")

        # Positive: --dry-run --json (doc still readable)
        dry = self.run_cli("delete", "--hash", doc_hash, "--dry-run", "--json")
        self.assertEqual(dry.returncode, 0, dry.stderr)
        _parse_json_output(dry.stdout, "delete --dry-run --json")

        still_there = self.run_cli("cat", "--hash", doc_hash)
        self.assertEqual(still_there.returncode, 0, still_there.stderr)
        self.assertEqual(still_there.stdout, "ephemeral payload\n")

        # Positive: --force --json (doc gone)
        force = self.run_cli("delete", "--hash", doc_hash, "--force", "--json")
        self.assertEqual(force.returncode, 0, force.stderr)
        _parse_json_output(force.stdout, "delete --force --json")

        gone = self.run_cli("cat", "--hash", doc_hash)
        self.assert_rejected(
            gone,
            ("not found", "missing", "no document", "error"),
            "cat deleted doc",
        )

        # Seed a fresh live document to prove failed delete invocations preserve state
        live_hash = self.add_stdin_doc("keep_me.txt", "live payload\n")

        # Negative: --series s1 without --keep-versions
        series_no_keep = self.run_cli("delete", "--series", "s1", "--force")
        self.assert_rejected(
            series_no_keep,
            ("--keep-versions", "keep-versions", "series", "require"),
            "delete --series without --keep-versions",
        )

        # Negative: --keep-versions 1 --hash <live_hash>
        keep_with_hash = self.run_cli(
            "delete", "--keep-versions", "1", "--hash", live_hash, "--force"
        )
        self.assert_rejected(
            keep_with_hash,
            ("--keep-versions", "keep-versions", "selector", "--hash", "cannot", "exclude"),
            "delete --keep-versions 1 --hash <live_hash>",
        )

        # Negative: no-selector
        no_sel = self.run_cli("delete", "--force")
        self.assert_rejected(
            no_sel,
            ("specify", "selector", "target", "hash", "name", "required", "must"),
            "delete no-selector",
        )

        # Post-failure state preservation: live_hash must still be readable
        live_check = self.run_cli("cat", "--hash", live_hash)
        self.assertEqual(live_check.returncode, 0, live_check.stderr)
        self.assertEqual(live_check.stdout, "live payload\n")

    # 7. config
    def test_07_config_contracts(self):
        # Positive: set / --json get / export --format json
        set_res = self.run_cli("config", "set", "tuning.profile", "balanced")
        self.assertEqual(set_res.returncode, 0, set_res.stderr)

        get_res = self.run_cli("config", "--json", "get", "tuning.profile")
        self.assertEqual(get_res.returncode, 0, get_res.stderr)
        get_data = _parse_json_output(get_res.stdout, "config --json get tuning.profile")
        self.assertIn("balanced", json.dumps(get_data))

        exp_res = self.run_cli("config", "export", "--format", "json")
        self.assertEqual(exp_res.returncode, 0, exp_res.stderr)
        exp_data = _parse_json_output(exp_res.stdout, "config export --format json")
        self.assertIsInstance(exp_data, dict)
        self.assertIn(
            "balanced",
            json.dumps(exp_data),
            f"expected exported config JSON to contain 'balanced', got: {exp_data}",
        )

        # Negative: nonexistent key
        missing_key = self.run_cli("config", "get", "nonexistent.section.key_xyz")
        self.assert_rejected(
            missing_key,
            ("not found", "unknown", "nonexistent", "key"),
            "config get nonexistent key",
        )

        # Negative: invalid tuning.profile
        bad_profile = self.run_cli(
            "config", "set", "tuning.profile", "invalid_profile_xyz"
        )
        self.assert_rejected(
            bad_profile,
            ("profile", "invalid", "tuning.profile", "must", "allowed"),
            "config set invalid tuning.profile",
        )

        # Negative: non-numeric tuning.threads
        bad_threads = self.run_cli("config", "set", "tuning.threads", "not_a_number")
        self.assert_rejected(
            bad_threads,
            ("integer", "number", "numeric", "invalid", "threads"),
            "config set non-numeric tuning.threads",
        )

        # Negative: invalid bad..key
        bad_key = self.run_cli("config", "set", "bad..key", "val")
        self.assert_rejected(
            bad_key,
            ("key", "invalid", "bad..key", "empty"),
            "config set bad..key",
        )

        # Post-failure state preservation: tuning.profile must remain "balanced"
        preserved = self.run_cli("config", "--json", "get", "tuning.profile")
        self.assertEqual(preserved.returncode, 0, preserved.stderr)
        preserved_data = _parse_json_output(preserved.stdout, "config preserved tuning.profile")
        self.assertIn("balanced", json.dumps(preserved_data))

    # 8. grep
    def test_08_grep_contracts(self):
        self.add_stdin_doc("match.txt", "first needle here\nsecond needle here\n")
        self.add_stdin_doc("nomatch.txt", "completely unrelated content\n")

        # Positive: -F "needle" --no-live --include-ephemeral --json (includes match.txt, excludes nomatch.txt)
        g_json = self.run_cli("grep", "-F", "needle", "--no-live", "--include-ephemeral", "--json")
        self.assertEqual(g_json.returncode, 0, g_json.stderr)
        g_data = _parse_json_output(g_json.stdout, "grep -F needle --no-live --json")
        g_serialized = json.dumps(g_data)
        self.assertIn("match.txt", g_serialized)
        self.assertNotIn("nomatch.txt", g_serialized)

        # Positive: -L (files without match: includes nomatch.txt, excludes match.txt)
        g_l = self.run_cli("grep", "-F", "needle", "--no-live", "--include-ephemeral", "-L")
        self.assertEqual(g_l.returncode, 0, g_l.stderr)
        l_lines = [ln.strip() for ln in g_l.stdout.splitlines() if ln.strip()]
        self.assertIn("nomatch.txt", l_lines)
        self.assertNotIn("match.txt", l_lines)

        # Positive: -c (exact count format for match.txt, excludes nomatch.txt)
        g_c = self.run_cli("grep", "-F", "needle", "--no-live", "--include-ephemeral", "-c")
        self.assertEqual(g_c.returncode, 0, g_c.stderr)
        count_lines = [ln.strip() for ln in g_c.stdout.splitlines() if ln.strip()]
        self.assertTrue(
            any(re.search(r"(^|[:\s])match\.txt:2$", ln) or ln == "2" for ln in count_lines),
            f"expected exact count=2 for match.txt, got lines={count_lines!r}",
        )
        self.assertNotIn("nomatch.txt", g_c.stdout)

        # Negative: --live --tags t1
        live_tags = self.run_cli("grep", "needle", "--live", "--tags", "t1")
        self.assert_rejected(
            live_tags,
            ("--live", "--tags", "cannot", "incompatible", "exclude"),
            "grep --live --tags",
        )

        # Negative: --format xml
        bad_fmt = self.run_cli("grep", "needle", "--no-live", "--format", "xml")
        self.assert_rejected(
            bad_fmt,
            ("format", "xml", "invalid", "not in", "allowed"),
            "grep --format xml",
        )

    # 9. list
    def test_09_list_contracts(self):
        h1 = self.add_stdin_doc("item.txt", "version 1\n")
        h2 = self.add_stdin_doc(
            "item.txt", "version 2\n", extra_args=("--expect-hash", h1)
        )
        h3 = self.add_stdin_doc("other.txt", "other body\n")

        # Positive: --format json + --latest-per-name (includes h2 & h3, excludes superseded h1)
        l_json = self.run_cli("list", "--format", "json", "--latest-per-name")
        self.assertEqual(l_json.returncode, 0, l_json.stderr)
        l_data = _parse_json_output(l_json.stdout, "list --format json --latest-per-name")
        docs = l_data.get("documents", l_data) if isinstance(l_data, dict) else l_data
        self.assertIsInstance(docs, list)
        self.assertEqual(len(docs), 2, f"expected 2 latest-per-name docs, got {docs}")
        listed_hashes = {d.get("hash") or d.get("sha256_hash") for d in docs if isinstance(d, dict)}
        self.assertIn(h2, listed_hashes, f"expected latest version {h2} in {listed_hashes}")
        self.assertIn(h3, listed_hashes, f"expected {h3} in {listed_hashes}")
        self.assertNotIn(h1, listed_hashes, f"superseded version {h1} must be excluded")

        # Positive: --format csv (header + exact 3 data rows with seeded names/hashes)
        l_csv = self.run_cli("list", "--format", "csv")
        self.assertEqual(l_csv.returncode, 0, l_csv.stderr)
        rows = [r for r in csv.reader(io.StringIO(l_csv.stdout)) if r]
        self.assertEqual(
            len(rows),
            4,
            f"expected 1 CSV header + 3 data rows, got {len(rows)} rows: {rows}",
        )
        data_blob = "\n".join(",".join(r) for r in rows[1:])
        self.assertIn("item.txt", data_blob)
        self.assertIn("other.txt", data_blob)
        for expected_prefix in (h1[:8], h2[:8], h3[:8]):
            self.assertIn(expected_prefix, data_blob)

        # Positive: --format minimal (one SHA-256 hash per line)
        l_min = self.run_cli("list", "--format", "minimal")
        self.assertEqual(l_min.returncode, 0, l_min.stderr)
        min_lines = [line.strip() for line in l_min.stdout.splitlines() if line.strip()]
        self.assertEqual(len(min_lines), 3, f"expected 3 minimal hash lines, got {min_lines}")
        for expected_hash in (h1, h2, h3):
            self.assertIn(expected_hash, min_lines)

        # Negative: --compare-to without --snapshot-id
        cmp_no_snap = self.run_cli("list", "--compare-to", "snap1")
        self.assert_rejected(
            cmp_no_snap,
            ("--snapshot-id", "snapshot", "--compare-to", "require"),
            "list --compare-to without --snapshot-id",
        )

        # Negative: wildcard --compare-to
        cmp_wild = self.run_cli("list", "--snapshot-id", "snap1", "--compare-to", "snap*")
        self.assert_rejected(
            cmp_wild,
            ("wildcard", "*", "compare-to", "invalid", "not found", "snapshot"),
            "list wildcard --compare-to",
        )

        # Negative: --format yaml
        bad_fmt = self.run_cli("list", "--format", "yaml")
        self.assert_rejected(
            bad_fmt,
            ("format", "yaml", "invalid", "not in"),
            "list --format yaml",
        )

        # Negative: -m "=val"
        bad_meta = self.run_cli("list", "-m", "=val")
        self.assert_rejected(
            bad_meta,
            ("metadata", "key", "empty", "invalid", "=val"),
            "list -m '=val'",
        )

    # 10. search
    def test_10_search_contracts(self):
        self.add_stdin_doc(
            "searchable.txt",
            "quantum entanglement telemetry calibration\n",
        )
        self.add_stdin_doc(
            "distractor.txt",
            "medieval pottery kiln stoneware glaze\n",
        )

        # Positive: --stdin --type keyword --include-ephemeral --json (includes searchable.txt, excludes distractor.txt)
        s_stdin = self.run_cli(
            "search",
            "--stdin",
            "--type",
            "keyword",
            "--include-ephemeral",
            "--json",
            stdin_text="entanglement",
        )
        self.assertEqual(s_stdin.returncode, 0, s_stdin.stderr)
        s_stdin_data = _parse_json_output(
            s_stdin.stdout, "search --stdin --type keyword --json"
        )
        s_stdin_blob = json.dumps(s_stdin_data)
        self.assertIn("searchable.txt", s_stdin_blob)
        self.assertNotIn("distractor.txt", s_stdin_blob)

        # Positive: --query-file <file> --type keyword --include-ephemeral --json (includes searchable.txt, excludes distractor.txt)
        qfile = self.root / "work" / "query.txt"
        qfile.write_text("telemetry calibration\n", encoding="utf-8")
        s_qfile = self.run_cli(
            "search",
            "--query-file",
            str(qfile),
            "--type",
            "keyword",
            "--include-ephemeral",
            "--json",
        )
        self.assertEqual(s_qfile.returncode, 0, s_qfile.stderr)
        s_qfile_data = _parse_json_output(
            s_qfile.stdout, "search --query-file --type keyword --json"
        )
        s_qfile_blob = json.dumps(s_qfile_data)
        self.assertIn("searchable.txt", s_qfile_blob)
        self.assertNotIn("distractor.txt", s_qfile_blob)

        # Negative: nonexistent --query-file
        bad_qfile = self.run_cli(
            "search",
            "--query-file",
            str(self.root / "work" / "does_not_exist.txt"),
            "--type",
            "keyword",
        )
        self.assert_rejected(
            bad_qfile,
            ("query-file", "does_not_exist", "not found", "open", "exist", "failed"),
            "search nonexistent --query-file",
        )

        # Negative: --type bogus
        bad_type = self.run_cli("search", "entanglement", "--type", "bogus")
        self.assert_rejected(
            bad_type,
            ("type", "bogus", "invalid", "not in"),
            "search --type bogus",
        )

        # Negative: --format xml
        bad_fmt = self.run_cli(
            "search", "entanglement", "--type", "keyword", "--format", "xml"
        )
        self.assert_rejected(
            bad_fmt,
            ("format", "xml", "invalid", "unknown", "unrecognized"),
            "search --format xml",
        )


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--cli", required=True)
    options, remaining = parser.parse_known_args()
    CLI_BINARY = str(Path(options.cli).resolve())
    unittest.main(argv=[sys.argv[0], *remaining])
