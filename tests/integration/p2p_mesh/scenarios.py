#!/usr/bin/env python3
"""Multi-scenario isolated Docker P2P test runner built on top of mesh.py.

Builds the YAMS runtime Docker image once per run, then executes each selected scenario in its own
isolated Docker compose project (separate bridge network, containers, and /node volumes) and
emits a unified SUITE_REPORT.md + suite_summary.json.

Examples:
    python3 tests/integration/p2p_mesh/scenarios.py --list
    python3 tests/integration/p2p_mesh/scenarios.py --build-dir build/release --scenarios all
    python3 tests/integration/p2p_mesh/scenarios.py --build-dir build/debug \\
        --scenarios baseline,first_contact_restart,forget_revoke
"""

from __future__ import annotations

import argparse
import json
import os
import shutil
import sys
import time
import traceback
import uuid
from dataclasses import dataclass, field
from pathlib import Path

HERE = Path(__file__).resolve().parent
if str(HERE) not in sys.path:
    sys.path.insert(0, str(HERE))

import mesh as mesh_mod  # noqa: E402


@dataclass
class ScenarioResult:
    name: str
    passed: bool
    seconds: float
    detail: str
    artifacts: str
    extra: dict = field(default_factory=dict)


def make_up_args(image: str, nodes: int, **overrides) -> argparse.Namespace:
    defaults = {
        "nodes": nodes,
        "build_dir": None,
        "deb": None,
        "image": image,
        "base": None,
        "topology": "full",
        "connect": "both",
        "allow_first_contact": False,
        "manifest_mode": "all",
        "config": [],
        "log_level": "info",
        "force": True,
        "project": None,
        "cpus": 0.0,
        "memory": "",
    }
    defaults.update(overrides)
    return argparse.Namespace(**defaults)


def make_seed_args(docs_per_node: int, topics: int = 4, **overrides) -> argparse.Namespace:
    defaults = {
        "docs_per_node": docs_per_node,
        "topics": topics,
        "words": 30,
        "stagger": 0.0,
        "settle": 5,
        "only_nodes": None,
    }
    defaults.update(overrides)
    return argparse.Namespace(**defaults)


def make_converge_args(timeout: int = 180, interval: int = 5, drain_timeout: int = 60,
                       fast: bool = False) -> argparse.Namespace:
    return argparse.Namespace(
        timeout=timeout, interval=interval, drain_timeout=drain_timeout, fast=fast
    )


def build_shared_image(work: Path, build_dir: str | None, deb: str | None, base: str | None,
                       tag: str) -> str:
    staging = mesh_mod.Mesh(work / "_image_build", project=f"yamsimg-{uuid.uuid4().hex[:8]}")
    ctx = staging.stage_payload(
        Path(build_dir).resolve() if build_dir else None,
        Path(deb).resolve() if deb else None,
    )
    shutil.copy2(HERE / "Dockerfile", ctx / "Dockerfile")
    shutil.copy2(HERE / "node.sh", ctx / "node.sh")
    base_img = base or ("ubuntu:24.04" if deb else "debian:testing-slim")
    mesh_mod.log(f"building shared scenario image {tag} (base {base_img})")
    mesh_mod.run(["docker", "build", "--build-arg", f"BASE={base_img}", "-t", tag, str(ctx)],
                 capture=False)
    return tag


def wait_for_daemon(m: mesh_mod.Mesh, node: dict, timeout: int = 90) -> dict:
    m.wait_for(lambda: m.p2p_json(node, "identity") is not None, timeout,
               f"{node['name']} daemon")
    ident = m.p2p_json(node, "identity")
    assert ident is not None
    return ident


def assert_converged(m: mesh_mod.Mesh, timeout: int = 180, interval: int = 5) -> None:
    rc = m.cmd_converge(make_converge_args(timeout=timeout, interval=interval))
    if rc != 0:
        raise AssertionError(f"converge failed with exit code {rc}")


def wait_kv_value(m: mesh_mod.Mesh, node: dict, key: str, expected: str | None,
                  timeout: int = 60) -> None:
    deadline = time.time() + timeout
    last_out = ""
    expected_hex = expected.encode("utf-8").hex() if expected is not None else None
    while time.time() < deadline:
        proc = m.yams(node, "p2p", "read", key, "--json", timeout=15)
        last_out = (proc.stdout or "") + (proc.stderr or "")
        if expected is None:
            if proc.returncode != 0:
                return
            try:
                payload = json.loads(proc.stdout)
                if payload.get("found") is False or payload.get("tombstone") is True:
                    return
            except json.JSONDecodeError:
                pass
        else:
            if proc.returncode == 0:
                try:
                    payload = json.loads(proc.stdout)
                    if payload.get("value_hex") == expected_hex or payload.get("value") == expected:
                        return
                except json.JSONDecodeError:
                    if expected in proc.stdout:
                        return
        time.sleep(2)
    raise AssertionError(
        f"KV key {key!r} on {node['name']} did not reach {expected!r} within {timeout}s; "
        f"last output: {last_out.strip()}"
    )


# ---------------------------------------------------------------------------
# Scenarios
# ---------------------------------------------------------------------------

def scenario_baseline(m: mesh_mod.Mesh, image: str, opts: argparse.Namespace) -> tuple[str, dict]:
    """3-node operator-pinned mesh: document convergence + KV publish/read/delete."""
    m.cmd_up(make_up_args(image, nodes=3, log_level=opts.log_level))
    m.cmd_seed(make_seed_args(docs_per_node=4, topics=4, settle=5))
    assert_converged(m, timeout=opts.timeout)

    n1, n2, n3 = m.nodes
    kv_key = "scenario/baseline/key1"
    kv_val = "hello-from-n1"
    pub = m.yams(n1, "p2p", "publish", kv_key, kv_val, "--json")
    if pub.returncode != 0:
        raise AssertionError(f"p2p publish failed: {pub.stdout}{pub.stderr}")
    wait_kv_value(m, n2, kv_key, kv_val, timeout=60)
    wait_kv_value(m, n3, kv_key, kv_val, timeout=60)

    rm = m.yams(n2, "p2p", "delete", kv_key, "--json")
    if rm.returncode != 0:
        raise AssertionError(f"p2p delete failed: {rm.stdout}{rm.stderr}")
    wait_kv_value(m, n1, kv_key, None, timeout=60)
    wait_kv_value(m, n3, kv_key, None, timeout=60)
    return "3 nodes converged 12 docs + KV publish/delete replicated", {"docs": 12}


def scenario_first_contact_restart(m: mesh_mod.Mesh, image: str,
                                   opts: argparse.Namespace) -> tuple[str, dict]:
    """First-contact peer pairing (not in writers.json) survives daemon restart without quarantine."""
    m.cmd_up(make_up_args(
        image,
        nodes=2,
        topology="unwired",
        allow_first_contact=True,
        manifest_mode="self_only",
        log_level=opts.log_level,
    ))
    n1, n2 = m.nodes

    # n2 connects to n1 via first-contact (like a paired mobile phone).
    conn = f"{n1['name']}:{mesh_mod.LISTEN_PORT}?pin={n1['spki_pin']}&remember=true"
    proc = m.yams(n2, "p2p", "connect", conn, timeout=90)
    if proc.returncode != 0:
        raise AssertionError(f"first-contact connect n2->n1 failed: {proc.stdout}{proc.stderr}")

    # Seed on n2 and wait for n1 to receive and apply all documents.
    m.cmd_seed(make_seed_args(docs_per_node=4, topics=4, settle=5, only_nodes="n2"))
    assert_converged(m, timeout=opts.timeout)

    # Restart n1 (the host daemon) — previously quarantined all n2 records on restart (056-10).
    m.cmd_chaos(argparse.Namespace(action="restart", node="n1", delay_ms=0, loss=0.0))
    wait_for_daemon(m, n1, timeout=90)

    st = m.node_status(n1)
    quarantined = st.get("quarantined", 0)
    q_writers = st.get("quarantined_writers", 0)
    if quarantined not in (0, None):
        raise AssertionError(f"n1 quarantined={quarantined} after restart (expected 0): {st}")
    if q_writers not in (0, None):
        raise AssertionError(
            f"n1 quarantined_writers={q_writers} after restart (expected 0): {st}"
        )

    # Every pre-restart document must still be readable via yams get on n1.
    for doc in m.state["docs"]:
        if not m.readable(n1, doc["hash"]):
            raise AssertionError(f"n1 lost readability of {doc['hash']} after restart")

    # Post-restart sync from n2 must also converge cleanly without quarantine.
    m.cmd_seed(make_seed_args(docs_per_node=2, topics=2, settle=5, only_nodes="n2"))
    assert_converged(m, timeout=opts.timeout)
    return "first-contact peer persisted across n1 restart (0 quarantined, pre+post docs ok)", {
        "docs": len(m.state["docs"]),
        "post_restart_status": st,
    }


def scenario_forget_revoke(m: mesh_mod.Mesh, image: str,
                           opts: argparse.Namespace) -> tuple[str, dict]:
    """yams p2p forget immediately revokes the peer's SPKI pin on the live listener."""
    m.cmd_up(make_up_args(image, nodes=2, log_level=opts.log_level))
    m.cmd_seed(make_seed_args(docs_per_node=2, topics=2, settle=3))
    assert_converged(m, timeout=opts.timeout)

    n1, n2 = m.nodes
    # Disconnect reconnect loop on n2 first so we control the exact test dial.
    m.yams(n2, "p2p", "disconnect", n1["node_id"], "--json")

    fg = m.yams(n1, "p2p", "forget", n2["node_id"], "--json")
    if fg.returncode != 0:
        raise AssertionError(f"p2p forget failed on n1: {fg.stdout}{fg.stderr}")

    peers_after = m.p2p_json(n1, "peers")
    peer_list = peers_after.get("peers", peers_after) if isinstance(peers_after, dict) else peers_after
    if peer_list:
        for entry in peer_list:
            if isinstance(entry, dict) and entry.get("node_id") == n2["node_id"]:
                raise AssertionError(f"n2 still listed in n1 peers after forget: {peers_after}")

    # Without restarting n1, n2's dial must now be rejected because allow_first_contact=false
    # and n1 disallowed n2's SPKI pin on the live TLS listener.
    conn = f"{n1['name']}:{mesh_mod.LISTEN_PORT}?pin={n1['spki_pin']}"
    rejected = m.yams(n2, "p2p", "connect", conn, timeout=30)
    if rejected.returncode == 0:
        raise AssertionError(
            f"n2 reconnected to n1 after forget without restart! stdout={rejected.stdout}"
        )

    return "forget removed peer and live listener immediately rejected reconnect", {
        "reject_rc": rejected.returncode,
        "reject_msg": (rejected.stdout + rejected.stderr).strip()[:300],
    }


def scenario_partition_heal(m: mesh_mod.Mesh, image: str,
                            opts: argparse.Namespace) -> tuple[str, dict]:
    """3-node mesh: partition n3, diverge on both sides, heal, and converge cleanly."""
    m.cmd_up(make_up_args(image, nodes=3, log_level=opts.log_level))
    m.cmd_seed(make_seed_args(docs_per_node=2, topics=2, settle=3))
    assert_converged(m, timeout=opts.timeout)

    m.cmd_chaos(argparse.Namespace(action="partition", node="n3", delay_ms=0, loss=0.0))
    m.cmd_seed(make_seed_args(docs_per_node=3, topics=3, settle=3, only_nodes="n1,n2"))
    m.cmd_seed(make_seed_args(docs_per_node=3, topics=3, settle=3, only_nodes="n3"))
    m.cmd_chaos(argparse.Namespace(action="heal", node="n3", delay_ms=0, loss=0.0))

    assert_converged(m, timeout=opts.timeout)
    return f"partition/diverge/heal converged all {len(m.state['docs'])} docs", {
        "docs": len(m.state["docs"])
    }


def scenario_kill_netem_recovery(m: mesh_mod.Mesh, image: str,
                                 opts: argparse.Namespace) -> tuple[str, dict]:
    """3-node mesh: netem latency+loss on n1, SIGKILL n2, seed on n1/n3, restart n2, converge."""
    m.cmd_up(make_up_args(image, nodes=3, log_level=opts.log_level))
    m.cmd_seed(make_seed_args(docs_per_node=2, topics=2, settle=3))
    assert_converged(m, timeout=opts.timeout)

    n2 = m.node_by_name("n2")
    m.cmd_chaos(argparse.Namespace(action="netem", node="n1", delay_ms=150, loss=5.0))
    try:
        m.cmd_chaos(argparse.Namespace(action="kill", node="n2", delay_ms=0, loss=0.0))
        m.cmd_seed(make_seed_args(docs_per_node=3, topics=3, settle=3, only_nodes="n1,n3"))
        m.cmd_chaos(argparse.Namespace(action="start", node="n2", delay_ms=0, loss=0.0))
        wait_for_daemon(m, n2, timeout=90)
        assert_converged(m, timeout=opts.timeout)
    finally:
        m.cmd_chaos(argparse.Namespace(action="netem-clear", node="n1", delay_ms=0, loss=0.0))
    return f"netem(150ms,5%)+kill(n2)+recover converged all {len(m.state['docs'])} docs", {
        "docs": len(m.state["docs"])
    }


def scenario_idle_constrained(m: mesh_mod.Mesh, image: str,
                              opts: argparse.Namespace) -> tuple[str, dict]:
    """3-node constrained mesh (2 CPU, 2GiB RAM): converge then assert bounded idle CPU/RAM."""
    m.cmd_up(make_up_args(
        image, nodes=3, cpus=2.0, memory="2g", log_level=opts.log_level
    ))
    m.cmd_seed(make_seed_args(docs_per_node=4, topics=4, settle=5))
    assert_converged(m, timeout=opts.timeout)

    idle_out = m.work / "artifacts" / "idle"
    rc = m.cmd_idle(argparse.Namespace(
        seconds=opts.idle_seconds,
        interval=5,
        max_cpu=opts.max_cpu,
        threads=True,
        out=str(idle_out),
    ))
    summary = {}
    idle_json = idle_out / "idle.json"
    if idle_json.exists():
        summary = json.loads(idle_json.read_text(encoding="utf-8"))
    if rc != 0:
        raise AssertionError(f"idle check exited {rc} (max_cpu={opts.max_cpu}%): {summary}")
    return f"idle {opts.idle_seconds}s under max_cpu={opts.max_cpu}% passed", {"idle": summary}


SCENARIOS = {
    "baseline": scenario_baseline,
    "first_contact_restart": scenario_first_contact_restart,
    "forget_revoke": scenario_forget_revoke,
    "partition_heal": scenario_partition_heal,
    "kill_netem_recovery": scenario_kill_netem_recovery,
    "idle_constrained": scenario_idle_constrained,
}


def run_suite(args: argparse.Namespace) -> int:
    if args.list:
        for name, fn in SCENARIOS.items():
            doc = (fn.__doc__ or "").strip().splitlines()[0]
            print(f"  {name:24s} {doc}")
        return 0

    if bool(args.build_dir) == bool(args.deb) and not args.image:
        mesh_mod.die("pass one of --build-dir, --deb, or --image")

    if args.scenarios == "all":
        selected = list(SCENARIOS.keys())
    else:
        selected = [s.strip() for s in args.scenarios.split(",") if s.strip()]
        unknown = [s for s in selected if s not in SCENARIOS]
        if unknown:
            mesh_mod.die(f"unknown scenario(s): {', '.join(unknown)} "
                         f"(valid: {', '.join(SCENARIOS.keys())})")

    work = Path(args.work).resolve()
    work.mkdir(parents=True, exist_ok=True)
    own_image = not bool(args.image)
    image = args.image or f"yamsmesh-suite:{int(time.time())}-{uuid.uuid4().hex[:6]}"
    if own_image:
        build_shared_image(work, args.build_dir, args.deb, args.base, image)

    results: list[ScenarioResult] = []
    try:
        for name in selected:
            fn = SCENARIOS[name]
            sc_work = work / name
            artifacts = sc_work / "artifacts"
            m = mesh_mod.Mesh(sc_work)
            mesh_mod.log(f"=== SCENARIO {name} ===")
            t0 = time.monotonic()
            passed = False
            detail = ""
            extra: dict = {}
            try:
                detail, extra = fn(m, image, args)
                passed = True
                mesh_mod.log(f"PASS {name} ({round(time.monotonic() - t0, 1)}s): {detail}")
            except BaseException as exc:
                detail = f"{type(exc).__name__}: {exc}"
                mesh_mod.log(f"FAIL {name} ({round(time.monotonic() - t0, 1)}s): {detail}")
                traceback.print_exc()
            finally:
                try:
                    if m.state.get("nodes"):
                        m.collect(artifacts)
                except BaseException:
                    pass
                if passed or not args.keep_on_fail:
                    try:
                        m.cmd_down(argparse.Namespace(keep_image=True, purge=True))
                    except BaseException:
                        pass
            results.append(ScenarioResult(
                name=name,
                passed=passed,
                seconds=round(time.monotonic() - t0, 1),
                detail=detail,
                artifacts=str(artifacts),
                extra=extra,
            ))
    finally:
        if own_image and not args.keep_image:
            mesh_mod.run(["docker", "rmi", image], check=False)

    # Write unified report
    summary_payload = {
        "image": image,
        "build_dir": args.build_dir,
        "deb": args.deb,
        "passed": sum(1 for r in results if r.passed),
        "total": len(results),
        "results": [r.__dict__ for r in results],
    }
    (work / "suite_summary.json").write_text(
        json.dumps(summary_payload, indent=2), encoding="utf-8"
    )
    lines = [
        "# P2P Isolated Scenario Suite Report",
        "",
        f"- build: `{args.build_dir or args.deb or args.image}`",
        f"- passed: **{summary_payload['passed']}/{summary_payload['total']}**",
        "",
        "| scenario | status | duration | detail |",
        "|---|---|---|---|",
    ]
    for r in results:
        status = "PASS" if r.passed else "FAIL"
        safe_detail = r.detail.replace("|", "\\|").replace("\n", " ")
        lines.append(f"| `{r.name}` | {status} | {r.seconds}s | {safe_detail} |")
    report_path = work / "SUITE_REPORT.md"
    report_path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    mesh_mod.log(f"suite report: {report_path}")
    print("\n".join(lines))
    return 0 if all(r.passed for r in results) else 1


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description=__doc__,
                                formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--list", action="store_true", help="list available scenarios and exit")
    p.add_argument("--work",
                   default=os.environ.get("MESH_SUITE_WORK",
                                          str(mesh_mod.REPO / "build" / "p2p_mesh_suite")),
                   help="root directory for per-scenario state and artifacts")
    p.add_argument("--build-dir", help="host build dir containing yams-cli and yams-daemon")
    p.add_argument("--deb", help="released .deb to install instead of a build dir")
    p.add_argument("--image", help="reuse an existing Docker image tag")
    p.add_argument("--base", help="base image (default debian:testing-slim; ubuntu:24.04 for --deb)")
    p.add_argument("--scenarios", default="all",
                   help="comma-separated scenario names or 'all' (default: all)")
    p.add_argument("--timeout", type=int, default=180,
                   help="per-converge timeout in seconds (default: 180)")
    p.add_argument("--idle-seconds", type=int, default=60,
                   help="idle sampling window for idle_constrained (default: 60)")
    p.add_argument("--max-cpu", type=float, default=15.0,
                   help="max mean CPU%% per node for idle_constrained (default: 15.0)")
    p.add_argument("--log-level", default="info")
    p.add_argument("--keep-image", action="store_true", help="keep the shared Docker image")
    p.add_argument("--keep-on-fail", action="store_true",
                   help="leave a failed scenario's containers running for inspection")
    return p


if __name__ == "__main__":
    sys.exit(run_suite(build_parser().parse_args()))
