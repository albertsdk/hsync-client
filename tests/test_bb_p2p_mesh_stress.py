# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""Stress tests — P2P mesh (master + N slaves) load/replication harness (black-box).

The pairwise harness (``test_bb_p2p_stress.py``) measures one master→slave
lane. This module scales the same loopback-mDNS setup to a mesh of N slaves,
which is the only way to exercise the paths a pair never reaches: master
fan-out to many WSS subscribers, slave→master→slaves relay of concurrent
writers, the peer-offload lane (a slave served by another seeder instead of the
master) and re-election after the master leaves.

Observables are public only: the synced trees (``stress_tree.verify_tree``),
the ``--events-json-fd`` stream (``transfer`` events with ``source_cid`` mark a
peer-served download), the documented log markers (``[READY]``,
``This client is the MASTER``) and ``/proc`` resource counters of each process.

Opt-in: ``HSYNC_BB_STRESS=1``. ``HSYNC_BB_STRESS_PEERS`` is a comma list of
slave counts (default ``3``); the tree scale reuses the shared
``HSYNC_BB_STRESS_*`` knobs.
"""

import os
import shutil
import signal
import subprocess
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from pathlib import Path

import pytest

from . import stress_tree
from .p2p_helpers import (
    _events,
    _p2p_log_path,
    _p2p_start,
    _terminate,
    _wait_for_slave_events,
    _wait_for_text_in_stderr,
    assert_realtime_watcher,
)

_ENABLED = os.environ.get("HSYNC_BB_STRESS") == "1"
_REASON = "Stress tests are opt-in; set HSYNC_BB_STRESS=1 to enable"

pytestmark = pytest.mark.skipif(not _ENABLED, reason=_REASON)

# Read at import time: the autouse env-isolation fixture scrubs HSYNC_* before
# each test body.
_K = stress_tree.stress_knobs("p2p")
_PEERS = [int(x) for x in os.environ.get("HSYNC_BB_STRESS_PEERS", "3").split(",") if x.strip()]
_PEER_ROLE = os.environ.get("HSYNC_BB_STRESS_PEER_ROLE") or None
# Diagnostic: run every peer with ``-v`` (debug lines in the per-peer logs).
_DEBUG_ARGS: tuple[str, ...] = ("-v",) if os.environ.get("HSYNC_BB_STRESS_DEBUG") == "1" else ()
_MASTER_MARKER = "This client is the MASTER"
# Peers run as distinct hosts 127.0.0.<_HOST_BASE + i>; 127.0.0.1 is skipped
# because the master keys loopback requests by CID (relayed peers), not by IP.
_HOST_BASE = 2


@dataclass
class _Peer:
    name: str
    root: Path
    proc: subprocess.Popen
    events: Path
    cpu0: float = 0.0
    extra: dict[str, object] = field(default_factory=dict)


def _proc_cpu_seconds(pid: int) -> float:
    """utime+stime of the whole process (exited threads included), 0 if gone."""
    try:
        raw = Path(f"/proc/{pid}/stat").read_text()
    except OSError:
        return 0.0
    fields = raw[raw.rfind(")") + 2 :].split()
    return (int(fields[11]) + int(fields[12])) / float(os.sysconf("SC_CLK_TCK"))


def _proc_status_kib(pid: int, key: str) -> int:
    try:
        for line in Path(f"/proc/{pid}/status").read_text().splitlines():
            if line.startswith(key + ":"):
                return int(line.split()[1])
    except OSError:
        pass
    return 0


def _proc_threads(pid: int) -> int:
    return _proc_status_kib(pid, "Threads")


def _peer_downloads(peer: _Peer) -> tuple[int, int]:
    """(downloads, peer-served downloads) from the peer's structured events."""
    total = served = 0
    for ev in _events(str(peer.events)):
        if ev.get("event") == "transfer" and ev.get("op") == "download":
            total += 1
            if ev.get("source_cid"):
                served += 1
    return total, served


def _log_count(peer: _Peer, needle: str) -> int:
    path = Path(_p2p_log_path(str(peer.root)))
    if not path.exists():
        return 0
    return sum(1 for line in path.read_text(errors="replace").splitlines() if needle in line)


def _start_peer(tmp_path: Path, name: str, bucket: str, host: int, **kwargs) -> _Peer:
    """Start one peer as distinct host ``127.0.0.<host>`` (its own per-IP share)."""
    root = tmp_path / name
    root.mkdir()
    events = tmp_path / f"{name}.events.jsonl"
    extra_args: tuple[str, ...] = (
        *_DEBUG_ARGS,
        *(("--peer-role", _PEER_ROLE) if _PEER_ROLE else ()),
    )
    proc = _p2p_start(
        str(root),
        bucket,
        events_path=str(events),
        extra_args=extra_args,
        source_ip=f"127.0.0.{host}",
        **kwargs,
    )
    return _Peer(name=name, root=root, proc=proc, events=events)


def _start_mesh(tmp_path: Path, bucket: str, n_slaves: int, *, never_master: bool) -> list[_Peer]:
    """Start a prefer-master peer and *n_slaves* slaves; return them all READY."""
    master = _start_peer(tmp_path, "master", bucket, _HOST_BASE, prefer_master=True)
    peers = [master]
    assert _wait_for_text_in_stderr(master.proc, "Registered mDNS service", timeout=15)
    for i in range(n_slaves):
        peers.append(
            _start_peer(
                tmp_path, f"slave{i}", bucket, _HOST_BASE + 1 + i, never_master=never_master
            )
        )
    for peer in peers[1:]:
        assert _wait_for_slave_events(peer.proc, timeout=120), f"{peer.name} not READY"
    assert _wait_for_text_in_stderr(master.proc, _MASTER_MARKER, timeout=30)
    for peer in peers:
        assert_realtime_watcher(peer.proc, peer.name)
        peer.cpu0 = _proc_cpu_seconds(peer.proc.pid)
    return peers


def _converge_all(
    replicas: list[_Peer], manifest: stress_tree.Manifest
) -> dict[str, tuple[list[stress_tree.Mismatch], float]]:
    """Quiet-poll every replica in parallel; return ``{name: (mismatches, t_sync)}``."""

    def one(peer: _Peer) -> tuple[str, tuple[list[stress_tree.Mismatch], float]]:
        mismatches, _stats, t_sync, _t_verify = stress_tree.converge_quiet_poll(
            peer.root,
            manifest,
            mode="p2p",
            timeout=float(_K["timeout"]),
            poll_interval=float(_K["poll_interval"]),
            mtime_tolerance=float(_K["mtime_tolerance"]),
        )
        return peer.name, (mismatches, t_sync)

    with ThreadPoolExecutor(max_workers=len(replicas)) as pool:
        return dict(pool.map(one, replicas))


def _report(scenario: str, n_slaves: int, peers: list[_Peer], results, manifest, extra=None):
    n_files, n_dirs, total_bytes = stress_tree.manifest_totals(manifest)
    print(
        f"\n[MESH] scenario={scenario} slaves={n_slaves} files={n_files} dirs={n_dirs} "
        f"MiB={total_bytes / 2**20:.1f} {extra or ''}"
    )
    for peer in peers:
        mism, t_sync = results.get(peer.name, ([], None))
        dl, served = _peer_downloads(peer)
        cpu = _proc_cpu_seconds(peer.proc.pid) - peer.cpu0
        t = f"{t_sync:6.2f}s" if t_sync is not None else "   n/a "
        print(
            f"  {peer.name:8} t_sync={t} mism={len(mism):3} dl={dl:5} peer_served={served:5} "
            f"cpu={cpu:6.2f}s rss_peak={_proc_status_kib(peer.proc.pid, 'VmHWM') / 1024:6.1f}MiB "
            f"threads={_proc_threads(peer.proc.pid):3} "
            f"rate_limited={_log_count(peer, 'P2P request rate limited')} "
            f"warn={_log_count(peer, ' WARNING: ')} err={_log_count(peer, ' ERROR: ')}"
        )


def _assert_converged(results) -> None:
    bad = {name: m for name, (m, _t) in results.items() if m}
    if bad:
        name, mism = next(iter(bad.items()))
        lines = "\n  ".join(str(m) for m in mism[:15])
        raise AssertionError(f"{sorted(bad)} diverged; first ({name}):\n  {lines}")


def _gen(root: Path, seed: int, n_files: int, n_dirs: int) -> stress_tree.Manifest:
    return stress_tree.generate(
        root,
        seed=seed,
        n_files=n_files,
        n_dirs=n_dirs,
        max_depth=int(_K["max_depth"]),
        max_file_size=int(_K["max_file_size"]),
    )


@pytest.fixture
def outside_staging(monkeypatch):
    """Keep subtree generation artifacts outside the synced root (``peer/wN`` → ``peer-wN.*``).

    ``stress_tree`` stages files and writes its manifest next to the root it
    generates into; for a subtree root that sibling sits inside the synced
    tree and would replicate as an unexpected entry.
    """

    def outside(root: Path, suffix: str) -> Path:
        root = Path(root)
        return root.parent.parent / f"{root.parent.name}-{root.name}{suffix}"

    def deposit_dir(root: Path) -> Path:
        staging = outside(root, ".stress-deposit")
        staging.mkdir(parents=True, exist_ok=True)
        return staging

    monkeypatch.setattr(stress_tree, "_deposit_dir", deposit_dir)
    monkeypatch.setattr(
        stress_tree, "manifest_path", lambda root: outside(root, ".stress.manifest.json")
    )


def _terminate_all(peers: list[_Peer]) -> None:
    for peer in peers:
        _terminate(peer.proc)


@pytest.fixture
def mesh_dir(tmp_path, request):
    """``tmp_path`` whose replica trees are dropped once the test passed.

    Every scenario replicates the whole tree on each peer, so a few runs fill
    the temp volume; the per-peer logs and event streams are kept, and a failed
    test keeps everything for diagnosis.
    """
    yield tmp_path
    report = getattr(request.node, "rep_call", None)
    if report is not None and report.passed:
        for child in tmp_path.iterdir():
            if child.is_dir():
                shutil.rmtree(child, ignore_errors=True)


@pytest.mark.parametrize("n_slaves", _PEERS)
def test_mesh_fanout(mesh_dir: Path, p2p_bucket, n_slaves: int) -> None:
    """A burst on the master converges on every slave."""
    peers = []
    try:
        peers = _start_mesh(mesh_dir, p2p_bucket, n_slaves, never_master=True)
        manifest = _gen(peers[0].root, int(_K["seed"]), int(_K["n_files"]), int(_K["n_dirs"]))
        t0 = time.perf_counter()
        results = _converge_all(peers[1:], manifest)
        _report(
            "fanout", n_slaves, peers, results, manifest, f"wall={time.perf_counter() - t0:.2f}s"
        )
        _assert_converged(results)
    finally:
        _terminate_all(peers)


@pytest.mark.parametrize("n_slaves", _PEERS)
def test_mesh_late_joiner(mesh_dir: Path, p2p_bucket, n_slaves: int) -> None:
    """A slave joining a converged mesh is served (partly) by seeders."""
    peers = []
    try:
        peers = _start_mesh(mesh_dir, p2p_bucket, n_slaves - 1, never_master=True)
        manifest = _gen(peers[0].root, int(_K["seed"]), int(_K["n_files"]), int(_K["n_dirs"]))
        _assert_converged(_converge_all(peers[1:], manifest))
        # Give the seeders time to publish their inventories to the master.
        time.sleep(3)
        joiner = _start_peer(
            mesh_dir, "joiner", p2p_bucket, _HOST_BASE + len(peers), never_master=True
        )
        peers.append(joiner)
        t0 = time.perf_counter()
        results = _converge_all([joiner], manifest)
        t_ready = time.perf_counter() - t0
        _report("late_joiner", n_slaves, peers, results, manifest, f"wall={t_ready:.2f}s")
        _assert_converged(results)
    finally:
        _terminate_all(peers)


@pytest.mark.parametrize("n_slaves", _PEERS)
def test_mesh_multi_writer(mesh_dir: Path, p2p_bucket, outside_staging, n_slaves: int) -> None:
    """Every peer writes its own subtree concurrently; all converge on the union."""
    peers = []
    try:
        peers = _start_mesh(mesh_dir, p2p_bucket, n_slaves, never_master=True)
        per_writer = max(1, int(_K["n_files"]) // len(peers))
        per_dirs = max(1, int(_K["n_dirs"]) // len(peers))

        def write(idx_peer: tuple[int, _Peer]) -> stress_tree.Manifest:
            idx, peer = idx_peer
            sub = f"w{idx}"
            part = _gen(peer.root / sub, int(_K["seed"]) + 1000 + idx, per_writer, per_dirs)
            st = (peer.root / sub).stat()
            out: stress_tree.Manifest = {
                sub: {"type": "dir", "mode": st.st_mode & 0o777, "mtime": int(st.st_mtime)}
            }
            out.update({f"{sub}/{rel}": entry for rel, entry in part.items()})
            return out

        with ThreadPoolExecutor(max_workers=len(peers)) as pool:
            parts = list(pool.map(write, enumerate(peers)))
        manifest: stress_tree.Manifest = {}
        for part in parts:
            manifest.update(part)
        t0 = time.perf_counter()
        results = _converge_all(peers, manifest)
        _report(
            "multi_writer",
            n_slaves,
            peers,
            results,
            manifest,
            f"wall={time.perf_counter() - t0:.2f}s",
        )
        _assert_converged(results)
    finally:
        _terminate_all(peers)


@pytest.mark.parametrize("how", ["term", "kill"])
@pytest.mark.parametrize("n_slaves", _PEERS)
def test_mesh_master_failover(
    mesh_dir: Path, p2p_bucket, outside_staging, n_slaves: int, how: str
) -> None:
    """The master leaves; a slave is re-elected and a new burst converges."""
    peers = []
    try:
        peers = _start_mesh(mesh_dir, p2p_bucket, n_slaves, never_master=False)
        manifest = _gen(
            peers[0].root, int(_K["seed"]), int(_K["n_files"]) // 3, int(_K["n_dirs"]) // 3
        )
        _assert_converged(_converge_all(peers[1:], manifest))

        old = peers.pop(0)
        t0 = time.monotonic()
        if how == "kill":
            old.proc.send_signal(signal.SIGKILL)
        _terminate(old.proc)
        deadline = t0 + float(_K["timeout"])
        new_master = None
        while new_master is None and time.monotonic() < deadline:
            new_master = next((p for p in peers if _log_count(p, _MASTER_MARKER) > 0), None)
            time.sleep(0.2)
        t_elect = time.monotonic() - t0
        assert new_master is not None, f"no slave became master in {t_elect:.0f}s"
        # Every survivor must reconnect to the new master before the burst.
        others = [p for p in peers if p is not new_master]
        while time.monotonic() < deadline and any(_log_count(p, "[READY]") < 2 for p in others):
            time.sleep(0.2)
        t_ready = time.monotonic() - t0

        sub = new_master.root / "after-failover"
        burst = _gen(sub, int(_K["seed"]) + 7, max(1, int(_K["n_files"]) // 5), 5)
        st = sub.stat()
        manifest["after-failover"] = {
            "type": "dir",
            "mode": st.st_mode & 0o777,
            "mtime": int(st.st_mtime),
        }
        manifest.update({f"after-failover/{rel}": e for rel, e in burst.items()})
        t1 = time.perf_counter()
        results = _converge_all(others, manifest)
        _report(
            f"failover_{how}",
            n_slaves,
            peers,
            results,
            manifest,
            f"t_elect={t_elect:.2f}s t_all_ready={t_ready:.2f}s "
            f"new_master={new_master.name} burst_wall={time.perf_counter() - t1:.2f}s",
        )
        _assert_converged(results)
    finally:
        _terminate_all(peers)
        _terminate_all([old] if "old" in locals() else [])
