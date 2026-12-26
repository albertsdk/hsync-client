# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""Black-box tests: files moved into/out of the synced tree over P2P.

Regression for the lost move-in: a file atomically renamed into the watched
tree from outside (drag & drop, ``mv``, extraction tools, atomic publishers)
produces only an unmatched ``IN_MOVED_TO``. The standard watchdog emitter
collapsed that into ``FileCreatedEvent``, which the handler drops (on inotify
content propagates via ``on_closed``, which a move-in never fires), so the
file was never broadcast until the next periodic resync. The full-event
emitter plus the ``on_moved`` mapping now propagate a move-in as a create and
a move-out as a delete.

Requires HSYNC_BB_P2P=1 to run.
"""

import os
import time
from pathlib import Path

import pytest

from .p2p_helpers import (
    _p2p_start,
    _terminate,
    _wait_for_file,
    _wait_for_slave_events,
    _wait_for_text_in_stderr,
    _wait_until,
)

_P2P_ENABLED = os.environ.get("HSYNC_BB_P2P") == "1"
_P2P_REASON = (
    "P2P e2e needs loopback mDNS + two live client instances; set HSYNC_BB_P2P=1 to enable"
)

pytestmark = pytest.mark.skipif(not _P2P_ENABLED, reason=_P2P_REASON)


def _staging_dir(master_dir: Path) -> Path:
    """Sibling staging dir of *master_dir* (same filesystem, outside the tree)."""
    staging = Path(str(master_dir) + "_staging")
    staging.mkdir(parents=True, exist_ok=True)
    return staging


def _deposit(master_dir: Path, name: str, rel: str, content: bytes) -> None:
    """Atomically move *name* into ``master_dir/<rel>`` from a sibling staging dir."""
    staging = _staging_dir(master_dir)
    src = staging / f"{len(rel)}-{name}"
    src.write_bytes(content)
    dest = Path(master_dir) / rel
    dest.parent.mkdir(parents=True, exist_ok=True)
    os.replace(src, dest)


def _wait_for_file_removed(path: str, timeout: float) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if not Path(path).exists():
            return True
        time.sleep(0.2)
    return False


class TestP2PMoveEvents:
    """Move-in from outside and move-out to outside propagate to the slave."""

    @pytest.mark.flaky(reruns=3, reruns_delay=5)
    def test_move_in_from_outside_syncs(self, p2p_master_dir, p2p_slave_dir, p2p_bucket):
        """A file moved into the tree root (regression) or a subdir reaches the slave."""
        # Given a serving master and a slave ready to watch for events
        master = _p2p_start(p2p_master_dir, p2p_bucket, prefer_master=True)
        try:
            assert _wait_for_text_in_stderr(master, "Registered mDNS service", timeout=15), (
                "Master mDNS service did not register"
            )
            slave = _p2p_start(p2p_slave_dir, p2p_bucket, never_master=True)
            try:
                assert _wait_for_slave_events(slave, timeout=90), (
                    "Slave did not become ready (watcher live + handshake done)"
                )

                root_content = b"moved into the root\n"
                sub_content = b"moved into a subdir\n"
                # When two files are moved into the tree (root and a subdir)
                # The root-level deposit is the regression case: its event is
                # an unmatched IN_MOVED_TO on the root watch.
                _deposit(Path(p2p_master_dir), "root-file.bin", "root-file.bin", root_content)
                _deposit(Path(p2p_master_dir), "sub-file.bin", "sub/sub-file.bin", sub_content)

                root_slave = str(Path(p2p_slave_dir) / "root-file.bin")
                sub_slave = str(Path(p2p_slave_dir) / "sub" / "sub-file.bin")
                # Then both reach the slave with the same content
                assert _wait_for_file(root_slave, timeout=30), (
                    "File moved into the tree root never reached the slave"
                )
                assert _wait_for_file(sub_slave, timeout=30), (
                    "File moved into a subdir never reached the slave"
                )
                assert Path(root_slave).read_bytes() == root_content
                assert Path(sub_slave).read_bytes() == sub_content
            finally:
                _terminate(slave)
        finally:
            _terminate(master)

    @pytest.mark.flaky(reruns=3, reruns_delay=5)
    def test_move_out_of_tree_deletes_on_slave(self, p2p_master_dir, p2p_slave_dir, p2p_bucket):
        """A file moved out of the tree is deleted on the slave."""
        # Given a serving master and a slave ready to watch for events
        master = _p2p_start(p2p_master_dir, p2p_bucket, prefer_master=True)
        try:
            assert _wait_for_text_in_stderr(master, "Registered mDNS service", timeout=15), (
                "Master mDNS service did not register"
            )
            slave = _p2p_start(p2p_slave_dir, p2p_bucket, never_master=True)
            try:
                assert _wait_for_slave_events(slave, timeout=90), (
                    "Slave did not become ready (watcher live + handshake done)"
                )

                # Given the baseline file already synced on the slave
                # Establish the file first (ordinary in-place write → close).
                (Path(p2p_master_dir) / "leaving.txt").write_bytes(b"leaving\n")
                slave_copy = str(Path(p2p_slave_dir) / "leaving.txt")
                assert _wait_for_file(slave_copy, timeout=30), (
                    "Baseline file never reached the slave"
                )

                # When the file is moved out of the tree
                # Move it out of the tree: an unmatched IN_MOVED_FROM.
                staging = _staging_dir(Path(p2p_master_dir))
                os.replace(Path(p2p_master_dir) / "leaving.txt", staging / "leaving.txt")

                # Then it is deleted on the slave
                assert _wait_for_file_removed(slave_copy, timeout=30), (
                    "File moved out of the tree was not deleted on the slave"
                )
            finally:
                _terminate(slave)
        finally:
            _terminate(master)


@pytest.fixture
def three_devices(tmp_path, p2p_bucket):
    """A serving master and two slaves: ``(folders, start, stop)`` by device name."""
    folders = {name: tmp_path / name for name in ("master", "a", "b")}
    running = {}

    def start(name: str) -> None:
        serving = name == "master"
        running[name] = _p2p_start(
            str(folders[name]), p2p_bucket, prefer_master=serving, never_master=not serving
        )
        if serving:
            assert _wait_for_text_in_stderr(running[name], "Registered mDNS service", timeout=15)
        else:
            assert _wait_for_slave_events(running[name], timeout=90)

    for folder in folders.values():
        folder.mkdir()
    try:
        for name in folders:
            start(name)
        yield folders, start, lambda name: _terminate(running[name])
    finally:
        for process in running.values():
            _terminate(process)


def _assert_all_hold(folders, content: dict[str, bytes], timeout: float = 20) -> None:
    def held(folder: Path) -> dict[str, bytes]:
        files = (p for p in folder.rglob("*") if p.is_file() and not p.name.startswith("."))
        return {str(p.relative_to(folder)): p.read_bytes() for p in files}

    settled = _wait_until(lambda: all(held(f) == content for f in folders), timeout=timeout)
    assert settled, {f.name: held(f) for f in folders}


class TestChangesAfterARename:
    """What follows a rename on the same path is a change of its own."""

    def test_a_change_on_the_master_reaches_the_device_that_renamed(self, three_devices):
        folders, _start, _stop = three_devices
        master, a = folders["master"], folders["a"]
        everyone = list(folders.values())
        (a / "f").write_bytes(b"one")
        _assert_all_hold(everyone, {"f": b"one"})
        time.sleep(2)  # past the delete and touch coalescing windows

        (a / "f").rename(a / "g")
        _assert_all_hold(everyone, {"g": b"one"})
        (master / "g").write_bytes(b"two")
        # Well inside the 10 s an inbound origin is remembered for.
        _assert_all_hold(everyone, {"g": b"two"}, timeout=8)

    def test_a_rename_undone_while_a_device_is_offline_keeps_the_file(self, three_devices):
        folders, start, stop = three_devices
        a = folders["a"]
        everyone = list(folders.values())
        (a / "f").write_bytes(b"data")
        _assert_all_hold(everyone, {"f": b"data"})
        time.sleep(2)
        (a / "f").rename(a / "g")
        _assert_all_hold(everyone, {"g": b"data"})
        time.sleep(2)

        stop("b")
        (a / "g").rename(a / "f")
        _assert_all_hold([folders["master"], a], {"f": b"data"})
        time.sleep(2)
        start("b")

        _assert_all_hold(everyone, {"f": b"data"})
        time.sleep(5)
        _assert_all_hold(everyone, {"f": b"data"}, timeout=1)
