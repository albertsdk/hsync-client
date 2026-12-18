# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""Black-box tests for P2P file, directory, and symlink operations.

Requires HSYNC_BB_P2P=1 to run.
"""

import os
import time
from pathlib import Path

import pytest
from hsync_common.constants import HSYNCKEEP_FILENAME

from .p2p_helpers import (
    _events,
    _p2p_start,
    _stderr_text,
    _terminate,
    _wait_for_file,
    _wait_for_file_gone,
    _wait_for_master,
    _wait_for_slave_events,
    _wait_for_text_in_stderr,
    _wait_until,
    watcher_degraded_lines,
)

_P2P_ENABLED = os.environ.get("HSYNC_BB_P2P") == "1"
_P2P_REASON = (
    "P2P e2e needs loopback mDNS + two live client instances; set HSYNC_BB_P2P=1 to enable"
)

pytestmark = pytest.mark.skipif(not _P2P_ENABLED, reason=_P2P_REASON)


# =============================================================================
# File operations
# =============================================================================


class TestP2PPeerDownload:
    @pytest.mark.parametrize("peer_enabled", (True, False), ids=("peer", "master-only"))
    def test_one_shot_requester_download_path(
        self,
        peer_enabled,
        p2p_master_dir,
        p2p_slave_dir,
        p2p_bucket,
        tmp_path,
    ):
        """Distinct same-address CIDs seed exact bodies; a fetch opt-out stays master-only."""
        content = (b"peer-assisted-download\n" * 65536)[: 2 * 1024 * 1024]
        source_path = Path(p2p_master_dir) / "peer-source.bin"
        source_path.write_bytes(content)
        master = _p2p_start(p2p_master_dir, p2p_bucket, prefer_master=True)
        try:
            _wait_for_master(master, p2p_slave_dir, p2p_bucket)
            seeder = _p2p_start(
                p2p_slave_dir,
                p2p_bucket,
                never_master=True,
                extra_args=("-v",),
            )
            try:
                seeded_path = Path(p2p_slave_dir) / source_path.name
                assert _wait_for_file(str(seeded_path), timeout=45), _stderr_text(seeder)
                assert _wait_for_slave_events(seeder, timeout=30), _stderr_text(seeder)
                time.sleep(2)

                requester_dir = tmp_path / "requester"
                requester_dir.mkdir()
                requester = _p2p_start(
                    str(requester_dir),
                    p2p_bucket,
                    never_master=True,
                    extra_args=("--once", "-v")
                    + (() if peer_enabled else ("--no-fetch-from-peers",)),
                )
                try:
                    requester.wait(timeout=60)
                    requester_output = _stderr_text(requester)
                    assert requester.returncode == 0, requester_output
                    assert (requester_dir / source_path.name).read_bytes() == content
                    seeder_output = _stderr_text(seeder)
                    if peer_enabled:
                        assert '/files/sources HTTP/1.1" 200' in requester_output
                        assert f"filename={source_path.name}&sha256=" in seeder_output, (
                            f"requester:\n{requester_output}\nseeder:\n{seeder_output}"
                        )
                        assert "source_cid=" in requester_output, requester_output
                    else:
                        assert '/files/sources HTTP/1.1" 200' not in requester_output
                        assert f"filename={source_path.name}&sha256=" not in seeder_output
                        assert "source_cid=" not in requester_output
                finally:
                    _terminate(requester)
            finally:
                _terminate(seeder)
        finally:
            _terminate(master)


class TestP2PFileDeletion:
    def test_file_deletion_propagates(self, p2p_master_dir, p2p_slave_dir, p2p_bucket):
        """File deleted on master → deleted on slave."""
        # Given a serving master with a synced file
        master = _p2p_start(p2p_master_dir, p2p_bucket, prefer_master=True)
        try:
            _wait_for_master(master, p2p_slave_dir, p2p_bucket)

            (Path(p2p_master_dir) / "to_delete.txt").write_bytes(b"delete-me\n")
            slave = _p2p_start(p2p_slave_dir, p2p_bucket, never_master=True)
            try:
                assert _wait_for_file(str(Path(p2p_slave_dir) / "to_delete.txt"), timeout=30), (
                    "File did not sync before deletion"
                )
                # The deletion propagates over the event channel: wait for it
                # or the unlink falls into the post-initial-sync blind spot.
                assert _wait_for_slave_events(slave), "Slave is not listening for master events"

                # When the file is deleted on the master
                (Path(p2p_master_dir) / "to_delete.txt").unlink()

                # Then it disappears on the slave
                assert _wait_for_file_gone(
                    str(Path(p2p_slave_dir) / "to_delete.txt"), timeout=30
                ), "Deleted file still present on slave"
            finally:
                _terminate(slave)
        finally:
            _terminate(master)


class TestP2POfflineEmptyDir:
    def test_directory_removed_while_offline_is_swept(
        self, p2p_master_dir, p2p_slave_dir, p2p_bucket
    ):
        """A folder emptied while the slave is offline must not linger as a shell.

        The file deletion travels as a tombstone, but a directory has no
        tombstone: only the sweep, run on the first cycle against a successful
        /dirs listing, can remove the empty folder the slave still holds.
        """
        master = _p2p_start(p2p_master_dir, p2p_bucket, prefer_master=True)
        try:
            _wait_for_master(master, p2p_slave_dir, p2p_bucket)
            (Path(p2p_master_dir) / "gone").mkdir()
            (Path(p2p_master_dir) / "gone" / "file.txt").write_bytes(b"x\n")

            slave = _p2p_start(p2p_slave_dir, p2p_bucket, never_master=True)
            try:
                assert _wait_for_file(str(Path(p2p_slave_dir) / "gone" / "file.txt"), timeout=30)
                assert _wait_for_slave_events(slave), "Slave is not listening"
            finally:
                _terminate(slave)

            # The master removes the folder (and its only file) while the slave
            # is down, so the slave never sees a live deletion event.
            (Path(p2p_master_dir) / "gone" / "file.txt").unlink()
            (Path(p2p_master_dir) / "gone").rmdir()
            assert _wait_for_file_gone(str(Path(p2p_master_dir) / "gone"), timeout=10)

            restarted = _p2p_start(p2p_slave_dir, p2p_bucket, never_master=True)
            try:
                assert _wait_for_file_gone(str(Path(p2p_slave_dir) / "gone"), timeout=30), (
                    "emptied directory still present on the restarted slave"
                )
            finally:
                _terminate(restarted)
        finally:
            _terminate(master)


class TestP2PIgnoreDelete:
    def test_keep_policy_preserves_file(self, p2p_master_dir, p2p_slave_dir, p2p_bucket):
        """--deletion-policy keeps the file on the slave when deleted on the master."""
        # Given a serving master with a synced file
        master = _p2p_start(p2p_master_dir, p2p_bucket, prefer_master=True)
        try:
            _wait_for_master(master, p2p_slave_dir, p2p_bucket)

            (Path(p2p_master_dir) / "keep_me.txt").write_bytes(b"keep\n")
            slave = _p2p_start(
                p2p_slave_dir,
                p2p_bucket,
                never_master=True,
                extra_args=("--deletion-policy", "keep"),
            )
            try:
                assert _wait_for_file(str(Path(p2p_slave_dir) / "keep_me.txt"), timeout=30)
                # Gate on the event channel: without it a missed broadcast
                # would make the "file preserved" assertion pass vacuously.
                assert _wait_for_slave_events(slave), "Slave is not listening for master events"

                # When the file is deleted on the master with --deletion-policy.
                # The event channel is best-effort: a single delete can fall in a
                # reconnect/blind-spot under a loaded suite, so regenerate it
                # within the same 30 s budget. The kept-delete log is still
                # required, so a missed broadcast cannot pass vacuously.
                target = Path(p2p_master_dir) / "keep_me.txt"
                slave_path = str(Path(p2p_slave_dir) / "keep_me.txt")
                deadline = time.monotonic() + 30
                while time.monotonic() < deadline:
                    if not target.exists():
                        target.write_bytes(b"keep\n")
                        assert _wait_for_file(slave_path, timeout=10)
                        # Let a polling fallback observe the re-creation before
                        # deleting it again, or both changes fold into one poll.
                        time.sleep(1.5)
                    target.unlink()
                    if _wait_for_text_in_stderr(slave, "[REMOTE DEL KEPT]", timeout=10):
                        break
                else:
                    watcher = "\n  ".join(watcher_degraded_lines(master) or ["live"])
                    pytest.fail(
                        "the slave never processed the inbound delete; "
                        f"master watcher:\n  {watcher}\n"
                        f"slave log tail:\n{_stderr_text(slave)[-3000:]}",
                        pytrace=False,
                    )
                assert "keep_me.txt" in _stderr_text(slave)
                assert (Path(p2p_slave_dir) / "keep_me.txt").exists(), (
                    "File was deleted on slave despite deletion protection"
                )
            finally:
                _terminate(slave)
        finally:
            _terminate(master)


class TestP2PFileRename:
    def test_file_rename_propagates(self, p2p_master_dir, p2p_slave_dir, p2p_bucket):
        """File renamed on master → renamed on slave."""
        # Given a serving master with a synced file
        master = _p2p_start(p2p_master_dir, p2p_bucket, prefer_master=True)
        try:
            _wait_for_master(master, p2p_slave_dir, p2p_bucket)

            (Path(p2p_master_dir) / "old_name.txt").write_bytes(b"renamed\n")
            slave = _p2p_start(p2p_slave_dir, p2p_bucket, never_master=True)
            try:
                assert _wait_for_file(str(Path(p2p_slave_dir) / "old_name.txt"), timeout=30)
                # The rename propagates over the event channel: wait for it
                # or the rename falls into the post-initial-sync blind spot.
                assert _wait_for_slave_events(slave), "Slave is not listening for master events"

                # When the file is renamed on the master
                (Path(p2p_master_dir) / "old_name.txt").rename(
                    Path(p2p_master_dir) / "new_name.txt"
                )

                # Then the new name appears and the old one disappears on the slave
                assert _wait_for_file(str(Path(p2p_slave_dir) / "new_name.txt"), timeout=30), (
                    "Renamed file did not appear on slave"
                )
                assert _wait_for_file_gone(str(Path(p2p_slave_dir) / "old_name.txt"), timeout=30), (
                    "Old file still present on slave after rename"
                )
            finally:
                _terminate(slave)
        finally:
            _terminate(master)


class TestP2PLargeFile:
    def test_large_file_sync(self, p2p_master_dir, p2p_slave_dir, p2p_bucket):
        """A 1 MB file syncs correctly."""
        # Given a serving master with a 1 MB file
        master = _p2p_start(p2p_master_dir, p2p_bucket, prefer_master=True)
        try:
            _wait_for_master(master, p2p_slave_dir, p2p_bucket)

            content = b"X" * (1024 * 1024)
            (Path(p2p_master_dir) / "big.bin").write_bytes(content)
            slave = _p2p_start(p2p_slave_dir, p2p_bucket, never_master=True)
            try:
                # When the slave starts and syncs
                # Then the large file is replicated byte-for-byte
                assert _wait_for_file(str(Path(p2p_slave_dir) / "big.bin"), timeout=60), (
                    "Large file did not sync"
                )
                assert (Path(p2p_slave_dir) / "big.bin").read_bytes() == content
            finally:
                _terminate(slave)
        finally:
            _terminate(master)


class TestP2PEmptyFile:
    def test_empty_file_sync(self, p2p_master_dir, p2p_slave_dir, p2p_bucket):
        """An empty file syncs correctly."""
        # Given a serving master with an empty file
        master = _p2p_start(p2p_master_dir, p2p_bucket, prefer_master=True)
        try:
            _wait_for_master(master, p2p_slave_dir, p2p_bucket)

            (Path(p2p_master_dir) / "empty.txt").write_bytes(b"")
            slave = _p2p_start(p2p_slave_dir, p2p_bucket, never_master=True)
            try:
                # When the slave starts and syncs
                # Then the empty file is replicated (0 bytes)
                assert _wait_for_file(str(Path(p2p_slave_dir) / "empty.txt"), timeout=30), (
                    "Empty file did not sync"
                )
                assert (Path(p2p_slave_dir) / "empty.txt").read_bytes() == b""
            finally:
                _terminate(slave)
        finally:
            _terminate(master)


class TestP2PUnicodeFilename:
    def test_unicode_filename_sync(self, p2p_master_dir, p2p_slave_dir, p2p_bucket):
        """File with Unicode characters in name syncs correctly."""
        # Given a serving master with a Unicode-named file
        master = _p2p_start(p2p_master_dir, p2p_bucket, prefer_master=True)
        try:
            _wait_for_master(master, p2p_slave_dir, p2p_bucket)

            (Path(p2p_master_dir) / "café_日本語_файл.txt").write_bytes(b"unicode\n")
            slave = _p2p_start(p2p_slave_dir, p2p_bucket, never_master=True)
            try:
                # When the slave starts and syncs
                # Then the Unicode-named file is replicated
                assert _wait_for_file(
                    str(Path(p2p_slave_dir) / "café_日本語_файл.txt"), timeout=30
                ), "Unicode filename did not sync"
            finally:
                _terminate(slave)
        finally:
            _terminate(master)


class TestP2PNestedDirectory:
    def test_nested_directory_sync(self, p2p_master_dir, p2p_slave_dir, p2p_bucket):
        """Deeply nested directory structure syncs correctly."""
        # Given a serving master with a deeply nested directory
        master = _p2p_start(p2p_master_dir, p2p_bucket, prefer_master=True)
        try:
            _wait_for_master(master, p2p_slave_dir, p2p_bucket)

            deep = Path(p2p_master_dir) / "a" / "b" / "c" / "d"
            deep.mkdir(parents=True)
            (deep / "deep.txt").write_bytes(b"nested\n")
            slave = _p2p_start(p2p_slave_dir, p2p_bucket, never_master=True)
            try:
                # When the slave starts and syncs
                # Then the nested directory tree is replicated
                assert _wait_for_file(
                    str(Path(p2p_slave_dir) / "a" / "b" / "c" / "d" / "deep.txt"), timeout=30
                ), "Nested directory did not sync"
            finally:
                _terminate(slave)
        finally:
            _terminate(master)


class TestP2PSymlink:
    def test_symlink_sync(self, p2p_master_dir, p2p_slave_dir, p2p_bucket):
        """Symlinked file on master → regular file on slave (symlink resolved)."""
        # Given a serving master with a target file and an in-bucket symlink
        master = _p2p_start(p2p_master_dir, p2p_bucket, prefer_master=True)
        try:
            _wait_for_master(master, p2p_slave_dir, p2p_bucket)

            target = Path(p2p_master_dir) / "target.txt"
            target.write_bytes(b"symlink-target\n")
            link = Path(p2p_master_dir) / "link.txt"
            link.symlink_to("target.txt")
            slave = _p2p_start(p2p_slave_dir, p2p_bucket, never_master=True)
            try:
                # When the slave starts and syncs
                # Then the link is replicated with the target's content
                assert _wait_for_file(str(Path(p2p_slave_dir) / "link.txt"), timeout=30), (
                    "Symlinked file did not sync"
                )
                assert (Path(p2p_slave_dir) / "link.txt").read_bytes() == b"symlink-target\n"
            finally:
                _terminate(slave)
        finally:
            _terminate(master)

    def test_symlink_delete_keeps_target(self, p2p_master_dir, p2p_slave_dir, p2p_bucket):
        """Deleting a synced link removes the LINK on every peer, never the
        target file it points to.

        Regression: the master's DELETE endpoint resolved the incoming path
        with full dereference, so deleting a link deleted the TARGET on the
        master and the event broadcast propagated the data loss to every
        peer.
        """
        # Given a synced link and its target on both peers
        master = _p2p_start(p2p_master_dir, p2p_bucket, prefer_master=True)
        try:
            _wait_for_master(master, p2p_slave_dir, p2p_bucket)

            target = Path(p2p_master_dir) / "target.txt"
            target.write_bytes(b"symlink-target\n")
            link = Path(p2p_master_dir) / "link.txt"
            link.symlink_to("target.txt")
            slave = _p2p_start(p2p_slave_dir, p2p_bucket, never_master=True)
            try:
                assert _wait_for_file(str(Path(p2p_slave_dir) / "link.txt"), timeout=30), (
                    "Symlink did not sync before deletion"
                )
                assert _wait_for_slave_events(slave), "Slave is not listening for master events"

                # When the link is deleted on the master
                link.unlink()

                # Then the LINK is removed on the slave…
                assert _wait_for_file_gone(str(Path(p2p_slave_dir) / "link.txt"), timeout=30), (
                    "Deleted link still present on slave"
                )
                # …and the target file survives on BOTH peers.
                assert target.exists(), "Target file was deleted on the master"
                assert (Path(p2p_slave_dir) / "target.txt").exists(), (
                    "Target file was deleted on the slave"
                )
                assert (Path(p2p_slave_dir) / "target.txt").read_bytes() == b"symlink-target\n"
            finally:
                _terminate(slave)
        finally:
            _terminate(master)

    def test_symlink_converges_without_oscillation(self, p2p_master_dir, p2p_slave_dir, p2p_bucket):
        """A synced link converges exactly once: no SYMLINK/DELETE oscillation.

        Regression: every re-emitted echo used to unlink+recreate the link on
        the master, whose watcher rebroadcast a delete+create pair for each
        application — a never-ending ping-pong between peers (visible as an
        unbounded stream of ``[REMOTE SYMLINK]``/``[REMOTE DELETE]`` lines).
        """
        # Given a synced link on both peers
        master = _p2p_start(p2p_master_dir, p2p_bucket, prefer_master=True)
        try:
            _wait_for_master(master, p2p_slave_dir, p2p_bucket)

            target = Path(p2p_master_dir) / "target.txt"
            target.write_bytes(b"symlink-target\n")
            link = Path(p2p_master_dir) / "link.txt"
            link.symlink_to("target.txt")
            slave = _p2p_start(p2p_slave_dir, p2p_bucket, never_master=True)
            try:
                assert _wait_for_file(str(Path(p2p_slave_dir) / "link.txt"), timeout=30), (
                    "Symlink did not sync"
                )
                assert _wait_for_slave_events(slave), "Slave is not listening for master events"

                # When any residual echoes settle over a quiet window
                _ = _stderr_text(slave)
                count_before = _stderr_text(slave).count("Creating symlink")
                time.sleep(5)
                count_after = _stderr_text(slave).count("Creating symlink")

                # Then the link survives and no further symlink application occurs
                assert (Path(p2p_slave_dir) / "link.txt").is_symlink(), (
                    "Slave link disappeared during convergence"
                )
                assert count_after == count_before, (
                    f"Symlink oscillation detected: {count_before} -> {count_after} "
                    "inbound applications without any local change"
                )
            finally:
                _terminate(slave)
        finally:
            _terminate(master)


class TestP2PEmptyDirectoryStatus:
    """The empty-directory verdict must settle on both peers."""

    def test_a_new_empty_directory_is_reported_synced_by_both_peers(
        self, p2p_master_dir, p2p_slave_dir, p2p_bucket, tmp_path
    ):
        """A folder created on the slave ends up "synced" on the slave *and* the master.

        Regression: the empty-directory verdict is matched on the ``.hsynckeep``
        identity both sides hold, and neither the master's request path
        (``POST /dirs``) nor the slave's own creation emitted one — the master
        never even created the sentinel (it runs no sync cycle). The folder
        therefore stayed "To sync" on the device that created it and "Local" on
        the replica, for good.
        """
        master_events = str(tmp_path / "master-events.jsonl")
        slave_events = str(tmp_path / "slave-events.jsonl")
        master = _p2p_start(
            p2p_master_dir, p2p_bucket, prefer_master=True, events_path=master_events
        )
        try:
            _wait_for_master(master, p2p_slave_dir, p2p_bucket)
            slave = _p2p_start(
                p2p_slave_dir, p2p_bucket, never_master=True, events_path=slave_events
            )
            try:
                assert _wait_for_text_in_stderr(slave, "Initial sync complete", timeout=60)
                assert _wait_for_slave_events(slave), "slave is not listening for events yet"

                (Path(p2p_slave_dir) / "newdir").mkdir()
                assert _wait_for_file(str(Path(p2p_master_dir) / "newdir"), timeout=30), (
                    "the empty directory never reached the master"
                )
                # The sentinel is what makes the folder survive and what the
                # verdicts match: both sides must hold one.
                for peer_dir in (p2p_master_dir, p2p_slave_dir):
                    assert _wait_for_file(
                        str(Path(peer_dir) / "newdir" / HSYNCKEEP_FILENAME), timeout=30
                    ), f"no empty-dir sentinel on {peer_dir}"

                def _settled(events_path: str) -> bool:
                    states = [
                        event["state"]
                        for event in _events(events_path)
                        if event.get("event") == "dir_status"
                        and Path(str(event.get("path", ""))).name == "newdir"
                    ]
                    return bool(states) and states[-1] == "synced" and "synced" in states

                assert _wait_until(lambda: _settled(slave_events), timeout=30), (
                    f"the creating peer never reported the folder as synced: "
                    f"{_events(slave_events)[-5:]}"
                )
                assert _wait_until(lambda: _settled(master_events), timeout=30), (
                    f"the replica never reported the folder as synced: "
                    f"{_events(master_events)[-5:]}"
                )
            finally:
                _terminate(slave)
        finally:
            _terminate(master)


class TestP2PDirectoryContent:
    """A directory that holds anything is never an empty-directory verdict.

    Regression: the verdict matched a ``.hsynckeep`` marker alone. A copy — the
    desktop's drag & drop import included — materialises every directory before
    its files, so both peers keep a marker in the directories that were empty for
    a moment. The status pass then classified those populated directories as
    empty ones (``to_download`` on the serving device, ``to_upload`` on the
    replica) and every ancestor folder row read "To sync" with all of its files
    synced.
    """

    _POPULATED = {"Album", "Sub"}
    _EMPTY = {"EmptyLeaf", "InnerEmpty"}

    def test_a_populated_tree_never_reports_a_folder_as_empty(
        self, p2p_master_dir, p2p_slave_dir, p2p_bucket, tmp_path
    ):
        master_events = str(tmp_path / "master-events.jsonl")
        slave_events = str(tmp_path / "slave-events.jsonl")
        master = _p2p_start(
            p2p_master_dir, p2p_bucket, prefer_master=True, events_path=master_events
        )
        try:
            _wait_for_master(master, p2p_slave_dir, p2p_bucket)
            slave = _p2p_start(
                p2p_slave_dir, p2p_bucket, never_master=True, events_path=slave_events
            )
            try:
                assert _wait_for_text_in_stderr(slave, "Initial sync complete", timeout=60)
                assert _wait_for_slave_events(slave), "slave is not listening for events yet"

                # The import order: every directory first, then the files.
                album = Path(p2p_master_dir) / "Album"
                (album / "Sub" / "EmptyLeaf").mkdir(parents=True)
                (album / "OnlyEmptyKids" / "InnerEmpty").mkdir(parents=True)
                (album / "file.txt").write_bytes(b"x\n")
                (album / "Sub" / "deep.txt").write_bytes(b"y\n")

                def _verdicts() -> list[tuple[str, str]]:
                    return [
                        (Path(str(event.get("path", ""))).name, str(event.get("state", "")))
                        for event in _events(master_events)
                        if event.get("event") == "dir_status"
                    ]

                def _settled() -> bool:
                    states = {name: state for name, state in _verdicts() if name in self._EMPTY}
                    return len(states) >= len(self._EMPTY) and all(
                        state == "synced" for state in states.values()
                    )

                assert _wait_until(_settled, timeout=60), (
                    f"empty folders never settled: {_verdicts()}"
                )
                pending = [
                    (name, state)
                    for name, state in _verdicts()
                    if name in self._POPULATED and state in {"to_upload", "to_download"}
                ]
                assert pending == [], f"populated directories reported as empty: {pending}"
            finally:
                _terminate(slave)
        finally:
            _terminate(master)


class TestP2PFileModification:
    def test_file_modification_propagates(self, p2p_master_dir, p2p_slave_dir, p2p_bucket):
        """File modified on master → updated on slave."""
        # Given a serving master with a synced file at version v1
        master = _p2p_start(p2p_master_dir, p2p_bucket, prefer_master=True)
        try:
            _wait_for_master(master, p2p_slave_dir, p2p_bucket)

            (Path(p2p_master_dir) / "mod.txt").write_bytes(b"v1\n")
            slave = _p2p_start(p2p_slave_dir, p2p_bucket, never_master=True)
            try:
                assert _wait_for_file(str(Path(p2p_slave_dir) / "mod.txt"), timeout=30)
                assert (Path(p2p_slave_dir) / "mod.txt").read_bytes() == b"v1\n"
                # The edit propagates over the event channel: wait for it
                # or the write falls into the post-initial-sync blind spot.
                assert _wait_for_slave_events(slave), "Slave is not listening for master events"

                # When the file is modified on the master
                (Path(p2p_master_dir) / "mod.txt").write_bytes(b"v2-updated\n")
                time.sleep(3)

                # Then the update reaches the slave within the watch window
                deadline = time.monotonic() + 30
                while time.monotonic() < deadline:
                    if (Path(p2p_slave_dir) / "mod.txt").read_bytes() == b"v2-updated\n":
                        break
                    time.sleep(0.5)
                else:
                    pytest.fail("Modified file did not update on slave")
            finally:
                _terminate(slave)
        finally:
            _terminate(master)
