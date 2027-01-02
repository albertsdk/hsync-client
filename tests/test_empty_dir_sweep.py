"""Empty-directory sweep: a folder removed on the peer must not linger here.

Directories carry no tombstones, so after the last file of a folder is deleted
on another device the local tree keeps an empty shell. The sweep reconciles it
against a *successful* ``/dirs`` listing (fail-closed) and is suspended wherever
deletions are not applied.
"""

import asyncio
from unittest.mock import MagicMock

import pytest
from hsync_common.constants import HSYNCKEEP_FILENAME

from hsync_client.sync import paths as sync_module
from hsync_client.sync.cycle import sync as sync_module_sync
from hsync_client.sync.directories import (
    sweep_empty_local_dirs as sync_module_sweep_empty_local_dirs,
)
from tests.sync_owner import patch_sync, sync_module_for


@pytest.fixture
def bucket(tmp_path, monkeypatch):
    """Point the module CONFIG at an empty local bucket (bidirectional)."""
    monkeypatch.setattr(
        sync_module_for("paths"),
        "CONFIG",
        {
            "LOCAL_BUCKET": str(tmp_path),
            "SYNC_DIRECTION": "bidirectional",
            "DELETION_POLICY": "propagate",
        },
    )
    return tmp_path


def _listing(*paths: str) -> list[dict]:
    return [{"path": path, "permissions": "0755"} for path in paths]


def _sweep_emptied(remote: list[dict], *emptied) -> int:
    """Sweep after the cycle removed the one file each *emptied* directory held."""
    return sync_module_sweep_empty_local_dirs(
        remote, local_files=[{"filepath": str(path / "deleted.txt")} for path in emptied]
    )


class TestSweepEmptyLocalDirs:
    def test_removes_an_empty_dir_missing_remotely(self, bucket):
        (bucket / "gone").mkdir()

        assert _sweep_emptied(_listing("kept"), bucket / "gone") == 1
        assert not (bucket / "gone").exists()

    def test_never_removes_a_dir_that_still_holds_content(self, bucket):
        (bucket / "gone").mkdir()
        (bucket / "gone" / "file.txt").write_text("x")

        assert _sweep_emptied([], bucket / "gone") == 0
        assert (bucket / "gone" / "file.txt").exists()

    def test_keeps_a_dir_that_still_exists_remotely(self, bucket):
        (bucket / "kept").mkdir()

        assert _sweep_emptied(_listing("kept"), bucket / "kept") == 0
        assert (bucket / "kept").is_dir()

    def test_removes_nested_empty_dirs_bottom_up(self, bucket):
        (bucket / "a" / "b" / "c").mkdir(parents=True)

        assert _sweep_emptied([], bucket / "a" / "b" / "c") == 3
        assert not (bucket / "a").exists()

    def test_never_removes_the_sync_root(self, bucket):
        assert _sweep_emptied([], bucket) == 0
        assert bucket.is_dir()

    def test_keeps_hidden_dirs(self, bucket):
        (bucket / ".hidden").mkdir()

        assert _sweep_emptied([], bucket / ".hidden") == 0
        assert (bucket / ".hidden").is_dir()

    def test_keep_policy_suspends_the_sweep(self, bucket, monkeypatch):
        monkeypatch.setitem(sync_module.CONFIG, "DELETION_POLICY", "keep")
        (bucket / "gone").mkdir()

        assert _sweep_emptied([], bucket / "gone") == 0
        assert (bucket / "gone").is_dir()

    def test_upload_only_suspends_the_sweep(self, bucket, monkeypatch):
        monkeypatch.setitem(sync_module.CONFIG, "SYNC_DIRECTION", "upload-only")
        (bucket / "gone").mkdir()

        assert _sweep_emptied([], bucket / "gone") == 0
        assert (bucket / "gone").is_dir()

    def test_dry_run_never_removes(self, bucket, monkeypatch):
        monkeypatch.setitem(sync_module.CONFIG, "DRYRUN", True)
        (bucket / "gone").mkdir()

        assert _sweep_emptied([], bucket / "gone") == 0
        assert (bucket / "gone").is_dir()

    def test_filter_path_limits_the_sweep(self, bucket, monkeypatch):
        monkeypatch.setitem(sync_module.CONFIG, "FILTER_PATH", "inside")
        (bucket / "inside" / "gone").mkdir(parents=True)
        (bucket / "inside" / "kept.txt").write_text("x")
        (bucket / "outside").mkdir()

        assert _sweep_emptied([], bucket / "inside" / "gone", bucket / "outside") == 1
        assert not (bucket / "inside" / "gone").exists()
        assert (bucket / "outside").is_dir()

    def test_unsafe_remote_entries_are_ignored(self, bucket):
        """A traversal-shaped entry never protects a local directory."""
        (bucket / "gone").mkdir()

        assert _sweep_emptied(_listing("../gone"), bucket / "gone") == 1
        assert not (bucket / "gone").exists()

    def test_keeps_an_empty_dir_created_after_the_local_listing(self, bucket):
        """Created while the cycle runs: the peer's listing may predate it."""
        (bucket / "gone").mkdir()
        (bucket / "new" / "nested").mkdir(parents=True)

        assert _sweep_emptied([], bucket / "gone") == 1
        assert (bucket / "new" / "nested").is_dir()


class TestSweepMarkedDirs:
    """A marker keeps an empty directory, except on a mirror of the P2P master."""

    @pytest.fixture
    def mirror(self, bucket, monkeypatch):
        monkeypatch.setitem(sync_module.CONFIG, "SYNC_DIRECTION", "download-only")
        return bucket

    @staticmethod
    def _mark(directory):
        directory.mkdir(parents=True)
        marker = directory / HSYNCKEEP_FILENAME
        marker.touch()
        return marker

    @staticmethod
    def _sweep(remote, *markers, p2p_mode=True, observer=None):
        return sync_module_sweep_empty_local_dirs(
            remote,
            local_files=[{"filepath": str(marker)} for marker in markers],
            p2p_mode=p2p_mode,
            inventory_observer=observer or MagicMock(),
        )

    def test_mirror_removes_a_marked_dir_missing_on_the_master(self, mirror):
        marker = self._mark(mirror / "dist" / "deb")
        (mirror / "dist" / "file.txt").write_text("x")
        observer = MagicMock()

        assert self._sweep(_listing("dist"), marker, observer=observer) == 1
        assert not (mirror / "dist" / "deb").exists()
        assert (mirror / "dist" / "file.txt").exists()
        observer.remove_file.assert_called_once_with(str(marker))

    def test_mirror_removes_the_parents_the_sweep_emptied(self, mirror):
        marker = self._mark(mirror / "a" / "b")

        assert self._sweep([], marker) == 2
        assert not (mirror / "a").exists()

    def test_mirror_keeps_a_marked_dir_the_master_lists(self, mirror):
        marker = self._mark(mirror / "kept")

        assert self._sweep(_listing("kept"), marker) == 0
        assert marker.exists()

    @pytest.mark.parametrize("name", ["file.txt", ".ignored"])
    def test_mirror_keeps_a_marked_dir_with_any_other_entry(self, mirror, name):
        marker = self._mark(mirror / "gone")
        (mirror / "gone" / name).write_text("x")

        assert self._sweep([], marker) == 0
        assert marker.exists()
        assert (mirror / "gone" / name).exists()

    def test_mirror_keeps_a_dir_marked_after_the_local_listing(self, mirror):
        """A live event created it: the remote listing may predate it."""
        marker = self._mark(mirror / "new")

        assert self._sweep([]) == 0
        assert marker.exists()

    def test_mirror_restores_the_marker_when_the_removal_fails(self, mirror, monkeypatch):
        marker = self._mark(mirror / "gone")
        observer = MagicMock()

        def _refuse(_path):
            raise PermissionError

        monkeypatch.setattr("hsync_client.sync.directories.os.rmdir", _refuse)

        assert self._sweep([], marker, observer=observer) == 0
        assert marker.exists()
        observer.remove_file.assert_not_called()

    def test_bidirectional_keeps_a_marked_dir(self, bucket):
        """It may be a folder created here on purpose, not yet published."""
        marker = self._mark(bucket / "mine")

        assert self._sweep([], marker) == 0
        assert marker.exists()

    def test_server_mode_keeps_a_marked_dir(self, mirror):
        marker = self._mark(mirror / "mine")

        assert self._sweep([], marker, p2p_mode=False) == 0
        assert marker.exists()

    def test_keep_policy_keeps_a_marked_dir(self, mirror, monkeypatch):
        monkeypatch.setitem(sync_module.CONFIG, "DELETION_POLICY", "keep")
        marker = self._mark(mirror / "gone")

        assert self._sweep([], marker) == 0
        assert marker.exists()


class TestSweepHook:
    """The cycle only sweeps on a successful listing (fail-closed)."""

    @staticmethod
    def _cycle(tmp_path, listing, sweep):
        with (
            patch_sync("CONFIG", {"LOCAL_BUCKET": str(tmp_path)}),
            patch_sync("get_files_local", return_value=[]),
            patch_sync("get_files_remote", return_value=[]),
            patch_sync("get_tombstones_remote", return_value={}),
            patch_sync("push_tombstones_remote"),
            patch_sync("_cleanup_partial_files"),
            patch_sync("ensure_hsynckeep_files"),
            patch_sync("sync_state"),
            patch_sync("_dir_converge_enabled", return_value=True),
            patch_sync("get_dirs_remote", return_value=listing),
            patch_sync("converge_directory_permissions"),
            patch_sync("sweep_empty_local_dirs", sweep),
        ):
            asyncio.run(sync_module_sync())

    def test_unavailable_listing_never_sweeps(self, tmp_path):
        sweep = MagicMock()
        self._cycle(tmp_path, None, sweep)

        sweep.assert_not_called()

    def test_sweep_runs_before_the_directory_reconcile(self, tmp_path):
        """The listing predates the cycle's pushes, so the sweep comes first.

        Otherwise a shell removed here would be re-published to the peer by
        the create-only reconcile, and a folder the peer no longer has would
        be re-created on it instead of being swept.
        """
        order: list[str] = []
        with (
            patch_sync("CONFIG", {"LOCAL_BUCKET": str(tmp_path)}),
            patch_sync("get_files_local", return_value=[]),
            patch_sync("get_files_remote", return_value=[]),
            patch_sync("get_tombstones_remote", return_value={}),
            patch_sync("push_tombstones_remote"),
            patch_sync("_cleanup_partial_files"),
            patch_sync("ensure_hsynckeep_files"),
            patch_sync("sync_state"),
            patch_sync("_dir_converge_enabled", return_value=True),
            patch_sync("get_dirs_remote", return_value=[]),
            patch_sync("converge_directory_permissions"),
            patch_sync(
                "sweep_empty_local_dirs",
                lambda *a, **k: order.append("sweep"),
            ),
            patch_sync(
                "reconcile_directories",
                lambda *a, **k: order.append("reconcile"),
            ),
        ):
            asyncio.run(sync_module_sync(reconcile_dirs=True))

        assert order == ["sweep", "reconcile"]

    def test_mirror_cycle_removes_a_marked_dir(self, tmp_path):
        """End to end: the markers the cycle itself creates do not stop it."""
        (tmp_path / "dist" / "deb").mkdir(parents=True)
        config = {
            **sync_module.CONFIG,
            "LOCAL_BUCKET": str(tmp_path),
            "SYNC_DIRECTION": "download-only",
            "DELETION_POLICY": "propagate",
            "DRYRUN": False,
            "FILTER_PATH": None,
        }
        observer = MagicMock()
        with (
            patch_sync("CONFIG", config),
            patch_sync("get_files_remote", return_value=[]),
            patch_sync("get_tombstones_remote", return_value={}),
            patch_sync("push_tombstones_remote"),
            patch_sync("sync_state"),
            patch_sync("get_dirs_remote", return_value=_listing("dist")),
        ):
            asyncio.run(sync_module_sync(p2p_mode=True, inventory_observer=observer))

        assert (tmp_path / "dist").is_dir()
        assert not (tmp_path / "dist" / "deb").exists()
        observer.remove_file.assert_called_once_with(
            str(tmp_path / "dist" / "deb" / HSYNCKEEP_FILENAME)
        )

    def test_cycle_keeps_a_dir_created_while_the_peer_lists(self, tmp_path):
        """End to end: a folder made after the peer built its listing survives."""
        config = {
            **sync_module.CONFIG,
            "LOCAL_BUCKET": str(tmp_path),
            "SYNC_DIRECTION": "bidirectional",
            "DELETION_POLICY": "propagate",
            "DRYRUN": False,
            "FILTER_PATH": None,
        }

        def _list_then_create():
            (tmp_path / "new").mkdir()
            return []

        with (
            patch_sync("CONFIG", config),
            patch_sync("get_files_remote", return_value=[]),
            patch_sync("get_tombstones_remote", return_value={}),
            patch_sync("push_tombstones_remote"),
            patch_sync("sync_state"),
            patch_sync("get_dirs_remote", side_effect=_list_then_create),
        ):
            asyncio.run(sync_module_sync(p2p_mode=True))

        assert (tmp_path / "new").is_dir()

    def test_cycle_sweeps_with_a_successful_listing(self, tmp_path):
        sweep = MagicMock()
        self._cycle(tmp_path, [], sweep)

        sweep.assert_called_once()
