# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""Tests for local file operations in sync module."""

import hashlib
import os
import time
from contextlib import ExitStack
from unittest.mock import MagicMock, patch

import pytest
from hsync_common.models.file import File, clear_sha256_cache
from hsync_common.models.sync_action import SyncActionName
from hsync_common.models.tombstone import tombstone_key
from hsync_common.models.version import VClockOrder, compare_vclocks, merge_vclocks

from hsync_client.state import sync_state as ss_mod
from hsync_client.state import tombstones as ts_mod
from hsync_client.sync.deletions import (
    OfflineDeletionPlan,
    _mass_deletion_blocked,
    allow_empty_folder_deletion_once,
    mint_missing_base_deletions,
)
from hsync_client.sync.deletions import (
    _consume_emptied_deletion_override as sync_module__consume_emptied_deletion_override,
)
from hsync_client.sync.listings import DiskSnapshot, get_files_local, push_tombstones_remote
from hsync_client.sync.paths import _tombstone_clock_dominates
from hsync_client.sync.reconcile import get_sync_actions
from hsync_client.sync.update import _save_conflict_copy
from tests.sync_owner import patch_sync, sync_module_for


@pytest.fixture(autouse=True)
def _deterministic_umask():
    """Force the canonical umask so test files are born with 0o644.

    The permission-only reconcile compares local file modes against the
    remote metadata; the historical fixtures hardcode ``"644"``. On hosts
    with a more permissive umask (e.g. 0o2) the local files would be 0o664
    and the tests would spuriously classify the otherwise-identical file as
    a permission divergence.
    """
    old = os.umask(0o022)
    try:
        yield
    finally:
        os.umask(old)


@pytest.fixture(autouse=True)
def _clean_clock():
    """Every test starts and ends with no measured offset (clean start/exit)."""
    from hsync_common.clock import offset_store

    offset_store.clear()
    yield
    offset_store.clear()


class TestEnsureSentinel:
    """Tests for the shared ``ensure_sentinel`` / ``ensure_hsynckeep_files``."""

    def test_creates_sentinel_in_empty_dir(self, tmp_path):
        from hsync_client.sync.sentinels import ensure_sentinel

        d = tmp_path / "empty"
        d.mkdir()
        assert ensure_sentinel(str(d)) is True
        assert (d / ".hsynckeep").exists()

    def test_no_sentinel_in_dir_with_file(self, tmp_path):
        from hsync_client.sync.sentinels import ensure_sentinel

        d = tmp_path / "nonempty"
        d.mkdir()
        (d / "f.txt").write_text("x")
        assert ensure_sentinel(str(d)) is False
        assert not (d / ".hsynckeep").exists()

    def test_no_sentinel_in_dir_with_subdir(self, tmp_path):
        from hsync_client.sync.sentinels import ensure_sentinel

        d = tmp_path / "withsub"
        d.mkdir()
        (d / "sub").mkdir()
        assert ensure_sentinel(str(d)) is False
        assert not (d / ".hsynckeep").exists()

    def test_missing_dir_returns_false(self, tmp_path):
        from hsync_client.sync.sentinels import ensure_sentinel

        assert ensure_sentinel(str(tmp_path / "nope")) is False

    def test_walk_creates_sentinels_only_in_empty_subdirs(self, tmp_path):
        from hsync_client.sync.sentinels import ensure_hsynckeep_files

        (tmp_path / "empty_sub").mkdir()
        (tmp_path / "full_sub").mkdir()
        (tmp_path / "full_sub" / "f.txt").write_text("x")
        with patch_sync("CONFIG", {"LOCAL_BUCKET": str(tmp_path)}):
            ensure_hsynckeep_files()
        assert (tmp_path / "empty_sub" / ".hsynckeep").exists()
        assert not (tmp_path / "full_sub" / ".hsynckeep").exists()

    def test_walk_drops_a_marker_left_by_a_momentary_emptiness(self, tmp_path):
        """A marker created while the directory was empty is not content."""
        from hsync_client.sync.sentinels import ensure_hsynckeep_files

        (tmp_path / "filled").mkdir()
        (tmp_path / "filled" / ".hsynckeep").touch()
        (tmp_path / "filled" / "track.txt").write_text("x")
        with patch_sync("CONFIG", {"LOCAL_BUCKET": str(tmp_path)}):
            ensure_hsynckeep_files()
        assert not (tmp_path / "filled" / ".hsynckeep").exists()

    def test_walk_keeps_the_marker_of_a_dir_with_only_hidden_entries(self, tmp_path):
        from hsync_client.sync.sentinels import ensure_hsynckeep_files

        (tmp_path / "hidden_only").mkdir()
        (tmp_path / "hidden_only" / ".hsynckeep").touch()
        (tmp_path / "hidden_only" / "f.part").write_text("x")
        with patch_sync("CONFIG", {"LOCAL_BUCKET": str(tmp_path)}):
            ensure_hsynckeep_files()
        assert (tmp_path / "hidden_only" / ".hsynckeep").exists()

    def test_prune_sentinel_removes_the_marker_once_content_lands(self, tmp_path):
        from hsync_client.sync.sentinels import prune_sentinel

        (tmp_path / "album").mkdir()
        marker = tmp_path / "album" / ".hsynckeep"
        marker.touch()
        assert prune_sentinel(str(tmp_path / "album")) is False

        (tmp_path / "album" / "track.txt").write_text("x")
        assert prune_sentinel(str(tmp_path / "album")) is True
        assert not marker.exists()


class TestGetFilesLocal:
    """Tests for get_files_local function."""

    def test_returns_empty_list_for_empty_directory(self, tmp_path):
        """Empty directory returns empty list."""
        with patch_sync("CONFIG", {"LOCAL_BUCKET": str(tmp_path)}):
            result = get_files_local()
            assert result == []

    def test_returns_files_in_directory(self, tmp_path):
        """Files in directory are returned."""
        # Create test files
        (tmp_path / "file1.txt").write_text("content1")
        (tmp_path / "file2.txt").write_text("content2")

        with patch_sync("CONFIG", {"LOCAL_BUCKET": str(tmp_path)}):
            result = get_files_local()
            assert len(result) == 2
            filepaths = [f["filepath"] for f in result]
            assert any("file1.txt" in fp for fp in filepaths)
            assert any("file2.txt" in fp for fp in filepaths)

    def test_subdir_filter_scopes_the_local_scan(self, tmp_path):
        """``--subdir`` (FILTER_PATH) must trim the local listing too."""
        (tmp_path / "keep").mkdir()
        (tmp_path / "keep" / "a.txt").write_text("a")
        (tmp_path / "keep" / "sub").mkdir()
        (tmp_path / "keep" / "sub" / "b.txt").write_text("b")
        (tmp_path / "other").mkdir()
        (tmp_path / "other" / "c.txt").write_text("c")
        (tmp_path / "keep2.txt").write_text("keep2")  # shares the "keep" prefix

        with patch_sync(
            "CONFIG",
            {"LOCAL_BUCKET": str(tmp_path), "FILTER_PATH": "keep"},
        ):
            result = get_files_local()

        joined = "\n".join(f["filepath"].replace(os.sep, "/") for f in result)
        assert len(result) == 2
        assert "keep/a.txt" in joined
        assert "keep/sub/b.txt" in joined
        assert "keep2.txt" not in joined  # component-aware, not a string prefix
        assert "other/c.txt" not in joined

    def test_skips_os_cache_files(self, tmp_path):
        """OS cache files (.DS_Store, Thumbs.db) are skipped."""
        (tmp_path / "visible.txt").write_text("visible")
        (tmp_path / ".DS_Store").write_text("cache")
        (tmp_path / "Thumbs.db").write_text("cache")

        with patch_sync("CONFIG", {"LOCAL_BUCKET": str(tmp_path)}):
            result = get_files_local()
            assert len(result) == 1
            assert "visible.txt" in result[0]["filepath"]

    def test_dotfiles_are_synced(self, tmp_path):
        """Dotfiles like .env, .gitignore are synced normally (industry standard)."""
        (tmp_path / "visible.txt").write_text("visible")
        (tmp_path / ".env").write_text("env")
        (tmp_path / ".gitignore").write_text("git")

        with patch_sync("CONFIG", {"LOCAL_BUCKET": str(tmp_path)}):
            result = get_files_local()
            assert len(result) == 3

    def test_dotfile_directories_are_synced(self, tmp_path):
        """Dotfile directories like .git/ are synced normally (industry standard)."""
        visible_dir = tmp_path / "visible"
        visible_dir.mkdir()
        (visible_dir / "file.txt").write_text("visible")

        dot_dir = tmp_path / ".config"
        dot_dir.mkdir()
        (dot_dir / "file.txt").write_text("config")

        with patch_sync("CONFIG", {"LOCAL_BUCKET": str(tmp_path)}):
            result = get_files_local()
            assert len(result) == 2

    def test_handles_nested_directories(self, tmp_path):
        """Files in nested directories are returned."""
        nested = tmp_path / "level1" / "level2"
        nested.mkdir(parents=True)
        (nested / "deep_file.txt").write_text("deep content")

        with patch_sync("CONFIG", {"LOCAL_BUCKET": str(tmp_path)}):
            result = get_files_local()
            assert len(result) == 1
            assert "deep_file.txt" in result[0]["filepath"]

    def test_excludes_symlink_targeting_outside_bucket(self, tmp_path):
        """A file-symlink whose target escapes the bucket is not followed/exfiltrated."""
        # Real file living OUTSIDE the bucket.
        outside = tmp_path.parent / f"hsync_secret_{tmp_path.name}.txt"
        outside.write_text("top-secret-exfil")
        try:
            (tmp_path / "visible.txt").write_text("ok")
            (tmp_path / "secret").symlink_to(outside)

            with patch_sync("CONFIG", {"LOCAL_BUCKET": str(tmp_path)}):
                result = get_files_local()

            filepaths = [f["filepath"] for f in result]
            assert any("visible.txt" in fp for fp in filepaths)
            # The escaping symlink must NOT appear in the local listing ...
            assert not any("secret" in fp for fp in filepaths)
            # ... and must certainly not carry the out-of-bucket content hash.
            assert not any(
                f.get("sha256sum") == hashlib.sha256(b"top-secret-exfil").hexdigest()
                for f in result
            )
        finally:
            if outside.exists():
                outside.unlink()

    def test_excludes_relative_symlink_escaping_bucket(self, tmp_path):
        """A relative symlink that resolves outside the bucket is excluded too."""
        outside = tmp_path.parent / f"hsync_relsecret_{tmp_path.name}.txt"
        outside.write_text("top-secret-rel")
        try:
            (tmp_path / "sub").mkdir()
            # Climbs two levels up from sub/ -> out of the bucket root.
            (tmp_path / "sub" / "escape").symlink_to("../../" + outside.name)

            with patch_sync("CONFIG", {"LOCAL_BUCKET": str(tmp_path)}):
                result = get_files_local()

            filepaths = [f["filepath"] for f in result]
            assert not any("escape" in fp for fp in filepaths)
        finally:
            if outside.exists():
                outside.unlink()

    def test_keeps_symlink_targeting_inside_bucket(self, tmp_path):
        """A symlink whose target stays inside the bucket is still scanned."""
        real = tmp_path / "real.txt"
        real.write_text("inside")
        (tmp_path / "alias").symlink_to(real)

        with patch_sync("CONFIG", {"LOCAL_BUCKET": str(tmp_path)}):
            result = get_files_local()

        filepaths = [f["filepath"] for f in result]
        # The symlink itself is enumerated as a file (target inside the bucket).
        assert any("alias" in fp for fp in filepaths)


class TestGetSyncActions:
    """Tests for get_sync_actions function."""

    def test_returns_empty_list_for_no_files(self):
        """No files returns empty list."""
        with patch_sync("CONFIG", {"LOCAL_BUCKET": "/tmp"}):
            result = get_sync_actions([], [])
            assert result == []

    def test_returns_empty_list_for_none_inputs(self):
        """None inputs returns empty list."""
        with patch_sync("CONFIG", {"LOCAL_BUCKET": "/tmp"}):
            result = get_sync_actions(None, None)
            assert result == []

    def test_download_action_for_remote_only_file(self, tmp_path):
        """File on remote only triggers download."""
        remote_files = [
            {
                "filepath": "remote_file.txt",
                "name": "remote_file.txt",
                "mtime": 1000,
                "ctime": 1000,
                "size": 100,
                "sha256sum": "abc123",
                "permissions": "644",
            }
        ]

        with patch_sync("CONFIG", {"LOCAL_BUCKET": str(tmp_path)}):
            result = get_sync_actions(remote_files, [])
            assert len(result) == 1
            assert result[0].name == SyncActionName.download

    def test_upload_action_for_local_only_file(self, tmp_path):
        """File on local only triggers upload."""
        # Create local file
        local_file = tmp_path / "local_file.txt"
        local_file.write_text("local content")

        file = File.get(str(local_file))
        assert file is not None
        local_files = [file.to_dict()]

        with patch_sync("CONFIG", {"LOCAL_BUCKET": str(tmp_path)}):
            result = get_sync_actions([], local_files)
            assert len(result) == 1
            assert result[0].name == SyncActionName.upload

    def test_nothing_action_for_same_mtime(self, tmp_path):
        """Same mtime triggers no action."""
        local_file = tmp_path / "same_file.txt"
        local_file.write_text("content")
        mtime = int(os.path.getmtime(str(local_file)))

        local_file_obj = File.get(str(local_file))
        assert local_file_obj is not None
        local_file_dict = local_file_obj.to_dict()
        # Use relative filepath - the function will join with LOCAL_BUCKET
        remote_files = [
            {
                "filepath": "same_file.txt",
                "name": "same_file.txt",
                "mtime": mtime,
                "ctime": mtime,
                "size": 7,
                "sha256sum": local_file_dict["sha256sum"],
                "permissions": "644",
            }
        ]

        with patch_sync("CONFIG", {"LOCAL_BUCKET": str(tmp_path)}):
            result = get_sync_actions(remote_files, [local_file_dict])
            assert len(result) == 1
            assert result[0].name == SyncActionName.nothing

    def test_download_action_for_newer_remote(self, tmp_path):
        """Remote causally ahead (dominant clock) triggers download."""
        local_file = tmp_path / "file.txt"
        local_file.write_text("content")
        local_file_obj = File.get(str(local_file))
        assert local_file_obj is not None
        local_file_dict = local_file_obj.to_dict()
        # Remote has a vector clock that dominates the local (empty) clock.
        remote_files = [
            {
                "filepath": "file.txt",
                "name": "file.txt",
                "mtime": 0,
                "ctime": 0,
                "size": 7,
                "sha256sum": "different_sha256",
                "permissions": "644",
                "version": {
                    "vclock": {"TestClientB1234567890": 1},
                    "version_id": "vid",
                    "origin_cid": "TestClientB1234567890",
                    "ts": 0,
                },
            }
        ]

        with patch_sync(
            "CONFIG",
            {"LOCAL_BUCKET": str(tmp_path), "CID": "TestClientA1234567890"},
        ):
            result = get_sync_actions(remote_files, [local_file_dict])
            assert len(result) == 1
            assert result[0].name == SyncActionName.download

    def test_upload_action_for_newer_local(self, tmp_path):
        """Newer local file triggers upload."""
        local_file = tmp_path / "file.txt"
        local_file.write_text("content")
        local_mtime = int(os.path.getmtime(str(local_file)))

        local_file_obj = File.get(str(local_file))
        assert local_file_obj is not None
        local_file_dict = local_file_obj.to_dict()
        remote_files = [
            {
                "filepath": "file.txt",
                "name": "file.txt",
                "mtime": local_mtime - 1000,  # Remote is older
                "ctime": local_mtime - 1000,
                "size": 7,
                "sha256sum": "different_sha256",
                "permissions": "644",
            }
        ]

        with patch_sync("CONFIG", {"LOCAL_BUCKET": str(tmp_path)}):
            result = get_sync_actions(remote_files, [local_file_dict])
            assert len(result) == 1
            assert result[0].name == SyncActionName.upload

    def test_hsynckeep_never_in_sync_actions(self, tmp_path):
        """.hsynckeep is a per-peer local sentinel and must never appear in sync actions.

        Regression test for the bug where deleting a remote .hsynckeep also wiped
        the local bucket parent directory (cascading into the watchdog crash).
        """
        from hsync_client.config.constants import HSYNCKEEP_FILENAME

        # Create a local .hsynckeep so File.get returns a real object
        local_keep = tmp_path / HSYNCKEEP_FILENAME
        local_keep.write_text("")
        local_file_obj = File.get(str(local_keep))
        assert local_file_obj is not None
        local_files = [local_file_obj.to_dict()]

        # Remote also reports a .hsynckeep (different peer, same sentinel name)
        remote_files = [
            {
                "filepath": HSYNCKEEP_FILENAME,
                "name": HSYNCKEEP_FILENAME,
                "mtime": 1000,
                "ctime": 1000,
                "size": 0,
                "sha256sum": "bb25b1c2b2a7427401c823a90904a759e2bd7425205b0702bca5e27e937e7cff",
                "permissions": "644",
            }
        ]

        with patch_sync("CONFIG", {"LOCAL_BUCKET": str(tmp_path)}):
            # Server mode and P2P mode must both ignore the sentinel completely
            for p2p_mode in (False, True):
                result = get_sync_actions(remote_files, local_files, p2p_mode=p2p_mode)
                assert result == [], (
                    f"sync_actions must be empty for .hsynckeep "
                    f"(p2p_mode={p2p_mode}), got: {result}"
                )


class TestGetSyncActionsLanMode:
    """Tests for get_sync_actions function in P2P mode."""

    def test_delete_action_for_local_only_file_in_p2p_download_only(self, tmp_path):
        """Local-only file triggers delete only in P2P download-only mode (mirror master)."""
        local_file = tmp_path / "local_only.txt"
        local_file.write_text("local content")

        file = File.get(str(local_file))
        assert file is not None
        local_files = [file.to_dict()]

        with patch_sync(
            "CONFIG",
            {"LOCAL_BUCKET": str(tmp_path), "SYNC_DIRECTION": "download-only"},
        ):
            result = get_sync_actions([], local_files, p2p_mode=True)
            assert len(result) == 1
            assert result[0].name == SyncActionName.delete

    def test_upload_action_for_local_only_file_in_p2p_bidirectional(self, tmp_path):
        """Local-only file is uploaded to master in P2P bidirectional mode."""
        local_file = tmp_path / "local_only.txt"
        local_file.write_text("local content")

        file = File.get(str(local_file))
        assert file is not None
        local_files = [file.to_dict()]

        with patch_sync(
            "CONFIG",
            {"LOCAL_BUCKET": str(tmp_path), "SYNC_DIRECTION": "bidirectional"},
        ):
            result = get_sync_actions([], local_files, p2p_mode=True)
            assert len(result) == 1
            assert result[0].name == SyncActionName.upload

    def test_upload_action_for_local_only_file_in_p2p_upload_only(self, tmp_path):
        """Local-only file is uploaded to master in P2P upload-only mode."""
        local_file = tmp_path / "local_only.txt"
        local_file.write_text("local content")

        file = File.get(str(local_file))
        assert file is not None
        local_files = [file.to_dict()]

        with patch_sync(
            "CONFIG",
            {"LOCAL_BUCKET": str(tmp_path), "SYNC_DIRECTION": "upload-only"},
        ):
            result = get_sync_actions([], local_files, p2p_mode=True)
            assert len(result) == 1
            assert result[0].name == SyncActionName.upload

    def test_upload_action_for_local_only_file_in_server_mode(self, tmp_path):
        """Local-only file triggers upload action in server mode (default)."""
        local_file = tmp_path / "local_only.txt"
        local_file.write_text("local content")

        file = File.get(str(local_file))
        assert file is not None
        local_files = [file.to_dict()]

        with patch_sync("CONFIG", {"LOCAL_BUCKET": str(tmp_path)}):
            result = get_sync_actions([], local_files, p2p_mode=False)
            assert len(result) == 1
            assert result[0].name == SyncActionName.upload

    def test_download_action_for_remote_only_file_in_p2p_mode(self, tmp_path):
        """Remote-only file triggers download action in P2P mode."""
        remote_files = [
            {
                "filepath": "remote_only.txt",
                "name": "remote_only.txt",
                "mtime": 1000000,
                "ctime": 1000000,
                "size": 10,
                "sha256sum": "abc123",
                "permissions": "644",
            }
        ]

        with patch_sync("CONFIG", {"LOCAL_BUCKET": str(tmp_path)}):
            result = get_sync_actions(remote_files, [], p2p_mode=True)
            assert len(result) == 1
            assert result[0].name == SyncActionName.download

    def test_p2p_mode_does_not_affect_existing_files(self, tmp_path):
        """P2P mode doesn't change behavior for files that exist on both sides."""
        local_file = tmp_path / "both_sides.txt"
        local_file.write_text("content")
        mtime = int(os.path.getmtime(str(local_file)))

        local_file_obj = File.get(str(local_file))
        assert local_file_obj is not None
        local_file_dict = local_file_obj.to_dict()

        # Remote file with same mtime
        remote_files = [
            {
                "filepath": "both_sides.txt",
                "name": "both_sides.txt",
                "mtime": mtime,
                "ctime": mtime,
                "size": 7,
                "sha256sum": local_file_dict["sha256sum"],
                "permissions": "644",
            }
        ]

        with patch_sync("CONFIG", {"LOCAL_BUCKET": str(tmp_path)}):
            result = get_sync_actions(remote_files, [local_file_dict], p2p_mode=True)
            assert len(result) == 1
            assert result[0].name == SyncActionName.nothing

    def test_p2p_mode_download_newer_remote(self, tmp_path):
        """P2P mode downloads newer remote files."""
        local_file = tmp_path / "file.txt"
        local_file.write_text("old content")
        local_mtime = int(os.path.getmtime(str(local_file)))

        local_file_obj = File.get(str(local_file))
        assert local_file_obj is not None
        local_file_dict = local_file_obj.to_dict()

        # Remote file is newer
        remote_files = [
            {
                "filepath": "file.txt",
                "name": "file.txt",
                "mtime": local_mtime + 100,
                "ctime": local_mtime + 100,
                "size": 11,
                "sha256sum": "different",
                "permissions": "644",
            }
        ]

        with patch_sync("CONFIG", {"LOCAL_BUCKET": str(tmp_path)}):
            result = get_sync_actions(remote_files, [local_file_dict], p2p_mode=True)
            assert len(result) == 1
            assert result[0].name == SyncActionName.download


class TestConflictResolution:
    """Tests for same-mtime conflict handling."""

    def test_same_mtime_different_content_flags_conflict(self, tmp_path):
        """Same mtime but different content downloads remote and flags conflict."""
        local_file = tmp_path / "conflict.txt"
        local_file.write_text("local content")
        mtime = int(os.path.getmtime(str(local_file)))

        local_file_obj = File.get(str(local_file))
        assert local_file_obj is not None
        local_file_dict = local_file_obj.to_dict()

        # Remote has the SAME mtime but a DIFFERENT checksum (unresolvable tie)
        remote_files = [
            {
                "filepath": "conflict.txt",
                "name": "conflict.txt",
                "mtime": mtime,
                "ctime": mtime,
                "size": 99,
                "sha256sum": "deadbeef" * 8,
                "permissions": "644",
            }
        ]

        with patch_sync("CONFIG", {"LOCAL_BUCKET": str(tmp_path)}):
            result = get_sync_actions(remote_files, [local_file_dict])
            assert len(result) == 1
            assert result[0].name == SyncActionName.download
            assert result[0].conflict is True

    def test_newer_remote_is_not_flagged_conflict(self, tmp_path):
        """A remote with a dominant vector clock downloads without conflict."""
        local_file = tmp_path / "newer.txt"
        local_file.write_text("local content")

        local_file_obj = File.get(str(local_file))
        assert local_file_obj is not None
        local_file_dict = local_file_obj.to_dict()

        # Remote has a clock that dominates the local (empty) clock.
        remote_files = [
            {
                "filepath": "newer.txt",
                "name": "newer.txt",
                "mtime": 0,
                "ctime": 0,
                "size": 99,
                "sha256sum": "deadbeef" * 8,
                "permissions": "644",
                "version": {
                    "vclock": {"TestClientB1234567890": 1},
                    "version_id": "vid",
                    "origin_cid": "TestClientB1234567890",
                    "ts": 0,
                },
            }
        ]

        with patch_sync(
            "CONFIG",
            {"LOCAL_BUCKET": str(tmp_path), "CID": "TestClientA1234567890"},
        ):
            result = get_sync_actions(remote_files, [local_file_dict])
            assert len(result) == 1
            assert result[0].name == SyncActionName.download
            assert result[0].conflict is False

    def test_save_conflict_copy_preserves_local_content(self, tmp_path):
        """_save_conflict_copy copies the local file to a _conflicted_copy_* sibling."""
        local_file = tmp_path / "data.txt"
        local_file.write_text("precious local data")

        file_obj = File.get(str(local_file))
        assert file_obj is not None

        conflict_path = _save_conflict_copy(file_obj)
        assert conflict_path is not None
        assert "conflicted_copy" in conflict_path
        # Original is untouched and the conflict copy holds the same content
        assert local_file.read_text() == "precious local data"
        from pathlib import Path

        assert Path(conflict_path).read_text() == "precious local data"

    def test_save_conflict_copy_missing_file_returns_none(self, tmp_path):
        """_save_conflict_copy is a no-op when the local file is absent."""
        file_obj = File.from_dict(
            {"filepath": "ghost.txt", "name": "ghost.txt"},
            str(tmp_path),
            False,
        )
        assert _save_conflict_copy(file_obj) is None

    def test_save_conflict_copy_emits_ui_event(self, tmp_path):
        """_save_conflict_copy emits a conflict_resolved UI event with file and conflict_copy paths."""

        from hsync_common.protocol.events import UiEventName

        local_file = tmp_path / "conflict_target.txt"
        local_file.write_text("local version")

        file_obj = File.get(str(local_file))
        assert file_obj is not None

        with patch_sync("emit_event") as mock_emit:
            conflict_path = _save_conflict_copy(file_obj)
            assert conflict_path is not None
            mock_emit.assert_called_once_with(
                UiEventName.conflict_resolved,
                file=str(local_file),
                conflict_copy=conflict_path,
                winner="remote",
            )

    def test_save_conflict_copy_uses_utc_timestamp(self, tmp_path):
        """The conflicted copy filename uses ISO-8601 UTC, not local time."""
        import re
        from pathlib import Path

        local_file = tmp_path / "tz_test.bin"
        local_file.write_bytes(b"data")

        file_obj = File.get(str(local_file))
        assert file_obj is not None

        conflict_path = _save_conflict_copy(file_obj)
        assert conflict_path is not None
        # Pattern: <stem>_conflicted_copy_<YYYY-MM-DDTHHMMSSZ>_<cid>.<ext>
        name = Path(conflict_path).name
        assert re.match(
            r"tz_test_conflicted_copy_\d{8}T\d{6}Z_[a-zA-Z0-9\-_.]+\.bin",
            name,
        ), f"Filename {name!r} does not match the UTC ISO-8601 pattern"

    def test_preview_does_not_mutate_sync_state(self, tmp_path):
        """get_sync_actions(persist_state=False) must not mutate state DB.

        A dry-run/preview computes the same causal decisions but must never
        persist them: the merge base recorded before the preview must be
        identical after it (ADR-0022 §6).
        """
        local_file = tmp_path / "kept.txt"
        local_file.write_text("synced content")
        file_obj = File.get(str(local_file))
        assert file_obj is not None

        cfg = {"LOCAL_BUCKET": str(tmp_path), "CID": "PreviewClient12345678"}

        # Record a base so the file is "in sync" — the path that previously
        # mutated the store via merge_and_record.
        with patch("hsync_client.state.backend.CONFIG", cfg):
            ss_mod.record_base(str(local_file), file_obj.sha256sum)
            ss_mod.flush()
            before = dict(ss_mod.get_sync_state_store()._data)
            ss_mod._registry.clear()

        remote_files = [
            {
                "filepath": "kept.txt",
                "name": "kept.txt",
                "path": "",
                "mtime": file_obj.mtime,
                "ctime": file_obj.ctime,
                "size": file_obj.size,
                "sha256sum": file_obj.sha256sum,
                "permissions": file_obj.permissions,
            }
        ]

        with (
            patch_sync("CONFIG", cfg),
            patch("hsync_client.state.backend.CONFIG", cfg),
        ):
            result = get_sync_actions(remote_files, [file_obj.to_dict()], persist_state=False)
            assert all(a.name == SyncActionName.nothing for a in result)
            after = dict(ss_mod.get_sync_state_store()._data)

        assert after == before
        assert not (tmp_path / ".hsyncstate").exists()


class TestSyncCycleFlag:
    """Unit tests for the sync-cycle coordination flag."""

    def test_flag_clear_when_idle(self):
        """The flag must be clear when no sync is running."""
        from hsync_client.sync.cycle_state import _sync_cycle_active, is_sync_cycle_active

        _sync_cycle_active.clear()
        assert is_sync_cycle_active() is False

    def test_flag_set_during_sync(self, tmp_path):
        """The flag is set while sync() is running and cleared on exit."""
        import asyncio

        from hsync_client.sync.cycle import sync
        from hsync_client.sync.cycle_state import _sync_cycle_active, is_sync_cycle_active

        async def _check_flag_mid_sync():
            """Run sync() with a mocked scan that checks the flag while running."""
            captured = []

            def capturing_get_files_remote():
                captured.append(is_sync_cycle_active())
                return []

            with (
                patch_sync("CONFIG", {"LOCAL_BUCKET": str(tmp_path)}),
                patch_sync("get_files_local", return_value=[]),
                patch_sync(
                    "get_files_remote",
                    side_effect=capturing_get_files_remote,
                ),
                patch_sync("get_tombstones_remote", return_value={}),
                patch_sync("push_tombstones_remote"),
                patch_sync("_cleanup_partial_files"),
                patch_sync("ensure_hsynckeep_files"),
                patch_sync("sync_state"),
            ):
                await sync()

            # The flag was True while sync was running
            assert any(captured), f"Flag was never set during sync: {captured}"
            # The flag is cleared after sync completes
            assert is_sync_cycle_active() is False

        _sync_cycle_active.clear()
        asyncio.run(_check_flag_mid_sync())

    def test_flag_cleared_on_sync_error(self):
        """The flag is cleared even if sync() raises an exception."""
        import asyncio

        from hsync_client.sync.cycle import sync
        from hsync_client.sync.cycle_state import _sync_cycle_active, is_sync_cycle_active

        async def _check_flag_after_error():
            with (
                patch_sync("CONFIG", {"LOCAL_BUCKET": "/tmp"}),
                patch_sync("get_files_local", return_value=[]),
                patch_sync("get_files_remote", side_effect=RuntimeError("boom")),
                patch_sync("_cleanup_partial_files"),
                patch_sync("ensure_hsynckeep_files"),
            ):
                with pytest.raises(RuntimeError, match="boom"):
                    await sync()
            # Flag must be cleared despite the error
            assert is_sync_cycle_active() is False

        _sync_cycle_active.clear()
        asyncio.run(_check_flag_after_error())

    def test_cycle_age_is_none_when_idle(self):
        """No cycle running → no age (the watchdog must not report a phantom)."""
        from hsync_client.sync.cycle_state import (
            _cycle_bookkeeping_lock as sync_mod__cycle_bookkeeping_lock,
        )
        from hsync_client.sync.cycle_state import _sync_cycle_active as sync_mod__sync_cycle_active
        from hsync_client.sync.cycle_state import sync_cycle_age as sync_mod_sync_cycle_age

        sync_mod__sync_cycle_active.clear()
        with sync_mod__cycle_bookkeeping_lock:
            sync_module_for("cycle_state")._sync_cycle_started_at = None
        assert sync_mod_sync_cycle_age() is None

    def test_cycle_bookkeeping_tracks_a_real_cycle(self, tmp_path):
        """A completed cycle leaves no age behind.

        Regression: `sync()` rebinds module state, so without the `global`
        declaration the assignments would create locals and the watchdog would
        always read None — reporting "idle" for a permanently stuck cycle,
        which is exactly the case it exists to detect.
        """
        import asyncio

        from hsync_client.sync.cycle import sync as sync_mod_sync
        from hsync_client.sync.cycle_state import (
            _cycle_bookkeeping_lock as sync_mod__cycle_bookkeeping_lock,
        )
        from hsync_client.sync.cycle_state import _sync_cycle_active as sync_mod__sync_cycle_active
        from hsync_client.sync.cycle_state import sync_cycle_age as sync_mod_sync_cycle_age

        seen: list[float | None] = []

        def capturing_get_files_remote():
            seen.append(sync_mod_sync_cycle_age())
            return []

        async def _run():
            with (
                patch_sync("CONFIG", {"LOCAL_BUCKET": str(tmp_path)}),
                patch_sync("get_files_local", return_value=[]),
                patch_sync(
                    "get_files_remote",
                    side_effect=capturing_get_files_remote,
                ),
                patch_sync("get_tombstones_remote", return_value={}),
                patch_sync("push_tombstones_remote"),
                patch_sync("_cleanup_partial_files"),
                patch_sync("ensure_hsynckeep_files"),
                patch_sync("sync_state"),
            ):
                await sync_mod_sync()

        sync_mod__sync_cycle_active.clear()
        with sync_mod__cycle_bookkeeping_lock:
            sync_module_for("cycle_state")._sync_cycle_started_at = None

        asyncio.run(_run())

        assert seen and seen[0] is not None, "cycle age was not visible mid-cycle"
        assert sync_mod_sync_cycle_age() is None

    def test_a_reachable_folder_retracts_the_missing_folder_warning(self, tmp_path):
        """The folder is back: the warning it raised no longer holds."""
        import asyncio

        from hsync_client.sync.cycle import sync as sync_mod_sync

        async def _run():
            with (
                patch_sync("CONFIG", {"LOCAL_BUCKET": str(tmp_path)}),
                patch_sync("get_files_local", return_value=[]),
                patch_sync("get_files_remote", return_value=[]),
                patch_sync("get_tombstones_remote", return_value={}),
                patch_sync("push_tombstones_remote"),
                patch_sync("_cleanup_partial_files"),
                patch_sync("ensure_hsynckeep_files"),
                patch_sync("sync_state"),
                patch_sync("emit_warning_cleared") as cleared,
            ):
                await sync_mod_sync()
            return cleared

        cleared = asyncio.run(_run())

        assert ("path",) in [call.args for call in cleared.call_args_list]

    async def test_resync_warns_when_cycle_outlives_the_interval(self):
        """A cycle older than the resync interval escalates the skip to WARNING.

        Regression: the skip was DEBUG-only, so a cycle that never returned
        disabled the periodic safety net forever and the operator had no signal
        that missed events were no longer being recovered.
        """
        import asyncio as aio
        from contextlib import suppress
        from time import monotonic

        from loguru import logger

        from hsync_client.sync.cycle import periodic_resync as sync_mod_periodic_resync
        from hsync_client.sync.cycle_state import (
            _cycle_bookkeeping_lock as sync_mod__cycle_bookkeeping_lock,
        )
        from hsync_client.sync.cycle_state import _sync_cycle_active as sync_mod__sync_cycle_active
        from hsync_client.telemetry.logger import _format_record_plain

        captured: list[str] = []
        handler_id = logger.add(
            lambda m: captured.append(str(m)),
            level="WARNING",
            format=_format_record_plain,
            catch=False,
        )
        try:
            with patch_sync("CONFIG", {"RESYNC": 0.01}):
                sync_mod__sync_cycle_active.set()
                with sync_mod__cycle_bookkeeping_lock:
                    sync_module_for("cycle_state")._sync_cycle_started_at = monotonic() - 60.0
                task = aio.create_task(sync_mod_periodic_resync())
                await aio.sleep(0.1)
                task.cancel()
                with suppress(aio.CancelledError):
                    await task
        finally:
            sync_mod__sync_cycle_active.clear()
            with sync_mod__cycle_bookkeeping_lock:
                sync_module_for("cycle_state")._sync_cycle_started_at = None
            logger.remove(handler_id)

        assert any("safety net is NOT running" in line for line in captured), captured

    async def test_resync_skip_stays_debug_while_the_cycle_is_recent(self):
        """A cycle still within its interval is a normal skip, not an alarm."""
        import asyncio as aio
        from contextlib import suppress
        from time import monotonic

        from loguru import logger

        from hsync_client.sync.cycle import periodic_resync as sync_mod_periodic_resync
        from hsync_client.sync.cycle_state import (
            _cycle_bookkeeping_lock as sync_mod__cycle_bookkeeping_lock,
        )
        from hsync_client.sync.cycle_state import _sync_cycle_active as sync_mod__sync_cycle_active
        from hsync_client.telemetry.logger import _format_record_plain

        captured: list[str] = []
        handler_id = logger.add(
            lambda m: captured.append(str(m)),
            level="WARNING",
            format=_format_record_plain,
            catch=False,
        )
        try:
            with patch_sync("CONFIG", {"RESYNC": 30}):
                sync_mod__sync_cycle_active.set()
                # Younger than the 30 s interval: still a healthy long cycle.
                with sync_mod__cycle_bookkeeping_lock:
                    sync_module_for("cycle_state")._sync_cycle_started_at = monotonic() - 1.0
                task = aio.create_task(sync_mod_periodic_resync())
                await aio.sleep(0.15)
                task.cancel()
                with suppress(aio.CancelledError):
                    await task
        finally:
            sync_mod__sync_cycle_active.clear()
            with sync_mod__cycle_bookkeeping_lock:
                sync_module_for("cycle_state")._sync_cycle_started_at = None
            logger.remove(handler_id)

        assert captured == [], captured

    async def test_disabled_interval_starts_no_cycle(self):
        """``-i 0`` / ``HSYNC_RESYNC=0`` must stop the loop, p2p included.

        The p2p caller starts this loop unconditionally, so the off switch has to
        live in the loop: a fallback interval here silently re-enabled a check the
        user had turned off.
        """
        import asyncio as aio
        from contextlib import suppress

        from hsync_client.sync.cycle import periodic_resync as sync_mod_periodic_resync

        async def _never(**_kwargs):
            raise AssertionError("a disabled safety net must not run a cycle")

        for disabled in (0, None):
            with (
                patch_sync("CONFIG", {"RESYNC": disabled}),
                patch_sync("sync", _never),
            ):
                task = aio.create_task(sync_mod_periodic_resync(p2p_mode=True))
                await aio.sleep(0.05)
                assert task.done(), "the loop must return instead of sleeping"
                task.cancel()  # no-op on a finished task, kept for symmetry
                with suppress(aio.CancelledError):
                    await task


class TestTombstoneDecision:
    """Unit tests for the causal _tombstone_clock_dominates rule (ADR-0003)."""

    def test_tombstone_dominates_deletes(self):
        """A tombstone clock dominating the local clock is positive proof the
        local copy is a stale ancestor: delete (wall clock never consulted)."""
        entry = {"vclock": {"A": 3, "B": 1}, "ts": 1, "sha256": "abc"}
        assert _tombstone_clock_dominates(entry, {"A": 3}) is True

    def test_equal_clock_keeps(self):
        """An equal clock carries no descent proof: never delete on its say-so."""
        entry = {"vclock": {"A": 3}, "ts": 999999, "sha256": "abc"}
        assert _tombstone_clock_dominates(entry, {"A": 3}) is False

    def test_local_concurrent_edit_keeps(self):
        """A local edit concurrent with the deletion is an intentional
        re-creation: keep/upload regardless of timestamps."""
        entry = {"vclock": {"A": 2}, "ts": 5000, "sha256": "abc"}
        assert _tombstone_clock_dominates(entry, {"B": 2}) is False

    def test_local_dominates_keeps(self):
        """A local clock dominating the tombstone means the re-creation
        happened after the deletion: keep."""
        entry = {"vclock": {"A": 2}, "ts": 5000, "sha256": "abc"}
        assert _tombstone_clock_dominates(entry, {"A": 3, "B": 1}) is False

    def test_missing_vclock_keeps(self):
        """A marker without a valid causal clock carries no proof of deletion
        ancestry — never delete local data on its say-so."""
        entry = {"ts": 999999, "sha256": "abc"}
        assert _tombstone_clock_dominates(entry, None) is False

    def test_empty_local_clock_is_dominated(self):
        """A local file with no recorded history is an ancestor of any
        non-empty tombstone clock: delete."""
        entry = {"vclock": {"A": 1}, "ts": 1, "sha256": "abc"}
        assert _tombstone_clock_dominates(entry, None) is True


class TestMassDeletionGuard:
    """Unit tests for the _mass_deletion_blocked safety guard."""

    _CONFIG = {
        "MASS_DELETE_GUARD": True,
        "MASS_DELETE_THRESHOLD": 50,
        "MASS_DELETE_PERCENT": 50,
    }

    def test_below_thresholds_allows(self):
        """A handful of deletions on a large bucket proceeds normally."""
        with patch_sync("CONFIG", self._CONFIG):
            blocked, reason = _mass_deletion_blocked(5, population=1000, observed=995, side="local")
        assert blocked is False
        assert reason == ""

    def test_absolute_threshold_trips(self):
        """Reaching the absolute deletion count trips the guard."""
        with patch_sync("CONFIG", self._CONFIG):
            blocked, reason = _mass_deletion_blocked(
                50, population=1000, observed=950, side="local"
            )
        assert blocked is True
        assert "absolute threshold" in reason

    def test_percentage_threshold_trips(self):
        """Deleting at least the configured percentage of local files trips."""
        with patch_sync("CONFIG", self._CONFIG):
            blocked, reason = _mass_deletion_blocked(10, population=20, observed=10, side="local")
        assert blocked is True
        assert "%" in reason

    def test_empty_master_always_suspect(self):
        """An empty master trips the guard regardless of thresholds."""
        with patch_sync("CONFIG", self._CONFIG):
            blocked, reason = _mass_deletion_blocked(1, population=1, observed=0, side="local")
        assert blocked is True
        assert "empty bucket" in reason

    def test_empty_folder_always_suspect(self):
        """The outgoing side names the emptied folder, not the master."""
        with patch_sync("CONFIG", self._CONFIG):
            blocked, reason = _mass_deletion_blocked(1, population=1, observed=0, side="remote")
        assert blocked is True
        assert "local folder is empty" in reason

    def test_no_deletions_allows(self):
        """A cycle with no deletions never trips, even with an empty master."""
        with patch_sync("CONFIG", self._CONFIG):
            blocked, _ = _mass_deletion_blocked(0, population=0, observed=0, side="local")
        assert blocked is False

    def test_disabled_guard_allows(self):
        """When the guard is disabled, even an empty master proceeds."""
        config = {**self._CONFIG, "MASS_DELETE_GUARD": False}
        with patch_sync("CONFIG", config):
            blocked, _ = _mass_deletion_blocked(100, population=100, observed=0, side="local")
        assert blocked is False


class TestEmptiedFolderDeletionOverride:
    """The operator's confirmation is the one fact the outgoing guard cannot derive.

    A folder whose every tracked file vanished is refused unconditionally
    (ADR-0015): an unmounted drive looks exactly like an intentional wipe, and no
    threshold can tell them apart. The desktop asks the question and arms this
    override, which must lift the rule for exactly one pass.
    """

    _CONFIG = {
        "MASS_DELETE_GUARD": True,
        "MASS_DELETE_THRESHOLD": 50,
        "MASS_DELETE_PERCENT": 50,
        "DELETION_POLICY": "propagate",
        "LOCAL_BUCKET": "/srv/share",
        "CID": "self-cid",
    }

    @pytest.fixture(autouse=True)
    def _clean_override(self):
        """Never inherit a confirmation armed by another test."""
        sync_module__consume_emptied_deletion_override()
        yield
        sync_module__consume_emptied_deletion_override()

    @staticmethod
    def _plan(entries: int = 1) -> OfflineDeletionPlan:
        """An offline-deletion plan for a folder that still tracks *entries* files."""
        return OfflineDeletionPlan(
            disk=DiskSnapshot([], []),
            tracked=entries,
            present=0,
            entries=[("key", "hash", {})] * entries,
        )

    def _mint(self, plan: OfflineDeletionPlan, recorder):
        """Run the mint with the plan and the recorders patched out."""
        with (
            patch_sync("CONFIG", self._CONFIG),
            patch_sync("plan_offline_deletions", return_value=plan),
            patch("hsync_client.state.tombstones.record_deletions_by_key", recorder),
            patch("hsync_client.state.tombstones.flush"),
        ):
            return mint_missing_base_deletions()

    def test_the_emptied_folder_is_refused_without_a_confirmation(self):
        """Nothing is minted: the drive may be gone, not the files."""
        recorder = MagicMock()
        assert self._mint(self._plan(), recorder) == (([], []), False, True)
        recorder.assert_not_called()

    def test_the_confirmation_applies_the_deletion_once(self):
        """The armed override mints the markers, then a second pass is refused."""
        recorder = MagicMock()
        allow_empty_folder_deletion_once()

        assert self._mint(self._plan(), recorder) == (([], []), True, False)
        # Consumed: the next incident must be confirmed again.
        assert self._mint(self._plan(), recorder) == (([], []), False, True)
        assert recorder.call_count == 1

    def test_a_quiet_pass_keeps_the_confirmation_armed(self):
        """A pass with nothing to mint does not spend the operator's answer."""
        recorder = MagicMock()
        allow_empty_folder_deletion_once()

        assert self._mint(self._plan(entries=0), recorder) == (([], []), False, False)
        assert self._mint(self._plan(), recorder) == (([], []), True, False)
        assert recorder.call_count == 1


class TestHsyncignoreDoesNotDelete:
    """Regression: .hsyncignore must never mint offline-deletion tombstones.

    "Exclude protects, it does not delete" (rsync --exclude, Syncthing
    .stignore): a file hidden by .hsyncignore is still on disk, so the sync
    engine must not record it as deleted-while-offline — otherwise every peer
    would remove its copy through the gossiped tombstone.
    """

    def test_ignored_file_does_not_mint_tombstone(self, tmp_path):
        """A merge-base-tracked file hidden by .hsyncignore neither mints a
        tombstone nor loses its merge base through retain."""
        import asyncio
        from unittest.mock import patch

        from hsync_common.ignore import IgnoreMatcher, set_active_matcher

        from hsync_client.sync.cycle import sync

        # Track the file in the sync-state store: without the exclusion fix the
        # offline-deletion loop would treat it as deleted because the local
        # listing (filtered by the active matcher) no longer contains it.
        f = tmp_path / "keep.txt"
        f.write_text("content")
        cfg = {"LOCAL_BUCKET": str(tmp_path), "CID": "clientcid000000000000"}
        with patch("hsync_client.state.backend.CONFIG", cfg):
            file_obj = File.get(str(f))
            assert file_obj is not None
            ss_mod.record_base(str(f), file_obj.sha256sum)
            ss_mod.flush()
            ss_mod._registry.clear()

        # Install a real .hsyncignore matcher that hides the tracked file.
        (tmp_path / ".hsyncignore").write_text("*.txt\n")
        matcher = IgnoreMatcher(str(tmp_path))
        set_active_matcher(matcher)
        try:

            async def _run():
                with (
                    patch_sync("CONFIG", cfg),
                    patch("hsync_client.state.backend.CONFIG", cfg),
                    patch("hsync_client.state.backend.CONFIG", cfg),
                    patch_sync("get_files_remote", return_value=[]),
                    patch_sync("get_tombstones_remote", return_value={}),
                    patch_sync("get_dirs_remote", return_value=[]),
                    patch_sync("push_tombstones_remote") as mock_push,
                    patch_sync("get_sync_actions", return_value=[]),
                ):
                    await sync(p2p_mode=True)
                    return mock_push

            mock_push = asyncio.run(_run())

            pushed_keys: set[str] = set()
            for call in mock_push.call_args_list:
                if call.args:
                    pushed_keys.update(call.args[0])

            # The hidden file must never mint an offline-deletion tombstone.
            assert tombstone_key("keep.txt") not in pushed_keys, (
                "a file hidden by .hsyncignore minted an offline-deletion tombstone"
            )

            # The deletion store for this peer also never saw the marker.
            with patch("hsync_client.state.backend.CONFIG", cfg):
                ts_mod._registry.clear()
                assert tombstone_key("keep.txt") not in ts_mod.get_payload()

            # The merge base survives retain: re-including the file later
            # reconciles with full causal history instead of a false conflict.
            with patch("hsync_client.state.backend.CONFIG", cfg):
                from hsync_client.state.sync_state import get_sync_state_store

                ss_mod._registry.clear()
                assert get_sync_state_store().base_hash("keep.txt") is not None
        finally:
            set_active_matcher(None)


class TestSyncPreservesSha256Cache:
    """A sync cycle must not clear the process-wide SHA-256 cache.

    Regression for the cross-cycle reuse: the cache is keyed on the
    nanosecond stat identity (validated on every hit) and watchers invalidate
    single entries on mutations, so clearing it per cycle only forced every
    continuous-mode resync to re-hash the whole local tree. An unchanged
    entry must survive a full ``sync()`` cycle.
    """

    def test_cycle_keeps_cached_digests(self, tmp_path):
        import asyncio
        from unittest.mock import patch

        from hsync_common.models.file import File, clear_sha256_cache

        from hsync_client.sync.cycle import sync

        clear_sha256_cache()
        stable = tmp_path / "stable.txt"
        stable.write_bytes(b"unchanged across cycles")
        digest = File.get(str(stable))
        assert digest is not None and digest.sha256sum is not None

        cfg = {"LOCAL_BUCKET": str(tmp_path), "CID": "clientcid000000000000"}

        async def _run() -> None:
            with (
                patch_sync("CONFIG", cfg),
                patch("hsync_client.state.backend.CONFIG", cfg),
                patch_sync("get_files_local", return_value=[]),
                patch_sync("get_files_remote", return_value=[]),
                patch_sync("get_tombstones_remote", return_value={}),
                patch_sync("push_tombstones_remote"),
                patch_sync("get_sync_actions", return_value=[]),
                patch_sync("get_dirs_remote", return_value=[]),
            ):
                await sync(p2p_mode=True)

        asyncio.run(_run())

        # The untouched file's digest must still be cached: the cycle did not
        # clear it and did not need to re-hash anything. Membership is the real
        # regression signal — with the old per-cycle clear the entry would be
        # gone (nothing re-hashes it during the mocked cycle).
        from hsync_common.models.file import _sha256_cache

        assert str(stable) in _sha256_cache
        again = File.get(str(stable))
        assert again is not None and again.sha256sum == digest.sha256sum
        clear_sha256_cache()


class TestGetSyncActionsTombstones:
    """Tests for the tombstone-driven branch in get_sync_actions."""

    @staticmethod
    def _tomb_entry(sha256, vclock):
        """Build a causal tombstone entry for the solo-local tests."""
        return {
            "ts": 1,
            "sha256": sha256,
            "version_id": "v1",
            "origin_cid": _peer_cid("R"),
            "vclock": vclock,
        }

    def test_solo_local_deleted_when_tombstone_dominates(self, tmp_path):
        """A solo-local file whose local clock is causally dominated by a remote
        deletion marker is removed, not uploaded (ADR-0003) — never by timestamps."""
        local_file = tmp_path / "gone.txt"
        local_file.write_text("content")

        file = File.get(str(local_file))
        assert file is not None
        local_files = [file.to_dict()]
        cid_local = _peer_cid("L")
        tombstones = {tombstone_key("gone.txt"): self._tomb_entry(file.sha256sum, {cid_local: 2})}

        cfg = {"LOCAL_BUCKET": str(tmp_path), "CID": cid_local, "SYNC_DIRECTION": "bidirectional"}
        with (
            patch_sync("CONFIG", cfg),
            patch("hsync_client.state.backend.CONFIG", cfg),
        ):
            result = get_sync_actions([], local_files, tombstones=tombstones)
            assert len(result) == 1
            assert result[0].name == SyncActionName.delete

    def test_solo_local_uploaded_when_local_edit_concurrent(self, tmp_path):
        """A tombstone with a clock concurrent to the local edit never deletes:
        the local change is an intentional re-creation (upload)."""
        local_file = tmp_path / "gone.txt"
        local_file.write_text("content")

        file = File.get(str(local_file))
        assert file is not None
        local_files = [file.to_dict()]
        cid_local = _peer_cid("L")
        tombstones = {
            tombstone_key("gone.txt"): self._tomb_entry("deadbeef" * 8, {_peer_cid("R"): 1})
        }

        cfg = {"LOCAL_BUCKET": str(tmp_path), "CID": cid_local, "SYNC_DIRECTION": "bidirectional"}
        with (
            patch_sync("CONFIG", cfg),
            patch("hsync_client.state.backend.CONFIG", cfg),
        ):
            result = get_sync_actions([], local_files, tombstones=tombstones)
            assert len(result) == 1
            assert result[0].name == SyncActionName.upload

    def test_solo_local_uploaded_when_local_dominates(self, tmp_path):
        """A local clock dominating the tombstone means the re-creation happened
        after the deletion: keep/upload regardless of the deletion timestamp."""
        local_file = tmp_path / "gone.txt"
        local_file.write_text("content")

        file = File.get(str(local_file))
        assert file is not None
        local_files = [file.to_dict()]
        cid_local = _peer_cid("L")
        # Record a base so the local effective clock advances past the tombstone.
        cfg = {"LOCAL_BUCKET": str(tmp_path), "CID": cid_local, "SYNC_DIRECTION": "bidirectional"}
        with patch("hsync_client.state.backend.CONFIG", cfg):
            ss_mod.record_base(str(local_file), file.sha256sum or "", vclock={cid_local: 1})
            ss_mod.flush()
            ss_mod._registry.clear()
        tombstones = {tombstone_key("gone.txt"): self._tomb_entry(file.sha256sum, {cid_local: 1})}

        with (
            patch_sync("CONFIG", cfg),
            patch("hsync_client.state.backend.CONFIG", cfg),
        ):
            result = get_sync_actions([], local_files, tombstones=tombstones)
            assert len(result) == 1
            assert result[0].name == SyncActionName.upload

    def test_solo_local_uploaded_without_tombstone(self, tmp_path):
        """With no matching tombstone the solo-local file is uploaded as before."""
        local_file = tmp_path / "fresh.txt"
        local_file.write_text("content")

        file = File.get(str(local_file))
        assert file is not None
        local_files = [file.to_dict()]

        with patch_sync("CONFIG", {"LOCAL_BUCKET": str(tmp_path)}):
            result = get_sync_actions([], local_files, tombstones={})
            assert len(result) == 1
            assert result[0].name == SyncActionName.upload

    def test_tombstone_delete_is_confirmed(self, tmp_path):
        """A causally-confirmed deletion carries ``tombstone_confirmed=True``.

        Regression test: the mass-deletion guard exempts tombstone-confirmed
        deletions from its empty-bucket block, so a solo-local file deleted
        elsewhere while this peer was offline is actually removed instead of
        being stranded by a false "suspect empty master" guard trip. The flag
        is the contract between ``get_sync_actions`` and the guard.
        """
        local_file = tmp_path / "gone.txt"
        local_file.write_text("content")

        file = File.get(str(local_file))
        assert file is not None
        local_files = [file.to_dict()]
        cid_local = _peer_cid("L")
        tombstones = {tombstone_key("gone.txt"): self._tomb_entry(file.sha256sum, {cid_local: 2})}

        cfg = {"LOCAL_BUCKET": str(tmp_path), "CID": cid_local, "SYNC_DIRECTION": "bidirectional"}
        with (
            patch_sync("CONFIG", cfg),
            patch("hsync_client.state.backend.CONFIG", cfg),
        ):
            result = get_sync_actions([], local_files, tombstones=tombstones)
            assert len(result) == 1
            assert result[0].name == SyncActionName.delete
            assert result[0].tombstone_confirmed is True


class TestGetSyncActionsRemoteOnlyTombstones:
    """Tests for the remote-only tombstone branch in get_sync_actions.

    A file that exists only on the remote may be the stale copy of a file
    this peer deleted while the master was unreachable (or between sync
    cycles). The download (resurrection) is suppressed only on positive
    causal proof: the tombstone clock dominating the remote advertised
    version (ADR-0003). Content equality is not a delete proof — an
    identical-content re-creation (an empty file being the trivial case) is
    an intentional re-creation and is downloaded (add-wins semantics).
    """

    @staticmethod
    def _remote_entry(sha256: str, vclock: dict, size: int | None = None):
        """Build a remote-file listing entry advertising a causal version.

        ``size`` defaults to ``len(sha256)`` — a placeholder the tombstone
        decision never reads. Pass an explicit ``size`` (e.g. ``0``) for
        fixtures that must represent a specific file accurately.
        """
        return {
            "filepath": "gone.txt",
            "sha256sum": sha256,
            "mtime": 1,
            "ctime": 1,
            "size": len(sha256) if size is None else size,
            "permissions": "644",
            "version": {
                "vclock": vclock,
                "version_id": "v1",
                "origin_cid": _peer_cid("R"),
                "ts": 1,
                "corrected_mtime": 0,
            },
        }

    @staticmethod
    def _tomb_entry(sha256, vclock):
        return {
            "ts": 1,
            "sha256": sha256,
            "version_id": "v1",
            "origin_cid": _peer_cid("R"),
            "vclock": vclock,
        }

    def test_remote_only_content_match_concurrent_downloads(self, tmp_path):
        """A tombstone whose content hash equals the remote copy but whose clock
        is concurrent with it is a delete-vs-recreate divergence, not a stale
        ancestor: the remote copy is downloaded, never deleted (regression:
        identical content re-created after an offline delete must survive)."""
        remote_hash = _sha("remote-content")
        cid_local = _peer_cid("L")
        # Concurrent clocks + identical content: content equality is not a
        # delete proof, so the intentional re-creation is downloaded.
        tombstones = {tombstone_key("gone.txt"): self._tomb_entry(remote_hash, {cid_local: 1})}
        remote_files = [self._remote_entry(remote_hash, {_peer_cid("R"): 1})]

        cfg = {"LOCAL_BUCKET": str(tmp_path), "CID": cid_local, "SYNC_DIRECTION": "bidirectional"}
        with (
            patch_sync("CONFIG", cfg),
            patch("hsync_client.state.backend.CONFIG", cfg),
        ):
            result = get_sync_actions(remote_files, [], tombstones=tombstones)

        assert len(result) == 1
        assert result[0].name == SyncActionName.download

    def test_remote_only_empty_file_recreation_downloads(self, tmp_path):
        """An empty file re-created after an offline delete is downloaded, not
        deleted: every empty file shares the same SHA-256, so a content match
        alone must never justify deleting the remote copy."""
        empty_sha = _sha("")
        cid_local = _peer_cid("L")
        tombstones = {tombstone_key("gone.txt"): self._tomb_entry(empty_sha, {cid_local: 1})}
        remote_files = [self._remote_entry(empty_sha, {_peer_cid("R"): 1}, size=0)]

        cfg = {"LOCAL_BUCKET": str(tmp_path), "CID": cid_local, "SYNC_DIRECTION": "bidirectional"}
        with (
            patch_sync("CONFIG", cfg),
            patch("hsync_client.state.backend.CONFIG", cfg),
        ):
            result = get_sync_actions(remote_files, [], tombstones=tombstones)

        assert len(result) == 1
        assert result[0].name == SyncActionName.download

    def test_remote_only_causal_dominance_deletes_remote(self, tmp_path):
        """A tombstone causally dominating the remote advertised version is
        positive proof the remote copy is a stale ancestor: delete it
        remotely even when the marker has no content hash (regression:
        deletion while the master was unreachable)."""
        remote_hash = _sha("remote-content")
        cid_local = _peer_cid("L")
        cid_remote = _peer_cid("R")
        # sha256=None: only the causal proof can justify the deletion.
        tombstones = {tombstone_key("gone.txt"): self._tomb_entry(None, {cid_remote: 2})}
        remote_files = [self._remote_entry(remote_hash, {cid_remote: 1})]

        cfg = {"LOCAL_BUCKET": str(tmp_path), "CID": cid_local, "SYNC_DIRECTION": "bidirectional"}
        with (
            patch_sync("CONFIG", cfg),
            patch("hsync_client.state.backend.CONFIG", cfg),
        ):
            result = get_sync_actions(remote_files, [], tombstones=tombstones)

        assert len(result) == 1
        assert result[0].name == SyncActionName.delete_remote

    def test_remote_only_causal_proof_downloads_under_keep(self, tmp_path):
        """`keep` never deletes on either side: a marker (even a causal proof,
        possibly minted before the policy was switched) must not remove the copy
        that still exists remotely — it is downloaded instead, so the additive
        backup converges upward."""
        remote_hash = _sha("remote-content")
        cid_local = _peer_cid("L")
        cid_remote = _peer_cid("R")
        tombstones = {tombstone_key("gone.txt"): self._tomb_entry(None, {cid_remote: 2})}
        remote_files = [self._remote_entry(remote_hash, {cid_remote: 1})]

        cfg = {
            "LOCAL_BUCKET": str(tmp_path),
            "CID": cid_local,
            "SYNC_DIRECTION": "bidirectional",
            "DELETION_POLICY": "keep",
        }
        with (
            patch_sync("CONFIG", cfg),
            patch("hsync_client.state.backend.CONFIG", cfg),
        ):
            result = get_sync_actions(remote_files, [], tombstones=tombstones)

        assert [action.name for action in result] == [SyncActionName.download]

    def test_remote_only_concurrent_tombstone_downloads(self, tmp_path):
        """A tombstone concurrent with the remote edit is a delete-vs-edit
        divergence, not a stale ancestor: the remote copy is downloaded."""
        remote_hash = _sha("remote-content")
        cid_local = _peer_cid("L")
        cid_remote = _peer_cid("R")
        tombstones = {tombstone_key("gone.txt"): self._tomb_entry(None, {cid_local: 1})}
        remote_files = [self._remote_entry(remote_hash, {cid_remote: 2})]

        cfg = {"LOCAL_BUCKET": str(tmp_path), "CID": cid_local, "SYNC_DIRECTION": "bidirectional"}
        with (
            patch_sync("CONFIG", cfg),
            patch("hsync_client.state.backend.CONFIG", cfg),
        ):
            result = get_sync_actions(remote_files, [], tombstones=tombstones)

        assert len(result) == 1
        assert result[0].name == SyncActionName.download

    def test_remote_only_without_tombstone_downloads(self, tmp_path):
        """With no matching tombstone the remote-only file is downloaded as before."""
        remote_hash = _sha("remote-content")
        remote_files = [self._remote_entry(remote_hash, {_peer_cid("R"): 1})]

        cfg = {
            "LOCAL_BUCKET": str(tmp_path),
            "CID": _peer_cid("L"),
            "SYNC_DIRECTION": "bidirectional",
        }
        with (
            patch_sync("CONFIG", cfg),
            patch("hsync_client.state.backend.CONFIG", cfg),
        ):
            result = get_sync_actions(remote_files, [], tombstones={})

        assert len(result) == 1
        assert result[0].name == SyncActionName.download


class TestDeletionWithNoLiveWatcher:
    """A deletion outside the watcher's lifetime leaves only the base as proof.

    The first cycle of a link runs before the watcher exists, so a file the user
    removes meanwhile produces no event and no marker. The next cycle must read
    the merge base against the disk, mint the offline-deletion marker with the
    clock the remote still advertises (``_reconcile_tombstones``), and delete
    the remote copy instead of downloading it back.
    """

    def test_a_tracked_file_removed_off_watcher_is_deleted_remotely(self, tmp_path):
        import asyncio
        import contextlib

        from hsync_client.sync.cycle import sync

        cid_local = _peer_cid("L")
        cid_remote = _peer_cid("R")
        path = tmp_path / "a.txt"
        path.write_bytes(b"content")
        file_obj = File.get(str(path))
        assert file_obj is not None

        cfg = {
            "LOCAL_BUCKET": str(tmp_path),
            "CID": cid_local,
            "SYNC_DIRECTION": "bidirectional",
        }
        with patch("hsync_client.state.backend.CONFIG", cfg):
            ss_mod.record_base(str(path), file_obj.sha256sum)
            ss_mod.flush()
            ss_mod._registry.clear()
            ts_mod._registry.clear()

        # Two tracked files stay on disk: this test proves one offline removal is
        # propagated, not that an emptied folder is safe (the outgoing guard owns
        # that case and would otherwise stop the cycle for an unrelated reason).
        keep_entries = _seed_present_bases(tmp_path, cfg, count=2)

        # The master still advertises the version this device synced: the marker
        # inherits its clock, so it dominates instead of colliding (ADR-0003).
        remote_files = [
            {
                "filepath": "a.txt",
                "sha256sum": file_obj.sha256sum,
                "mtime": 1,
                "ctime": 1,
                "size": 7,
                "permissions": "644",
                "version": {
                    "vclock": {cid_remote: 1},
                    "version_id": "v1",
                    "origin_cid": cid_remote,
                    "ts": 1,
                },
            },
            *keep_entries,
        ]
        path.unlink()  # the user removed it while no watcher was running
        deleted: list[str] = []
        downloads: list[str] = []

        async def _run() -> None:
            with (
                patch_sync("CONFIG", cfg),
                patch("hsync_client.state.backend.CONFIG", cfg),
                patch_sync("get_files_remote", return_value=remote_files),
                patch_sync("get_tombstones_remote", return_value={}),
                patch_sync("push_tombstones_remote"),
                patch_sync("get_dirs_remote", return_value=None),
                patch_sync("emit_folder_size"),
                patch_sync("emit_event"),
                patch_sync("_cleanup_partial_files"),
                patch_sync("ensure_hsynckeep_files"),
                patch_sync("update_file"),
                patch("hsync_client.transfer.upload.upload_file"),
                patch(
                    "hsync_client.transfer.upload.delete_file_remote",
                    side_effect=lambda f: deleted.append(f.filepath),
                ),
                patch(
                    "hsync_client.transfer.download.download_file",
                    side_effect=lambda f, **kw: downloads.append(f.filepath),
                ),
            ):
                await sync(p2p_mode=True)

        try:
            asyncio.run(_run())
        finally:
            with contextlib.suppress(Exception):
                with patch("hsync_client.state.backend.CONFIG", cfg):
                    ts_mod._registry.clear()
                    ss_mod._registry.clear()

        assert downloads == [], "the removed file must not be downloaded back"
        assert deleted == ["a.txt"]


class TestRemovalDuringTheCycle:
    """A removal the watcher did not see is proved by the cycle's own listings.

    The pass re-reads a remote path from the disk, so a file removed after the
    local scan looks remote-only. Its listing entry is the witness: the device
    held the peer's exact content a moment earlier, so the removal is a deletion
    of that version (ADR-0003) and the remote copy is its stale ancestor.
    """

    @staticmethod
    def _remote_entry(digest: str, cid_remote: str, *, permissions: str = "644") -> dict:
        return {
            "filepath": "a.txt",
            "sha256sum": digest,
            "mtime": 1,
            "ctime": 1,
            "size": 7,
            "permissions": permissions,
            "version": {
                "vclock": {cid_remote: 1},
                "version_id": "v1",
                "origin_cid": cid_remote,
                "ts": 1,
            },
        }

    @staticmethod
    def _run_cycle(cfg, *, listing, remote, deleted, downloads) -> None:
        import asyncio

        from hsync_client.sync.cycle import sync

        async def _run() -> None:
            with (
                patch_sync("CONFIG", cfg),
                patch("hsync_client.state.backend.CONFIG", cfg),
                patch_sync("get_files_local", return_value=list(listing)),
                patch_sync("get_files_remote", return_value=list(remote)),
                patch_sync("get_tombstones_remote", return_value={}),
                patch_sync("push_tombstones_remote"),
                patch_sync("get_dirs_remote", return_value=None),
                patch_sync("emit_folder_size"),
                patch_sync("emit_event"),
                patch_sync("_cleanup_partial_files"),
                patch_sync("ensure_hsynckeep_files"),
                patch(
                    "hsync_client.transfer.upload.delete_file_remote",
                    side_effect=lambda f: deleted.append(f.filepath),
                ),
                patch(
                    "hsync_client.transfer.download.download_file",
                    side_effect=lambda f, **kw: downloads.append(f.filepath),
                ),
                patch("hsync_client.transfer.upload.upload_file"),
                patch_sync("update_file"),
            ):
                await sync(p2p_mode=True)

        asyncio.run(_run())

    @pytest.fixture(autouse=True)
    def _clean_state(self):
        """The merge bases and markers of this test never leak into the next."""
        yield
        ss_mod._registry.clear()
        ts_mod._registry.clear()

    def test_a_file_removed_after_the_listing_is_deleted_remotely(self, tmp_path):
        """The listing names the peer's content at the moment the file went away."""
        from hsync_client.config.model import CONFIG as global_config
        from hsync_client.sync.listings import get_files_local

        cid_local, cid_remote = _peer_cid("L"), _peer_cid("R")
        path = tmp_path / "a.txt"
        path.write_bytes(b"content")
        digest = File.get(str(path)).sha256sum
        cfg = {
            "LOCAL_BUCKET": str(tmp_path),
            "CID": cid_local,
            "SYNC_DIRECTION": "bidirectional",
        }
        with patch.dict(global_config, cfg):
            ss_mod._registry.clear()
            ts_mod._registry.clear()
        # Two tracked files stay on disk: this test proves one removal is
        # propagated, not that an emptied folder is safe (the outgoing guard owns
        # that case and would otherwise stop the cycle for an unrelated reason).
        keep_entries = _seed_present_bases(tmp_path, cfg, count=2)
        with patch.dict(global_config, cfg):
            listing = get_files_local()

        path.unlink()  # the user removes it while the pass is running
        deleted: list[str] = []
        downloads: list[str] = []
        self._run_cycle(
            cfg,
            listing=listing,
            remote=[self._remote_entry(digest, cid_remote), *keep_entries],
            deleted=deleted,
            downloads=downloads,
        )

        assert downloads == [], "the removed file must not be downloaded back"
        assert deleted == ["a.txt"]
        with patch("hsync_client.state.backend.CONFIG", cfg):
            ts_mod._registry.clear()
            assert tombstone_key("a.txt") in ts_mod.get_payload()

    def test_a_metadata_only_cycle_records_the_base(self, tmp_path):
        """Identical content agrees even when only the metadata still diverges.

        A fresh device's modes differ from the share's (664 against 644), so the
        first cycle is a permissions-only upload. The merge base must still be
        recorded then: it is what lets a later removal be proved.
        """
        cid_local, cid_remote = _peer_cid("L"), _peer_cid("R")
        path = tmp_path / "a.txt"
        path.write_bytes(b"content")
        path.chmod(0o664)
        digest = File.get(str(path)).sha256sum
        cfg = {
            "LOCAL_BUCKET": str(tmp_path),
            "CID": cid_local,
            "SYNC_DIRECTION": "bidirectional",
        }
        with patch("hsync_client.state.backend.CONFIG", cfg):
            ss_mod._registry.clear()
            ts_mod._registry.clear()
        # Two tracked files stay on disk, so the later removal does not empty the
        # folder and trip the outgoing guard (which has its own tests).
        keep_entries = _seed_present_bases(tmp_path, cfg, count=2)
        remote = [self._remote_entry(digest, cid_remote, permissions="644"), *keep_entries]
        deleted: list[str] = []
        downloads: list[str] = []
        self._run_cycle(cfg, listing=[], remote=remote, deleted=deleted, downloads=downloads)

        with patch("hsync_client.state.backend.CONFIG", cfg):
            ss_mod._registry.clear()
            assert ss_mod.get_sync_state_store().base_hash("a.txt") is not None

        path.unlink()
        self._run_cycle(cfg, listing=[], remote=remote, deleted=deleted, downloads=downloads)

        assert downloads == [], "the removed file must not be downloaded back"
        assert deleted == ["a.txt"]


class TestCycleResultCounters:
    """The cycle result reports every applied action, not only transferred bytes."""

    def test_applied_sums_transfers_renames_and_deletes(self):
        from hsync_client.sync.cycle import SyncCycleResult

        result = SyncCycleResult(
            completed=True,
            downloaded=1,
            uploaded=2,
            deleted=3,
            renamed=4,
            skipped=5,
            failed=1,
            conflicts=0,
            guard_tripped=False,
        )

        assert result.applied == 10
        # Skipped and failed are not applied actions.
        assert result.skipped == 5 and result.failed == 1

    def test_a_rename_only_cycle_applies_one_action(self):
        from hsync_client.sync.cycle import SyncCycleResult

        result = SyncCycleResult(
            completed=True,
            downloaded=0,
            uploaded=0,
            deleted=0,
            renamed=1,
            skipped=0,
            failed=0,
            conflicts=0,
            guard_tripped=False,
        )

        assert result.applied == 1


class TestRenameShortcut:
    """A remote rename moves the local file instead of re-transferring it."""

    def test_a_delete_and_a_download_of_the_same_content_pair_up(self):
        from hsync_client.sync.tombstones import split_rename_pairs

        digest = "a" * 64
        old = File(filepath="/bucket/x.jpg", size=10, sha256sum=digest)
        new = File(filepath="/bucket/x_2.jpg", size=10, sha256sum=digest)
        other = File(filepath="/bucket/y.jpg", size=10, sha256sum="b" * 64)

        pairs, downloads, deletes = split_rename_pairs([new, other], [old])

        assert pairs == [(old, new)]
        assert downloads == [other]
        assert deletes == []

    def test_different_content_keeps_the_plain_actions(self):
        from hsync_client.sync.tombstones import split_rename_pairs

        old = File(filepath="/bucket/x.jpg", size=10, sha256sum="a" * 64)
        new = File(filepath="/bucket/x_2.jpg", size=10, sha256sum="b" * 64)

        pairs, downloads, deletes = split_rename_pairs([new], [old])

        assert pairs == []
        assert downloads == [new]
        assert deletes == [old]

    def test_empty_files_never_pair(self):
        """Every empty file shares a SHA-256: pair on content would be a guess."""
        from hsync_client.sync.tombstones import split_rename_pairs

        old = File(filepath="/bucket/a", size=0, sha256sum="e" * 64)
        new = File(filepath="/bucket/b", size=0, sha256sum="e" * 64)

        assert split_rename_pairs([new], [old]) == ([], [new], [old])

    def test_a_file_without_a_hash_never_pairs(self):
        from hsync_client.sync.tombstones import split_rename_pairs

        old = File(filepath="/bucket/x.jpg", size=10, sha256sum=None)
        new = File(filepath="/bucket/x_2.jpg", size=10, sha256sum=None)

        assert split_rename_pairs([new], [old]) == ([], [new], [old])

    def test_applying_the_rename_moves_the_file_and_records_the_new_path(self, tmp_path):

        from hsync_client.sync.tombstones import _apply_local_rename

        digest = hashlib.sha256(b"content").hexdigest()
        old_path = tmp_path / "x.jpg"
        old_path.write_bytes(b"content")
        new_path = tmp_path / "sub" / "x_2.jpg"
        old = File(filepath=str(old_path), size=7, sha256sum=digest)
        new = File(
            filepath=str(new_path),
            size=7,
            sha256sum=digest,
            version={"vclock": {_peer_cid("R"): 1}, "corrected_mtime": 0},
        )

        with (
            patch_sync("sync_state") as state,
            patch_sync("emit_event") as emitted,
        ):
            assert _apply_local_rename(old, new) is True

        assert not old_path.exists()
        assert new_path.read_bytes() == b"content"
        state.clear_base.assert_called_once_with(str(old_path))
        state.merge_and_record.assert_called_once_with(
            str(new_path), digest, {_peer_cid("R"): 1}, 0
        )
        assert emitted.call_args.kwargs["src"] == str(old_path)
        assert emitted.call_args.kwargs["dst"] == str(new_path)

    def test_a_failed_move_reports_false_so_the_caller_falls_back(self, tmp_path):
        from hsync_client.sync.tombstones import _apply_local_rename

        missing = tmp_path / "missing.jpg"
        old = File(filepath=str(missing), size=1, sha256sum="a" * 64)
        new = File(filepath=str(tmp_path / "new.jpg"), size=1, sha256sum="a" * 64)

        assert _apply_local_rename(old, new) is False

    def test_an_upload_and_a_remote_delete_of_the_same_content_pair_up(self):
        """The mirror case: a rename performed here while the peer was offline."""
        from hsync_client.sync.tombstones import split_rename_pairs

        digest = "c" * 64
        stale_remote = File(filepath="/bucket/old.jpg", size=10, sha256sum=digest)
        fresh_local = File(filepath="/bucket/new.jpg", size=10, sha256sum=digest)

        pairs, uploads, delete_remotes = split_rename_pairs([fresh_local], [stale_remote])

        assert pairs == [(stale_remote, fresh_local)]
        assert uploads == []
        assert delete_remotes == []

    def test_only_as_many_pairs_as_there_are_candidates(self):
        """Three identical copies cannot all pair with one vacated path."""
        from hsync_client.sync.tombstones import split_rename_pairs

        digest = "d" * 64
        old = File(filepath="/bucket/old.jpg", size=10, sha256sum=digest)
        first = File(filepath="/bucket/a.jpg", size=10, sha256sum=digest)
        second = File(filepath="/bucket/b.jpg", size=10, sha256sum=digest)

        pairs, uploads, delete_remotes = split_rename_pairs([first, second], [old])

        assert pairs == [(old, first)]
        assert uploads == [second]
        assert delete_remotes == []

    def test_the_remote_rename_records_the_advertised_version(self, tmp_path):
        from hsync_client.sync.tombstones import _apply_remote_rename

        content = b"content"
        digest = hashlib.sha256(content).hexdigest()
        new_path = tmp_path / "new.jpg"
        new_path.write_bytes(content)
        old_path = tmp_path / "old.jpg"
        old = File(filepath=str(old_path), size=len(content), sha256sum=digest)
        new = File(filepath=str(new_path), size=len(content), sha256sum=digest)
        advertised = {"vclock": {_peer_cid("R"): 2}, "corrected_mtime": 5}

        with (
            patch(
                "hsync_client.transfer.upload.rename_file_remote",
                return_value={"version": advertised},
            ) as move,
            patch_sync("sync_state") as state,
            patch_sync("emit_event") as emitted,
        ):
            assert _apply_remote_rename(old, new) is True

        assert move.call_args.args[0] is old
        state.clear_base.assert_called_once_with(str(old_path))
        state.merge_and_record.assert_called_once_with(
            str(new_path), digest, {_peer_cid("R"): 2}, 5
        )
        assert emitted.call_args.kwargs["src"] == str(old_path)
        assert emitted.call_args.kwargs["dst"] == str(new_path)

    def test_a_file_edited_since_the_scan_is_not_moved_remotely(self, tmp_path):
        """Moving stale remote bytes would publish the pre-edit content."""
        from hsync_client.sync.tombstones import _apply_remote_rename

        new_path = tmp_path / "new.jpg"
        new_path.write_bytes(b"edited after the scan")
        planned = "a" * 64
        old = File(filepath=str(tmp_path / "old.jpg"), size=1, sha256sum=planned)
        new = File(filepath=str(new_path), size=1, sha256sum=planned)

        with patch("hsync_client.transfer.upload.rename_file_remote") as move:
            assert _apply_remote_rename(old, new) is False

        move.assert_not_called()

    def test_a_refused_remote_move_reports_false(self, tmp_path):
        from hsync_client.sync.tombstones import _apply_remote_rename

        content = b"content"
        digest = hashlib.sha256(content).hexdigest()
        new_path = tmp_path / "new.jpg"
        new_path.write_bytes(content)
        old = File(filepath=str(tmp_path / "old.jpg"), size=len(content), sha256sum=digest)
        new = File(filepath=str(new_path), size=len(content), sha256sum=digest)

        with patch("hsync_client.transfer.upload.rename_file_remote", return_value=None):
            assert _apply_remote_rename(old, new) is False


class TestRemoteRenameInCycle:
    """A rename performed here while offline moves the remote copy."""

    def test_the_cycle_moves_the_remote_file_and_skips_the_transfer(self, tmp_path):
        import asyncio

        from hsync_common.models.sync_action import SyncAction

        from hsync_client.sync.cycle import sync

        content = b"payload"
        new_path = tmp_path / "new.txt"
        new_path.write_bytes(content)
        digest = hashlib.sha256(content).hexdigest()
        local_file = File.get(str(new_path))
        assert local_file is not None
        stale_remote = File.from_dict(
            {
                "filepath": "old.txt",
                "name": "old.txt",
                "ctime": 1000,
                "mtime": 1000,
                "size": len(content),
                "sha256sum": digest,
                "permissions": "644",
            },
            str(tmp_path),
        )
        cfg = {
            "LOCAL_BUCKET": str(tmp_path),
            "CID": "clientcid000000000000",
            "SYNC_DIRECTION": "bidirectional",
        }
        actions = [
            SyncAction(stale_remote, SyncActionName.delete_remote),
            SyncAction(local_file, SyncActionName.upload),
        ]

        async def _run():
            with (
                patch_sync("CONFIG", cfg),
                patch("hsync_client.state.backend.CONFIG", cfg),
                patch_sync("get_files_remote", return_value=[]),
                patch_sync("get_tombstones_remote", return_value={}),
                patch_sync("push_tombstones_remote"),
                patch_sync("get_dirs_remote", return_value=[]),
                patch_sync("get_sync_actions", return_value=actions),
                patch("hsync_client.state.sync_state.iter_merge_bases", return_value=[]),
                patch("hsync_client.state.sync_state.clear_base") as clear_base,
                patch("hsync_client.state.sync_state.merge_and_record") as merge,
                patch("hsync_client.transfer.upload.rename_file_remote", return_value={}) as move,
                patch("hsync_client.transfer.upload.upload_file") as upload,
                patch("hsync_client.transfer.upload.delete_file_remote") as delete,
            ):
                result = await sync()
                return result, move, upload, delete, clear_base, merge

        result, move, upload, delete, clear_base, merge = asyncio.run(_run())

        move.assert_called_once()
        assert move.call_args.args[0].filepath == "old.txt"
        upload.assert_not_called()
        delete.assert_not_called()
        clear_base.assert_called_once_with("old.txt")
        assert merge.call_args.args[0] == str(new_path)
        assert result.renamed == 1
        assert result.uploaded == 0
        assert result.deleted == 0


class TestClientTombstonesModule:
    """Tests for the per-peer tombstone store (hsync_client.state.tombstones)."""

    def test_record_then_payload_uses_hashed_key(self, tmp_path):
        """A recorded causal deletion appears in the payload under its hashed key."""
        ts = int(time.time())
        cid = _peer_cid("L")
        with patch(
            "hsync_client.state.backend.CONFIG",
            {"LOCAL_BUCKET": str(tmp_path), "CID": cid},
        ):
            ts_mod.record_deletion(
                str(tmp_path / "gone.txt"),
                sha256sum="a" * 64,
                origin_cid=cid,
                prev_vclock={_peer_cid("R"): 1},
                timestamp=ts,
            )

            payload = ts_mod.get_payload()
            key = tombstone_key("gone.txt")
            assert key in payload
            entry = payload[key]
            assert entry["ts"] == ts
            assert entry["sha256"] == "a" * 64
            assert entry["origin_cid"] == cid
            assert entry["vclock"] == {_peer_cid("R"): 1, cid: 1}

    def test_record_persists_and_reloads(self, tmp_path):
        """The marker survives a cache reset by being read back from the side-car."""
        ts = int(time.time())
        with patch("hsync_client.state.backend.CONFIG", {"LOCAL_BUCKET": str(tmp_path)}):
            ts_mod.record_deletion(str(tmp_path / "gone.txt"), sha256sum="a" * 64, timestamp=ts)
            # Drop the in-memory cache so the next access loads from disk.
            ts_mod._registry.clear()
            assert tombstone_key("gone.txt") in ts_mod.get_payload()

    def test_record_by_key_batched_flush_persists(self, tmp_path):
        """``persist=False`` + one ``flush`` persists the markers exactly once."""
        key = tombstone_key("gone.txt")
        with patch(
            "hsync_client.state.backend.CONFIG",
            {"LOCAL_BUCKET": str(tmp_path), "CID": _peer_cid("L")},
        ):
            ts_mod.record_deletion_by_key(key, origin_cid=_peer_cid("L"), persist=False)
            # Deferred: a fresh store (cache cleared) must not see it yet.
            ts_mod._registry.clear()
            assert key not in ts_mod.get_payload()
            # Record + flush again, then the marker is durable across reload.
            ts_mod.record_deletion_by_key(key, origin_cid=_peer_cid("L"), persist=False)
            ts_mod.flush()
            ts_mod._registry.clear()
            assert key in ts_mod.get_payload()

    def test_record_deletions_by_key_batch_records_all_markers(self, tmp_path):
        """The batch wrapper records every marker and persists on the single flush."""
        keys = [tombstone_key(f"gone-{i}.txt") for i in range(3)]
        with patch(
            "hsync_client.state.backend.CONFIG",
            {"LOCAL_BUCKET": str(tmp_path), "CID": _peer_cid("L")},
        ):
            count = ts_mod.record_deletions_by_key(
                ((key, None, _peer_cid("L"), None, None) for key in keys), persist=False
            )
            ts_mod.flush()
            ts_mod._registry.clear()

            assert count == 3
            assert set(keys) <= set(ts_mod.get_payload())

    def test_clear_removes_marker(self, tmp_path):
        """clear_deletion drops a previously recorded marker."""
        with patch("hsync_client.state.backend.CONFIG", {"LOCAL_BUCKET": str(tmp_path)}):
            ts_mod.record_deletion(str(tmp_path / "gone.txt"), sha256sum="abc", timestamp=1000)
            ts_mod.clear_deletion(str(tmp_path / "gone.txt"))

            assert ts_mod.get_payload() == {}

    def test_marker_vclock_returns_the_marker_clock(self, tmp_path):
        """marker_vclock exposes the marker clock for a bucket-relative path."""
        cid = _peer_cid("R")
        with patch("hsync_client.state.backend.CONFIG", {"LOCAL_BUCKET": str(tmp_path)}):
            assert ts_mod.marker_vclock("gone.txt") is None
            ts_mod.record_deletion(
                str(tmp_path / "gone.txt"),
                sha256sum="abc",
                origin_cid=cid,
                timestamp=int(time.time()),
            )

            assert ts_mod.marker_vclock("gone.txt") == {cid: 1}

    def test_merge_payload_causal(self, tmp_path):
        """merge_payload adopts causally dominant markers and reports the change count."""
        now = int(time.time())
        cid_a = _peer_cid("A")
        cid_b = _peer_cid("B")
        with patch(
            "hsync_client.state.backend.CONFIG",
            {"LOCAL_BUCKET": str(tmp_path), "CID": cid_a},
        ):
            ts_mod.record_deletion(
                str(tmp_path / "a.txt"), sha256sum="a" * 64, origin_cid=cid_a, timestamp=now
            )

            key_a = tombstone_key("a.txt")
            key_b = tombstone_key("b.txt")
            remote = {
                # Dominates the local {A:1}: adopted even with an OLDER ts.
                key_a: {
                    "ts": now - 60,
                    "sha256": "b" * 64,
                    "version_id": "v1",
                    "origin_cid": cid_a,
                    "vclock": {cid_a: 2},
                },
                # New path: adopted.
                key_b: {
                    "ts": now - 1000,
                    "sha256": "c" * 64,
                    "version_id": "v1",
                    "origin_cid": cid_b,
                    "vclock": {cid_b: 1},
                },
            }
            changed = ts_mod.merge_payload(remote)

            payload = ts_mod.get_payload()
            assert changed == 2
            assert payload[key_a]["sha256"] == "b" * 64
            assert payload[key_b]["sha256"] == "c" * 64
            # A stale (dominated) marker is kept out even with a newer ts.
            stale = {
                key_a: {
                    "ts": now + 60,
                    "sha256": "d" * 64,
                    "version_id": "v1",
                    "origin_cid": cid_a,
                    "vclock": {cid_a: 1},
                }
            }
            assert ts_mod.merge_payload(stale) == 0
            assert ts_mod.get_payload()[key_a]["sha256"] == "b" * 64

    def test_record_outside_bucket_is_noop(self, tmp_path):
        """A path that does not resolve inside the bucket records nothing."""
        with patch("hsync_client.state.backend.CONFIG", {"LOCAL_BUCKET": str(tmp_path)}):
            # The bucket root itself has an empty relative path.
            ts_mod.record_deletion(str(tmp_path), sha256sum="abc", timestamp=1000)

            assert ts_mod.get_payload() == {}


class TestPushTombstonesRemote:
    """Tests for the best-effort gossip-up push helper."""

    _CONFIG = {
        "API": {"buckets": "https://master/api/v1/buckets"},
        "REMOTE_BUCKET": "remote",
        "REQUEST_HEADERS": {"Authorization": "Bearer x"},
    }

    def test_empty_payload_does_not_post(self):
        """An empty payload short-circuits without any network call."""
        with (
            patch_sync("CONFIG", self._CONFIG),
            patch_sync("remote_post") as mock_post,
        ):
            push_tombstones_remote({})
            mock_post.assert_not_called()

    def test_non_empty_payload_posts_to_master(self):
        """A non-empty payload is POSTed to the master tombstones endpoint."""
        payload = {tombstone_key("a.txt"): {"ts": 1, "sha256": "a"}}
        with (
            patch_sync("CONFIG", self._CONFIG),
            patch("hsync_client.utils.http.get_ssl_verify", return_value=True),
            patch_sync("remote_post") as mock_post,
        ):
            push_tombstones_remote(payload)

            assert mock_post.call_count == 1
            args, kwargs = mock_post.call_args
            assert args[0] == "https://master/api/v1/buckets/remote/tombstones"
            assert kwargs["json"] == payload

    def test_request_exception_is_swallowed(self):
        """A transport error never propagates out of the best-effort push."""
        from requests import RequestException

        payload = {tombstone_key("a.txt"): {"ts": 1, "sha256": "a"}}
        with (
            patch_sync("CONFIG", self._CONFIG),
            patch("hsync_client.utils.http.get_ssl_verify", return_value=True),
            patch_sync("remote_post", side_effect=RequestException("boom")),
            patch("hsync_client.sync.listings.log") as mock_log,
        ):
            assert push_tombstones_remote(payload) is None
        mock_log.debug.assert_called_once()
        assert "Tombstone push failed" in mock_log.debug.call_args.args[0]


def _sha(text: str) -> str:
    """SHA-256 hex digest of a short text payload (test helper)."""
    return hashlib.sha256(text.encode()).hexdigest()


def _ordered_texts(a: str, b: str) -> tuple[str, str]:
    """Return ``(lower_hash_text, higher_hash_text)`` for two payloads."""
    return (a, b) if _sha(a) < _sha(b) else (b, a)


class TestThreeWayMerge:
    """get_sync_actions resolves direction from a recorded base, clock-independently."""

    @staticmethod
    def _remote(relpath: str, sha256: str, mtime: int) -> dict:
        # Bucket-relative filepath: get_sync_actions joins it with LOCAL_BUCKET.
        return {
            "filepath": relpath,
            "name": relpath,
            "sha256sum": sha256,
            "mtime": mtime,
            "ctime": mtime,
            "size": 1,
            "permissions": "644",
        }

    def _run(
        self,
        tmp_path,
        *,
        local_text,
        remote_sha,
        base_hash,
        remote_vclock=None,
        local_corrected_mtime=None,
        remote_corrected_mtime=None,
    ):
        """Drive get_sync_actions with equal mtimes so only the base/vclock decides.

        ``local_corrected_mtime``/``remote_corrected_mtime`` inject the ADR-0023
        corrected values (local via the sync_state helper, remote via the
        advertised ``version`` payload) so the chronological tie-break can be
        exercised deterministically without touching the real clock.
        """
        local_file = tmp_path / "f.txt"
        local_file.write_text(local_text)
        lf = File.get(str(local_file))
        assert lf is not None
        remote = self._remote("f.txt", remote_sha, lf.mtime or 0)
        version: dict = {}
        if remote_vclock is not None:
            version["vclock"] = remote_vclock
            version["version_id"] = "vid"
            version["origin_cid"] = "TestClientB1234567890"
            version["ts"] = 0
        if remote_corrected_mtime is not None:
            version["corrected_mtime"] = remote_corrected_mtime
        if version:
            remote["version"] = version
        patches = [
            patch_sync(
                "CONFIG",
                {"LOCAL_BUCKET": str(tmp_path), "CID": "TestClientA1234567890"},
            ),
            patch(
                "hsync_client.state.backend.CONFIG",
                {"LOCAL_BUCKET": str(tmp_path), "CID": "TestClientA1234567890"},
            ),
        ]
        if local_corrected_mtime is not None:
            patches.append(
                patch(
                    "hsync_client.state.sync_state._corrected_mtime_of",
                    return_value=local_corrected_mtime,
                )
            )
        with ExitStack() as stack:
            for p in patches:
                stack.enter_context(p)
            if base_hash is not None:
                ss_mod.record_base(str(local_file), base_hash)
            result = get_sync_actions([remote], [lf.to_dict()], tombstones={})
            base_after = ss_mod.get_base_hash(str(local_file))

        return lf, result, base_after

    def test_only_remote_changed_downloads_despite_equal_mtime(self, tmp_path):
        """Local matches base, remote moved on: clean download (no conflict)."""
        # base == local content hash; remote diverged -> clean download.
        _, result, _ = self._run(
            tmp_path, local_text="LOCAL", remote_sha=_sha("REMOTE"), base_hash=_sha("LOCAL")
        )
        assert len(result) == 1
        assert result[0].name == SyncActionName.download
        assert getattr(result[0], "conflict", False) is False

    def test_only_local_changed_uploads_despite_equal_mtime(self, tmp_path):
        """Remote matches base, local moved on: clean upload (no conflict)."""
        base = _sha("BASE")
        _, result, _ = self._run(tmp_path, local_text="LOCAL", remote_sha=base, base_hash=base)
        assert len(result) == 1
        assert result[0].name == SyncActionName.upload
        assert getattr(result[0], "conflict", False) is False

    def test_both_changed_is_conflict(self, tmp_path):
        """Both sides diverged from base with concurrent clocks: tie-break conflict.

        The winner is decided by highest SHA-256; the loser is preserved. With
        concurrent vclocks (neither dominates) this is always a conflict_*.
        """
        _, result, _ = self._run(
            tmp_path,
            local_text="LOCAL",
            remote_sha=_sha("REMOTE"),
            base_hash=_sha("BASE"),
            remote_vclock={"TestClientB1234567890": 1},
        )
        assert len(result) == 1
        # Tie-break by hash: if local hash > remote hash -> upload; else download+conflict.
        local_hash = _sha("LOCAL")
        remote_hash = _sha("REMOTE")
        if local_hash > remote_hash:
            assert result[0].name == SyncActionName.upload
        else:
            assert result[0].name == SyncActionName.download
            assert getattr(result[0], "conflict", False) is True

    def test_identical_content_is_in_sync_and_refreshes_base(self, tmp_path):
        """Equal content needs no action and refreshes the recorded base."""
        local_file = tmp_path / "f.txt"
        local_file.write_text("SAME")
        lf = File.get(str(local_file))
        assert lf is not None
        remote = self._remote("f.txt", lf.sha256sum or "", lf.mtime or 0)
        with (
            patch_sync("CONFIG", {"LOCAL_BUCKET": str(tmp_path)}),
            patch("hsync_client.state.backend.CONFIG", {"LOCAL_BUCKET": str(tmp_path)}),
        ):
            result = get_sync_actions([remote], [lf.to_dict()], tombstones={})
            base_after = ss_mod.get_base_hash(str(local_file))

        assert len(result) == 1
        assert result[0].name == SyncActionName.nothing
        assert base_after == lf.sha256sum

    def test_no_base_no_clocks_different_content_is_tie_break(self, tmp_path):
        """With no recorded base and no clocks, differing content is a tie-break
        (replaces the old legacy mtime tie). The winner is decided by hash."""
        _, result, _ = self._run(
            tmp_path, local_text="LOCAL", remote_sha=_sha("REMOTE"), base_hash=None
        )
        assert len(result) == 1
        # Tie-break by hash: whichever content has the higher SHA-256 wins.
        local_hash = _sha("LOCAL")
        remote_hash = _sha("REMOTE")
        if local_hash > remote_hash:
            assert result[0].name == SyncActionName.upload
        else:
            assert result[0].name == SyncActionName.download
            assert getattr(result[0], "conflict", False) is True

    def test_corrected_mtime_local_newer_wins_despite_lower_hash(self, tmp_path):
        """ADR-0023: a newer corrected mtime beats the hash fallback.

        The local content is chosen so its SHA-256 sorts LOWER than the
        remote's (the hash fallback alone would make the remote win), yet the
        local side wins the original path because its corrected mtime is the
        highest — the matrix never consults the raw wall clock.
        """
        # The chronological tie-break requires a measured clock reference
        # (ADR-0054): without one the deterministic content tie-break
        # would decide instead.
        from hsync_common.clock import ClockSource, offset_store

        offset_store.record_measured(0.0, source=ClockSource.NTP)
        low_text, high_text = _ordered_texts("alpha", "omega")
        _, result, _ = self._run(
            tmp_path,
            local_text=low_text,
            remote_sha=_sha(high_text),
            base_hash=_sha("BASE"),
            remote_vclock={"TestClientB1234567890": 1},
            local_corrected_mtime=200,
            remote_corrected_mtime=100,
        )
        assert len(result) == 1
        assert result[0].name == SyncActionName.upload
        assert getattr(result[0], "conflict", False) is False

    def test_corrected_mtime_remote_newer_wins_despite_lower_hash(self, tmp_path):
        """ADR-0023: the newer remote corrected mtime wins the path (conflict copy).

        The remote content's hash sorts LOWER, so the hash fallback alone
        would make the local side win; the newer remote corrected mtime
        overrides it.
        """
        # The chronological tie-break requires a measured clock reference
        # (ADR-0054): without one the deterministic content tie-break
        # would decide instead.
        from hsync_common.clock import ClockSource, offset_store

        offset_store.record_measured(0.0, source=ClockSource.NTP)
        low_text, high_text = _ordered_texts("alpha", "omega")
        _, result, _ = self._run(
            tmp_path,
            local_text=high_text,
            remote_sha=_sha(low_text),
            base_hash=_sha("BASE"),
            remote_vclock={"TestClientB1234567890": 1},
            local_corrected_mtime=100,
            remote_corrected_mtime=200,
        )
        assert len(result) == 1
        assert result[0].name == SyncActionName.download
        assert getattr(result[0], "conflict", False) is True

    def test_missing_local_corrected_mtime_falls_back_to_hash(self, tmp_path):
        """One side without a corrected mtime degrades to the hash fallback."""
        low_text, high_text = _ordered_texts("alpha", "omega")
        _, result, _ = self._run(
            tmp_path,
            local_text=high_text,  # higher hash ⇒ hash fallback would upload
            remote_sha=_sha(low_text),
            base_hash=_sha("BASE"),
            remote_vclock={"TestClientB1234567890": 1},
            local_corrected_mtime=0,  # known-zero on the wire ⇒ fallback
            remote_corrected_mtime=200,
        )
        assert len(result) == 1
        # The remote corrected mtime is known but the local one is not: the
        # deterministic hash fallback decides, never the partial mtime.
        assert result[0].name == SyncActionName.upload
        assert getattr(result[0], "conflict", False) is False


class TestClientSyncStateModule:
    """Tests for the per-peer sync-state store (hsync_client.state.sync_state)."""

    def test_record_then_get_base_hash(self, tmp_path):
        with patch("hsync_client.state.backend.CONFIG", {"LOCAL_BUCKET": str(tmp_path)}):
            ss_mod.record_base(str(tmp_path / "a.txt"), "hh")
            assert ss_mod.get_base_hash(str(tmp_path / "a.txt")) == "hh"

    def test_record_empty_hash_is_noop(self, tmp_path):
        with patch("hsync_client.state.backend.CONFIG", {"LOCAL_BUCKET": str(tmp_path)}):
            ss_mod.record_base(str(tmp_path / "a.txt"), "")
            assert ss_mod.get_base_hash(str(tmp_path / "a.txt")) is None

    def test_record_outside_bucket_is_noop(self, tmp_path):
        with patch("hsync_client.state.backend.CONFIG", {"LOCAL_BUCKET": str(tmp_path)}):
            ss_mod.record_base(str(tmp_path), "hh")  # bucket root -> empty relpath
            assert ss_mod.get_base_hash(str(tmp_path)) is None

    def test_clear_base_removes_entry(self, tmp_path):
        with patch("hsync_client.state.backend.CONFIG", {"LOCAL_BUCKET": str(tmp_path)}):
            ss_mod.record_base(str(tmp_path / "a.txt"), "hh")
            ss_mod.clear_base(str(tmp_path / "a.txt"))
            assert ss_mod.get_base_hash(str(tmp_path / "a.txt")) is None

    def test_retain_drops_absent_paths(self, tmp_path):
        with patch("hsync_client.state.backend.CONFIG", {"LOCAL_BUCKET": str(tmp_path)}):
            ss_mod.record_base(str(tmp_path / "keep.txt"), "h1")
            ss_mod.record_base(str(tmp_path / "drop.txt"), "h2")
            dropped = ss_mod.retain([str(tmp_path / "keep.txt")])
            assert dropped == 1
            assert ss_mod.get_base_hash(str(tmp_path / "keep.txt")) == "h1"
            assert ss_mod.get_base_hash(str(tmp_path / "drop.txt")) is None

    def test_flush_persists_and_reloads(self, tmp_path):
        with patch("hsync_client.state.backend.CONFIG", {"LOCAL_BUCKET": str(tmp_path)}):
            ss_mod.record_base(str(tmp_path / "a.txt"), "hh")
            ss_mod.flush()
            # Drop the in-memory cache so the next access loads from the side-car.
            ss_mod._registry.clear()
            assert ss_mod.get_base_hash(str(tmp_path / "a.txt")) == "hh"

    def test_note_local_edit_dominates_the_paths_deletion_marker(self, tmp_path):
        """A path re-created after a deletion must mint a clock past its marker.

        Regression: minting from an empty clock (``tick_vclock(None, cid)``) made
        the fresh version a causal *ancestor* of the marker, so any peer still
        holding the marker proved the re-creation stale and deleted it on both
        sides (observed as a re-created file disappearing in the p2p soak).
        """
        target = tmp_path / "recreated.txt"
        cid = _peer_cid("M")
        with patch(
            "hsync_client.state.backend.CONFIG",
            {"LOCAL_BUCKET": str(tmp_path), "CID": cid},
        ):
            ts_mod.record_deletion(
                str(target),
                sha256sum="a" * 64,
                origin_cid=_peer_cid("R"),
                timestamp=int(time.time()),
            )
            marker = ts_mod.marker_vclock("recreated.txt")
            assert marker == {_peer_cid("R"): 1}

            ss_mod.note_local_edit(str(target), "b" * 64)

            minted = ss_mod.get_vclock(str(target))
            assert minted is not None
            assert compare_vclocks(minted, marker) is VClockOrder.dominates

    def test_touch_mints_a_version_with_an_unknown_clock(self, tmp_path):
        """A bare ``touch`` (same content, moved mtime) must advance the clock.

        Regression: with no measured clock every side advertises
        ``corrected_mtime = 0`` (ADR-0054), so ``mtime_diverges`` cannot see the
        change; the store kept the old version and a content-identical touch
        carried no claim a peer could order, so it never converged in realtime
        (only the periodic resync, ~300 s, repaired it).
        """
        target = tmp_path / "touched.bin"
        target.write_bytes(b"same")
        cid = _peer_cid("M")
        cfg = {"LOCAL_BUCKET": str(tmp_path), "CID": cid}
        with (
            patch("hsync_client.state.backend.CONFIG", cfg),
            patch_sync("CONFIG", {**cfg, "SYNC_DIRECTION": "bidirectional"}),
        ):
            digest = hashlib.sha256(b"same").hexdigest()
            assert ss_mod.note_local_edit(str(target), digest) is True
            before = ss_mod.get_vclock(str(target))
            assert before == {cid: 1}

            # Same content, moved mtime, no measured corrected clock: the mtime
            # comparison alone is blind, so the plain call must stay a no-op.
            assert ss_mod.note_local_edit(str(target), digest) is False
            assert ss_mod.get_vclock(str(target)) == before

            # The explicit touch signal proves the change and mints a new version
            # the previous one no longer dominates.
            assert ss_mod.note_local_edit(str(target), digest, touch=True) is True
            after = ss_mod.get_vclock(str(target))

        assert after is not None
        assert after != before
        assert compare_vclocks(after, before) is VClockOrder.dominates

    def test_note_local_edit_and_version_returns_the_published_entry(self, tmp_path):
        """The listing path gets the advanced record and its version in one read."""
        target = tmp_path / "listed.bin"
        target.write_bytes(b"content")
        cid = _peer_cid("M")
        cfg = {"LOCAL_BUCKET": str(tmp_path), "CID": cid}
        with (
            patch("hsync_client.state.backend.CONFIG", cfg),
            patch_sync("CONFIG", {**cfg, "SYNC_DIRECTION": "bidirectional"}),
        ):
            digest = hashlib.sha256(b"content").hexdigest()
            changed, version = ss_mod.note_local_edit_and_version(str(target), digest)
            assert changed is True
            assert version is not None
            assert version["vclock"] == ss_mod.get_vclock(str(target))

            unchanged, again = ss_mod.note_local_edit_and_version(str(target), digest)
            assert unchanged is False
            assert again == version

    def test_no_history_mint_never_reuses_a_published_counter(self, tmp_path):
        """A path that lost its row and marker must not re-mint a published counter.

        ADR-0022 node-scope anti-aliasing: with no retained history the mint
        reserves the installation counter, so neither this node's earlier version
        nor a peer marker carrying that counter can dominate the fresh version —
        which would delete the re-creation on both peers.
        """
        target = tmp_path / "restored.txt"
        cid = _peer_cid("M")
        cfg = {"LOCAL_BUCKET": str(tmp_path), "CID": cid}
        with (
            patch("hsync_client.state.backend.CONFIG", cfg),
            patch_sync("CONFIG", {**cfg, "SYNC_DIRECTION": "bidirectional"}),
        ):
            target.write_text("v1")
            ss_mod.note_local_edit(str(target), "a" * 64)
            published = ss_mod.get_vclock(str(target))
            assert published == {cid: 1}

            # The file vanished outside the watcher: the row is dropped and no
            # marker is recorded, so the path keeps no causal history at all.
            ss_mod.retain([])
            assert ss_mod.get_vclock(str(target)) is None
            assert ts_mod.marker_vclock("restored.txt") is None

            target.write_text("v2")
            ss_mod.note_local_edit(str(target), "b" * 64)
            minted = ss_mod.get_vclock(str(target))

        assert minted is not None
        assert minted != published
        assert compare_vclocks(minted, published) is VClockOrder.dominates
        # A peer marker holding the counter this node published earlier no longer
        # proves the fresh version stale.
        peer_marker = dict(published, **{_peer_cid("D"): 1})
        assert compare_vclocks(peer_marker, minted) is not VClockOrder.dominates

    def test_compare_mint_is_pure_and_deterministic(self, tmp_path):
        """The pure compare API must not reserve a counter or vary between calls.

        ADR-0022 §6: ``local_version_for_compare`` never mutates the store.
        With no stored history the would-be clock is a plain tick, so a dry-run
        preview neither advances the installation counter nor returns a different
        version on a second call for the same unchanged file.
        """
        target = tmp_path / "fresh.txt"
        cid = _peer_cid("M")
        with (
            patch(
                "hsync_client.state.backend.CONFIG",
                {"LOCAL_BUCKET": str(tmp_path), "CID": cid},
            ),
            patch("hsync_client.state.sync_state.get_sync_state_store") as store,
        ):
            store.return_value.next_clock_counter.side_effect = AssertionError(
                "the pure compare path must not reserve a counter"
            )
            target.write_text("v1")
            first = ss_mod.local_version_for_compare(str(target), "a" * 64)
            second = ss_mod.local_version_for_compare(str(target), "a" * 64)

        assert first is not None
        assert first["vclock"] == {cid: 1}
        assert second is not None
        assert second["vclock"] == first["vclock"]

    def test_local_version_for_compare_dominates_the_deletion_marker(self, tmp_path):
        """The advertised version of a re-creation also supersedes the marker."""
        target = tmp_path / "recreated.txt"
        cid = _peer_cid("M")
        with patch(
            "hsync_client.state.backend.CONFIG",
            {"LOCAL_BUCKET": str(tmp_path), "CID": cid},
        ):
            ts_mod.record_deletion(
                str(target),
                sha256sum="a" * 64,
                origin_cid=_peer_cid("R"),
                timestamp=int(time.time()),
            )
            marker = ts_mod.marker_vclock("recreated.txt")

            eff = ss_mod.local_version_for_compare(str(target), "b" * 64)

            assert eff is not None
            assert compare_vclocks(eff["vclock"], marker) is VClockOrder.dominates


# Fixed mtime (unix seconds) shared by every peer and the server below, so the
# end-to-end merge can only be driven by content hashes: this proves the
# resolution is clock-independent rather than relying on timestamps.
_E2E_MTIME = 1_000_000


def _peer_cid(letter: str) -> str:
    """Return a valid 21-char cid derived from a peer letter (is_valid_cid)."""
    return f"Peer{letter}1234567890ABCDEF"


def _seed_present_bases(tmp_path, cfg, *, count: int) -> list[dict]:
    """Create *count* tracked files that stay on disk; return their peer listing.

    A test that proves one offline removal propagates must not also empty the
    folder: the outgoing mass-deletion guard stops a cycle whose tracked folder
    lost every file (an unmounted drive, a folder emptied on purpose), and that
    case has its own tests. The files are advertised by both sides with the same
    version, so the cycle sees them as already in sync.
    """
    entries: list[dict] = []
    for index in range(count):
        path = tmp_path / f"keep{index}.txt"
        path.write_bytes(b"keep")
        info = File.get(str(path))
        assert info is not None
        with patch("hsync_client.state.backend.CONFIG", cfg):
            ss_mod.record_base(str(path), info.sha256sum)
            vclock = ss_mod.get_vclock(str(path)) or {}
        stat = path.stat()
        entries.append(
            {
                "filepath": path.name,
                "sha256sum": info.sha256sum,
                "mtime": int(stat.st_mtime),
                "ctime": int(stat.st_ctime),
                "size": stat.st_size,
                "permissions": "644",
                "version": {
                    "vclock": vclock,
                    "version_id": "keep",
                    "origin_cid": cfg["CID"],
                    "ts": 1,
                },
            }
        )
    return entries


class TestThreeWayMergeEndToEnd:
    """Full two-peer round-trip exercising the lifecycle on real on-disk state.

    A shared in-memory ``server`` stands in for the master; two peers each own a
    bucket directory and a persistent ``state DB`` row. Every round runs
    the real :func:`get_sync_actions` and then applies the decided transfers
    exactly as the sync loop does (writing content and recording the synced
    base), flushing and dropping the in-memory cache between rounds to simulate a
    process restart. All mtimes are pinned to ``_E2E_MTIME`` so only the recorded
    base can decide the direction.
    """

    @staticmethod
    def _touch(path, text: str) -> str:
        """Write *text* at *path* with the pinned mtime; return its sha256."""
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text)
        os.utime(path, (_E2E_MTIME, _E2E_MTIME))
        return _sha(text)

    @staticmethod
    def _remote_list(server: dict) -> list[dict]:
        """Render the shared server state as a list-files payload.

        Each entry advertises the registered causal version, mirroring the
        real ``version`` JOIN the server/master attaches to listings
        (ADR-0022 §4.2). Unknown "version" keys are ignored by old-style
        callers, so this stays wire-faithful.
        """
        return [
            {
                "filepath": rel,
                "name": rel,
                "sha256sum": entry["sha"],
                "mtime": _E2E_MTIME,
                "ctime": _E2E_MTIME,
                "size": len(entry["content"]),
                "permissions": "644",
                "version": {
                    "vclock": entry.get("vclock", {}),
                    "version_id": "",
                    "origin_cid": entry.get("origin_cid"),
                    "ts": 0,
                },
            }
            for rel, entry in server.items()
        ]

    @staticmethod
    def _apply(action, bucket, server: dict) -> None:
        """Mirror the sync loop's side effects for one decided action.

        Clocks follow the real convergence rules: an upload registers
        ``merge_vclocks(incoming_vclock, stored_vclock)`` on the server (ADR-0022 §5),
        a download records
        ``merge_and_record`` locally, and a conflicting download first
        preserves the losing bytes via ``_save_conflict_copy`` (exactly as
        ``sync()`` does before the overwrite).
        """
        # Uploads carry an absolute local path; downloads carry the bucket-
        # relative remote path. Normalize both to an absolute path in the bucket.
        fp = action.file.filepath or ""
        abs_path = fp if os.path.isabs(fp) else str(bucket / fp)
        rel = os.path.relpath(abs_path, str(bucket))
        if action.name == SyncActionName.upload:
            content = (bucket / rel).read_text()
            sha = _sha(content)
            eff = ss_mod.local_version_for_compare(abs_path, sha)
            incoming_vclock = eff["vclock"] if eff else {}
            stored_vclock = server[rel]["vclock"] if rel in server else {}
            merged = merge_vclocks(incoming_vclock, stored_vclock)
            server[rel] = {"content": content, "sha": sha, "vclock": merged}
            ss_mod.record_base(abs_path, sha, vclock=merged)
        elif action.name == SyncActionName.download:
            # On a conflict the real loop first saves a conflict copy of the
            # local file; mirror that so the loser's content is preserved on
            # disk and later propagates as a brand-new file.
            entry = server[rel]
            if getattr(action, "conflict", False):
                _save_conflict_copy(action.file)
            (bucket / rel).parent.mkdir(parents=True, exist_ok=True)
            (bucket / rel).write_text(entry["content"])
            os.utime(bucket / rel, (_E2E_MTIME, _E2E_MTIME))
            ss_mod.merge_and_record(abs_path, entry["sha"], entry.get("vclock"))
        # SyncActionName.nothing: get_sync_actions already refreshed the base.

    def _round(self, bucket, server: dict, cid: str | None = None) -> list:
        """Run one full sync round for the peer rooted at *bucket*."""
        cfg = {"LOCAL_BUCKET": str(bucket)}
        if cid:
            cfg["CID"] = cid
        with (
            patch_sync("CONFIG", cfg),
            patch("hsync_client.state.backend.CONFIG", cfg),
            # _save_conflict_copy resolves relative paths via transfer._local_dest_path,
            # which reads its own CONFIG.
            patch("hsync_client.transfer.download.CONFIG", cfg),
        ):
            # fresh process: base is loaded from state DB
            clear_sha256_cache()  # mtimes are pinned, so re-hash content each round
            actions = get_sync_actions(self._remote_list(server), get_files_local(), tombstones={})
            for action in actions:
                self._apply(action, bucket, server)
            ss_mod.flush()

        return actions

    @staticmethod
    def _only(actions: list, name):
        """Return the single action with *name* (assert exactly one)."""
        matching = [a for a in actions if a.name == name]
        assert len(matching) == 1, f"expected one {name}, got {[a.name for a in actions]}"
        return matching[0]

    def test_two_peer_lifecycle_is_clock_independent(self, tmp_path):
        """First sync, clean one-sided edits, a true conflict, then convergence."""
        peer_a = tmp_path / "peerA"
        peer_b = tmp_path / "peerB"
        peer_a.mkdir()
        peer_b.mkdir()
        server: dict = {}

        # Round 1 - A authors doc.txt and uploads it; the server starts empty.
        sha_v1 = self._touch(peer_a / "doc.txt", "v1")
        actions = self._round(peer_a, server)
        self._only(actions, SyncActionName.upload)
        assert server["doc.txt"]["sha"] == sha_v1

        # Round 1 - B has nothing locally yet: a clean download (no conflict).
        actions = self._round(peer_b, server)
        assert self._only(actions, SyncActionName.download).conflict is False
        assert (peer_b / "doc.txt").read_text() == "v1"

        # Round 2 - A edits only locally: remote still matches A's base -> upload.
        sha_v2 = self._touch(peer_a / "doc.txt", "v2")
        actions = self._round(peer_a, server)
        self._only(actions, SyncActionName.upload)
        assert server["doc.txt"]["sha"] == sha_v2

        # Round 2 - B untouched since base: clean download of v2 (no conflict).
        actions = self._round(peer_b, server)
        assert self._only(actions, SyncActionName.download).conflict is False
        assert (peer_b / "doc.txt").read_text() == "v2"

        # Round 3 - concurrent divergence from the shared base v2. The winner is
        # decided deterministically by highest SHA-256 (ADR-0022 §3), so pick the
        # two contents and compute which one wins up front.
        content_a, content_b = sorted(("vA", "vB"), key=_sha, reverse=True)
        # (reverse sort ⇒ content_a has the higher hash, i.e. would win a tie-break)
        self._touch(peer_a / "doc.txt", content_a)
        self._touch(peer_b / "doc.txt", content_b)
        # A wins the race and uploads first.
        actions = self._round(peer_a, server)
        self._only(actions, SyncActionName.upload)
        assert server["doc.txt"]["sha"] == _sha(content_a)
        # B now sees both sides changed since base v2. A's content has the
        # higher hash, so B loses the tie-break: a conflicting download (the
        # local copy is preserved by the real loop), then convergence to A's
        # content. Every mtime is equal, so only the recorded base plus the
        # hash tie-break can produce this verdict.
        actions = self._round(peer_b, server)
        assert self._only(actions, SyncActionName.download).conflict is True
        assert (peer_b / "doc.txt").read_text() == content_a

        # Round 4 - both peers now agree on A's content. Only the conflict copy
        # B preserved may still propagate as a brand-new file.
        for peer in (peer_a, peer_b):
            doc_actions = [
                a
                for a in self._round(peer, server)
                if "conflicted_copy" not in (a.file.filepath or "")
            ]
            assert all(a.name == SyncActionName.nothing for a in doc_actions), [
                (a.name, a.file.filepath) for a in doc_actions
            ]
            assert (peer / "doc.txt").read_text() == content_a

    def test_relay_a_b_c_no_false_conflict(self, tmp_path):
        """Relay A→B→C: A's full causal history reaches C through B.

        C is offline while A authors v1/v2 and B builds vB on top of them;
        when C rejoins it sees only the final aggregated state. The clock
        (A's counters included, arrived via B's upload) makes the download
        silent on every leg — no tie-break, no conflict copy (piano §6).
        """
        peer_a = tmp_path / "peerA"
        peer_b = tmp_path / "peerB"
        peer_c = tmp_path / "peerC"
        for peer in (peer_a, peer_b, peer_c):
            peer.mkdir()
        server: dict = {}
        cid_a, cid_b, cid_c = _peer_cid("A"), _peer_cid("B"), _peer_cid("C")

        # A authors v1; B and C download it cleanly (shared base, clock {A:1}).
        self._touch(peer_a / "doc.txt", "v1")
        self._only(self._round(peer_a, server, cid=cid_a), SyncActionName.upload)
        assert server["doc.txt"]["vclock"] == {cid_a: 1}
        for peer, cid in ((peer_b, cid_b), (peer_c, cid_c)):
            actions = self._round(peer, server, cid=cid)
            assert self._only(actions, SyncActionName.download).conflict is False

        # A edits to v2 and syncs; B and C catch up to the new base.
        self._touch(peer_a / "doc.txt", "v2")
        self._round(peer_a, server, cid=cid_a)
        assert server["doc.txt"]["vclock"] == {cid_a: 2}
        self._round(peer_b, server, cid=cid_b)
        self._round(peer_c, server, cid=cid_c)

        # B (now offline, on the v2 base) builds vB on top and uploads: the
        # server holds A's and B's counters merged ({A:2, B:1}).
        self._touch(peer_b / "doc.txt", "vB")
        self._round(peer_b, server, cid=cid_b)
        assert server["doc.txt"]["vclock"] == {cid_a: 2, cid_b: 1}

        # C rejoins: it only ever sees the final aggregated state (it went
        # offline after downloading v2) and never talked to B directly, yet
        # the download is silent (no false conflict).
        actions = self._round(peer_c, server, cid=cid_c)
        assert self._only(actions, SyncActionName.download).conflict is False
        assert (peer_c / "doc.txt").read_text() == "vB"

        # A rejoins: still at its clean base v2, so vB arrives silently too.
        actions = self._round(peer_a, server, cid=cid_a)
        assert self._only(actions, SyncActionName.download).conflict is False
        assert (peer_a / "doc.txt").read_text() == "vB"

        # Full three-peer convergence to vB.
        for peer, cid in ((peer_a, cid_a), (peer_b, cid_b), (peer_c, cid_c)):
            actions = self._round(peer, server, cid=cid)
            assert all(a.name == SyncActionName.nothing for a in actions), [
                (a.name, a.file.filepath) for a in actions
            ]

    def test_offline_partition_tie_break_preserves_loser(self, tmp_path):
        """Offline partition: both peers edit; the deterministic SHA-256
        tie-break elects the same winner on every node and the loser's bytes
        are preserved as a conflict copy (piano §6)."""
        peer_a = tmp_path / "peerA"
        peer_b = tmp_path / "peerB"
        peer_c = tmp_path / "peerC"
        for peer in (peer_a, peer_b, peer_c):
            peer.mkdir()
        server: dict = {}
        cid_a, cid_b, cid_c = _peer_cid("A"), _peer_cid("B"), _peer_cid("C")

        # Common base: A authors v1; everyone downloads it ({A:1} everywhere).
        self._touch(peer_a / "doc.txt", "v1")
        self._round(peer_a, server, cid=cid_a)
        for peer, cid in ((peer_b, cid_b), (peer_c, cid_c)):
            actions = self._round(peer, server, cid=cid)
            assert self._only(actions, SyncActionName.download).conflict is False

        # Decide the deterministic winner up front (highest SHA-256 wins,
        # ADR-0022 §3) so assertions are stable regardless of content.
        win_text, lose_text = sorted(
            ("offline-winner", "offline-loser"),
            key=_sha,
            reverse=True,
        )  # reverse ⇒ win_text has the higher hash (wins the tie-break)

        # Offline partition: A and B diverge from the shared base without syncing.
        self._touch(peer_a / "doc.txt", win_text)
        self._touch(peer_b / "doc.txt", lose_text)

        # A rejoins first: the remote still matches A's base → clean upload.
        actions = self._round(peer_a, server, cid=cid_a)
        self._only(actions, SyncActionName.upload)
        assert server["doc.txt"]["sha"] == _sha(win_text)

        # B rejoins: true divergence. The tie-break elects A's higher hash;
        # B's losing bytes are preserved as a conflict copy (mirroring the
        # real loop) and B converges to the winner. The preserved copy is
        # also uploaded here as a brand-new file (propagation model).
        actions = self._round(peer_b, server, cid=cid_b)
        doc_actions = [a for a in actions if "conflicted_copy" not in (a.file.filepath or "")]
        assert self._only(doc_actions, SyncActionName.download).conflict is True
        assert (peer_b / "doc.txt").read_text() == win_text
        copies = [p for p in peer_b.iterdir() if "conflicted_copy" in p.name]
        assert len(copies) == 1
        assert copies[0].read_text() == lose_text

        # Post-conflict convergence: C (never involved) downloads the winner
        # silently — the merged clock dominates its stored {A:1}.
        actions = self._round(peer_c, server, cid=cid_c)
        assert all(getattr(a, "conflict", False) is False for a in actions)
        assert (peer_c / "doc.txt").read_text() == win_text

        # No node ever re-flags doc.txt as a conflict: only the preserved
        # copy propagates as a new file.
        for peer, cid in ((peer_a, cid_a), (peer_b, cid_b), (peer_c, cid_c)):
            doc_actions = [
                a
                for a in self._round(peer, server, cid=cid)
                if "conflicted_copy" not in (a.file.filepath or "")
            ]
            assert all(a.name == SyncActionName.nothing for a in doc_actions), [
                (a.name, a.file.filepath) for a in doc_actions
            ]


@pytest.mark.skipif(os.name == "nt", reason="asserts POSIX mode bits, lossy on Windows")
class TestPermissionModelProjection:
    """A lossy peer keeps only the owner-write bit: no permission ping-pong.

    Windows cannot represent POSIX group/other bits, so comparing the full mode
    string would re-upload a POSIX ``600`` against its canonical Windows ``644``
    on every cycle. The reconciliation projects the comparison to the portable
    bit when either side is lossy; the readonly transition still propagates.
    """

    @staticmethod
    def _run(
        tmp_path,
        local_mode,
        remote_perms,
        *,
        direction="bidirectional",
        remote_lossy=False,
        monkeypatch=None,
    ):
        target = tmp_path / "p.txt"
        target.write_text("content", encoding="utf-8")
        os.chmod(target, int(local_mode, 8))
        local = File.get(str(target))
        assert local is not None
        local_dict = local.to_dict()
        remote = dict(local_dict)
        remote["filepath"] = "p.txt"
        remote["permissions"] = remote_perms
        config = {"LOCAL_BUCKET": str(tmp_path), "SYNC_DIRECTION": direction}
        if remote_lossy:
            config["REMOTE_READONLY_PERMISSIONS"] = True
        if monkeypatch is not None:
            monkeypatch.setattr("hsync_client.sync.paths.local_permissions_are_lossy", lambda: True)
        with patch_sync("CONFIG", config):
            return target, get_sync_actions([remote], [local_dict])

    def test_posix_peers_compare_the_full_mode(self, tmp_path):
        _, actions = self._run(tmp_path, "600", "644")

        assert [a.name for a in actions] == [SyncActionName.upload]

    def test_lossy_local_projects_to_the_owner_write_bit(self, tmp_path, monkeypatch):
        _, actions = self._run(tmp_path, "600", "644", monkeypatch=monkeypatch)

        assert [a.name for a in actions] == [SyncActionName.nothing]

    def test_lossy_remote_projects_to_the_owner_write_bit(self, tmp_path):
        _, actions = self._run(tmp_path, "600", "644", remote_lossy=True)

        assert [a.name for a in actions] == [SyncActionName.nothing]

    def test_lossy_projection_still_propagates_readonly(self, tmp_path, monkeypatch):
        _, actions = self._run(tmp_path, "644", "444", monkeypatch=monkeypatch)

        assert [a.name for a in actions] == [SyncActionName.upload]

    def test_lossy_download_only_ignores_non_portable_bits(self, tmp_path, monkeypatch):
        import stat as stat_mod

        target, actions = self._run(
            tmp_path, "600", "644", direction="download-only", monkeypatch=monkeypatch
        )

        assert [a.name for a in actions] == [SyncActionName.nothing]
        assert stat_mod.S_IMODE(target.stat().st_mode) == 0o600

    def test_lossy_download_only_adopts_readonly(self, tmp_path, monkeypatch):
        import stat as stat_mod

        target, actions = self._run(
            tmp_path, "644", "444", direction="download-only", monkeypatch=monkeypatch
        )

        assert [a.name for a in actions] == [SyncActionName.nothing]
        assert stat_mod.S_IMODE(target.stat().st_mode) == 0o444
