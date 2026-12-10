"""Offline rename pairs and conflict-copy preservation (data-loss paths)."""

from unittest.mock import MagicMock, patch

from hsync_common.models.file import File
from hsync_common.models.sync_action import SyncAction, SyncActionName

from hsync_client.sync import _apply_offline_renames, _preserve_conflicts


def _file(name: str) -> File:
    return File(filepath=name, size=1)


def test_a_confirmed_local_rename_is_applied():
    old, new = _file("old.txt"), _file("new.txt")

    with (
        patch(
            "hsync_client.sync.split_rename_pairs",
            side_effect=[([(old, new)], [], []), ([], [], [])],
        ),
        patch("hsync_client.sync._apply_local_rename", return_value=True) as move,
    ):
        downloads, deletes, uploads, remote_deletes, renamed = _apply_offline_renames(
            [new], [old], [], []
        )

    move.assert_called_once_with(old, new)
    assert renamed == 1
    assert downloads == [] and deletes == []
    assert uploads == [] and remote_deletes == []


def test_a_failed_local_rename_falls_back_to_download_delete():
    old, new = _file("old.txt"), _file("new.txt")

    with (
        patch(
            "hsync_client.sync.split_rename_pairs",
            side_effect=[([(old, new)], [], []), ([], [], [])],
        ),
        patch("hsync_client.sync._apply_local_rename", return_value=False),
    ):
        downloads, deletes, _uploads, _remote_deletes, renamed = _apply_offline_renames(
            [new], [old], [], []
        )

    assert renamed == 0
    assert deletes == [old]
    assert downloads == [new]


def test_a_confirmed_remote_rename_is_applied():
    old, new = _file("old.txt"), _file("new.txt")

    with (
        patch(
            "hsync_client.sync.split_rename_pairs",
            side_effect=[([], [], []), ([(old, new)], [], [])],
        ),
        patch("hsync_client.sync._apply_remote_rename", return_value=True) as move,
    ):
        _downloads, _deletes, uploads, remote_deletes, renamed = _apply_offline_renames(
            [], [], [new], [old]
        )

    move.assert_called_once_with(old, new)
    assert renamed == 1
    assert uploads == [] and remote_deletes == []


def test_a_failed_remote_rename_falls_back_to_upload_delete():
    old, new = _file("old.txt"), _file("new.txt")

    with (
        patch(
            "hsync_client.sync.split_rename_pairs",
            side_effect=[([], [], []), ([(old, new)], [], [])],
        ),
        patch("hsync_client.sync._apply_remote_rename", return_value=False),
    ):
        _downloads, _deletes, uploads, remote_deletes, renamed = _apply_offline_renames(
            [], [], [new], [old]
        )

    assert renamed == 0
    assert uploads == [new]
    assert remote_deletes == [old]


def test_a_conflicting_download_preserves_and_indexes_the_local_copy():
    action = SyncAction(_file("doc.txt"), SyncActionName.download, conflict=True)
    inventory = MagicMock()
    conflict_file = _file("doc_conflicted_copy.txt")

    with (
        patch("hsync_client.sync._save_conflict_copy", return_value="doc_conflicted_copy.txt"),
        patch("hsync_client.sync.File.get", return_value=conflict_file),
    ):
        assert _preserve_conflicts([action], inventory) == 1

    inventory.upsert.assert_called_once_with(conflict_file)


def test_a_failed_conflict_copy_is_counted_but_not_indexed():
    action = SyncAction(_file("doc.txt"), SyncActionName.download, conflict=True)
    inventory = MagicMock()

    with patch("hsync_client.sync._save_conflict_copy", return_value=None):
        assert _preserve_conflicts([action], inventory) == 1

    inventory.upsert.assert_not_called()


def test_a_non_conflicting_or_non_download_action_is_ignored():
    inventory = MagicMock()
    actions = [
        SyncAction(_file("a.txt"), SyncActionName.download, conflict=False),
        SyncAction(_file("b.txt"), SyncActionName.upload, conflict=True),
    ]

    with patch("hsync_client.sync._save_conflict_copy") as save:
        assert _preserve_conflicts(actions, inventory) == 0

    save.assert_not_called()
    inventory.upsert.assert_not_called()
