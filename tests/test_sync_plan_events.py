"""The applied cycle announces its transfer queue at plan time (ADR 0061).

A regression guard for the ordering inside ``sync()``: the queue must be emitted
before any transfer starts, so a front-end lists every row from the plan instead
of one by one at the first ``progress`` sample. Deletes and renames are not part
of the queue; the pair is emitted even for an empty queue.
"""

import asyncio
from pathlib import Path
from unittest.mock import patch

import pytest
from hsync_common.models.file import File
from hsync_common.protocol.events import UiEventName

from hsync_client import preview as preview_module
from hsync_client import sync as sync_module
from hsync_client.sync import SyncAction, SyncActionName


def _config(tmp_path):
    return {
        "LOCAL_BUCKET": str(tmp_path),
        "SYNC_DIRECTION": "bidirectional",
        "DELETION_POLICY": "propagate",
        "MASS_DELETE_THRESHOLD": 0,
        "MASS_DELETE_PERCENT": 0,
    }


def _run_cycle(tmp_path, actions):
    """Run one ``sync()`` cycle over *actions* and return the emitted events."""
    events: list[tuple[str, dict]] = []
    started: list[bool] = []

    async def _fake_transfers(*_args, **_kwargs):
        started.append(True)

    def _record(name, **kw):
        events.append((str(name), kw))

    with (
        patch("hsync_client.sync.CONFIG", _config(tmp_path)),
        patch("hsync_client.sync.get_files_local", return_value=[]),
        patch("hsync_client.sync.get_files_remote", return_value=[]),
        patch("hsync_client.sync.get_sync_actions", return_value=actions),
        patch("hsync_client.sync.get_tombstones_remote", return_value={}),
        patch("hsync_client.sync.get_dirs_remote", return_value=None),
        patch("hsync_client.sync.push_tombstones_remote"),
        patch("hsync_client.sync.emit_folder_size"),
        patch("hsync_client.sync._cleanup_partial_files"),
        patch("hsync_client.sync.ensure_hsynckeep_files"),
        patch("hsync_client.sync.sync_state"),
        patch("hsync_client.sync._retain_merge_bases"),
        patch("hsync_client.sync._refresh_concurrency_from_queue"),
        patch("hsync_client.sync._apply_deletions", return_value=(0, False)),
        patch("hsync_client.sync._preserve_conflicts", return_value=0),
        patch("hsync_client.sync._execute_parallel_transfers", new=_fake_transfers),
        patch("hsync_client.sync.emit_event", side_effect=_record),
        patch("hsync_client.plan_events.emit_event", side_effect=_record),
    ):
        asyncio.run(sync_module.sync())
    return events, started


def _local_file(tmp_path, name):
    path = tmp_path / name
    path.write_text("x\n")
    file = File.get(str(path))
    assert file is not None
    return file


def test_queue_is_announced_before_the_first_transfer(tmp_path):
    download = _local_file(tmp_path, "down.txt")
    upload = _local_file(tmp_path, "up.txt")
    actions = [
        SyncAction(download, SyncActionName.download),
        SyncAction(upload, SyncActionName.upload),
    ]

    events, started = _run_cycle(tmp_path, actions)

    names = [name for name, _ in events]
    start = names.index(UiEventName.sync_plan_start)
    end = names.index(UiEventName.sync_plan_end)
    assert start < end
    # Nothing between the markers other than the two queued rows.
    rows = events[start + 1 : end]
    assert [(n, kw["state"], Path(kw["file"]).name) for n, kw in rows] == [
        ("file_status", "to_download", "down.txt"),
        ("file_status", "to_upload", "up.txt"),
    ]
    # Every row carries the required ``synced_at``.
    assert all("synced_at" in kw for _, kw in rows)
    assert started, "the transfers must still run after the queue"


def test_permission_only_upload_is_queued_as_an_upload(tmp_path):
    upload = _local_file(tmp_path, "perm.txt")
    actions = [SyncAction(upload, SyncActionName.upload, permissions_only=True)]

    events, _ = _run_cycle(tmp_path, actions)

    states = [kw["state"] for name, kw in events if name == UiEventName.file_status]
    assert states == ["to_upload"]


def test_empty_queue_still_emits_the_pair(tmp_path):
    events, started = _run_cycle(tmp_path, [])

    names = [name for name, _ in events]
    assert names.count(UiEventName.sync_plan_start) == 1
    assert names.count(UiEventName.sync_plan_end) == 1
    assert names.index(UiEventName.sync_plan_start) < names.index(UiEventName.sync_plan_end)
    assert started == []


def test_deletes_are_not_part_of_the_queue(tmp_path):
    doomed = _local_file(tmp_path, "gone.txt")
    actions = [SyncAction(doomed, SyncActionName.delete, tombstone_confirmed=True)]

    events, _ = _run_cycle(tmp_path, actions)

    names = [name for name, _ in events]
    assert names.count(UiEventName.sync_plan_start) == 1
    assert not [
        kw for name, kw in events if name == UiEventName.file_status and "gone.txt" in kw["file"]
    ]


def test_emit_sync_plan_always_closes_the_bracket():
    events: list[str] = []

    def _record(name, **_kw):
        events.append(str(name))
        if name == UiEventName.file_status:
            raise RuntimeError("row emitter failed")

    from hsync_client.plan_events import emit_sync_plan

    file = File(filepath="boom.txt", size=1)
    with patch("hsync_client.plan_events.emit_event", side_effect=_record):
        with pytest.raises(RuntimeError):
            emit_sync_plan([file], [])

    assert events[0] == UiEventName.sync_plan_start
    assert events[-1] == UiEventName.sync_plan_end


def test_preview_emits_no_plan_event(tmp_path):
    """A dry-run comparison must never announce an applied-cycle queue."""
    from loguru import logger

    from hsync_client.state_backend import FolderAvailability

    events: list[str] = []

    def _record(name, **_kw):
        events.append(str(name))

    (tmp_path / "only.txt").write_text("x\n")
    with (
        patch("hsync_client.preview.CONFIG", _config(tmp_path)),
        patch("hsync_client.preview.get_files_local", return_value=[]),
        patch("hsync_client.preview.get_files_remote", return_value=[]),
        patch("hsync_client.preview.ensure_hsynckeep_files"),
        patch("hsync_client.preview.emit_folder_size"),
        patch(
            "hsync_client.preview.bucket_availability", return_value=FolderAvailability.available
        ),
        patch("hsync_client.plan_events.synced_at_for_relpath", return_value=0),
        patch("hsync_client.preview.emit_event", side_effect=_record),
        patch("hsync_client.plan_events.emit_event", side_effect=_record),
    ):
        preview_module._run_preview(logger)

    assert UiEventName.comparison_start in events
    assert UiEventName.comparison_end in events
    assert not [name for name in events if name.startswith("sync_plan_")]
