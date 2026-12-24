# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""Per-file verdict and applied-cycle plan events (``--events-json-fd``)."""

from __future__ import annotations

import uuid

from hsync_common.models.file import File
from hsync_common.models.symlink import Symlink
from hsync_common.protocol.events import UiEventName

from hsync_client.state.sync_state import synced_at_for_relpath
from hsync_client.telemetry.events import emit_event

__all__ = ["emit_file_verdict", "emit_sync_plan", "transfer_size"]


def transfer_size(file: File | Symlink) -> int:
    """Bytes a verdict reports for *file*: a link is replicated structurally (0)."""
    return (file.size or 0) if isinstance(file, File) else 0


def emit_file_verdict(
    file: File | Symlink,
    state: str,
    *,
    plan_id: str | None = None,
    comparison_id: str | None = None,
) -> None:
    """Publish one ``file_status`` verdict for *file* in *state*.

    The single builder of the payload shared by the preview and the applied-cycle
    plan: ``synced_at`` is the engine's record of when this device last agreed on
    the path (ADR 0060), so a front-end never dates the row with its own clock.

    Consumers: hsync-desktop rows; tests.
    """
    payload: dict[str, object] = {
        "state": state,
        "file": file.filepath,
        "size": transfer_size(file),
        "synced_at": synced_at_for_relpath(file.filepath),
    }
    if plan_id is not None:
        payload["plan_id"] = plan_id
    if comparison_id is not None:
        payload["comparison_id"] = comparison_id
    emit_event(UiEventName.file_status, **payload)


def emit_sync_plan(downloads: list[File], uploads: list[File]) -> None:
    """Announce the transfer queue of an applied cycle (ADR 0041).

    *downloads* and *uploads* are the cycle's file lists (the ``File`` objects the
    partition already produced). Emits ``sync_plan_start``, one ``file_status``
    per transfer — ``to_download`` for *downloads*, ``to_upload`` for *uploads* —
    then ``sync_plan_end``. A front-end renders the rows at plan time, before the
    first ``progress`` sample, so a cycle with no preview still lists its queue.
    The pair is always emitted (even for an empty queue) and its end is guaranteed
    even if a row emitter raises.

    Consumers: hsync-desktop ``EventsMixin._on_sync_plan_ended``; tests.
    """
    plan_id = uuid.uuid4().hex
    emit_event(UiEventName.sync_plan_start, plan_id=plan_id)
    try:
        for file in downloads:
            emit_file_verdict(file, "to_download", plan_id=plan_id)
        for file in uploads:
            emit_file_verdict(file, "to_upload", plan_id=plan_id)
    finally:
        emit_event(UiEventName.sync_plan_end, plan_id=plan_id)
