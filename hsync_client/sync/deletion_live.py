# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso
"""The mass-deletion guard applied to the watcher's deletion batches."""

from __future__ import annotations

from collections.abc import Mapping
from pathlib import Path

from hsync_common.models.tombstone import relpath_in_bucket, tombstone_key

from hsync_client.config.constants import HSYNCKEEP_FILENAME
from hsync_client.state import sync_state
from hsync_client.sync.deletion_guard import live_batch_held


def live_batch_held_for(pending: list[tuple[str, bool]], config: Mapping[str, object]) -> bool:
    """Judge the files of a watcher batch; True when nothing of it may be sent.

    A directory event counts as the files removed with it, not as one deletion.
    Files the folder does not track are not counted.
    """
    bucket = str(config.get("LOCAL_BUCKET", ""))
    entries = {}
    for path, is_directory in pending:
        if is_directory or Path(path).name == HSYNCKEEP_FILENAME:
            continue
        relpath = relpath_in_bucket(path, bucket)
        base_hash = sync_state.get_base_hash(path) if relpath else None
        if relpath and base_hash:
            entries[tombstone_key(relpath)] = base_hash
    if not entries:
        return False
    population = sum(1 for _ in sync_state.iter_merge_bases())
    return live_batch_held(config, "remote", entries, population)
