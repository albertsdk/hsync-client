# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""Durable conflict copies and an actionable error for an unreadable state DB."""

from __future__ import annotations

import os
import sqlite3
from unittest.mock import patch

import pytest
from hsync_common.models.file import File
from hsync_common.models.sqlstore import close_state_db

from hsync_client.state import backend
from tests.sync_owner import patch_sync


def test_conflict_copy_is_flushed_to_disk(tmp_path):
    from hsync_client.sync.update import _save_conflict_copy

    source = tmp_path / "a.txt"
    source.write_text("mine")

    with patch_sync("emit_event"), patch("os.fsync", wraps=os.fsync) as fsync:
        copy = _save_conflict_copy(File(filepath=str(source)))

    assert copy is not None
    assert fsync.called


def test_unreadable_state_db_names_the_reset_command(tmp_path, monkeypatch):
    bucket = tmp_path / "bucket"
    bucket.mkdir()
    monkeypatch.setenv("HSYNC_DEVICE_DIR", str(tmp_path / "device"))
    backend.reset_bucket_folder_cache()
    _folder_id, db_path = backend.resolve_bucket_folder(str(bucket))
    close_state_db(db_path)
    backend.reset_bucket_folder_cache()
    for suffix in ("-wal", "-shm"):
        if os.path.exists(db_path + suffix):
            os.remove(db_path + suffix)
    with open(db_path, "wb") as handle:
        handle.write(b"not a database" * 200)

    with pytest.raises(sqlite3.DatabaseError, match=r"hsync state reset .*--quarantine"):
        backend.resolve_bucket_folder(str(bucket))
