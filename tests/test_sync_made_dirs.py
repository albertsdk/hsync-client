# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""Directories the sync engine creates implicitly are recognisable to the watcher.

Regression: a P2P slave announced the missing parents a download created as
local creates, carrying the umask mode they were born with; the master applied
that over the folder's real mode and broadcast it to every peer.
"""

from pathlib import Path
from unittest.mock import patch

from hsync_common.models.file import File

from hsync_client.transfer.download import _prepare_download_target
from hsync_client.utils import paths as paths_mod
from hsync_client.utils.paths import consume_sync_made_dir, make_dirs_recorded


def test_only_the_missing_directories_are_recorded(tmp_path):
    (tmp_path / "a").mkdir()
    make_dirs_recorded(str(tmp_path / "a" / "b" / "c"))

    assert (tmp_path / "a" / "b" / "c").is_dir()
    assert not consume_sync_made_dir(str(tmp_path / "a"))
    assert consume_sync_made_dir(str(tmp_path / "a" / "b"))
    assert consume_sync_made_dir(str(tmp_path / "a" / "b" / "c"))


def test_a_record_is_consumed_once(tmp_path):
    make_dirs_recorded(str(tmp_path / "x"))

    assert consume_sync_made_dir(str(tmp_path / "x"))
    assert not consume_sync_made_dir(str(tmp_path / "x"))


def test_a_record_expires(tmp_path, monkeypatch):
    monkeypatch.setattr(paths_mod, "_SYNC_MADE_DIR_TTL_S", -1.0)
    make_dirs_recorded(str(tmp_path / "late"))

    assert not consume_sync_made_dir(str(tmp_path / "late"))


def test_the_download_target_parents_are_recorded(tmp_path):
    file = File(filepath="music/album/track.flac", sha256sum="a" * 64, size=10)
    config = {"REMOTE_BUCKET": "test", "LOCAL_BUCKET": str(tmp_path)}

    with patch("hsync_client.transfer.download.CONFIG", config):
        assert _prepare_download_target(file) is not None

    assert consume_sync_made_dir(str(Path(tmp_path) / "music"))
    assert consume_sync_made_dir(str(Path(tmp_path) / "music" / "album"))
