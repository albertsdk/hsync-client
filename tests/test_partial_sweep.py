# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""The leftover sweep removes only HSYNC artifacts, outside ignored directories."""

import pytest
from hsync_common.constants import PARTIAL_DOWNLOAD_SUFFIX
from hsync_common.ignore import IgnoreMatcher, set_active_matcher

from hsync_client.sync.maintenance import _cleanup_partial_files

from .sync_owner import patch_sync


@pytest.fixture(autouse=True)
def _clear_matcher():
    yield
    set_active_matcher(None)


def _sweep(root) -> int:
    set_active_matcher(IgnoreMatcher(str(root)))
    with patch_sync("CONFIG", {"LOCAL_BUCKET": str(root)}):
        return _cleanup_partial_files()


def test_a_user_part_file_survives(tmp_path):
    names = ["video.part", "video.delta.part", "video.delta.part.lit"]
    for name in names:
        (tmp_path / name).write_text("user data")

    assert _sweep(tmp_path) == 0
    assert all((tmp_path / name).exists() for name in names)


def test_an_hsync_artifact_is_removed(tmp_path):
    artifact = tmp_path / f"video.mkv{PARTIAL_DOWNLOAD_SUFFIX}"
    artifact.write_text("x")

    assert _sweep(tmp_path) == 1
    assert not artifact.exists()


def test_ignored_directories_are_not_entered(tmp_path):
    (tmp_path / ".hsyncignore").write_text("/vendor/\n")
    (tmp_path / "vendor").mkdir()
    kept = tmp_path / "vendor" / f"x{PARTIAL_DOWNLOAD_SUFFIX}"
    kept.write_text("x")

    assert _sweep(tmp_path) == 0
    assert kept.exists()
