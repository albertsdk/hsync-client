# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""Peer paths stay inside the bucket and ignored paths stay outside the sync scope."""

import asyncio
from unittest.mock import MagicMock

import pytest
from hsync_common.ignore import IgnoreMatcher, set_active_matcher
from hsync_common.models.file import File

from hsync_client.sync.directories import converge_directory_permissions
from hsync_client.sync.event_dispatch import EventDispatchContext, apply_inbound_event
from hsync_client.sync.listings import get_files_remote
from hsync_client.transfer.upload import upload_file

from .sync_owner import patch_sync


@pytest.fixture
def bucket(tmp_path):
    """A bucket holding a link to a folder outside it, and a `*.env` rule."""
    outside = tmp_path / "outside"
    outside.mkdir(mode=0o700)
    (outside / "secret").write_text("secret")
    root = tmp_path / "bucket"
    root.mkdir()
    (root / "link").symlink_to(outside, target_is_directory=True)
    (root / ".hsyncignore").write_text("*.env\n")
    set_active_matcher(IgnoreMatcher(str(root)))
    yield root
    set_active_matcher(None)


def _config(bucket) -> dict:
    return {
        "LOCAL_BUCKET": str(bucket),
        "REMOTE_BUCKET": "test",
        "API": {"buckets": "http://localhost/api/v1/buckets"},
    }


def test_the_remote_listing_keeps_only_entries_in_scope(bucket):
    response = MagicMock(status_code=200)
    response.json.return_value = [
        {"filepath": "link/secret"},
        {"filepath": "local.env"},
        {"filepath": "ok.txt"},
    ]
    with (
        patch_sync("CONFIG", _config(bucket)),
        patch_sync("remote_get", return_value=response),
    ):
        assert [e["filepath"] for e in get_files_remote()] == ["ok.txt"]


def test_an_upload_through_an_escaping_directory_is_refused(bucket, monkeypatch):
    file = File.get(str(bucket / "link" / "secret"))
    monkeypatch.setitem(
        __import__("hsync_client.config.model", fromlist=["CONFIG"]).CONFIG,
        "LOCAL_BUCKET",
        str(bucket),
    )

    assert upload_file(file, check_size=False) is False


def test_a_directory_outside_the_bucket_keeps_its_mode(bucket):
    with patch_sync("CONFIG", _config(bucket)):
        converge_directory_permissions([{"path": "link", "permissions": "777"}])

    assert (bucket.parent / "outside").stat().st_mode & 0o777 == 0o700


@pytest.mark.parametrize("path", ["local.env", "link/secret"])
def test_an_inbound_deletion_leaves_the_file(bucket, path):
    (bucket / "local.env").write_text("mine")
    with patch_sync("CONFIG", _config(bucket)):
        asyncio.run(
            apply_inbound_event(
                {"name": "deleted", "src": {"filepath": path}}, EventDispatchContext()
            )
        )

    assert (bucket / path).exists()
