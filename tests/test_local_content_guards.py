# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""A cycle never destroys local content it did not compare, nor hides a failure."""

import asyncio
import hashlib
import os
import time
from contextlib import suppress
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest
import requests
from hsync_common.models.file import File
from hsync_common.models.tombstone import tombstone_key

from hsync_client.config.model import CONFIG
from hsync_client.p2p.peers import get_free_port
from hsync_client.p2p.server import P2PServer
from hsync_client.runtime.errors import NetworkError
from hsync_client.state import sync_state
from hsync_client.state.backend import FolderAvailability
from hsync_client.sync.cycle import periodic_resync, sync
from hsync_client.sync.reconcile import get_sync_actions
from hsync_client.sync.tombstones import _apply_local_rename
from tests.p2p_helpers import unauth_write_config
from tests.sync_owner import patch_sync

PEER = "o" * 21
SELF = "m" * 21


def _sha(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


@pytest.fixture
def bucket(tmp_path):
    folder = tmp_path / "bucket"
    folder.mkdir()
    CONFIG.update(
        {
            "LOCAL_BUCKET": str(folder),
            "REMOTE_BUCKET": "t",
            "CID": SELF,
            "API": {"buckets": "http://127.0.0.1:9/api/v1/buckets"},
            "REQUEST_HEADERS": {},
            "SYNC_DIRECTION": "bidirectional",
            "P2P_MODE": False,
            "TRANSFER_RETRY_ATTEMPTS": 1,
            "MIN_FREE_DISK_SPACE": 0,
            "FILTER_PATH": None,
        }
    )
    return folder


def _entry(name: str, data: bytes, clock: int) -> dict:
    return {
        "filepath": name,
        "name": name,
        "size": len(data),
        "sha256sum": _sha(data),
        "mtime": 1000,
        "ctime": 1000,
        "permissions": "644",
        "version": {"vclock": {PEER: clock}, "version_id": "ab" * 16, "corrected_mtime": 0},
    }


def _response(data: bytes, status: int = 200, midway=None) -> MagicMock:
    response = MagicMock(status_code=status, text="")
    response.headers = {"Content-Length": str(len(data)), "X-Checksum-SHA256": _sha(data)}

    def _body(chunk_size=0):
        yield data[:1]
        if midway:
            midway()
        yield data[1:]

    response.iter_content = _body
    return response


def _write(path: Path, data: bytes) -> None:
    path.write_bytes(data)
    os.utime(path, (500, 500))


def _contents(folder: Path) -> list[bytes]:
    return [p.read_bytes() for p in folder.iterdir() if p.is_file()]


async def _cycle(remote, *, tombstones=None, download=None, upload=None):
    with (
        patch_sync("get_files_remote", return_value=remote),
        patch_sync("get_tombstones_remote", return_value=tombstones or {}),
        patch_sync("push_tombstones_remote"),
        patch_sync("bucket_availability", return_value=FolderAvailability.available),
        patch("hsync_client.transfer.download.get", return_value=download),
        patch("hsync_client.transfer.download.get_ssl_verify", return_value=False),
        patch("hsync_client.transfer.upload.post", return_value=upload),
        patch("hsync_client.transfer.upload.get_ssl_verify", return_value=False),
    ):
        return await sync()


def _winning_remote(path: Path) -> bytes:
    """Diverge *path* from a common base; return remote bytes that win the tie-break."""
    sync_state.merge_and_record(str(path), _sha(b"common base"), {PEER: 1})
    for i in range(200):
        data = b"remote-%d" % i
        (action,) = get_sync_actions([_entry(path.name, data, 5)], [], persist_state=False)
        if action.conflict:
            return data
    raise AssertionError("no remote content wins the tie-break")


async def test_periodic_resync_survives_a_failed_cycle(bucket):
    CONFIG["RESYNC"] = 0.01
    calls = 0
    recovered = asyncio.Event()

    async def _flaky(**_kwargs):
        nonlocal calls
        calls += 1
        if calls == 1:
            raise NetworkError("blip")
        recovered.set()

    with patch_sync("sync", _flaky):
        task = asyncio.create_task(periodic_resync())
        try:
            await asyncio.wait_for(recovered.wait(), 5)
        finally:
            task.cancel()
            with suppress(asyncio.CancelledError):
                await task


@pytest.mark.parametrize("status", [401, 403, 404])
async def test_a_refused_download_counts_as_failed(bucket, status):
    result = await _cycle([_entry("a.txt", b"hello", 1)], download=_response(b"", status))
    assert (result.failed, result.downloaded) == (1, 0)


async def test_a_corrupt_download_counts_as_failed(bucket):
    response = _response(b"hellO")
    del response.headers["X-Checksum-SHA256"]
    result = await _cycle([_entry("a.txt", b"hello", 1)], download=response)
    assert (result.failed, result.downloaded) == (1, 0)
    assert not (bucket / "a.txt").exists()


async def test_a_download_without_disk_space_counts_as_failed(bucket):
    CONFIG["MIN_FREE_DISK_SPACE"] = 10**18
    result = await _cycle([_entry("a.txt", b"hello", 1)], download=_response(b"hello"))
    assert (result.failed, result.downloaded) == (1, 0)


async def test_a_good_download_still_counts_as_downloaded(bucket):
    result = await _cycle([_entry("a.txt", b"hello", 1)], download=_response(b"hello"))
    assert (result.failed, result.downloaded) == (0, 1)
    assert (bucket / "a.txt").read_bytes() == b"hello"


@pytest.mark.parametrize("status", [401, 403])
async def test_a_refused_upload_counts_as_failed(bucket, status):
    _write(bucket / "u.txt", b"up")
    refusal = MagicMock(status_code=status, text="", headers={}, json=dict)
    result = await _cycle([], upload=refusal)
    assert (result.failed, result.uploaded) == (1, 0)


async def test_an_edit_made_while_downloading_is_not_overwritten(bucket):
    path = bucket / "a.txt"
    _write(path, b"base")
    sync_state.merge_and_record(str(path), _sha(b"base"), {PEER: 1})
    response = _response(b"remote v2", midway=lambda: path.write_bytes(b"LOCAL EDIT"))
    result = await _cycle([_entry("a.txt", b"remote v2", 2)], download=response)
    assert path.read_bytes() == b"LOCAL EDIT"
    assert result.failed == 1
    assert not list(bucket.glob("*.part"))


async def test_a_file_created_while_downloading_is_not_overwritten(bucket):
    path = bucket / "a.txt"
    response = _response(b"remote", midway=lambda: path.write_bytes(b"MINE"))
    await _cycle([_entry("a.txt", b"remote", 2)], download=response)
    assert path.read_bytes() == b"MINE"


async def test_a_failed_conflict_copy_blocks_the_download(bucket):
    path = bucket / "a.txt"
    _write(path, b"LOCAL")
    remote = _winning_remote(path)
    with patch_sync("copy2", side_effect=OSError(28, "No space left on device")):
        result = await _cycle([_entry("a.txt", remote, 5)], download=_response(remote))
    assert path.read_bytes() == b"LOCAL"
    assert (result.failed, result.downloaded) == (1, 0)


async def test_a_peer_rename_onto_an_edited_file_keeps_the_edit(bucket):
    old, new = bucket / "a.txt", bucket / "b.txt"
    _write(new, b"LOCAL EDIT OF B")
    remote = _winning_remote(new)
    _write(old, remote)
    sync_state.merge_and_record(str(old), _sha(remote), {PEER: 1})
    marker = {
        "sha256": _sha(remote),
        "version_id": "cd" * 16,
        "origin_cid": PEER,
        "ts": int(time.time()),
        "vclock": {PEER: 9, SELF: 9},
    }
    result = await _cycle([_entry("b.txt", remote, 5)], tombstones={tombstone_key("a.txt"): marker})
    assert (result.renamed, result.conflicts) == (1, 1)
    assert new.read_bytes() == remote
    assert not old.exists()
    assert b"LOCAL EDIT OF B" in _contents(bucket)


def test_a_rename_source_edited_after_the_scan_is_not_moved(bucket):
    old = bucket / "a.txt"
    _write(old, b"edited since")
    scanned = File(str(old), sha256sum=_sha(b"scanned"), size=7)
    target = File(str(bucket / "b.txt"), sha256sum=_sha(b"scanned"), size=7)
    assert _apply_local_rename(scanned, target) is False
    assert old.read_bytes() == b"edited since"


async def test_a_remote_symlink_keeps_an_edited_file_as_a_conflict_copy(bucket):
    _write(bucket / "t.txt", b"target")
    _write(bucket / "doc.txt", b"MY DOC")
    link = {"type": "symlink", "filepath": "doc.txt", "target": "t.txt"}
    await _cycle([_entry("t.txt", b"target", 1), link])
    assert (bucket / "doc.txt").is_symlink()
    assert b"MY DOC" in _contents(bucket)


async def test_a_remote_symlink_parks_an_unmodified_file_in_the_trash(bucket):
    from hsync_client.sync.trash import store_for_folder

    _write(bucket / "t.txt", b"target")
    _write(bucket / "doc.txt", b"synced")
    sync_state.merge_and_record(str(bucket / "doc.txt"), _sha(b"synced"), {PEER: 1})
    link = {"type": "symlink", "filepath": "doc.txt", "target": "t.txt"}
    await _cycle([_entry("t.txt", b"target", 1), link])
    store = store_for_folder(bucket)
    assert store is not None
    assert [item.entry["relpath"] for item in store.entries()] == ["doc.txt"]
    assert not list(bucket.glob("*_conflicted_copy_*"))


async def test_a_symlink_does_not_replace_a_file_it_cannot_preserve(bucket):
    _write(bucket / "t.txt", b"target")
    _write(bucket / "doc.txt", b"MY DOC")
    link = {"type": "symlink", "filepath": "doc.txt", "target": "t.txt"}
    with patch_sync("copy2", side_effect=OSError(28, "No space left on device")):
        await _cycle([_entry("t.txt", b"target", 1), link])
    assert (bucket / "doc.txt").read_bytes() == b"MY DOC"
    assert not (bucket / "doc.txt").is_symlink()


async def test_a_live_symlink_event_keeps_an_edited_file(bucket):
    from hsync_client.remote.websocket import REMOTE_DISPATCH_CTX
    from hsync_client.sync.event_dispatch import apply_inbound_event

    _write(bucket / "doc.txt", b"MY DOC")
    src = {"type": "symlink", "filepath": "doc.txt", "target": "t.txt"}
    await apply_inbound_event({"name": "symlink", "src": src}, REMOTE_DISPATCH_CTX)
    assert (bucket / "doc.txt").is_symlink()
    assert b"MY DOC" in _contents(bucket)


def test_the_p2p_master_keeps_an_edited_file_a_peer_replaces_with_a_link(bucket):
    _write(bucket / "doc.txt", b"MY DOC")
    port = get_free_port()
    server = P2PServer(port=port, use_https=False)
    server.start()
    try:
        with patch("hsync_client.p2p.endpoints.core.CONFIG", unauth_write_config(str(bucket))):
            response = requests.post(
                f"http://localhost:{port}/api/v1/buckets/test/symlinks",
                params={"path": "doc.txt", "target": "t.txt"},
                timeout=5,
            )
    finally:
        server.stop()
    assert response.status_code == 201
    assert (bucket / "doc.txt").is_symlink()
    assert b"MY DOC" in _contents(bucket)
