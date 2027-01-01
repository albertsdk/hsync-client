# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""A cycle never destroys local content it did not compare, nor hides a failure."""

import asyncio
import hashlib
import json
import os
import time
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor, wait
from contextlib import suppress
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest
import requests
from hsync_common.models.file import File
from hsync_common.models.tombstone import tombstone_key

from hsync_client.config.model import CONFIG
from hsync_client.p2p.server import P2PServer
from hsync_client.runtime.errors import NetworkError
from hsync_client.state import sync_state
from hsync_client.state.backend import FolderAvailability
from hsync_client.sync.cycle import periodic_resync, sync
from hsync_client.sync.reconcile import get_sync_actions
from hsync_client.sync.tombstones import _apply_local_rename
from tests.p2p_helpers import unauth_write_config
from tests.ports import get_free_port
from tests.sync_owner import patch_sync

from .tree_files import listed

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
    assert not list(bucket.glob("*.hsync-part"))


async def test_a_file_created_while_downloading_is_not_overwritten(bucket):
    path = bucket / "a.txt"
    response = _response(b"remote", midway=lambda: path.write_bytes(b"MINE"))
    await _cycle([_entry("a.txt", b"remote", 2)], download=response)
    assert path.read_bytes() == b"MINE"


async def test_a_failed_conflict_copy_blocks_the_download(bucket):
    path = bucket / "a.txt"
    _write(path, b"LOCAL")
    remote = _winning_remote(path)
    with patch_sync("atomic_copy", side_effect=OSError(28, "No space left on device")):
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
    with patch_sync("atomic_copy", side_effect=OSError(28, "No space left on device")):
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


def _track(path: Path, data: bytes, clock: int = 1) -> Path:
    """Write *path* and record it as agreed with the other side."""
    path.parent.mkdir(parents=True, exist_ok=True)
    _write(path, data)
    sync_state.merge_and_record(str(path), _sha(data), {PEER: clock})
    return path


@pytest.fixture
def master_url(bucket):
    """The ``/files`` endpoint of a live p2p master serving the bucket."""
    port = get_free_port()
    server = P2PServer(port=port, use_https=False)
    server.start()

    with patch("hsync_client.p2p.endpoints.core.CONFIG", unauth_write_config(str(bucket))):
        yield f"http://localhost:{port}/api/v1/buckets/test/files"
    server.stop()


@pytest.fixture
def ask_master_to_delete(master_url):
    """Send the DELETE of ``a.txt`` to the master."""

    def _delete(**params: str) -> int:
        return requests.delete(
            master_url, params={"path": "a.txt", **params}, timeout=5
        ).status_code

    return _delete


def test_the_p2p_master_keeps_a_version_the_deleter_never_saw(bucket, ask_master_to_delete):
    path = _track(bucket / "a.txt", b"v2", clock=2)
    clock = json.dumps({PEER: 1, SELF: 9})
    assert ask_master_to_delete(expected_sha256=_sha(b"v1"), vclock=clock) == 409
    assert path.read_bytes() == b"v2"


def test_the_p2p_master_keeps_its_unsent_edit_from_a_dominating_deletion(
    bucket, ask_master_to_delete
):
    """The recorded clock belongs to the content agreed on, not to the edit."""
    path = _track(bucket / "a.txt", b"v1")
    _write(path, b"edited here")
    clock = json.dumps({PEER: 1, SELF: 9})
    assert ask_master_to_delete(expected_sha256=_sha(b"v1"), vclock=clock) == 409
    assert ask_master_to_delete() == 409
    assert path.read_bytes() == b"edited here"


@pytest.mark.parametrize(
    "params",
    [
        pytest.param({"expected_sha256": _sha(b"v1")}, id="same content"),
        pytest.param(
            {"expected_sha256": _sha(b"never sent"), "vclock": json.dumps({PEER: 1, SELF: 9})},
            id="descends from it",
        ),
        pytest.param({}, id="names no version"),
    ],
)
def test_the_p2p_master_deletes_a_version_the_deleter_knew(bucket, ask_master_to_delete, params):
    path = _track(bucket / "a.txt", b"v1")
    assert ask_master_to_delete(**params) == 200
    assert not path.exists()


@pytest.mark.parametrize("params", [{"expected_sha256": "x"}, {"vclock": "[1]"}])
def test_the_p2p_master_refuses_a_malformed_deletion(bucket, ask_master_to_delete, params):
    path = _track(bucket / "a.txt", b"v1")
    assert ask_master_to_delete(**params) == 400
    assert path.exists()


def _while_publishing(path: Path, request: Callable[[], int], publish: Callable[[], object]) -> int:
    """The answer to *request*, sent while an upload of *path* is being published."""
    from hsync_client.utils.paths import path_lock

    with ThreadPoolExecutor(1) as pool:
        with path_lock(str(path)):
            answer = pool.submit(request)
            wait([answer], timeout=0.5)
            publish()
        return answer.result(timeout=5)


def test_a_deletion_waits_for_the_version_being_published(bucket, ask_master_to_delete):
    path = _track(bucket / "a.txt", b"v1")
    status = _while_publishing(
        path,
        lambda: ask_master_to_delete(expected_sha256=_sha(b"v1")),
        lambda: _track(path, b"v2", clock=2),
    )
    assert status == 409
    assert path.read_bytes() == b"v2"


@pytest.mark.parametrize("published", ["a.txt", "b.txt"])
def test_a_rename_waits_for_the_version_being_published(bucket, master_url, published):
    """Neither a newer source is moved nor a new destination is overwritten."""
    source = _track(bucket / "a.txt", b"v1")
    params = {"src": "a.txt", "dst": "b.txt", "expected_sha256": _sha(b"v1")}
    status = _while_publishing(
        bucket / published,
        lambda: requests.patch(master_url, params=params, timeout=5).status_code,
        lambda: _track(bucket / published, b"v2", clock=2),
    )
    assert status == 409
    assert (bucket / published).read_bytes() == b"v2"
    assert source.exists()


def test_an_upload_publishes_under_the_path_lock(bucket, master_url):
    path = bucket / "new.txt"
    fields = {"cid": PEER, "path": "", "size": "2", "sha256sum": _sha(b"v1")}
    seen: list[bool] = []
    status = _while_publishing(
        path,
        lambda: (
            requests.post(
                master_url, data=fields, files={"file": ("new.txt", b"v1")}, timeout=5
            ).status_code
        ),
        lambda: seen.append(path.exists()),
    )
    assert (status, seen) == (201, [False])
    assert path.read_bytes() == b"v1"


async def _inbound(event: dict, download: MagicMock | None = None) -> None:
    from hsync_client.remote.websocket import REMOTE_DISPATCH_CTX
    from hsync_client.sync.event_dispatch import apply_inbound_event

    with (
        patch("hsync_client.transfer.download.get", return_value=download),
        patch("hsync_client.transfer.download.get_ssl_verify", return_value=False),
    ):
        await apply_inbound_event({"cid": PEER, **event}, REMOTE_DISPATCH_CTX)


async def test_an_event_on_the_old_content_keeps_the_unsent_edit(bucket):
    """A peer's chmod carries the content the local edit was made from."""
    target = _track(bucket / "a.txt", b"base")
    target.write_bytes(b"unsent edit")

    await _inbound({"name": "modified", "src": _entry("a.txt", b"base", 2)}, _response(b"base"))

    assert target.read_bytes() == b"unsent edit"


@pytest.mark.skipif(os.geteuid() == 0, reason="root reads any directory")
async def test_an_unreadable_folder_is_not_a_deletion(bucket):
    """Nothing in it is deleted elsewhere, downloaded again, or forgotten."""
    from hsync_client.sync.deletions import plan_offline_deletions

    _track(bucket / "keep.txt", b"k")
    hidden = _track(bucket / "private" / "f.txt", b"x")
    gone = _track(bucket / "gone.txt", b"g")
    gone.unlink()
    remote = [
        _entry("keep.txt", b"k", 1),
        _entry("private/f.txt", b"newer", 2),
        _entry("gone.txt", b"g", 1),
    ]
    hidden.parent.chmod(0)
    try:
        plan = plan_offline_deletions(remote)
        assert plan_offline_deletions().entries == []
        with (
            patch("hsync_client.utils.http.http_delete") as delete,
            patch("hsync_client.utils.http.get_ssl_verify", return_value=False),
            patch("hsync_client.transfer.download.get") as download,
        ):
            await _cycle(remote)
    finally:
        hidden.parent.chmod(0o755)

    assert [key for key, _hash, _clock in plan.entries] == [tombstone_key("gone.txt")]
    assert [call.kwargs["data"]["filename"] for call in delete.call_args_list] == ["gone.txt"]
    download.assert_not_called()
    assert hidden.read_bytes() == b"x"
    assert sync_state.get_base_hash(str(hidden)) == _sha(b"x")


@pytest.mark.parametrize(
    ("deleted_hash", "kept"),
    [(_sha(b"base"), True), (None, True), (_sha(b"unsent edit"), False)],
    ids=["the-old-version", "unnamed", "this-very-content"],
)
async def test_an_inbound_deletion_keeps_the_unsent_edit(bucket, deleted_hash, kept):
    target = _track(bucket / "a.txt", b"base")
    target.write_bytes(b"unsent edit")

    await _inbound({"name": "deleted", "src": {"filepath": "a.txt", "sha256sum": deleted_hash}})

    assert target.exists() is kept


async def test_an_inbound_folder_deletion_keeps_only_the_unsent_edits(bucket):
    edited = _track(bucket / "d" / "sub" / "edited.txt", b"base")
    _track(bucket / "d" / "same.txt", b"same")
    _track(bucket / "d" / "other" / "same.txt", b"same")
    files = listed(bucket, "d")
    edited.write_bytes(b"unsent edit")

    await _inbound({"name": "deleted", "src": {"path": "d", "files": files}})

    assert [p for p in (bucket / "d").rglob("*") if p.is_file()] == [edited]
    assert not (bucket / "d" / "other").exists()


@pytest.mark.parametrize("src", [{"filepath": "d/a.txt"}, {"path": "d"}], ids=["file", "folder"])
async def test_a_file_recreated_after_an_inbound_deletion_is_a_new_version(bucket, src):
    """Same bytes, same path: still not the version the peer deleted."""
    from hsync_client.sync.paths import _tombstone_clock_dominates

    target = _track(bucket / "d" / "a.txt", b"v1")

    if "path" in src:
        src = {**src, "files": listed(bucket, "d")}
    await _inbound({"name": "deleted", "src": src})
    assert not target.exists()
    _write(bucket / "again.txt", b"v1")
    target.parent.mkdir(exist_ok=True)
    (bucket / "again.txt").rename(target)

    version = sync_state.local_version_for_compare(str(target), _sha(b"v1"))
    assert version is not None
    peer_marker = {"vclock": {PEER: 2}}
    assert not _tombstone_clock_dominates(peer_marker, version["vclock"])


async def test_a_touch_and_a_chmod_in_one_event_both_apply(bucket):
    target = _track(bucket / "a.txt", b"v1")
    target.chmod(0o644)
    event = {**_entry("a.txt", b"v1", 5), "permissions": "600", "mtime": 90000}

    await _inbound({"name": "modified", "src": event})

    assert target.stat().st_mtime == 90000
    assert target.stat().st_mode & 0o777 == 0o600


async def test_a_rename_of_a_missing_file_downloads_the_destination(bucket):
    event = {
        "name": "renamed",
        "src": {"filepath": "never-here.txt"},
        "dst": _entry("b.txt", b"remote", 2),
    }

    await _inbound(event, _response(b"remote"))

    assert (bucket / "b.txt").read_bytes() == b"remote"


# Several contents: the tie-break of a false conflict depends on the hash.
@pytest.mark.parametrize("edit", [b"edit-0", b"edit-1", b"edit-2", b"edit-3"])
async def test_an_edit_after_an_inbound_rename_is_not_a_conflict(bucket, edit):
    _track(bucket / "a.txt", b"v1")
    remote = _entry("b.txt", b"v1", 1)

    await _inbound({"name": "renamed", "src": {"filepath": "a.txt"}, "dst": remote})
    (bucket / "b.txt").write_bytes(edit)

    (action,) = get_sync_actions([remote], [], persist_state=False)
    assert (action.name, action.conflict) == ("upload", False)
