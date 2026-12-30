# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""Delta applies and full uploads obey the same causal arbitration on the p2p master."""

import hashlib
import json

import pytest
import requests

from hsync_client.config.model import CONFIG
from hsync_client.p2p.endpoints.endpoints import P2PEndpointMixin
from hsync_client.p2p.peers import get_free_port
from hsync_client.p2p.server import P2PServer
from hsync_client.state import sync_state
from tests.state_helpers import stored_vclock

from .p2p_helpers import unauth_write_config

MASTER = "m" * 21
SLAVE = "s" * 21
BASE = b"0" * 8192


def _sha(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


@pytest.fixture
def master(tmp_path):
    """A running master holding ``f.bin`` (``BASE``) and the URL of its files API."""
    folder = tmp_path / "bucket"
    folder.mkdir()
    CONFIG.update(unauth_write_config(str(folder), DELTA_ENABLED=True, CID=MASTER))
    (folder / "f.bin").write_bytes(BASE)
    server = P2PServer(port=get_free_port(), use_https=False)
    server.start()
    yield folder, f"http://localhost:{server.port}/api/v1/buckets/test/files"
    server.stop()


def _delta(url: str, new: bytes, vclock: dict) -> requests.Response:
    metadata = {
        "cid": SLAVE,
        "base_sha256": _sha(BASE),
        "new_sha256": _sha(new),
        "new_size": len(new),
        "block_size": 4096,
        "compressed": False,
        "payload_size": len(new),
        "ops": [{"type": "data", "offset": 0, "length": len(new), "data_offset": 0}],
        "vclock": json.dumps(vclock),
        "version_id": "ab" * 16,
        "corrected_mtime": 0,
    }
    return requests.post(
        f"{url}/delta/apply",
        data={"path": "f.bin", "metadata": json.dumps(metadata)},
        files={"file": ("delta.bin", new)},
        timeout=10,
    )


def _upload(url: str, new: bytes, vclock: dict) -> requests.Response:
    form = {"path": "", "cid": SLAVE, "sha256sum": _sha(new), "size": str(len(new))}
    form["vclock"] = json.dumps(vclock)
    return requests.post(url, data=form, files={"file": ("f.bin", new)}, timeout=10)


def _names(folder) -> list[str]:
    """User-visible files (the ``.hsync-part`` goes away just after the response)."""
    names = (p.name for p in folder.iterdir())
    return sorted(n for n in names if n != ".hsyncfolder" and not n.endswith(".hsync-part"))


def _content_against_base(*, incoming_wins: bool) -> bytes:
    """Content that wins or loses the hash tie-break against ``BASE``."""
    from hsync_common.models.version import SyncDecision, resolve_three_way

    wanted = SyncDecision.conflict_upload if incoming_wins else SyncDecision.conflict_download
    for i in range(200):
        data = b"%04d" % i * 2048
        if resolve_three_way(_sha(data), {SLAVE: 1}, _sha(BASE), {MASTER: 1}, None) is wanted:
            return data
    raise AssertionError("no content found")


def test_a_stale_delta_is_superseded(master):
    folder, url = master
    path = folder / "f.bin"
    sync_state.merge_and_record(str(path), _sha(BASE), {MASTER: 5, SLAVE: 5})

    response = _delta(url, b"X" * 8192, {MASTER: 1})

    assert response.status_code == 409
    assert "superseded" in response.text
    assert path.read_bytes() == BASE
    assert _names(folder) == ["f.bin"]


def test_an_accepted_delta_records_its_version(master):
    """Regression: the next edit of the same slave looked concurrent and made a copy."""
    folder, url = master
    path = folder / "f.bin"
    sync_state.merge_and_record(str(path), _sha(BASE), {MASTER: 1})
    first, second = b"X" * 8192, b"Z" * 8192

    assert _delta(url, first, {MASTER: 1, SLAVE: 1}).status_code == 200
    assert sync_state.get_base_hash(str(path)) == _sha(first)
    assert stored_vclock(str(path)) == {MASTER: 1, SLAVE: 1}

    assert _upload(url, second, {MASTER: 1, SLAVE: 2}).status_code == 201
    assert path.read_bytes() == second
    assert _names(folder) == ["f.bin"]


def test_a_concurrent_delta_that_wins_keeps_the_local_version(master):
    folder, url = master
    path = folder / "f.bin"
    sync_state.merge_and_record(str(path), _sha(BASE), {MASTER: 1})
    winner = _content_against_base(incoming_wins=True)

    assert _delta(url, winner, {SLAVE: 1}).status_code == 200

    assert path.read_bytes() == winner
    (copy,) = folder.glob("*_conflicted_copy_*")
    assert copy.read_bytes() == BASE


def test_a_winning_delta_is_refused_when_the_local_version_cannot_be_kept(master, monkeypatch):
    folder, url = master
    path = folder / "f.bin"
    sync_state.merge_and_record(str(path), _sha(BASE), {MASTER: 1})
    monkeypatch.setattr("hsync_client.p2p.delta.preserve_conflict_copy", lambda *a, **k: False)

    response = _delta(url, _content_against_base(incoming_wins=True), {SLAVE: 1})

    assert response.status_code == 500
    assert path.read_bytes() == BASE


def test_a_concurrent_delta_that_loses_leaves_the_copy_to_the_full_upload(master):
    """The sender retries in full after the refusal: only that one saves the copy."""
    folder, url = master
    path = folder / "f.bin"
    sync_state.merge_and_record(str(path), _sha(BASE), {MASTER: 1})
    loser = _content_against_base(incoming_wins=False)

    response = _delta(url, loser, {SLAVE: 1})
    assert response.status_code == 409
    assert "conflict_lost" in response.text
    assert _names(folder) == ["f.bin"]

    assert _upload(url, loser, {SLAVE: 1}).status_code == 409
    assert path.read_bytes() == BASE
    (copy,) = folder.glob("*_conflicted_copy_*")
    assert copy.read_bytes() == loser


def test_a_local_edit_during_the_rebuild_is_not_overwritten(master, monkeypatch):
    from hsync_client.p2p import delta

    folder, url = master
    path = folder / "f.bin"
    sync_state.merge_and_record(str(path), _sha(BASE), {MASTER: 1})
    rebuild = delta._rebuild_delta

    def _edit_after_rebuild(*args):
        rebuilt = rebuild(*args)
        path.write_bytes(b"LOCAL EDIT")
        return rebuilt

    monkeypatch.setattr(delta, "_rebuild_delta", _edit_after_rebuild)
    _delta(url, b"X" * 8192, {MASTER: 1, SLAVE: 1})

    assert b"LOCAL EDIT" in [(folder / name).read_bytes() for name in _names(folder)]


def test_a_winning_upload_is_refused_when_the_local_version_cannot_be_kept(master, monkeypatch):
    """Regression: the full upload replaced the local version even without its copy."""
    folder, url = master
    path = folder / "f.bin"
    sync_state.merge_and_record(str(path), _sha(BASE), {MASTER: 1})
    winner = _content_against_base(incoming_wins=True)

    with monkeypatch.context() as broken:
        broken.setattr(
            "hsync_client.p2p.endpoints.upload.preserve_conflict_copy", lambda *a, **k: False
        )
        assert _upload(url, winner, {SLAVE: 1}).status_code == 500
        assert path.read_bytes() == BASE
        assert sync_state.get_base_hash(str(path)) == _sha(BASE)

    # Once the copy can be stored again, the retry goes through.
    assert _upload(url, winner, {SLAVE: 1}).status_code == 201
    assert path.read_bytes() == winner
    (copy,) = folder.glob("*_conflicted_copy_*")
    assert copy.read_bytes() == BASE


@pytest.mark.parametrize(
    ("refusal", "status"),
    [("superseded", 409), ("conflict_lost", 409), ("destination_changed", 409), ("no_copy", 500)],
)
def test_a_refused_delta_leaves_nothing_before_the_answer(master, monkeypatch, refusal, status):
    """A peer that reads the refusal must never find the rebuilt body on disk."""
    folder, url = master
    base_clock = {MASTER: 5, SLAVE: 5} if refusal == "superseded" else {MASTER: 1}
    sync_state.merge_and_record(str(folder / "f.bin"), _sha(BASE), base_clock)
    new, vclock = _content_against_base(incoming_wins=refusal != "conflict_lost"), {SLAVE: 1}
    if refusal == "destination_changed":
        monkeypatch.setattr(
            "hsync_client.state.tombstones.destination_mutation_since", lambda *a: True
        )
    if refusal == "no_copy":
        monkeypatch.setattr("hsync_client.p2p.delta.preserve_conflict_copy", lambda *a, **k: False)
    leftovers: list[list[str]] = []
    send = P2PEndpointMixin._send_json_response

    def record_then_send(handler, *args, **kwargs):
        leftovers.append([p.name for p in folder.glob("*.hsync-part")])
        send(handler, *args, **kwargs)

    monkeypatch.setattr(P2PEndpointMixin, "_send_json_response", record_then_send)

    assert _delta(url, new, vclock).status_code == status
    assert leftovers == [[]]


def test_a_losing_upload_names_the_copy_that_keeps_it(master):
    folder, url = master
    sync_state.merge_and_record(str(folder / "f.bin"), _sha(BASE), {MASTER: 1})

    response = _upload(url, _content_against_base(incoming_wins=False), {SLAVE: 1})

    (copy,) = folder.glob("*_conflicted_copy_*")
    assert response.json() == {"error": "conflict_lost", "conflicted_copy": copy.name}


def test_a_losing_upload_without_a_copy_is_not_a_lost_conflict(master, monkeypatch):
    """The sender drops its version on ``conflict_lost``: it must exist here first."""
    folder, url = master
    sync_state.merge_and_record(str(folder / "f.bin"), _sha(BASE), {MASTER: 1})
    monkeypatch.setattr(
        "hsync_client.p2p.endpoints.upload.preserve_conflict_copy", lambda *a, **k: None
    )

    response = _upload(url, _content_against_base(incoming_wins=False), {SLAVE: 1})

    assert response.status_code == 500
    assert _names(folder) == ["f.bin"]
