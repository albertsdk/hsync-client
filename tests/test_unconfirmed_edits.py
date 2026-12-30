# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""A local edit survives until the other side is known to hold it."""

import hashlib
from types import SimpleNamespace

import pytest
from hsync_common.models.file import File

from hsync_client.config.model import CONFIG
from hsync_client.state import sync_state
from hsync_client.sync.reconcile import get_sync_actions
from hsync_client.transfer import upload as upload_mod
from tests.state_helpers import stored_vclock

LOCAL = "L" * 21
OTHER = "O" * 21
OLD = b"old"
EDIT = b"my new edit"


def _sha(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


@pytest.fixture
def edited(tmp_path):
    """A synced file, then edited and recorded as the upload starts."""
    CONFIG.update({"LOCAL_BUCKET": str(tmp_path), "CID": LOCAL})
    path = tmp_path / "doc.txt"
    path.write_bytes(OLD)
    sync_state.merge_and_record(str(path), _sha(OLD), {OTHER: 1})
    path.write_bytes(EDIT)
    upload_mod._self_record_local_edit(File.get(str(path)))
    return path


def _next_actions(path, remote: bytes, vclock: dict[str, int]) -> list[str]:
    """What the next cycle does against a peer holding *remote* at *vclock*."""
    listing = {
        "filepath": path.name,
        "type": "file",
        "sha256sum": _sha(remote),
        "size": len(remote),
        "mtime": int(path.stat().st_mtime),
        "ctime": 1,
        "permissions": "644",
        "version": {"vclock": vclock, "corrected_mtime": 0},
    }
    local = File.get(str(path)).to_dict()
    return [str(action.name) for action in get_sync_actions([listing], [local], p2p_mode=True)]


def _answer(path, status: int, text: str) -> bool:
    response = SimpleNamespace(status_code=status, text=text, headers={}, json=dict)
    return upload_mod._handle_upload_response(File.get(str(path)), response, 0.0)


def test_an_edit_whose_upload_failed_is_uploaded_again(edited):
    """Regression: the edit was overwritten by the version it was made from."""
    assert _next_actions(edited, OLD, {OTHER: 1}) == ["upload"]


def test_the_edit_stays_unconfirmed_across_a_restart(edited):
    sync_state.flush()
    sync_state._registry.clear()

    assert sync_state.get_synced_hash(str(edited)) == _sha(OLD)
    assert _next_actions(edited, OLD, {OTHER: 1}) == ["upload"]


def test_a_second_edit_keeps_the_confirmed_ancestor(edited):
    edited.write_bytes(b"another edit")
    upload_mod._self_record_local_edit(File.get(str(edited)))

    assert sync_state.get_synced_hash(str(edited)) == _sha(OLD)


def test_a_peer_version_that_descends_from_the_edit_is_downloaded(edited):
    """The upload arrived but its answer was lost, then the peer moved on."""
    clock = {**stored_vclock(str(edited)), OTHER: 2}

    assert _next_actions(edited, b"later", clock) == ["download"]


@pytest.mark.parametrize(
    "body",
    ['{"error": "Duplicate device identity"}', '{"error": "Path is being deleted"}', ""],
)
def test_an_unknown_409_is_a_refusal(edited, body):
    """Regression: any 409 was read as "already present" and confirmed the edit."""
    assert _answer(edited, 409, body) is False
    assert _next_actions(edited, OLD, {OTHER: 1}) == ["upload"]


def test_already_present_confirms_the_edit(edited):
    assert _answer(edited, 409, '{"info": "File already present"}') is True
    assert sync_state.get_synced_hash(str(edited)) == _sha(EDIT)


def test_an_edit_kept_as_a_copy_gives_way_to_the_winner(edited):
    body = '{"error": "conflict_lost", "conflicted_copy": "doc_conflicted_copy_x.txt"}'

    assert _answer(edited, 409, body) is False
    assert _next_actions(edited, b"winner", {OTHER: 2}) == ["download"]


def test_a_conflict_lost_without_a_copy_keeps_the_edit_unconfirmed(edited):
    assert _answer(edited, 409, '{"error": "conflict_lost"}') is False
    assert sync_state.get_synced_hash(str(edited)) == _sha(OLD)
