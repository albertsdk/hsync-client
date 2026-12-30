# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""A touch the master could not take is tracked and sent as soon as it can be."""

import os
import threading
from unittest.mock import MagicMock

import pytest
import requests
from hsync_common.clock import offset_store
from hsync_common.models.file import File

import hsync_client.p2p.ws.handlers as handlers
from hsync_client.config.constants import MASTER_MUTATION_RETRY_ATTEMPTS
from hsync_client.p2p.ws import runtime
from hsync_client.p2p.ws.handlers import P2PSlaveFileEventHandler
from hsync_client.state import sync_state
from hsync_client.sync.reconcile import _metadata_only_decision
from tests.state_helpers import stored_vclock

SYNCED, EARLIER = 1_700_000_000, 1_500_000_000


class _Master:
    """The master's metadata route: answers, or raises, what the test sets."""

    def __init__(self) -> None:
        self.answer: int | Exception = 200
        self.requests: list[dict[str, str]] = []

    def patch(self, _url: str, *, params: dict[str, str], **_kw: object) -> MagicMock:
        self.requests.append(params)
        if isinstance(self.answer, Exception):
            raise self.answer
        return MagicMock(status_code=self.answer, headers={})


@pytest.fixture
def master(monkeypatch) -> _Master:
    master = _Master()
    monkeypatch.setattr("hsync_client.utils.http.http_patch", master.patch)
    monkeypatch.setattr("time.sleep", lambda _s: None)
    return master


@pytest.fixture
def bucket(tmp_path, monkeypatch):
    from hsync_client.config.model import CONFIG

    values = {
        "LOCAL_BUCKET": str(tmp_path),
        "REMOTE_BUCKET": "b",
        "CID": "A" * 21,
        "REQUEST_HEADERS": {},
        "SYNC_DIRECTION": "bidirectional",
    }
    for key, value in values.items():
        monkeypatch.setitem(CONFIG, key, value)
    monkeypatch.setattr(runtime, "CONFIG", CONFIG)
    return tmp_path


@pytest.fixture
def slave(monkeypatch):
    """A handler whose operations run inline and whose timer the test fires."""
    monkeypatch.setattr(handlers.threading, "Timer", MagicMock())
    slave = P2PSlaveFileEventHandler("10.0.0.1", 1, use_https=True)
    monkeypatch.setattr(slave, "_start_operation", lambda target, args=(), **_kw: target(*args))
    return slave


@pytest.fixture
def synced_file(bucket) -> str:
    """A file both sides hold with the same version."""
    path = bucket / "f.txt"
    path.write_bytes(b"same")
    os.utime(path, (SYNCED, SYNCED))
    sync_state.record_base(str(path), File.get(str(path)).sha256sum, vclock={"M" * 21: 1})
    return str(path)


def _touch(slave, path: str, mtime: int = EARLIER) -> None:
    os.utime(path, (mtime, mtime))
    slave._propagate_metadata_change(path)


def _reconcile_adopts_remote(path: str) -> bool | None:
    """What the next sync cycle decides against the master's unchanged version."""
    return _metadata_only_decision(
        direction="bidirectional",
        adopt_on_tie=False,
        local_vclock=stored_vclock(path),
        remote_vclock={"M" * 21: 1},
        local_corrected=int(sync_state._corrected_mtime_of(path)),
        remote_corrected=SYNCED if offset_store.is_trusted() else 0,
        abs_path=path,
        remote_raw_mtime=SYNCED,
    )[0]


def test_an_accepted_touch_is_sent_once(slave, master, synced_file):
    _touch(slave, synced_file)

    assert [r["raw_mtime"] for r in master.requests] == [str(EARLIER)]
    assert slave._deferred_metadata == set()


def test_a_short_refusal_is_retried_at_once(slave, master, synced_file, monkeypatch):
    answers = iter([503, 429, 200])
    monkeypatch.setattr(
        "hsync_client.utils.http.http_patch",
        lambda *_a, **_kw: MagicMock(status_code=next(answers), headers={}),
    )

    _touch(slave, synced_file)

    assert next(answers, None) is None
    assert slave._deferred_metadata == set()


@pytest.mark.parametrize("answer", [503, 429, requests.ConnectionError("down")])
def test_an_unavailable_master_gets_the_touch_later(slave, master, synced_file, answer):
    master.answer = answer
    _touch(slave, synced_file)
    assert len(master.requests) == MASTER_MUTATION_RETRY_ATTEMPTS
    assert slave._deferred_metadata == {synced_file}

    master.answer = 200
    slave._resend_deferred_metadata()

    assert master.requests[-1]["raw_mtime"] == str(EARLIER)
    assert slave._deferred_metadata == set()


@pytest.mark.parametrize("trusted_clock", [False, True])
def test_the_next_sync_keeps_a_touch_that_was_never_sent(slave, master, synced_file, trusted_clock):
    """Also in a later session, and for a touch into the past."""
    if trusted_clock:
        offset_store.record_local_basis()
    master.answer = 503

    _touch(slave, synced_file)
    slave.cancel_metadata_retries()

    assert _reconcile_adopts_remote(synced_file) is False


def test_the_latest_value_is_sent(slave, master, synced_file):
    master.answer = 503
    _touch(slave, synced_file)
    os.utime(synced_file, (EARLIER + 500, EARLIER + 500))
    master.answer = 200

    slave._resend_deferred_metadata()

    assert master.requests[-1]["raw_mtime"] == str(EARLIER + 500)


@pytest.mark.parametrize("change", ["edited", "deleted"])
def test_a_touch_overtaken_by_the_content_is_dropped(slave, master, synced_file, change):
    master.answer = 503
    _touch(slave, synced_file)
    sent = len(master.requests)
    if change == "edited":
        with open(synced_file, "wb") as file:
            file.write(b"other bytes")
    else:
        os.remove(synced_file)

    slave._resend_deferred_metadata()

    assert len(master.requests) == sent
    assert slave._deferred_metadata == set()


@pytest.mark.parametrize("answer", [400, 403, 404, 409])
def test_a_permanent_refusal_is_reported_not_retried(
    slave, master, synced_file, answer, monkeypatch
):
    log = MagicMock()
    monkeypatch.setattr(handlers, "log", log)
    master.answer = answer

    _touch(slave, synced_file)

    assert len(master.requests) == 1
    assert slave._deferred_metadata == set()
    reported = [str(c.args[0]) for c in log.warning.call_args_list + log.info.call_args_list]
    assert any(str(answer) in line for line in reported)


def test_the_master_is_told_which_content_the_touch_belongs_to(slave, master, synced_file):
    _touch(slave, synced_file)

    assert master.requests[0]["expected_sha256"] == File.get(synced_file).sha256sum


def test_a_resend_stops_at_the_first_refusal(slave, master, bucket, synced_file):
    """A master still shedding load must not get the whole backlog."""
    other = bucket / "g.txt"
    other.write_bytes(b"same")
    sync_state.record_base(str(other), File.get(str(other)).sha256sum, vclock={"M" * 21: 1})
    master.answer = 503
    _touch(slave, synced_file)
    _touch(slave, str(other))
    sent = len(master.requests)

    slave._resend_deferred_metadata()

    assert len(master.requests) == sent + MASTER_MUTATION_RETRY_ATTEMPTS
    assert slave._deferred_metadata == {synced_file, str(other)}


def test_the_timer_resends_and_stops_with_the_session(master, synced_file, monkeypatch):
    monkeypatch.setattr(handlers, "METADATA_RETRY_INTERVAL_S", 0.02)
    slave = P2PSlaveFileEventHandler("10.0.0.1", 1, use_https=True)
    settled = threading.Event()
    settle = slave._settle_metadata
    monkeypatch.setattr(slave, "_settle_metadata", lambda p: (settle(p), settled.set()))
    master.answer = 503
    slave._send_metadata(synced_file)
    master.answer = 200
    assert settled.wait(5)

    slave.cancel_metadata_retries()
    master.answer = 503
    slave._send_metadata(synced_file)

    assert slave._metadata_timer is None
