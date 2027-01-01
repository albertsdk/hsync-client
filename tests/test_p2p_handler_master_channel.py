# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""Wiring of the serving role's command channel (``p2p_handler._MasterChannel``)."""

from __future__ import annotations

import logging
import threading
import time
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest
from hsync_common.protocol.peer_download import build_p2p_inventory_frame

from hsync_client.config.model import CONFIG
from hsync_client.p2p.handler import _MasterChannel
from hsync_client.p2p.inventory import P2PInventoryStore

CID_A = "A" * 21
DIGEST_A = "a" * 64
LOG = logging.getLogger("test-master-channel")


def _store(tmp_path: Path) -> P2PInventoryStore:
    store = P2PInventoryStore(tmp_path / "inventory.sqlite3", "share")
    store.activate()
    token = store.begin_session(CID_A, serve_slots=2)
    frame = build_p2p_inventory_frame(
        gen=1,
        seq=0,
        mode="snapshot",
        more=False,
        entries=[{"path": "a.bin", "sha256": DIGEST_A, "size": 4}],
    )
    assert store.apply_frame(CID_A, token, frame)["status"] == "ok"
    return store


class _FakeWsServer:
    """Control plane stand-in that records the served-share change hook."""

    def __init__(self) -> None:
        self.connected_clients = 1
        self.local_change_callback = None

    def set_local_change_callback(self, callback) -> None:
        self.local_change_callback = callback


def _channel(store: P2PInventoryStore) -> _MasterChannel:
    server = SimpleNamespace(inventory_store=store)
    peer_manager = SimpleNamespace(get_alive_peers=lambda: [])
    return _MasterChannel(server, _FakeWsServer(), peer_manager, LOG)


@pytest.fixture()
def events(monkeypatch):
    from hsync_client.p2p import master_status

    seen: list[str] = []

    def _emit(event, **_payload) -> None:
        seen.append(str(getattr(event, "value", event)))

    monkeypatch.setattr(master_status, "emit_event", _emit)
    monkeypatch.setattr(master_status, "emit_folder_size", lambda *_a, **_k: None)
    return seen


def _wait_for(events: list[str], name: str, timeout: float = 5.0) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if name in events:
            return True
        time.sleep(0.01)
    return False


class TestMasterChannel:
    """The serving role must answer a front-end's PREVIEW/PEERS commands."""

    def test_start_wires_the_change_hooks_and_stop_clears_them(self, tmp_path, events):
        store = _store(tmp_path)
        channel = _channel(store)

        channel.start()
        assert store._change_callback is not None
        assert channel._p2p_ws_server.local_change_callback == channel.local_change
        channel.stop()

        assert store._change_callback is None
        assert channel._p2p_ws_server.local_change_callback is None
        channel.close()
        store.close()

    def test_the_pass_learns_which_devices_only_send(self, tmp_path):
        store = _store(tmp_path)
        channel = _channel(store)
        channel._peer_manager.get_alive_peers = lambda: [
            SimpleNamespace(cid=CID_A, sync_direction="upload-only"),
            SimpleNamespace(cid="other", sync_direction="bidirectional"),
        ]

        assert channel._status._send_only_provider() == {CID_A}

        channel.close()
        store.close()

    def test_retire_reports_a_pass_that_outlives_the_timeout(self, tmp_path, monkeypatch):
        """A role transition may start requester work only after the pass ends."""
        store = _store(tmp_path)
        channel = _channel(store)
        started = threading.Event()
        release = threading.Event()

        def _run_now() -> None:
            started.set()
            release.wait()

        monkeypatch.setattr(channel._status, "run_now", _run_now)
        channel._status.request()
        assert started.wait(2)
        try:
            assert channel.retire(timeout=0.05) is False
        finally:
            release.set()
        assert channel.retire(timeout=2) is True

        store.close()

    def test_a_failed_drain_keeps_the_channel_and_stops_the_transition(self):
        """Fail closed: the loop must not enter the requester role."""
        from hsync_client.p2p.handler import _retire_master_channel

        state = SimpleNamespace(master_channel=MagicMock())
        state.master_channel.retire.return_value = False
        log = MagicMock()

        assert _retire_master_channel(state, log) is False
        assert state.master_channel is not None
        assert log.error.called

        state.master_channel.retire.return_value = True
        assert _retire_master_channel(state, log) is True
        assert state.master_channel is None

    def test_a_local_change_reclassifies_with_a_fresh_listing(self, tmp_path, monkeypatch):
        """A file the devices uploaded must stop reading as ``to_download``.

        The cached local listing would otherwise keep the pre-transfer verdict
        until its TTL expired, and nothing else wakes the serving role when only
        its own folder changed.
        """
        from hsync_client.p2p import master_status

        monkeypatch.setitem(CONFIG, "LOCAL_BUCKET", str(tmp_path))
        store = _store(tmp_path)  # the device holds a.bin
        channel = _channel(store)
        status = channel._status
        local: list[dict] = []
        monkeypatch.setattr(status, "_local_provider", lambda: list(local))
        monkeypatch.setattr(status, "_local_cache_ttl_s", 60.0)
        monkeypatch.setattr(master_status, "emit_folder_size", lambda *_a, **_k: None)
        states: list[str] = []
        monkeypatch.setattr(
            master_status,
            "emit_event",
            lambda event, **payload: (
                states.append(payload.get("state", ""))
                if str(getattr(event, "value", event)) == "file_status"
                else None
            ),
        )

        status.run_now()  # the upload has not landed yet
        assert states == ["to_download"]

        local.append({"filepath": str(tmp_path / "a.bin"), "sha256sum": DIGEST_A, "size": 4})
        states.clear()
        status.run_now()
        assert states == ["to_download"]  # the warm cache keeps the old verdict

        requested: list[int] = []
        monkeypatch.setattr(status, "request", lambda: requested.append(1))
        channel.local_change()
        assert status._local_files is None
        assert requested == [1]

        states.clear()
        status.run_now()
        assert states == ["synced"]

        channel.close()
        store.close()

    def test_the_reader_answers_preview_with_a_classification(self, tmp_path, events, monkeypatch):
        monkeypatch.setitem(CONFIG, "LOCAL_BUCKET", str(tmp_path))
        store = _store(tmp_path)
        channel = _channel(store)
        channel.start()
        reader = channel._reader
        assert reader is not None
        monkeypatch.setattr(
            channel._status,
            "_local_listing",
            lambda: [{"filepath": str(tmp_path / "a.bin"), "sha256sum": DIGEST_A, "size": 4}],
        )

        reader._dispatch_in_thread(b'{"cmd": "PREVIEW"}\n')

        assert _wait_for(events, "comparison_end") is True
        assert "comparison_start" in events
        assert "file_status" in events
        channel.stop()
        channel.close()
        store.close()

    def test_an_inventory_change_requests_a_pass(self, tmp_path, events, monkeypatch):
        monkeypatch.setitem(CONFIG, "LOCAL_BUCKET", str(tmp_path))
        store = _store(tmp_path)
        channel = _channel(store)
        channel.start()

        # A device publishing its snapshot must refresh the classification.
        token = store.begin_session(CID_A, serve_slots=2)
        frame = build_p2p_inventory_frame(
            gen=2,
            seq=0,
            mode="snapshot",
            more=False,
            entries=[{"path": "b.bin", "sha256": DIGEST_A, "size": 1}],
        )
        assert store.apply_frame(CID_A, token, frame)["status"] == "ok"

        # An inventory-driven pass reports itself with the serving-side pair, never
        # with the preview markers (those belong to the passes a front-end asks for).
        assert _wait_for(events, "comparison_end") is True
        assert "comparison_start" in events
        assert "preview_end" not in events
        channel.stop()
        channel.close()
        store.close()


class TestRoleTransitionBarrier:
    """An undrained status pass must stop the transition, not race the preview."""

    def test_a_failed_drain_refuses_to_enter_the_requester_role(self, monkeypatch):
        from hsync_common.exit_codes import ExitCode

        from hsync_client.p2p import handler as p2p_handler

        state = SimpleNamespace(
            master_channel=MagicMock(),
            master_serving=False,
            seeder_attempted=True,
            p2p_ws_server=MagicMock(),
            p2p_server=MagicMock(),
        )
        state.master_channel.retire.return_value = False
        started: list[bool] = []
        monkeypatch.setattr(
            p2p_handler,
            "_run_as_slave",
            lambda **_kwargs: started.append(True) or (True, 0),
        )
        monkeypatch.setattr(p2p_handler, "_warn_no_master", lambda *_a, **_k: None)

        cont, code = p2p_handler._serve_slave_stint(
            state,
            config=MagicMock(),
            log=MagicMock(),
            p2p_sync=MagicMock(),
            peer_manager=MagicMock(),
            one_shot=True,
            wait_indefinitely_for_peer=False,
            notified={},
        )

        assert (cont, code) == (False, int(ExitCode.FATAL))
        assert started == []

    def test_losing_the_role_between_two_stints_is_logged_as_a_yield(self, monkeypatch):
        from hsync_client.p2p import handler as p2p_handler

        for name in ("_stop_p2p_serving", "set_link_status", "_warn_no_master"):
            monkeypatch.setattr(p2p_handler, name, lambda *_a, **_k: None)
        monkeypatch.setattr(p2p_handler, "_run_as_slave", lambda **_kwargs: (True, 0))
        state = SimpleNamespace(
            master_channel=None,
            master_serving=True,
            inventory_publisher=None,
            seeder_attempted=True,
            p2p_ws_server=MagicMock(),
            p2p_server=MagicMock(),
        )
        log = MagicMock()

        p2p_handler._serve_slave_stint(
            state,
            config=MagicMock(),
            log=log,
            p2p_sync=MagicMock(),
            peer_manager=MagicMock(),
            one_shot=True,
            wait_indefinitely_for_peer=False,
            notified={},
        )

        assert state.master_serving is False
        assert "[MASTER YIELD]" in log.warning.call_args.args[0]

    def test_a_lost_lease_never_starts_the_status_producer(self, monkeypatch):
        """The producer must not be born after the lease is already gone."""
        from hsync_client.p2p import handler as p2p_handler

        created: list[object] = []
        monkeypatch.setattr(p2p_handler, "_MasterChannel", lambda *_a, **_k: created.append(1))
        monkeypatch.setattr(p2p_handler, "_stop_slave_inventory", lambda *_a, **_k: None)
        monkeypatch.setattr(p2p_handler, "_wire_master_ws_callbacks", lambda *_a, **_k: None)
        monkeypatch.setattr(p2p_handler, "serve_blocks", lambda _config: False)
        ws = SimpleNamespace(running=True, set_clients_changed_callback=MagicMock())
        monkeypatch.setattr(p2p_handler, "_run_as_master", lambda **_k: (MagicMock(), ws))
        monkeypatch.setattr(p2p_handler, "_stop_p2p_serving", lambda *_a, **_k: None)
        monkeypatch.setattr(p2p_handler, "set_link_status", lambda *_a, **_k: None)
        peer = MagicMock()
        peer.is_master.return_value = False
        peer.get_master_cid.return_value = None
        state = SimpleNamespace(
            no_master_since=None,
            no_master_warned=False,
            inventory_publisher=None,
            seeder_attempted=False,
            master_channel=None,
            master_serving=False,
            p2p_ws_server=MagicMock(),
            p2p_server=MagicMock(),
        )
        p2p_sync = MagicMock()

        assert (
            p2p_handler._serve_master_stint(
                state,
                config=MagicMock(),
                log=MagicMock(),
                p2p_sync=p2p_sync,
                peer_manager=peer,
                cid_registry=None,
            )
            is True
        )
        assert created == []
        p2p_sync.update_server_not_ready.assert_called_once()


class TestSeederReadinessWithdrawal:
    def test_readiness_is_withdrawn_once_not_every_master_iteration(self, monkeypatch):
        """Regression: each master-loop iteration withdrew a seeder readiness the
        node never announced as master, republishing its mDNS record every time."""
        from hsync_client.p2p import handler as p2p_handler

        withdrawals: list[bool] = []
        monkeypatch.setattr(
            p2p_handler,
            "_stop_slave_inventory",
            lambda _sync, _publisher, *, serving: withdrawals.append(serving),
        )
        monkeypatch.setattr(p2p_handler, "_MasterChannel", lambda *_a, **_k: MagicMock())
        monkeypatch.setattr(p2p_handler, "_wire_master_ws_callbacks", lambda *_a, **_k: None)
        monkeypatch.setattr(p2p_handler, "serve_blocks", lambda _config: True)
        ws = SimpleNamespace(running=True, set_clients_changed_callback=MagicMock())
        monkeypatch.setattr(p2p_handler, "_run_as_master", lambda **_k: (MagicMock(), ws))
        monkeypatch.setattr(p2p_handler, "_stop_p2p_serving", lambda *_a, **_k: None)
        monkeypatch.setattr(p2p_handler, "set_link_status", lambda *_a, **_k: None)
        peer = MagicMock()
        peer.is_master.return_value = False
        peer.get_master_cid.return_value = None
        state = SimpleNamespace(
            no_master_since=None,
            no_master_warned=False,
            inventory_publisher=None,
            seeder_attempted=True,  # the slave role announced readiness
            master_channel=None,
            master_serving=False,
            p2p_ws_server=MagicMock(),
            p2p_server=MagicMock(),
        )

        for _ in range(2):
            p2p_handler._serve_master_stint(
                state,
                config=MagicMock(),
                log=MagicMock(),
                p2p_sync=MagicMock(),
                peer_manager=peer,
                cid_registry=None,
            )

        assert withdrawals == [True, False]
