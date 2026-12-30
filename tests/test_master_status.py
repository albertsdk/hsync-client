# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""Tests for the serving-role sync classification (``master_status``)."""

from __future__ import annotations

import logging
import threading
import time
from collections.abc import Generator
from pathlib import Path

import pytest
from hsync_common.protocol.peer_download import build_p2p_inventory_frame

from hsync_client.config.model import CONFIG
from hsync_client.p2p.inventory import P2PInventoryStore
from hsync_client.p2p.master_status import MasterSyncStatus, classify, local_identities

CID_A = "A" * 21
CID_B = "B" * 21
DIGEST_A = "a" * 64
DIGEST_B = "b" * 64
BUCKET = "share"
LOG = logging.getLogger("test-master-status")

# Every store built by ``_store``; the autouse fixture below closes them.
_OPEN_STORES: list[P2PInventoryStore] = []


@pytest.fixture(autouse=True)
def _close_inventory_stores() -> Generator[None]:
    """Close the stores built by ``_store`` so no handle outlives the test.

    ``P2PInventoryStore`` opens a SQLite connection on construction; leaking it
    surfaces as ``ResourceWarning: unclosed database`` in whichever later test
    happens to trigger a GC pass.
    """
    yield
    for store in _OPEN_STORES:
        store.close()
    _OPEN_STORES.clear()


def _local(path: str, digest: str, size: int) -> dict:
    return {"filepath": path, "sha256sum": digest, "size": size}


def _publish(store: P2PInventoryStore, cid: str, entries: list[dict]) -> None:
    """Open a session for *cid* and commit *entries* as its inventory snapshot."""
    token = store.begin_session(cid, serve_slots=2)
    frame = build_p2p_inventory_frame(gen=1, seq=0, mode="snapshot", more=False, entries=entries)
    assert store.apply_frame(cid, token, frame)["status"] == "ok"


def _store(tmp_path: Path, entries: list[dict] | None, *, session: bool = True):
    """A store with one publisher session holding *entries* (when given)."""
    store = P2PInventoryStore(tmp_path / "inventory.sqlite3", BUCKET)
    _OPEN_STORES.append(store)
    store.activate()
    if not session:
        return store
    if entries is None:
        store.begin_session(CID_A, serve_slots=2)  # connected, snapshot still staging
        return store
    _publish(store, CID_A, entries)
    return store


class TestClassify:
    """The pure classification of a local listing against published identities."""

    def test_synced_upload_and_download(self):
        held = {("a.bin", DIGEST_A): 10, ("remote-only.bin", DIGEST_B): 7}

        states, remote_like = classify(
            held,
            local_identities(
                [_local("/share/a.bin", DIGEST_A, 10), _local("/share/b.bin", DIGEST_A, 5)],
                "/share",
            ),
            "/share",
        )

        assert states == [
            ("synced", "/share/a.bin", 10, -1),
            ("to_upload", "/share/b.bin", 5, -1),
            ("to_download", "/share/remote-only.bin", 7, -1),
        ]
        assert remote_like == [
            {"filepath": "a.bin", "size": 10},
            {"filepath": "remote-only.bin", "size": 7},
        ]

    def test_a_row_carries_the_device_coverage(self):
        """A synced file states how many live devices actually hold it."""
        held = {("a.bin", DIGEST_A): 10, ("only-one.bin", DIGEST_B): 7}
        holders = {("a.bin", DIGEST_A): 3, ("only-one.bin", DIGEST_B): 1}

        states, _remote_like = classify(
            held,
            local_identities([_local("/share/a.bin", DIGEST_A, 10)], "/share"),
            "/share",
            holders,
        )

        assert states == [
            ("synced", "/share/a.bin", 10, 3),
            ("to_download", "/share/only-one.bin", 7, 1),
        ]

    def test_same_path_different_content_is_an_upload(self):
        """A device holding another version of a local file does not sync it."""
        held = {("a.bin", DIGEST_B): 10}

        states, _remote_like = classify(
            held, local_identities([_local("/share/a.bin", DIGEST_A, 10)], "/share"), "/share"
        )

        assert states == [("to_upload", "/share/a.bin", 10, -1)]

    def test_symlinks_and_sentinels_are_skipped(self):
        held = {("real.bin", DIGEST_A): 3, (".hsynckeep", DIGEST_A): 0}

        states, remote_like = classify(
            held,
            local_identities(
                [
                    {
                        "filepath": "/share/link",
                        "type": "symlink",
                        "sha256sum": DIGEST_A,
                        "size": 0,
                    },
                    _local("/share/sub/.hsynckeep", DIGEST_A, 0),
                    _local("/share/real.bin", DIGEST_A, 3),
                ],
                "/share",
            ),
            "/share",
        )

        assert states == [("synced", "/share/real.bin", 3, -1)]
        assert remote_like == [{"filepath": "real.bin", "size": 3}]


class TestCompareShare:
    """One read yields the union, the coverage and the per-device tallies."""

    def _statements(self, store: P2PInventoryStore) -> tuple[int, int, int]:
        count = 0

        def _trace(_statement: str) -> None:
            nonlocal count
            count += 1

        store._conn.set_trace_callback(_trace)
        try:
            comparison = store.compare_share([])
        finally:
            store._conn.set_trace_callback(None)
        return count, len(comparison.held), len(comparison.devices)

    def test_the_query_count_is_independent_of_the_share_size(self, tmp_path):
        small = [{"path": f"f{i}.bin", "sha256": DIGEST_A, "size": 1} for i in range(50)]
        large = [{"path": f"g{i}.bin", "sha256": DIGEST_B, "size": 1} for i in range(400)]

        small_queries, small_rows, small_devices = self._statements(
            _store(tmp_path / "small", small)
        )
        large_queries, large_rows, large_devices = self._statements(
            _store(tmp_path / "large", large)
        )

        assert (small_queries, small_rows, small_devices) == (2, 50, 1)
        assert (large_queries, large_rows, large_devices) == (2, 400, 1)

    def test_a_session_without_a_committed_snapshot_is_not_compared(self, tmp_path):
        """An opened session that published nothing is not a device view."""
        store = _store(tmp_path, None)

        comparison = store.compare_share([])

        assert store.live_session_cids() == (CID_A,)
        assert store.published_session_cids() == ()
        assert comparison.devices == ()

    def test_each_device_gets_its_own_backlog(self, tmp_path):
        store = _store(tmp_path, [{"path": "shared.bin", "sha256": DIGEST_A, "size": 4}])
        _publish(store, CID_B, [{"path": "only-b.bin", "sha256": DIGEST_B, "size": 2}])

        comparison = store.compare_share([("shared.bin", DIGEST_A), ("only-local.bin", DIGEST_B)])

        by_cid = {view.cid: view for view in comparison.devices}
        assert by_cid[CID_A].held == 1
        assert by_cid[CID_A].pending_here == 0
        assert by_cid[CID_A].pending_there == 1  # only-local.bin
        assert by_cid[CID_B].held == 1
        assert by_cid[CID_B].pending_here == 1  # only-b.bin
        assert by_cid[CID_B].pending_there == 2  # both local identities
        assert comparison.holders[("shared.bin", DIGEST_A)] == 1
        assert comparison.held[("shared.bin", DIGEST_A)] == 4

    def test_a_published_sentinel_stays_out_of_the_backlog(self, tmp_path):
        """The empty-directory sentinel is internal: never a user backlog row."""
        store = _store(
            tmp_path,
            [
                {"path": "shared.bin", "sha256": DIGEST_A, "size": 4},
                {"path": "empty/.hsynckeep", "sha256": DIGEST_B, "size": 0},
            ],
        )

        comparison = store.compare_share([("shared.bin", DIGEST_A)])

        view = comparison.devices[0]
        assert view.held == 1  # only shared.bin
        assert view.pending_here == 0  # the sentinel is not a user download
        assert view.pending_there == 0
        # The sentinel is still in the union, so the empty-dir verdict can use it.
        assert comparison.held[("empty/.hsynckeep", DIGEST_B)] == 0


class _Recorder:
    """Collect the emitted events (monkeypatched over ``emit_event``)."""

    def __init__(self) -> None:
        self.events: list[tuple[str, dict]] = []

    def __call__(self, event, **payload) -> None:
        self.events.append((str(getattr(event, "value", event)), payload))

    def names(self) -> list[str]:
        return [name for name, _payload in self.events]

    def states(self) -> list[tuple[str, str]]:
        return [
            (payload["state"], payload["file"])
            for name, payload in self.events
            if name == "file_status"
        ]


@pytest.fixture()
def recorder(monkeypatch) -> _Recorder:
    from hsync_client.p2p import master_status

    rec = _Recorder()
    monkeypatch.setattr(master_status, "emit_event", rec)
    monkeypatch.setattr(master_status, "emit_folder_size", lambda *_a, **_k: None)
    return rec


class TestMasterSyncStatus:
    """The pass reports what the front-end needs, and nothing it cannot know."""

    @staticmethod
    def _status(store, local_files: list[dict], **kwargs) -> MasterSyncStatus:
        kwargs.setdefault("local_cache_ttl_s", 60.0)
        return MasterSyncStatus(
            lambda: store,
            LOG,
            local_provider=lambda: list(local_files),
            min_interval_s=0.0,
            **kwargs,
        )

    def test_no_session_reports_waiting_for_device(self, tmp_path, recorder, monkeypatch):
        monkeypatch.setitem(CONFIG, "LOCAL_BUCKET", str(tmp_path))
        store = _store(tmp_path, None, session=False)
        status = self._status(store, [])

        status.run_now()

        status.stop()
        store.close()
        # The serving side brackets its pass and never uses the preview markers.
        assert recorder.names() == ["comparison_start", "comparison_end"]
        assert recorder.events[1][1]["outcome"] == "no_comparable_devices"

    def test_a_pass_is_bracketed_without_preview_markers(self, tmp_path, recorder, monkeypatch):
        """Inventory-driven passes must not consume the front-end's preview one-shot."""
        monkeypatch.setitem(CONFIG, "LOCAL_BUCKET", str(tmp_path))
        store = _store(tmp_path, [{"path": "a.bin", "sha256": DIGEST_A, "size": 4}])
        status = self._status(store, [_local(str(tmp_path / "a.bin"), DIGEST_A, 4)])

        status.run_now()

        status.stop()
        store.close()
        names = recorder.names()
        assert names == [
            "comparison_start",
            "device_status",
            "file_status",
            "comparison_end",
        ]
        assert all(
            payload.get("producer") == "serving"
            for name, payload in recorder.events
            if name in ("comparison_start", "comparison_end")
        )
        assert recorder.states() == [("synced", str(tmp_path / "a.bin"))]
        # Every verdict carries the moment the agreement was recorded, read from
        # the causal state (0 here: this share has no recorded base yet).
        row = next(payload for name, payload in recorder.events if name == "file_status")
        assert row["synced_at"] == 0

    def test_a_connected_device_without_a_session_reports_awaiting_inventory(
        self, tmp_path, recorder, monkeypatch
    ):
        """A connected device that opened no inventory session is a waiting state."""
        monkeypatch.setitem(CONFIG, "LOCAL_BUCKET", str(tmp_path))
        store = _store(tmp_path, None, session=False)
        status = self._status(store, [], connected_provider=lambda: 1)

        status.run_now()

        status.stop()
        store.close()
        assert recorder.names() == ["comparison_start", "comparison_end"]
        assert recorder.events[1][1]["outcome"] == "no_comparable_devices"

    def test_a_connected_device_without_an_inventory_reports_waiting(
        self, tmp_path, recorder, monkeypatch
    ):
        """A device that has not published yet is "unknown", not "out of sync"."""
        monkeypatch.setitem(CONFIG, "LOCAL_BUCKET", str(tmp_path))
        store = _store(tmp_path, None)
        status = self._status(store, [_local(str(tmp_path / "a.bin"), DIGEST_A, 1)])

        status.run_now()

        status.stop()
        store.close()
        assert recorder.names() == ["comparison_start", "device_status", "comparison_end"]
        assert recorder.events[2][1]["outcome"] == "awaiting_inventory"

    def test_a_scope_change_during_the_pass_cancels_it(self, tmp_path, recorder, monkeypatch):
        """A membership/inventory change mid-walk must not certify stale work."""
        monkeypatch.setitem(CONFIG, "LOCAL_BUCKET", str(tmp_path))
        store = _store(tmp_path, [{"path": "a.bin", "sha256": DIGEST_A, "size": 4}])
        contexts = iter([("stint", 1), ("stint", 2)])
        status = self._status(
            store,
            [_local(str(tmp_path / "a.bin"), DIGEST_A, 4)],
            expected_publishers_provider=lambda: {CID_A},
            presence_context_provider=lambda: next(contexts),
        )

        status.run_now()

        status.stop()
        store.close()
        assert recorder.events[-1][1]["outcome"] == "cancelled"
        assert status._pending.is_set()

    def test_an_awaiting_pass_drops_a_stale_backlog(self, tmp_path, recorder, monkeypatch):
        """A pending publisher invalidates the previous pass's up-to-date verdict."""
        monkeypatch.setitem(CONFIG, "LOCAL_BUCKET", str(tmp_path))
        store = _store(tmp_path, None)
        resets: list[bool] = []
        status = self._status(
            store,
            [_local(str(tmp_path / "a.bin"), DIGEST_A, 1)],
            device_backlog_reset_callback=lambda: resets.append(True),
        )

        status.run_now()

        status.stop()
        store.close()
        assert resets == [True]

    def test_a_complete_pass_does_not_drop_the_backlog(self, tmp_path, recorder, monkeypatch):
        monkeypatch.setitem(CONFIG, "LOCAL_BUCKET", str(tmp_path))
        store = _store(tmp_path, [{"path": "a.bin", "sha256": DIGEST_A, "size": 4}])
        resets: list[bool] = []
        status = self._status(
            store,
            [_local(str(tmp_path / "a.bin"), DIGEST_A, 4)],
            device_backlog_reset_callback=lambda: resets.append(True),
        )

        status.run_now()

        status.stop()
        store.close()
        assert resets == []

    def test_it_classifies_against_the_published_inventory(self, tmp_path, recorder, monkeypatch):
        monkeypatch.setitem(CONFIG, "LOCAL_BUCKET", str(tmp_path))
        store = _store(tmp_path, [{"path": "a.bin", "sha256": DIGEST_A, "size": 4}])
        local = [
            _local(str(tmp_path / "a.bin"), DIGEST_A, 4),
            _local(str(tmp_path / "b.bin"), DIGEST_B, 2),
        ]
        status = self._status(store, local)

        status.run_now()

        status.stop()
        store.close()
        assert recorder.names() == [
            "comparison_start",
            "device_status",
            "file_status",
            "file_status",
            "comparison_end",
        ]
        assert recorder.states() == [
            ("synced", str(tmp_path / "a.bin")),
            ("to_upload", str(tmp_path / "b.bin")),
        ]
        # Every row states its coverage: how many of the live devices hold it.
        coverage = [
            (payload["holders"], payload["devices"])
            for name, payload in recorder.events
            if name == "file_status"
        ]
        assert coverage == [(1, 1), (0, 1)]

    def test_a_completed_pass_feeds_each_device_backlog(self, tmp_path, recorder, monkeypatch):
        """A complete pass hands every device's backlog to the presence roster."""
        monkeypatch.setitem(CONFIG, "LOCAL_BUCKET", str(tmp_path))
        store = _store(tmp_path, [{"path": "a.bin", "sha256": DIGEST_A, "size": 4}])
        seen: list[tuple[str, int, int, int]] = []
        status = self._status(
            store,
            [_local(str(tmp_path / "a.bin"), DIGEST_A, 4)],
            device_backlog_callback=lambda cid, here, there, held: seen.append(
                (cid, here, there, held)
            ),
        )

        status.run_now()

        status.stop()
        store.close()
        assert seen == [(CID_A, 0, 0, 1)]

    def test_upload_only_reports_no_pending_pull_per_device(self, tmp_path, recorder, monkeypatch):
        """A side the master will not apply is reported settled, not pending."""
        monkeypatch.setitem(CONFIG, "LOCAL_BUCKET", str(tmp_path))
        monkeypatch.setitem(CONFIG, "SYNC_DIRECTION", "upload-only")
        store = _store(tmp_path, [{"path": "peer.bin", "sha256": DIGEST_A, "size": 4}])
        status = self._status(store, [])

        status.run_now()

        status.stop()
        store.close()
        device = next(payload for name, payload in recorder.events if name == "device_status")
        # The device holds a file this share lacks, but upload-only never pulls.
        assert device["pending_here"] == 0

    def test_download_only_reports_no_pending_push_per_device(
        self, tmp_path, recorder, monkeypatch
    ):
        monkeypatch.setitem(CONFIG, "LOCAL_BUCKET", str(tmp_path))
        monkeypatch.setitem(CONFIG, "SYNC_DIRECTION", "download-only")
        store = _store(tmp_path, [])
        status = self._status(store, [_local(str(tmp_path / "local.bin"), DIGEST_A, 4)])

        status.run_now()

        status.stop()
        store.close()
        device = next(payload for name, payload in recorder.events if name == "device_status")
        # The share holds a file the device lacks, but download-only never pushes.
        assert device["pending_there"] == 0

    def test_each_device_is_reported_separately(self, tmp_path, recorder, monkeypatch):
        """Two devices: one holds the file, the other still has to receive it."""
        monkeypatch.setitem(CONFIG, "LOCAL_BUCKET", str(tmp_path))
        store = _store(tmp_path, [{"path": "a.bin", "sha256": DIGEST_A, "size": 4}])
        _publish(store, CID_B, [])
        status = self._status(
            store,
            [_local(str(tmp_path / "a.bin"), DIGEST_A, 4)],
            connected_provider=lambda: 2,
        )

        status.run_now()

        status.stop()
        store.close()
        devices = {
            payload["peer_cid"]: payload
            for name, payload in recorder.events
            if name == "device_status"
        }
        assert {
            key: devices[CID_A][key]
            for key in ("peer_cid", "held", "pending_here", "pending_there")
        } == {
            "peer_cid": CID_A,
            "held": 1,
            "pending_here": 0,
            "pending_there": 0,
        }
        assert {
            key: devices[CID_B][key]
            for key in ("peer_cid", "held", "pending_here", "pending_there")
        } == {
            "peer_cid": CID_B,
            "held": 0,
            "pending_here": 0,
            "pending_there": 1,
        }
        coverage = [
            (payload["holders"], payload["devices"])
            for name, payload in recorder.events
            if name == "file_status"
        ]
        assert coverage == [(1, 2)]

    def test_a_send_only_device_counts_only_for_the_files_it_holds(
        self, tmp_path, recorder, monkeypatch
    ):
        """It never fetches, so a file it lacks is not waiting for it."""
        monkeypatch.setitem(CONFIG, "LOCAL_BUCKET", str(tmp_path))
        shared = {"path": "a.bin", "sha256": DIGEST_A, "size": 4}
        own = {"path": "own.bin", "sha256": DIGEST_B, "size": 7}
        store = _store(tmp_path, [shared])
        _publish(store, CID_B, [own])
        status = self._status(
            store,
            [
                _local(str(tmp_path / "a.bin"), DIGEST_A, 4),
                _local(str(tmp_path / "own.bin"), DIGEST_B, 7),
                _local(str(tmp_path / "new.bin"), DIGEST_A, 4),
            ],
            connected_provider=lambda: 2,
            send_only_provider=lambda: {CID_B},
        )

        status.run_now()

        status.stop()
        store.close()
        devices = {
            payload["peer_cid"]: (payload["receives"], payload["pending_there"])
            for name, payload in recorder.events
            if name == "device_status"
        }
        assert devices == {CID_A: (True, 2), CID_B: (False, 0)}
        coverage = {
            Path(payload["file"]).name: (payload["holders"], payload["devices"])
            for name, payload in recorder.events
            if name == "file_status"
        }
        assert coverage == {"a.bin": (1, 1), "own.bin": (1, 2), "new.bin": (0, 1)}

    def test_a_device_without_a_published_inventory_blocks_the_verdict(
        self, tmp_path, recorder, monkeypatch
    ):
        """Two connected, one published: waiting with both counts, no verdict."""
        monkeypatch.setitem(CONFIG, "LOCAL_BUCKET", str(tmp_path))
        store = _store(tmp_path, [{"path": "a.bin", "sha256": DIGEST_A, "size": 4}])
        store.begin_session(CID_B, serve_slots=2)  # connected, snapshot still staging
        status = self._status(
            store,
            [_local(str(tmp_path / "a.bin"), DIGEST_A, 4)],
            connected_provider=lambda: 2,
        )

        status.run_now()

        status.stop()
        store.close()
        assert recorder.names() == ["comparison_start", "device_status", "comparison_end"]
        payload = recorder.events[2][1]
        assert payload["outcome"] == "awaiting_inventory"
        assert (payload["published"], payload["expected"]) == (1, 2)

    def test_the_local_listing_is_reused_between_passes(self, tmp_path, recorder, monkeypatch):
        monkeypatch.setitem(CONFIG, "LOCAL_BUCKET", str(tmp_path))
        store = _store(tmp_path, [{"path": "a.bin", "sha256": DIGEST_A, "size": 4}])
        calls: list[int] = []

        def _local_provider() -> list[dict]:
            calls.append(1)
            return [_local(str(tmp_path / "a.bin"), DIGEST_A, 4)]

        status = MasterSyncStatus(
            lambda: store, LOG, local_provider=_local_provider, min_interval_s=0.0
        )

        status.run_now()
        status.run_now()

        status.stop()
        store.close()
        assert len(calls) == 1

    def test_a_change_reported_during_the_scan_is_not_cached(self, tmp_path, recorder, monkeypatch):
        """A listing computed across a change must not answer the next pass.

        The served-share hook drops the cache from the watchdog thread, i.e.
        while the worker may be walking the share. The scan's own write must not
        put that pre-change listing back: the pass the change requested would
        reuse it, and with nothing else changing on the share nothing later
        would correct its verdict.
        """
        monkeypatch.setitem(CONFIG, "LOCAL_BUCKET", str(tmp_path))
        store = _store(tmp_path, [{"path": "a.bin", "sha256": DIGEST_A, "size": 4}])
        listings = [[], [_local(str(tmp_path / "a.bin"), DIGEST_A, 4)]]
        calls: list[int] = []
        status: MasterSyncStatus

        def _local_provider() -> list[dict]:
            calls.append(1)
            if len(calls) == 1:
                # The watcher reports the new file while this scan runs: the
                # walk below has already read the directory without it.
                status.invalidate_local()
            return list(listings[len(calls) - 1])

        status = MasterSyncStatus(
            lambda: store,
            LOG,
            local_provider=_local_provider,
            min_interval_s=0.0,
            local_cache_ttl_s=60.0,
        )

        status.run_now()  # the scan raced the change
        status.run_now()  # the pass that change requested

        status.stop()
        store.close()
        # The raced pass answers from the pre-change walk, the one the change
        # requested rescans and settles the verdict.
        assert len(calls) == 2
        assert recorder.states()[-1] == ("synced", str(tmp_path / "a.bin"))

    def test_request_runs_a_pass_in_the_background(self, tmp_path, recorder, monkeypatch):
        monkeypatch.setitem(CONFIG, "LOCAL_BUCKET", str(tmp_path))
        store = _store(tmp_path, [{"path": "a.bin", "sha256": DIGEST_A, "size": 4}])
        status = self._status(store, [_local(str(tmp_path / "a.bin"), DIGEST_A, 4)])
        done = threading.Event()
        real_run = status.run_now

        def _run() -> None:
            real_run()
            done.set()

        monkeypatch.setattr(status, "run_now", _run)

        status.request()

        assert done.wait(timeout=5.0) is True
        status.stop()
        store.close()
        assert recorder.states() == [("synced", str(tmp_path / "a.bin"))]

    def test_the_safety_net_pass_repeats_without_a_change(self, tmp_path, recorder, monkeypatch):
        """A lost event cannot freeze the verdict: the pass re-runs on its own.

        The serving role classifies on change (an inventory frame or a local
        change) and on the safety-net interval, so an event lost on the way is
        recovered by the next wake instead of leaving the front-end on a stale
        verdict.
        """
        monkeypatch.setitem(CONFIG, "LOCAL_BUCKET", str(tmp_path))
        store = _store(tmp_path, [{"path": "a.bin", "sha256": DIGEST_A, "size": 4}])
        passes: list[int] = []
        repeated = threading.Event()
        status = MasterSyncStatus(
            lambda: store,
            LOG,
            local_provider=lambda: [],
            min_interval_s=0.0,
            interval_s=0.05,
        )
        real_run = status.run_now

        def _run() -> None:
            passes.append(1)
            real_run()
            if len(passes) >= 2:
                repeated.set()

        monkeypatch.setattr(status, "run_now", _run)

        status.request()  # one pass; nothing else asks for another

        assert repeated.wait(timeout=5.0) is True
        status.stop()
        store.close()
        assert len(passes) >= 2

    def test_no_safety_net_pass_without_a_published_inventory(
        self, tmp_path, recorder, monkeypatch
    ):
        """The safety-net wake is skipped while nobody published an inventory."""
        monkeypatch.setitem(CONFIG, "LOCAL_BUCKET", str(tmp_path))
        store = _store(tmp_path, None)  # opened a session, never published
        passes: list[int] = []
        status = MasterSyncStatus(
            lambda: store,
            LOG,
            local_provider=lambda: [],
            min_interval_s=0.0,
            interval_s=0.05,
        )
        real_run = status.run_now

        def _run() -> None:
            passes.append(1)
            real_run()

        monkeypatch.setattr(status, "run_now", _run)

        status.request()
        time.sleep(0.4)  # several safety-net wakes
        status.stop()
        store.close()
        assert len(passes) == 1

    def test_stop_ends_the_worker(self, tmp_path, recorder, monkeypatch):
        monkeypatch.setitem(CONFIG, "LOCAL_BUCKET", str(tmp_path))
        store = _store(tmp_path, None, session=False)
        status = self._status(store, [])

        status.request()
        time.sleep(0.05)
        status.stop()
        before = len(recorder.events)
        status.request()  # a request after stop must stay inert
        time.sleep(0.05)

        store.close()
        assert len(recorder.events) == before
        assert not any(
            t.name == "hsync-master-status" and t.is_alive() for t in threading.enumerate()
        )

    def test_stop_reports_a_pass_that_outlives_the_timeout(self, monkeypatch):
        """A role transition needs the truth, not a dropped worker handle.

        The pass that is still running after the timeout may emit its end marker
        later; the caller must not proceed as though the burst had ended.
        """
        status = MasterSyncStatus(
            lambda: None,
            logging.getLogger("test-master-status"),
            min_interval_s=0,
            interval_s=0,
        )
        started = threading.Event()
        release = threading.Event()

        def _run_now() -> None:
            started.set()
            release.wait()

        monkeypatch.setattr(status, "run_now", _run_now)
        status.request()
        assert started.wait(2)
        try:
            assert status.stop(timeout=0.05) is False
        finally:
            release.set()
        assert status.stop(timeout=2) is True

    def test_run_now_does_not_open_a_pass_after_stop(self, tmp_path, recorder, monkeypatch):
        """A retirement request wins over a pass that has not opened yet."""
        monkeypatch.setitem(CONFIG, "LOCAL_BUCKET", str(tmp_path))
        store = _store(tmp_path, None, session=False)
        status = self._status(store, [])
        status.stop()
        before = len(recorder.events)

        status.run_now()

        store.close()
        assert len(recorder.events) == before


class TestEmptyDirectoryStates:
    """An empty directory is classified under its own path, not as its sentinel."""

    @staticmethod
    def _status(store, local_files: list[dict]) -> MasterSyncStatus:
        return MasterSyncStatus(
            lambda: store,
            LOG,
            local_provider=lambda: list(local_files),
            min_interval_s=0.0,
            local_cache_ttl_s=60.0,
        )

    def test_a_synced_empty_directory(self, tmp_path, recorder, monkeypatch):
        monkeypatch.setitem(CONFIG, "LOCAL_BUCKET", str(tmp_path))
        sentinel = str(tmp_path / "empty" / ".hsynckeep")
        store = _store(tmp_path, [{"path": "empty/.hsynckeep", "sha256": DIGEST_A, "size": 0}])
        status = self._status(store, [_local(sentinel, DIGEST_A, 0)])

        status.run_now()

        status.stop()
        store.close()
        dirs = [payload for name, payload in recorder.events if name == "dir_status"]
        assert [(row["path"], row["state"]) for row in dirs] == [("empty", "synced")]
        # The sentinel never becomes a file row, so it never enters the counts.
        assert recorder.states() == []

    def test_a_peer_only_empty_directory(self, tmp_path, recorder, monkeypatch):
        monkeypatch.setitem(CONFIG, "LOCAL_BUCKET", str(tmp_path))
        store = _store(tmp_path, [{"path": "empty/.hsynckeep", "sha256": DIGEST_A, "size": 0}])
        status = self._status(store, [])

        status.run_now()

        status.stop()
        store.close()
        dirs = [payload for name, payload in recorder.events if name == "dir_status"]
        assert [(row["path"], row["state"]) for row in dirs] == [("empty", "to_download")]

    def test_an_upload_only_master_reports_a_peer_only_directory_as_not_applied(
        self, tmp_path, recorder, monkeypatch
    ):
        """Regression: the upload-only master never pulls it, so it stayed "to sync"."""
        monkeypatch.setitem(CONFIG, "LOCAL_BUCKET", str(tmp_path))
        monkeypatch.setitem(CONFIG, "SYNC_DIRECTION", "upload-only")
        store = _store(tmp_path, [{"path": "empty/.hsynckeep", "sha256": DIGEST_A, "size": 0}])
        status = self._status(store, [])

        status.run_now()

        status.stop()
        store.close()
        dirs = [payload for name, payload in recorder.events if name == "dir_status"]
        assert [(row["path"], row["state"]) for row in dirs] == [("empty", "to_download_blocked")]

    def test_a_local_only_empty_directory(self, tmp_path, recorder, monkeypatch):
        monkeypatch.setitem(CONFIG, "LOCAL_BUCKET", str(tmp_path))
        sentinel = str(tmp_path / "empty" / ".hsynckeep")
        store = _store(tmp_path, [])
        status = self._status(store, [_local(sentinel, DIGEST_A, 0)])

        status.run_now()

        status.stop()
        store.close()
        dirs = [payload for name, payload in recorder.events if name == "dir_status"]
        assert [(row["path"], row["state"]) for row in dirs] == [("empty", "to_upload")]
