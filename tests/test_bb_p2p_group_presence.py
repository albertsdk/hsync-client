# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""Black-box: an authoritative three-device p2p group roster.

Drives three real clients over loopback mDNS and asserts the public behavior a
front-end consumes: the master exposes every joined device, a newcomer sees the
same roster from the HTTPS presence bootstrap before its control WebSocket is
required, and a device that leaves is reported offline instead of silently
shrinking the denominator.
"""

from __future__ import annotations

import os

import pytest

from .p2p_helpers import (
    _device_id,
    _events,
    _p2p_auth_headers,
    _p2p_cid,
    _p2p_ready_path,
    _p2p_start,
    _reserve_port,
    _terminate,
    _wait_for_client_ready,
    _wait_for_text_in_stderr,
    _wait_until,
)

pytestmark = pytest.mark.skipif(
    os.environ.get("HSYNC_BB_P2P") != "1",
    reason="P2P e2e needs loopback mDNS and three live clients; set HSYNC_BB_P2P=1",
)


def _presence(events_path: str) -> list[dict]:
    return [event for event in _events(events_path) if event.get("event") == "group_presence"]


def _roster(event: dict) -> list[dict]:
    presence = event.get("presence")
    devices = presence.get("devices") if isinstance(presence, dict) else None
    return [device for device in devices or [] if isinstance(device, dict)]


def _has_device(event: dict, cid: str, *, connection: str) -> bool:
    return any(
        device.get("cid") == cid and device.get("connection") == connection
        for device in _roster(event)
    )


def _device(event: dict, cid: str) -> dict | None:
    return next((device for device in _roster(event) if device.get("cid") == cid), None)


def _device_field(event: dict, cid: str, field: str):
    device = _device(event, cid)
    return device.get(field) if isinstance(device, dict) else None


def _wait_for_presence(events_path: str, predicate, *, timeout: float = 60.0) -> bool:
    return _wait_until(
        lambda: any(predicate(event) for event in _presence(events_path)),
        timeout=timeout,
    )


def _three_connected(cids: set[str]):
    def predicate(event: dict) -> bool:
        devices = _roster(event)
        return (
            len(devices) == 3
            and {device.get("cid") for device in devices} == cids
            and all(device.get("connection") == "connected" for device in devices)
        )

    return predicate


def _wait_device_id(proc) -> str:
    assert _wait_until(lambda: _device_id(proc) is not None, timeout=30), "device ID was not logged"
    cid = _device_id(proc)
    assert cid
    return cid


class TestThreeDevicePresence:
    def test_master_and_newcomer_converge_and_a_leaver_is_offline(self, tmp_path):
        bucket = f"lan-bb-{os.urandom(5).hex()}"
        master_dir = tmp_path / "master"
        idle_dir = tmp_path / "idle"
        newcomer_dir = tmp_path / "newcomer"
        for directory in (master_dir, idle_dir, newcomer_dir):
            directory.mkdir()

        master_events = str(tmp_path / "master-events.jsonl")
        idle_events = str(tmp_path / "idle-events.jsonl")
        newcomer_events = str(tmp_path / "newcomer-events.jsonl")

        master = _p2p_start(
            str(master_dir),
            bucket,
            prefer_master=True,
            events_path=master_events,
        )
        idle = None
        newcomer = None
        try:
            idle = _p2p_start(
                str(idle_dir),
                bucket,
                never_master=True,
                events_path=idle_events,
            )
            assert _wait_for_text_in_stderr(master, "MASTER", timeout=60), (
                "master did not win the election"
            )
            idle_cid = _wait_device_id(idle)
            master_cid = _wait_device_id(master)

            # Two devices are connected before the newcomer exists.
            assert _wait_until(
                lambda: any(
                    len(_roster(event)) == 2
                    and {device.get("cid") for device in _roster(event)} == {master_cid, idle_cid}
                    for event in _presence(master_events)
                ),
                timeout=60,
            ), "the master never reported the two existing devices"

            # A sizeable file keeps the newcomer's initial sync in flight long
            # enough for the HTTPS bootstrap poll to be observable.
            (master_dir / "large.bin").write_bytes(b"presence-bb" * 800_000)

            newcomer = _p2p_start(
                str(newcomer_dir),
                bucket,
                never_master=True,
                events_path=newcomer_events,
            )
            newcomer_cid = _wait_device_id(newcomer)
            expected = {master_cid, idle_cid, newcomer_cid}

            # Both the master and the newcomer converge on the same three-device
            # roster. The newcomer's bootstrap runs over HTTPS before its
            # steady-state control WebSocket is required.
            assert _wait_for_presence(master_events, _three_connected(expected)), (
                "master did not report three connected devices"
            )
            assert _wait_for_presence(newcomer_events, _three_connected(expected)), (
                "newcomer did not receive the authoritative three-device roster"
            )
            assert _wait_for_presence(idle_events, _three_connected(expected)), (
                "idle device did not receive the authoritative roster"
            )

            # The newcomer is itself in the roster.
            assert any(
                _has_device(event, newcomer_cid, connection="connected")
                for event in _presence(newcomer_events)
            )

            converged = next(
                event for event in _presence(master_events) if _three_connected(expected)(event)
            )

            # Local identity travels in the event envelope, not the snapshot, so
            # each front-end can mark "this device" without trusting the wire.
            assert converged.get("self_cid") == master_cid
            newcomer_converged = next(
                event for event in _presence(newcomer_events) if _three_connected(expected)(event)
            )
            assert newcomer_converged.get("self_cid") == newcomer_cid
            idle_converged = next(
                event for event in _presence(idle_events) if _three_connected(expected)(event)
            )
            assert idle_converged.get("self_cid") == idle_cid

            # Every observer sees one serving authority, present exactly once,
            # and a roster with unique identities.
            for event in (converged, newcomer_converged, idle_converged):
                presence = event["presence"]
                assert presence["authority_cid"] == master_cid
                cids = [device["cid"] for device in presence["devices"]]
                assert cids.count(master_cid) == 1
                assert len(cids) == len(set(cids))

            # A device that pulled the large file is reported indexing, then
            # publishing, then transferring, then converged — the full picture a
            # front-end needs, all sourced from the master's authoritative roster.
            assert _wait_for_presence(
                master_events,
                lambda event: _device_field(event, newcomer_cid, "inventory") == "published",
                timeout=60,
            ), "the master never recorded the newcomer's committed inventory"
            # A peer that pulled a file across the group is reported transferring
            # while the master serves it — even when the bytes travel peer-to-peer
            # and the master only seeds the intermediate device. The exact peer is
            # topology-dependent, so assert the axis, not one identity.
            assert any(
                device.get("activity") == "transferring"
                for event in _presence(master_events)
                for device in _roster(event)
            ), "the master never reported any peer as transferring"
            assert _wait_for_presence(
                master_events,
                lambda event: isinstance(_device_field(event, newcomer_cid, "backlog"), dict),
                timeout=60,
            ), "a completed pass did not publish the newcomer's per-device backlog"

            # A leaver is explicit offline, not a silently smaller group.
            _terminate(idle)
            idle = None
            assert _wait_for_presence(
                master_events,
                lambda event: (
                    len(_roster(event)) == 3 and _has_device(event, idle_cid, connection="offline")
                ),
                timeout=60,
            ), "a disconnected device must remain in the roster as offline"
        finally:
            if newcomer is not None:
                _terminate(newcomer)
            if idle is not None:
                _terminate(idle)
            _terminate(master)


class TestPresenceBootstrap:
    def test_https_bootstrap_issues_a_session_and_lists_the_requester(self, tmp_path):
        import requests

        bucket = f"lan-bb-{os.urandom(5).hex()}"
        master_dir = tmp_path / "master"
        idle_dir = tmp_path / "idle"
        master_dir.mkdir()
        idle_dir.mkdir()
        port = _reserve_port()
        events = str(tmp_path / "master-events.jsonl")

        master = _p2p_start(
            str(master_dir),
            bucket,
            prefer_master=True,
            p2p_listen_port=port,
            events_path=events,
        )
        idle = None
        try:
            idle = _p2p_start(str(idle_dir), bucket, never_master=True)
            assert _wait_for_text_in_stderr(master, "MASTER", timeout=60)
            assert _wait_for_client_ready(master, _p2p_ready_path(str(master_dir)), timeout=60)

            requester = _p2p_cid("presence")
            origin = f"https://127.0.0.1:{port}"
            base = f"{origin}/api/v1/presence"
            requester_auth = _p2p_auth_headers(origin, requester, bucket)
            first = requests.get(
                base,
                params={
                    "cid": requester,
                    "label": "Office NAS",
                    "protocol_version": "p2p/3",
                    "publishes_index": "1",
                },
                headers=requester_auth,
                timeout=30,
                verify=False,
            )
            assert first.status_code == 200, first.text
            body = first.json()
            assert body["protocol_version"] == "p2p/3"
            token = body["session_token"]
            assert isinstance(token, str) and token
            devices = body["presence"]["devices"]
            assert any(
                device["cid"] == requester
                and device["label"] == "Office NAS"
                and device["connection"] == "connected"
                and device["inventory"] == "pending"
                for device in devices
            ), devices

            unnamed = requests.get(
                base,
                params={"cid": requester, "protocol_version": "p2p/3", "token": token},
                headers=requester_auth,
                timeout=30,
                verify=False,
            )
            assert unnamed.status_code == 400, unnamed.text

            resumed = requests.get(
                base,
                params={
                    "cid": requester,
                    "label": "Office NAS",
                    "protocol_version": "p2p/3",
                    "publishes_index": "1",
                    "token": token,
                },
                headers=requester_auth,
                timeout=30,
                verify=False,
            )
            assert resumed.status_code == 200, resumed.text

            intruder = _p2p_cid("intruder")
            intruder_auth = _p2p_auth_headers(origin, intruder, bucket)
            rejected = requests.get(
                base,
                params={
                    "cid": intruder,
                    "label": "Office NAS",
                    "protocol_version": "p2p/3",
                    "publishes_index": "1",
                    "token": "not-a-token",
                },
                headers=intruder_auth,
                timeout=30,
                verify=False,
            )
            assert rejected.status_code == 403, rejected.text
            # A rejected request must not add the claimed CID to the roster.
            after = requests.get(
                base,
                params={
                    "cid": requester,
                    "label": "Office NAS",
                    "protocol_version": "p2p/3",
                    "publishes_index": "1",
                    "token": token,
                },
                headers=requester_auth,
                timeout=30,
                verify=False,
            )
            assert after.status_code == 200, after.text
            assert all(device["cid"] != intruder for device in after.json()["presence"]["devices"])
        finally:
            if idle is not None:
                _terminate(idle)
            _terminate(master)
