# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""Black-box: the serving master publishes transfer progress for its peers.

``--events-json-fd`` is the channel a GUI consumes, and when the Desktop starts
first it is the master: it only *serves* (and receives peers' pushes), so those
paths must report the same ``progress`` samples and terminal ``transfer`` events
the syncing side has always reported. This suite drives the real wire (two live
clients over loopback mDNS) and asserts what a GUI would read.
"""

from __future__ import annotations

import os
from pathlib import Path

import pytest

from .p2p_helpers import (
    _events,
    _p2p_start,
    _terminate,
    _wait_for_file,
    _wait_for_master,
    _wait_until,
)

_P2P_ENABLED = os.environ.get("HSYNC_BB_P2P") == "1"
_P2P_REASON = (
    "P2P e2e needs loopback mDNS + two live client instances; set HSYNC_BB_P2P=1 to enable"
)

pytestmark = pytest.mark.skipif(not _P2P_ENABLED, reason=_P2P_REASON)


class TestMasterProgressEvents:
    """The master's own event stream carries the transfers of both directions."""

    def test_master_reports_served_and_received_transfers(
        self, p2p_bucket, p2p_master_dir, p2p_slave_dir, tmp_path
    ):
        # Given a large file the master serves and one the slave pushes
        content = (b"master-to-slave-" * 200_000)[: 3 * 1024 * 1024]
        (Path(p2p_master_dir) / "served.bin").write_bytes(content)
        pushed = b"slave-to-master\n" * 8_192
        (Path(p2p_slave_dir) / "pushed.bin").write_bytes(pushed)

        events_path = str(tmp_path / "master-events.jsonl")
        slave_events_path = str(tmp_path / "slave-events.jsonl")
        # Given a master and a one-shot slave, each capturing its event stream
        master = _p2p_start(
            p2p_master_dir,
            p2p_bucket,
            prefer_master=True,
            events_path=events_path,
        )
        try:
            _wait_for_master(master, p2p_slave_dir, p2p_bucket)
            slave = _p2p_start(
                p2p_slave_dir,
                p2p_bucket,
                never_master=True,
                extra_args=("--once",),
                events_path=slave_events_path,
            )
            try:
                # When both transfers complete
                assert _wait_for_file(str(Path(p2p_slave_dir) / "served.bin"), timeout=60)
                assert _wait_for_file(str(Path(p2p_master_dir) / "pushed.bin"), timeout=60), (
                    "the slave's own file never reached the master"
                )
                # Then both peers report the terminal upload and download events
                # Terminal events follow the commits: wait for both before
                # asserting, so the check is not racing the response path.
                assert _wait_until(
                    lambda: (
                        {"upload", "download"}
                        <= {
                            e.get("op")
                            for e in _events(events_path)
                            if e.get("event") == "transfer"
                        }
                        and any(
                            e.get("event") == "transfer" and e.get("op") == "upload"
                            for e in _events(slave_events_path)
                        )
                    )
                ), (
                    f"missing terminal events: {_events(events_path)[-5:]} / "
                    f"{_events(slave_events_path)[-5:]}"
                )
            finally:
                _terminate(slave)

            # Then the master's own stream reports the served upload
            events = _events(events_path)
            progress = [e for e in events if e.get("event") == "progress"]
            transfers = [e for e in events if e.get("event") == "transfer"]

            served = [e for e in progress if e.get("file", "").endswith("served.bin")]
            assert served, "the master must report progress for a file it serves"
            assert all(e["op"] == "upload" for e in served)
            # The serving side always reports a determinate wire percentage; the
            # receiving slave's echo (the file scale) may supersede it once its
            # control WebSocket is up. Either way the last sample is a determinate
            # figure that never over-reports, and the terminal ``transfer`` event
            # below carries the file size that closes the row.
            last = served[-1]
            assert last["total"] > 0, served[-3:]
            assert 0 < last["transferred"] <= last["total"], served[-3:]

            served_terminal = [
                e
                for e in transfers
                if e.get("op") == "upload" and e.get("file", "").endswith("served.bin")
            ]
            assert served_terminal, "the served file must end with a transfer event"
            assert all(e["size"] == len(content) for e in served_terminal)

            # Then the master reports the download it receives from the slave
            received = [e for e in progress if e.get("file", "").endswith("pushed.bin")]
            assert received, "the master must report the upload it receives"
            assert all(e["op"] == "download" for e in received)
            assert received[-1]["transferred"] == received[-1]["total"] == len(pushed)

            received_terminal = [
                e
                for e in transfers
                if e.get("op") == "download" and e.get("file", "").endswith("pushed.bin")
            ]
            assert received_terminal, "the received file must end with a transfer event"
            assert all(e["size"] == len(pushed) for e in received_terminal)

            # The sender side must report its own upload too: the first cycle
            # runs before the control WebSocket is up, so no delivery echo
            # exists yet and the local counter is the only source of progress.
            # Then the uploading slave reports its own in-flight progress too
            slave_events = _events(slave_events_path)
            slave_progress = [
                e
                for e in slave_events
                if e.get("event") == "progress" and e.get("file", "").endswith("pushed.bin")
            ]
            assert slave_progress, (
                "the uploading peer must report in-flight progress for the first cycle"
            )
            assert all(e["op"] == "upload" for e in slave_progress)
            positions = [e["transferred"] for e in slave_progress]
            assert positions == sorted(positions)
            # A compressed upload reports its wire payload (the default config
            # enables compression); the receiver's echo would upgrade it to the
            # file scale, but the first cycle has no echo. Either way the last
            # sample is determinate and never exceeds the file.
            last_slave = slave_progress[-1]
            assert last_slave["total"] > 0
            assert 0 < last_slave["transferred"] <= last_slave["total"] <= len(pushed)
            slave_transfers = [
                e
                for e in slave_events
                if e.get("event") == "transfer" and e.get("file", "").endswith("pushed.bin")
            ]
            assert [e["op"] for e in slave_transfers] == ["upload"]
            assert [e["size"] for e in slave_transfers] == [len(pushed)]

            # The slave must be "connected" *while* it syncs, not only once its
            # control WebSocket comes up after the initial sync: the link is the
            # HTTPS data plane, and waiting for the socket left a long first
            # transfer showing "Connecting…" with no role.
            # Then the slave reports "connected" while it syncs
            status_idx = next(
                i
                for i, e in enumerate(slave_events)
                if e.get("event") == "status" and e.get("status") == "connected"
            )
            terminal_idx = next(
                i
                for i, e in enumerate(slave_events)
                if e.get("event") == "transfer" and e.get("file", "").endswith("pushed.bin")
            )
            assert status_idx < terminal_idx, (slave_events[status_idx], terminal_idx)

            # The serving side must report the same link, and for the same
            # reason: the slave has not opened its control WebSocket yet, so the
            # HTTPS requests are the only evidence the master has a peer.
            # Then the serving master reports the same connection
            master_events = _events(events_path)
            master_status_idx = next(
                i
                for i, e in enumerate(master_events)
                if e.get("event") == "status" and e.get("status") == "connected"
            )
            master_terminal_idx = next(
                i
                for i, e in enumerate(master_events)
                if e.get("event") == "transfer"
                and e.get("op") == "download"
                and e.get("file", "").endswith("pushed.bin")
            )
            assert master_status_idx < master_terminal_idx, (
                master_events[master_status_idx],
                master_terminal_idx,
            )
        finally:
            _terminate(master)
