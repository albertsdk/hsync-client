# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""Black-box: an applied cycle lists its transfer queue before the first byte.

``--events-json-fd`` must carry the plan of a sync cycle that no preview covered
(here, the slave's initial sync), so a GUI renders every pending row at plan time
instead of one by one at the first ``progress`` sample. This suite drives the
real wire (two live clients over loopback mDNS) and asserts what a GUI would
read.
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


class TestSyncPlanQueue:
    """The slave's initial sync announces its queue before it transfers."""

    def test_plan_precedes_the_first_progress(
        self, p2p_bucket, p2p_master_dir, p2p_slave_dir, tmp_path
    ):
        content = (b"master-to-slave-" * 200_000)[: 3 * 1024 * 1024]
        (Path(p2p_master_dir) / "served.bin").write_bytes(content)

        master_events_path = str(tmp_path / "master-events.jsonl")
        slave_events_path = str(tmp_path / "slave-events.jsonl")
        master = _p2p_start(
            p2p_master_dir,
            p2p_bucket,
            prefer_master=True,
            events_path=master_events_path,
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
                assert _wait_for_file(str(Path(p2p_slave_dir) / "served.bin"), timeout=60)
                assert _wait_until(
                    lambda: any(
                        e.get("event") == "progress" and e.get("file", "").endswith("served.bin")
                        for e in _events(slave_events_path)
                    )
                ), f"missing progress: {_events(slave_events_path)[-5:]}"
            finally:
                _terminate(slave)

            events = _events(slave_events_path)
            start = next(i for i, e in enumerate(events) if e.get("event") == "sync_plan_start")
            end = next(i for i, e in enumerate(events) if e.get("event") == "sync_plan_end")
            queued = next(
                i
                for i, e in enumerate(events)
                if e.get("event") == "file_status"
                and e.get("state") == "to_download"
                and e.get("file", "").endswith("served.bin")
            )
            first_progress = next(
                i
                for i, e in enumerate(events)
                if e.get("event") == "progress" and e.get("file", "").endswith("served.bin")
            )

            assert start < queued < end < first_progress, (
                events[start],
                events[queued],
                events[end],
                events[first_progress],
            )
        finally:
            _terminate(master)
