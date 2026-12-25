# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""Black-box: an upload to the server continues after its sender was killed."""

from __future__ import annotations

import os
from pathlib import Path

import pytest

from .conftest import _start_watch_client, _watch_client_log_tail
from .early_transfer_helpers import MIB, wait_until
from .p2p_helpers import _terminate

pytestmark = pytest.mark.skipif(
    os.environ.get("HSYNC_BB_SERVER") != "1",
    reason="Black-box server-mode tests require HSYNC_BB_SERVER=1",
)


def test_a_killed_sender_continues_where_it_stopped(
    live_server, bb_bucket, bb_server_files, tmp_path: Path
):
    base_url, api_key = live_server
    folder = tmp_path / "local"
    folder.mkdir()
    (folder / "film.mkv").write_bytes(os.urandom(48 * MIB))

    def start(log: Path, *extra: str):
        return _start_watch_client(
            base_url,
            api_key,
            bb_bucket,
            str(folder),
            str(tmp_path / "client.ready"),
            str(tmp_path / "locks"),
            None,
            "--log-file",
            str(log),
            "-v",
            *extra,
        )

    # Given a slow upload whose sender dies after a few seconds
    first_log = tmp_path / "first.log"
    sender = start(first_log, "--limit-upload", "8MB")
    try:
        assert wait_until(lambda: "film.mkv" in _watch_client_log_tail(str(first_log), 1 << 20))
        assert not wait_until(lambda: sender.poll() is not None, timeout=3)
    finally:
        sender.kill()
        sender.wait(10)
    assert "film.mkv" not in bb_server_files(bb_bucket)

    # When it starts again
    second_log = tmp_path / "second.log"
    sender = start(second_log)
    try:
        # Then only the rest is sent, and the file is complete
        assert wait_until(lambda: "film.mkv" in bb_server_files(bb_bucket), 40)
        assert "[RESUME]" in _watch_client_log_tail(str(second_log), 1 << 20)
    finally:
        _terminate(sender)
