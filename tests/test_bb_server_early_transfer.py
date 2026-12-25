# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""Black-box: a large file reaches another server-mode device while it is written."""

from __future__ import annotations

import os
from pathlib import Path

import pytest

from .conftest import _start_watch_client, _watch_client_log_tail
from .early_transfer_helpers import (
    OPTIONS,
    SLOW_UPLOAD,
    assert_received,
    drop_complete_file,
    grow_and_close,
    wait_until,
)
from .p2p_helpers import _terminate

pytestmark = pytest.mark.skipif(
    os.environ.get("HSYNC_BB_SERVER") != "1",
    reason="Black-box server-mode tests require HSYNC_BB_SERVER=1",
)


@pytest.fixture
def devices(live_server, bb_bucket, tmp_path: Path):
    """Start two devices; the first one sends slowly when asked to."""
    base_url, api_key = live_server
    processes = []

    def start(*first: str) -> list[Path]:
        folders = []
        for name, extra in (("one", first), ("two", ())):
            home = tmp_path / name
            folder = home / "local"
            folder.mkdir(parents=True)
            log = str(home / "client.log")
            # Two devices, not one that would recognise its own echo.
            env_file = home / "client.env"
            env_file.write_text(f"HSYNC_DEVICE_DIR={home / 'device'}\n", encoding="utf-8")
            processes.append(
                _start_watch_client(
                    base_url,
                    api_key,
                    bb_bucket,
                    str(folder),
                    str(home / "client.ready"),
                    str(home / "locks"),
                    None,
                    "--env-file",
                    str(env_file),
                    "--log-file",
                    log,
                    *OPTIONS,
                    *extra,
                )
            )
            folders.append(folder)
            assert wait_until(lambda log=log: "[READY]" in _watch_client_log_tail(log, 1 << 20)), (
                _watch_client_log_tail(log)
            )
        return folders

    yield start
    for process in processes:
        _terminate(process)


def test_a_recording_reaches_another_device(devices):
    one, two = devices()
    content = grow_and_close(one / "film.mkv", two)
    assert_received(two, "film.mkv", content)


def test_a_complete_file_is_read_while_the_server_receives_it(devices, tmp_path: Path):
    one, two = devices(*SLOW_UPLOAD)
    content = drop_complete_file(one, tmp_path / "ready", two)
    assert_received(two, "film.mkv", content)
