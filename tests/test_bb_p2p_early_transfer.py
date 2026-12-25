# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""Black-box: a large file reaches the other p2p devices while it is written."""

from __future__ import annotations

from pathlib import Path

import pytest

from .early_transfer_helpers import (
    OPTIONS,
    SLOW_UPLOAD,
    assert_received,
    drop_complete_file,
    grow_and_close,
)
from .p2p_helpers import (
    _P2P_ENABLED,
    _P2P_REASON,
    _p2p_ready_path,
    _p2p_start,
    _stderr_text,
    _terminate,
    _wait_for_client_ready,
)

pytestmark = pytest.mark.skipif(not _P2P_ENABLED, reason=_P2P_REASON)


@pytest.fixture
def group(tmp_path: Path, p2p_bucket: str):
    """Start a master and two slaves; the arguments say which ones opted in."""
    processes: dict[str, object] = {}

    def start(*enabled: str, slow: str = "") -> dict[str, Path]:
        folders = {name: tmp_path / name for name in ("master", "one", "two")}
        for name, folder in folders.items():
            folder.mkdir()
            processes[name] = _p2p_start(
                str(folder),
                p2p_bucket,
                prefer_master=name == "master",
                never_master=name != "master",
                extra_args=(
                    *(OPTIONS if name in enabled else ()),
                    *(SLOW_UPLOAD if name == slow else ()),
                ),
            )
        for name, folder in folders.items():
            assert _wait_for_client_ready(processes[name], _p2p_ready_path(str(folder)), 60), (
                f"{name} is not ready:\n{_stderr_text(processes[name])[-3000:]}"
            )
        return folders

    yield start
    for process in processes.values():
        _terminate(process)


def test_a_recording_on_a_slave(group):
    folders = group("master", "one", "two")
    content = grow_and_close(folders["one"] / "film.mkv", folders["two"])
    assert_received(folders["two"], "film.mkv", content)
    assert_received(folders["master"], "film.mkv", content)


def test_a_recording_on_the_master(group):
    folders = group("master", "one", "two")
    content = grow_and_close(folders["master"] / "film.mkv", folders["one"])
    assert_received(folders["one"], "film.mkv", content)
    assert_received(folders["two"], "film.mkv", content)


def test_a_device_without_the_option_receives_it_after_the_close(group):
    folders = group("one")
    content = grow_and_close(folders["one"] / "film.mkv", folders["two"], early=False)
    assert_received(folders["two"], "film.mkv", content)


def test_a_complete_file_is_read_while_the_master_receives_it(group, tmp_path):
    folders = group("two", slow="one")  # only the reading device needs the option
    content = drop_complete_file(folders["one"], tmp_path / "ready", folders["two"])
    assert not (folders["master"] / "film.mkv").exists()
    assert_received(folders["two"], "film.mkv", content)
    assert_received(folders["master"], "film.mkv", content)
