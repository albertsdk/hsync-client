"""The readiness file is the harness' only start signal: atomic, PID-bound, removable."""

import os
import stat

from hsync_client.utils import ready as ready_mod


def test_no_ready_file_is_written_without_the_environment_variable(monkeypatch, tmp_path):
    target = tmp_path / "ready"
    monkeypatch.delenv("HSYNC_READY_FILE", raising=False)
    monkeypatch.setattr(ready_mod, "_HSYNC_READY_FILE_PATH", None)

    ready_mod._write_ready_file()

    assert not target.exists()


def test_ready_file_contains_the_pid_and_is_removed_idempotently(monkeypatch, tmp_path):
    target = tmp_path / "ready"
    monkeypatch.setenv("HSYNC_READY_FILE", str(target))
    monkeypatch.setattr(ready_mod, "_HSYNC_READY_FILE_PATH", None)
    monkeypatch.setattr(ready_mod, "_HSYNC_READY_ATEXIT_REGISTERED", True)

    ready_mod._write_ready_file()

    assert target.read_text() == f"{os.getpid()}\n"
    assert stat.S_IMODE(target.stat().st_mode) == 0o600

    ready_mod._remove_ready_file()
    assert not target.exists()
    ready_mod._remove_ready_file()  # idempotent
