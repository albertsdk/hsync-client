# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""An invalid ``HSYNC_*`` value is reported by name, without any secret."""

import os
import subprocess
import sys
import traceback

import pytest
from pydantic import ValidationError

from hsync_client.config.model import EnvSettings

API_KEY = "Zq7KEYxxabcdefghijklmnopqrstuvwxyz0123456789"
PASSPHRASE = "Wv8PASSxx-long-enough-9182"
# Every mark spans a non-digit: a purely numeric fragment ("182") also occurs
# in benign output (log PID "[7182]", timestamps) and would flake the checks.
SECRET_MARKS = (API_KEY[:4], PASSPHRASE[:4], API_KEY[-14:], PASSPHRASE[-6:])

RELATION = {"HSYNC_PEER_TIMEOUT": "5", "HSYNC_HEARTBEAT_INTERVAL": "5"}
WRONG_TYPE = {"HSYNC_HTTP_TIMEOUT": "abc"}


def _assert_no_secret(text: str) -> None:
    assert [mark for mark in SECRET_MARKS if mark in text] == []


def test_a_secret_mark_is_never_purely_numeric():
    """A purely numeric mark matches benign log output too: the prefix embeds
    the PID ("[7182]") and a timestamp ("...22.182Z"), which flaked the CLI
    checks on CI."""
    assert not any(mark.isdigit() for mark in SECRET_MARKS)


@pytest.mark.parametrize(
    "secret", [{"HSYNC_API_KEY": API_KEY}, {"HSYNC_P2P_PASSPHRASE": PASSPHRASE}]
)
def test_the_validation_error_hides_the_secrets(monkeypatch, secret):
    for name, value in (secret | RELATION).items():
        monkeypatch.setenv(name, value)
    with pytest.raises(ValidationError) as caught:
        EnvSettings()
    _assert_no_secret("".join(traceback.format_exception(caught.value)))
    _assert_no_secret(repr(caught.value))


def _run_hsync(tmp_path, extra_env, *args) -> subprocess.CompletedProcess[str]:
    env = {key: value for key, value in os.environ.items() if not key.startswith("HSYNC_")}
    env |= {f"XDG_{kind}_HOME": str(tmp_path / kind) for kind in ("CONFIG", "DATA", "STATE")}
    env |= {"HOME": str(tmp_path), "NO_COLOR": "1"}
    env |= {"HSYNC_API_KEY": API_KEY, "HSYNC_P2P_PASSPHRASE": PASSPHRASE}
    return subprocess.run(
        [sys.executable, "-m", "hsync_client.main", *args],
        capture_output=True,
        text=True,
        env=env | extra_env,
        timeout=60,
    )


@pytest.mark.parametrize("mode", ["p2p", "server"])
@pytest.mark.parametrize(
    ("invalid", "expected"),
    [
        (RELATION, "HSYNC_PEER_TIMEOUT (5s) must be at least 2x HSYNC_HEARTBEAT_INTERVAL (5s)"),
        (WRONG_TYPE, "HSYNC_HTTP_TIMEOUT: Input should be a valid integer"),
        ({"HSYNC_STABILITY_DELAY": "-3"}, "HSYNC_STABILITY_DELAY:"),
        ({"HSYNC_RESYNC": "5"}, "0 (disabled) or between 20 and 3600"),
    ],
    ids=["relation", "type", "stability-range", "resync-range"],
)
def test_the_cli_reports_one_clean_error(tmp_path, mode, invalid, expected):
    folder = tmp_path / "sync"
    folder.mkdir()
    args = [mode, "--bucket", "b", "--path", str(folder), "--once"]
    if mode == "server":
        args += ["--server-url", "https://127.0.0.1:9"]
    result = _run_hsync(tmp_path, invalid, *args)
    output = result.stdout + result.stderr
    assert result.returncode == 1, output
    assert expected in result.stderr
    assert "Traceback" not in output
    _assert_no_secret(output)


def test_every_invalid_variable_is_named(tmp_path):
    folder = tmp_path / "sync"
    folder.mkdir()
    invalid = WRONG_TYPE | {"HSYNC_RESYNC": "xyz"}
    result = _run_hsync(tmp_path, invalid, "p2p", "--bucket", "b", "--path", str(folder), "--once")
    assert "HSYNC_HTTP_TIMEOUT:" in result.stderr
    assert "HSYNC_RESYNC:" in result.stderr


def test_an_unrelated_error_keeps_its_traceback(monkeypatch):
    from hsync_client.cli import app as cli_app

    def fail():
        raise ValueError("unrelated")

    monkeypatch.setattr(cli_app, "app", fail)
    monkeypatch.setattr(cli_app, "_install_sigterm_handler", lambda: None)
    with pytest.raises(ValueError, match="unrelated"):
        cli_app.run()
