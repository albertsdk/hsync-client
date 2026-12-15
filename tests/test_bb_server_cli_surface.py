# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""Black-box tests for the client CLI surface.

Drives the public Typer entry point only (help/version/argument parsing and the
offline contract commands: ``--capabilities-json``, ``derive-group-key``,
``trust``, ``state reset``, ``--env-file``). No internal modules are imported
or mocked.

Requires HSYNC_BB_SERVER=1 to run.
"""

import json
import os

import pytest
from typer.testing import CliRunner

from hsync_client.cli.app import app


def _combined(result) -> str:
    """Return a CliRunner result's stdout+stderr (Click 8.2+ splits the streams)."""
    return result.output + (getattr(result, "stderr", "") or "")


def _first_group_key(text: str) -> str | None:
    """Return the first 64-hex line of *text*, or ``None``."""
    for line in text.splitlines():
        line = line.strip()
        if len(line) == 64 and all(c in "0123456789abcdef" for c in line):
            return line
    return None


_BB_SERVER_ENABLED = os.environ.get("HSYNC_BB_SERVER") == "1"
_BB_SERVER_REASON = "Black-box server-mode tests require HSYNC_BB_SERVER=1"

pytestmark = pytest.mark.skipif(not _BB_SERVER_ENABLED, reason=_BB_SERVER_REASON)

runner = CliRunner()


class TestCliSurface:
    def test_help_shows_description(self):
        # Given the CLI
        # When invoking --help
        result = runner.invoke(app, ["--help"])

        # Then the description is shown and the command succeeds
        assert result.exit_code == 0
        assert "HTTP-based file synchronization client" in result.output

    def test_version_option(self):
        # Given the CLI
        # When invoking --version
        result = runner.invoke(app, ["--version"])

        # Then the version is shown
        assert result.exit_code == 0
        assert "hsync" in result.output

    def test_missing_bucket_argument_errors(self):
        # Given no bucket argument
        # When invoking with no args
        result = runner.invoke(app, ["server"])

        # Then the CLI errors
        assert result.exit_code != 0
        assert "bucket" in result.output.lower() or "missing" in result.output.lower()

    def test_invalid_bucket_name_rejected(self):
        # Given a bucket name with forbidden characters
        # When invoking
        result = runner.invoke(
            app, ["server", "-b", "bucket.name", "--server-url", "test.example.com"]
        )

        # Then the CLI rejects it
        assert result.exit_code != 0

    def test_bucket_with_hyphens_and_underscores_accepted(self):
        # Given a valid bucket name and a valid full URL
        # When invoking with a plain-HTTP URL (the only scheme the CLI refuses)
        result = runner.invoke(
            app,
            [
                "server",
                "-b",
                "valid-bucket_name",
                "--server-url",
                "http://server.example.com",
                "--allow-deletions",
            ],
        )

        # Then the bucket name parses (no bucket validation error) and the
        # rejected value is the scheme, not the bucket
        assert result.exit_code != 0
        assert "must be alphanumeric" not in result.output
        assert "https" in result.output.lower()

    def test_plain_http_url_rejected(self):
        # Given a http:// URL (server mode is HTTPS-only)
        # When invoking
        result = runner.invoke(
            app, ["server", "-b", "demo", "--server-url", "http://server.example.com"]
        )

        # Then the CLI reports a usage error and no sync starts
        assert result.exit_code != 0
        assert "https" in result.output.lower()

    def test_missing_server_url_fails_fast(self):
        # Given no --server-url and no HSYNC_SERVER_URL
        # When invoking
        result = runner.invoke(app, ["server", "-b", "demo"])

        # Then the CLI reports a usage error and no sync starts
        assert result.exit_code != 0
        assert "sync-server url" in result.output.lower()

    def test_capabilities_json_outputs_valid_json(self):
        """--capabilities-json produces valid JSON with expected keys."""
        import json

        result = runner.invoke(app, ["--capabilities-json"])
        assert result.exit_code == 0
        data = json.loads(result.output)
        assert "app_version" in data
        assert "cli_options" in data

    def test_version_is_eager_global_option(self):
        """--version is a global parent option: it exits 0 before the subcommand
        (and its required options) is parsed."""
        result = runner.invoke(app, ["--version", "server"])
        assert result.exit_code == 0
        # The eager parent callback prints and exits before subcommand dispatch,
        # so the required -b/--bucket of ``server`` is never demanded.
        assert "hsync" in result.output
        assert "Missing option" not in result.output


class TestDeriveGroupKey:
    """``hsync derive-group-key``: a deterministic 64-hex key from the passphrase."""

    _STRONG = "correct horse battery staple"

    def test_prints_a_deterministic_64_hex_key(self):
        # Given a strong shared password typed at the hidden prompt
        # When the group key is derived twice
        first = runner.invoke(app, ["derive-group-key"], input=self._STRONG + "\n")
        second = runner.invoke(app, ["derive-group-key"], input=self._STRONG + "\n")

        # Then both runs succeed and print the same 64-hex key
        assert first.exit_code == 0, _combined(first)
        assert second.exit_code == 0, _combined(second)
        key = _first_group_key(first.output)
        assert key is not None, _combined(first)
        assert key == _first_group_key(second.output)

    def test_a_weak_password_is_refused(self):
        # Given a weak shared password
        # When deriving the group key
        result = runner.invoke(app, ["derive-group-key"], input="short\n")

        # Then the command fails citing the minimum-length rule
        assert result.exit_code == 1
        assert "at least 12 characters" in _combined(result)


class TestTrustServer:
    """``hsync trust server``: the sync-server known-hosts store (SSH-style)."""

    @pytest.fixture
    def trust_file(self, tmp_path, monkeypatch):
        path = tmp_path / "server_known_hosts.json"
        monkeypatch.setenv("HSYNC_SERVER_TRUST_FILE", str(path))
        return path

    def test_an_empty_store_reports_nothing_pinned(self, trust_file):
        # Given an empty sync-server trust store
        # When listing it
        result = runner.invoke(app, ["trust", "server", "list"])

        # Then there is nothing pinned
        assert result.exit_code == 0, _combined(result)
        assert "No servers are trusted yet." in _combined(result)

    def test_pin_show_and_forget_round_trip(self, trust_file):
        # Given a well-formed sha256 fingerprint
        fingerprint = "ab" * 32

        # When pinning it for a host:port
        added = runner.invoke(app, ["trust", "server", "add", "srv.example.com:9753", fingerprint])

        # Then it is persisted, listed as JSON, shown, and forgot on request
        assert added.exit_code == 0, _combined(added)
        assert trust_file.exists()
        listed = runner.invoke(app, ["trust", "server", "list", "--json"])
        [entry] = json.loads(listed.output)
        assert (entry["host"], entry["fingerprint"]) == ("srv.example.com", fingerprint)
        shown = runner.invoke(app, ["trust", "server", "show", "srv.example.com:9753"])
        assert fingerprint in _combined(shown)
        removed = runner.invoke(app, ["trust", "server", "remove", "srv.example.com:9753"])
        assert removed.exit_code == 0, _combined(removed)
        assert "Removed" in _combined(removed)

    def test_an_invalid_fingerprint_is_refused(self, trust_file):
        # Given a malformed fingerprint
        # When pinning it
        result = runner.invoke(app, ["trust", "server", "add", "srv.example.com", "not-a-hex"])

        # Then the command refuses and writes nothing
        assert result.exit_code == 1
        assert not trust_file.exists()

    def test_showing_an_unknown_server_exits_nonzero(self, trust_file):
        # Given an empty store
        # When showing a server that was never pinned
        result = runner.invoke(app, ["trust", "server", "show", "absent.example.com"])

        # Then the command fails and says it is not pinned
        assert result.exit_code == 1
        assert "not in the known-hosts store" in _combined(result)


class TestStateReset:
    """``hsync state reset``: forget one folder's local sync state."""

    def test_an_untracked_folder_reports_nothing_to_reset(self, tmp_path, monkeypatch):
        # Given a real directory that hsync never synced
        monkeypatch.setenv("HSYNC_STATE_DIR", str(tmp_path / "state"))
        folder = tmp_path / "shared"
        folder.mkdir()

        # When resetting its sync state
        result = runner.invoke(app, ["state", "reset", "--folder", str(folder), "--json"])

        # Then the command succeeds and reports no state was found
        assert result.exit_code == 0, _combined(result)
        assert json.loads(result.output)["found"] is False

    def test_a_non_directory_is_refused(self, tmp_path, monkeypatch):
        # Given a path that is not a directory
        monkeypatch.setenv("HSYNC_STATE_DIR", str(tmp_path / "state"))
        absent = tmp_path / "absent"

        # When resetting it
        result = runner.invoke(app, ["state", "reset", "--folder", str(absent)])

        # Then the command refuses with a fatal exit
        assert result.exit_code != 0
        assert "Not a directory" in _combined(result)


class TestEnvFile:
    """``--env-file``: variables loaded before option resolution."""

    def test_a_missing_env_file_fails_fast(self, tmp_path):
        # Given a path to a non-existent environment file
        absent = tmp_path / "absent.env"

        # When the server command is asked to load it
        result = runner.invoke(app, ["server", "-b", "demo", "--env-file", str(absent)])

        # Then the command fails before any sync, naming the file
        assert result.exit_code != 0
        assert "not found" in _combined(result).lower()

    def test_a_loaded_env_file_supplies_the_server_url(self, tmp_path):
        # Given an env file that provides the server URL
        env = tmp_path / "run.env"
        env.write_text("HSYNC_SERVER_URL=https://from-file.example.com\n", encoding="utf-8")

        # And a baseline: with no URL at all the CLI demands one (usage error)
        baseline = runner.invoke(app, ["server", "-b", "demo"])
        assert "Missing sync-server URL" in _combined(baseline)

        # When the server command runs with only --env-file (no --server-url), the
        # deliberately invalid --server-fingerprint fails *after* URL resolution
        result = runner.invoke(
            app,
            ["server", "-b", "demo", "--env-file", str(env), "--server-fingerprint", "notafp"],
        )

        # Then the missing-URL usage error is gone (the URL came from the file)
        # and the run stopped at the later fingerprint validation instead
        assert "Missing sync-server URL" not in _combined(result)
        assert "server-fingerprint" in _combined(result)
