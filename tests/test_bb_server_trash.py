# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""Black-box: the ``hsync trash`` verbs a front-end drives (ADR-0056).

Only the public CLI is exercised — the JSON listing, the restore verdict, the
exit code and the refusal messages — so the suite still passes if the store is
rewritten inside. The WD OS5 package (``trash.php``) and the desktop's trash
dialog make these same calls, which is what makes this the contract they rely on.

Requires HSYNC_BB_SERVER=1 to run.
"""

import json
import os
import uuid

import pytest
from typer.testing import CliRunner

from hsync_client.cli import app

_BB_ENABLED = os.environ.get("HSYNC_BB_SERVER") == "1"
_BB_REASON = "Black-box client tests require HSYNC_BB_SERVER=1"

pytestmark = pytest.mark.skipif(not _BB_ENABLED, reason=_BB_REASON)

runner = CliRunner()


@pytest.fixture(autouse=True)
def _fresh_env_settings():
    """Drop the cached env settings around every case.

    A policy or a store root set through the environment must not leak into the
    next test: the pydantic settings object is process-wide and cached.
    """
    from hsync_client.config import get_env_settings

    get_env_settings.cache_clear()
    yield
    get_env_settings.cache_clear()


@pytest.fixture
def folder(tmp_path, monkeypatch):
    """A synced folder with its marker, plus an isolated store, as a daemon has."""
    path = tmp_path / "shared"
    path.mkdir()
    (path / ".hsyncfolder").write_text(f"{uuid.uuid4()}\n", encoding="utf-8")
    monkeypatch.setenv("HSYNC_STATE_DIR", str(tmp_path / "state"))
    monkeypatch.setenv("HSYNC_TRASH_DIR", str(tmp_path / "trash"))
    return path


def _run(*args):
    return runner.invoke(app, ["trash", *args])


class TestListAndAdd:
    def test_a_parked_file_is_listed_with_its_size(self, folder):
        # Given a file in the synced folder
        (folder / "report.txt").write_bytes(b"hello")

        # When the file is parked and the store is listed
        added = _run("add", "--folder", str(folder), "report.txt")
        listed = _run("list", "--folder", str(folder), "--json")

        # Then the add succeeds, the file is gone and its entry lists the size
        assert added.exit_code == 0, added.output
        assert not (folder / "report.txt").exists()
        [entry] = json.loads(listed.output)
        assert (entry["path"], entry["size"], entry["payload_present"]) == ("report.txt", 5, True)

    def test_a_path_outside_the_folder_is_refused(self, folder, tmp_path):
        # Given a file outside the synced folder
        outside = tmp_path / "outside.txt"
        outside.write_bytes(b"x")

        # When it is parked
        result = _run("add", "--folder", str(folder), str(outside))

        # Then the run is refused and the outside file is untouched
        assert result.exit_code == 1
        assert "not inside the folder" in result.output
        assert outside.exists()

    def test_an_empty_store_lists_nothing(self, folder):
        # When an empty store is listed
        listed = _run("list", "--folder", str(folder), "--json")

        # Then it succeeds and prints an empty list
        assert listed.exit_code == 0, listed.output
        assert json.loads(listed.output) == []


class TestRestore:
    def test_the_bytes_come_back_and_the_entry_leaves(self, folder):
        # Given a parked file
        (folder / "report.txt").write_bytes(b"hello")
        _run("add", "--folder", str(folder), "report.txt")

        # When it is restored and the store is listed
        restored = _run("restore", "--folder", str(folder), "report.txt", "--json")
        listed = _run("list", "--folder", str(folder), "--json")

        # Then the bytes return, the verdict is restored and the entry is gone
        assert restored.exit_code == 0, restored.output
        assert json.loads(restored.output)["status"] == "restored"
        assert (folder / "report.txt").read_bytes() == b"hello"
        assert json.loads(listed.output) == []

    def test_an_existing_destination_keeps_the_entry(self, folder):
        # Given a parked file and a same-named file back in the folder
        (folder / "report.txt").write_bytes(b"hello")
        _run("add", "--folder", str(folder), "report.txt")
        (folder / "report.txt").write_bytes(b"back again")

        # When a restore is attempted
        restored = _run("restore", "--folder", str(folder), "report.txt", "--json")

        # Then the destination is kept and the entry stays
        assert restored.exit_code == 1
        assert json.loads(restored.output)["status"] == "destination-exists"
        assert (folder / "report.txt").read_bytes() == b"back again"

    def test_force_replaces_the_file_and_keeps_the_previous_copy(self, folder):
        # Given a parked file and a same-named file with new content
        (folder / "report.txt").write_bytes(b"old")
        _run("add", "--folder", str(folder), "report.txt")
        (folder / "report.txt").write_bytes(b"new")

        # When the restore is forced and the store is listed
        restored = _run("restore", "--folder", str(folder), "report.txt", "--force", "--json")
        listed = _run("list", "--folder", str(folder), "--json")

        # Then the old bytes replace the file and the previous copy is parked
        assert restored.exit_code == 0, restored.output
        report = json.loads(restored.output)
        assert (report["status"], report["replaced"]) == ("restored", True)
        assert (folder / "report.txt").read_bytes() == b"old"
        [kept] = json.loads(listed.output)
        assert kept["path"] == "report.txt"

    def test_a_download_only_folder_refuses(self, folder):
        # Given a parked file in a download-only folder
        (folder / "report.txt").write_bytes(b"hello")
        _run("add", "--folder", str(folder), "report.txt")

        # When a restore is requested against the download-only direction
        restored = _run(
            "restore",
            "--folder",
            str(folder),
            "report.txt",
            "--direction",
            "download-only",
            "--json",
        )

        # Then it is refused with the download-only verdict
        assert restored.exit_code == 1
        assert json.loads(restored.output)["status"] == "download-only"

    def test_an_unknown_path_reports_no_entry(self, folder):
        # When a path with no store entry is restored
        result = _run("restore", "--folder", str(folder), "missing.txt", "--json")

        # Then it reports no-entry
        assert result.exit_code == 1
        assert json.loads(result.output)["status"] == "no-entry"

    def test_restore_all_brings_a_bulk_deletion_back(self, folder):
        # Given two files parked into the store
        for name in ("a.txt", "b.txt"):
            (folder / name).write_bytes(name.encode())
            _run("add", "--folder", str(folder), name)

        # When all entries are restored and the store is listed
        restored = _run("restore", "--folder", str(folder), "--all", "--json")
        listed = _run("list", "--folder", str(folder), "--json")

        # Then both files return and the store is empty
        assert restored.exit_code == 0, restored.output
        report = json.loads(restored.output)
        assert (report["restored"], report["problems"]) == (2, {})
        assert (folder / "a.txt").read_bytes() == b"a.txt"
        assert json.loads(listed.output) == []


class TestEmptyAndPrune:
    def test_empty_removes_the_entries_and_reports_the_bytes(self, folder):
        # Given two parked files
        (folder / "a.txt").write_bytes(b"aa")
        (folder / "b.txt").write_bytes(b"bbb")
        _run("add", "--folder", str(folder), "a.txt")
        _run("add", "--folder", str(folder), "b.txt")

        # When the store is emptied and listed
        emptied = _run("empty", "--folder", str(folder), "--yes", "--json")
        listed = _run("list", "--folder", str(folder), "--json")

        # Then it reports the freed bytes/removed count and lists nothing
        assert emptied.exit_code == 0, emptied.output
        assert json.loads(emptied.output) == {"dry_run": False, "freed": 5, "removed": 2}
        assert json.loads(listed.output) == []

    def test_prune_keeps_a_fresh_entry(self, folder):
        # Given a freshly parked file
        (folder / "report.txt").write_bytes(b"hello")
        _run("add", "--folder", str(folder), "report.txt")

        # When the store is pruned
        swept = _run("prune", "--json")

        # Then nothing expired and the fresh entry is kept
        assert swept.exit_code == 0, swept.output
        payload = json.loads(swept.output)
        assert (payload["expired"], payload["kept"]) == (0, 1)


class TestKeepPolicy:
    """A device that keeps deletions must not lose its local copy to the trash."""

    def test_add_is_refused_and_nothing_moves(self, folder, monkeypatch):
        # Given a file in a folder whose run keeps deletions
        (folder / "report.txt").write_bytes(b"hello")
        monkeypatch.setenv("HSYNC_DELETION_POLICY", "keep")

        # When it is parked
        added = _run("add", "--folder", str(folder), "report.txt")
        listed = _run("list", "--folder", str(folder), "--json")

        # Then the run is refused, the file stays and the store stays empty
        assert added.exit_code == 1
        assert "this device keeps deletions" in added.output
        assert (folder / "report.txt").read_bytes() == b"hello"
        assert json.loads(listed.output) == []

    def test_a_folder_is_not_removed_either(self, folder, monkeypatch):
        # Given a folder with a file and a run that keeps deletions
        (folder / "sub").mkdir()
        (folder / "sub" / "a.txt").write_bytes(b"a")
        monkeypatch.setenv("HSYNC_DELETION_POLICY", "keep")

        # When the folder is parked
        added = _run("add", "--folder", str(folder), "sub")

        # Then it is refused and the whole tree is untouched
        assert added.exit_code == 1
        assert (folder / "sub" / "a.txt").read_bytes() == b"a"


class TestStoreLocationGuard:
    def test_a_store_inside_the_folder_stops_the_run(self, folder, monkeypatch):
        """The store is device-local: the client refuses to start with it inside."""
        # Given the trash store set inside the synced folder
        monkeypatch.setenv("HSYNC_TRASH_DIR", str(folder / ".trash"))

        # When the client is started
        result = runner.invoke(app, ["p2p", "-b", "shared", "-p", str(folder)])

        # Then it refuses to start
        assert result.exit_code == 2
        assert "must not live inside the synced folder" in result.output

    def test_add_refuses_a_store_inside_the_folder(self, folder):
        """A verb must not turn the removal into a move inside the share."""
        # Given a file and a store pointed inside the synced folder
        (folder / "report.txt").write_bytes(b"hello")

        # When it is parked there
        added = _run(
            "add", "--folder", str(folder), "--trash-dir", str(folder / ".trash"), "report.txt"
        )

        # Then the verb refuses and nothing moved (no store either)
        assert added.exit_code == 1
        assert "is inside the synced folder" in added.output
        assert (folder / "report.txt").read_bytes() == b"hello"
        assert not (folder / ".trash").exists()

    def test_list_refuses_a_store_inside_the_folder(self, folder, monkeypatch):
        """The listing cannot present a shared tree as a device-local store."""
        # Given the store located inside the folder by the environment
        monkeypatch.setenv("HSYNC_TRASH_DIR", str(folder / ".trash"))

        # When the store is listed
        listed = _run("list", "--folder", str(folder), "--json")

        # Then the verb refuses instead of listing it
        assert listed.exit_code == 1
        assert "is inside the synced folder" in listed.output
