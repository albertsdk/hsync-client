"""The local scan answers unchanged files from the digest cache, off the pool."""

from __future__ import annotations

import hashlib
import os

from hsync_common.models.file import clear_sha256_cache

from hsync_client.sync import listings
from tests.sync_owner import patch_sync


def _scan(bucket) -> list[dict]:
    with patch_sync("CONFIG", {"LOCAL_BUCKET": str(bucket)}):
        return listings.get_files_local()


def _by_path(entries: list[dict]) -> dict[str, dict]:
    return {entry["filepath"]: entry for entry in entries}


class TestWarmScan:
    def setup_method(self) -> None:
        clear_sha256_cache()

    def teardown_method(self) -> None:
        clear_sha256_cache()

    def test_a_warm_rescan_reads_nothing_and_lists_the_same(self, tmp_path, monkeypatch):
        for i in range(12):
            (tmp_path / f"f{i}.txt").write_bytes(f"content {i}".encode())
        first = _scan(tmp_path)
        read: list[str] = []
        monkeypatch.setattr(listings, "_get_single_file_metadata", lambda path: read.append(path))

        second = _scan(tmp_path)

        assert read == []
        assert _by_path(second) == _by_path(first)

    def test_only_a_changed_file_is_read_again(self, tmp_path, monkeypatch):
        for name in ("a.txt", "b.txt", "c.txt"):
            (tmp_path / name).write_bytes(name.encode())
        _scan(tmp_path)
        changed = tmp_path / "b.txt"
        changed.write_bytes(b"a longer, different body")
        original = listings._get_single_file_metadata
        read: list[str] = []

        def _spy(path: str) -> dict | None:
            read.append(path)
            return original(path)

        monkeypatch.setattr(listings, "_get_single_file_metadata", _spy)

        entries = _by_path(_scan(tmp_path))

        assert read == [str(changed)]
        assert (
            entries[str(changed)]["sha256sum"] == hashlib.sha256(changed.read_bytes()).hexdigest()
        )
        assert set(entries) == {str(tmp_path / n) for n in ("a.txt", "b.txt", "c.txt")}

    def test_a_path_that_became_a_symlink_is_left_to_the_full_reader(self, tmp_path):
        target = tmp_path / "target.txt"
        target.write_bytes(b"x")
        link = tmp_path / "link.txt"
        os.symlink(target, link)

        assert listings._cached_file_metadata(str(link)) is None

    def test_a_path_that_vanished_after_the_walk_is_left_to_the_full_reader(self, tmp_path):
        gone = tmp_path / "gone.txt"
        gone.write_bytes(b"x")
        _scan(tmp_path)
        gone.unlink()

        assert listings._cached_file_metadata(str(gone)) is None

    def test_a_warm_entry_costs_one_lstat_and_no_stat(self, tmp_path, monkeypatch):
        path = tmp_path / "warm.txt"
        path.write_bytes(b"warm")
        _scan(tmp_path)
        calls: list[str] = []
        real_lstat, real_stat = os.lstat, os.stat
        monkeypatch.setattr(
            os, "lstat", lambda p, *a, **k: calls.append("lstat") or real_lstat(p, *a, **k)
        )
        monkeypatch.setattr(
            os, "stat", lambda p, *a, **k: calls.append("stat") or real_stat(p, *a, **k)
        )

        entry = listings._cached_file_metadata(str(path))

        assert entry is not None
        assert entry["sha256sum"] == hashlib.sha256(b"warm").hexdigest()
        assert calls == ["lstat"]
