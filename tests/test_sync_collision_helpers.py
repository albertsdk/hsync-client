"""Pure collision/case helpers behind local renames and remote planning."""

from unittest.mock import patch

import pytest

from hsync_client.sync.collisions import (
    _align_case_spelling,
    _raw_entry_relpath,
    _replace_case_only,
    _resolve_collision_groups,
)
from hsync_client.sync.paths import _RENAME_TEMP_SUFFIX
from tests.sync_owner import patch_sync


def test_a_relative_listing_path_is_kept_as_is():
    assert _raw_entry_relpath({"filepath": "sub/file.txt"}, "/bucket") == "sub/file.txt"


def test_an_absolute_inside_path_is_made_bucket_relative():
    assert _raw_entry_relpath({"filepath": "/bucket/sub/file.txt"}, "/bucket") == "sub/file.txt"


def test_an_absolute_outside_path_is_rejected():
    assert _raw_entry_relpath({"filepath": "/other/file.txt"}, "/bucket") is None


def test_a_missing_path_is_rejected():
    assert _raw_entry_relpath({}, "/bucket") is None


def test_a_different_drive_is_rejected():
    with (
        patch("hsync_client.sync.collisions.os.path.isabs", return_value=True),
        patch("hsync_client.sync.collisions.os.path.relpath", side_effect=ValueError("drive")),
    ):
        assert _raw_entry_relpath({"filepath": "D:/file.txt"}, "C:/bucket") is None


def test_a_failed_second_rename_rolls_back():
    calls: list[tuple[str, str]] = []

    def _replace(src, dst):
        calls.append((src, dst))
        if len(calls) == 2:
            raise OSError("locked")

    with patch_sync("replace_with_retry", side_effect=_replace):
        with pytest.raises(OSError):
            _replace_case_only("/b/foo.txt", "/b/Foo.txt")

    assert calls == [
        ("/b/foo.txt", f"/b/Foo.txt{_RENAME_TEMP_SUFFIX}"),
        (f"/b/Foo.txt{_RENAME_TEMP_SUFFIX}", "/b/Foo.txt"),
        (f"/b/Foo.txt{_RENAME_TEMP_SUFFIX}", "/b/foo.txt"),
    ]


def test_alignment_failure_is_reported_without_mutating_the_entry(tmp_path):
    source = tmp_path / "foo.txt"
    source.write_text("content")
    info = {"filepath": str(source), "name": "foo.txt"}

    with patch_sync(
        "_replace_case_only",
        side_effect=OSError("locked"),
    ):
        assert _align_case_spelling(str(tmp_path), info, "Foo.txt") is False

    assert info["filepath"] == str(source)


def test_one_distinct_spelling_is_not_a_collision():
    groups = {"g": [("a.txt", True), ("a.txt", False)]}

    assert _resolve_collision_groups(groups, True, "/b", {}) == ({}, set(), {}, set(), [])


def test_remote_twins_are_conflicted_not_renamed():
    groups = {"g": [("a.txt", False), ("A.txt", False)]}

    losers, conflicted, rewrites, winners, conflicts = _resolve_collision_groups(
        groups, True, "/b", {}
    )

    assert losers == {}
    assert conflicted == {"a.txt", "A.txt"}
    assert rewrites == {}
    assert winners == set()
    assert conflicts == [("A.txt", "a.txt")]


def test_a_local_alignment_is_reported_as_a_rewrite():
    groups = {"g": [("foo.txt", True), ("Foo.txt", False)]}
    info = {"filepath": "/b/foo.txt", "name": "foo.txt"}

    with patch_sync("_align_case_spelling", return_value=True) as align:
        losers, conflicted, rewrites, winners, conflicts = _resolve_collision_groups(
            groups, True, "/b", {"foo.txt": info}
        )

    align.assert_called_once()
    assert rewrites == {"foo.txt": "Foo.txt"}
    assert losers == {}
    assert conflicted == set()
    assert winners == {"Foo.txt"}
    assert conflicts == []


def test_a_local_alignment_failure_conflicts_the_whole_group():
    groups = {"g": [("foo.txt", True), ("Foo.txt", False)]}
    info = {"filepath": "/b/foo.txt", "name": "foo.txt"}

    with patch_sync("_align_case_spelling", return_value=False):
        losers, conflicted, rewrites, winners, conflicts = _resolve_collision_groups(
            groups, True, "/b", {"foo.txt": info}
        )

    assert conflicted == {"foo.txt", "Foo.txt"}
    assert conflicts == [("Foo.txt", "foo.txt")]
    assert losers == {}
    assert rewrites == {}
    assert winners == set()
