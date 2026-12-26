"""Remote helpers: tombstone download and create-only directory reconciliation."""

import errno
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest
from requests import RequestException

from hsync_client.runtime.errors import AuthenticationError, NetworkError, ServerError
from hsync_client.sync.directories import _create_missing_local_dirs, _post_missing_remote_dirs
from hsync_client.sync.listings import _get_single_file_metadata, get_tombstones_remote
from tests.sync_owner import patch_sync

_CID = "c" * 21


def _config() -> dict:
    return {
        "API": {"buckets": "http://localhost:8000/api/v1/buckets"},
        "REMOTE_BUCKET": "bucket",
        "REQUEST_HEADERS": {},
        "TRANSFER_RETRY_ATTEMPTS": 1,
        "TRANSFER_RETRY_MIN_WAIT": 0,
        "TRANSFER_RETRY_MAX_WAIT": 0,
        "HTTP_TIMEOUT": 1,
        "NO_VERIFY_SSL": True,
    }


def _response(status: int = 200, payload=None) -> MagicMock:
    response = MagicMock()
    response.status_code = status
    response.json.return_value = payload if payload is not None else {}
    return response


def _get_tombstones(response):
    with (
        patch_sync("CONFIG", _config()),
        patch_sync("remote_get", return_value=response),
        patch("hsync_client.utils.http.get_ssl_verify", return_value=False),
    ):
        return get_tombstones_remote()


def test_tombstones_success_returns_the_mapping():
    payload = {"abc": {"sha256": "a" * 64, "ts": 1}}

    assert _get_tombstones(_response(200, payload)) == payload


def test_an_unavailable_endpoint_degrades_to_empty():
    assert _get_tombstones(_response(404, [])) == {}


@pytest.mark.parametrize("status", [429, 500, 503])
def test_a_failed_tombstone_request_stops_the_cycle(status):
    """Planned without the markers, a cycle uploads back what was deleted elsewhere."""
    with pytest.raises(ServerError):
        _get_tombstones(_response(status))


def test_a_non_mapping_payload_is_ignored():
    assert _get_tombstones(_response(200, [])) == {}


def test_auth_failure_is_not_swallowed():
    with pytest.raises(AuthenticationError):
        _get_tombstones(_response(401))


def test_a_transport_error_after_retries_is_a_network_error():
    with (
        patch_sync("CONFIG", _config()),
        patch_sync("remote_get", side_effect=RequestException("down")),
        patch("hsync_client.utils.http.get_ssl_verify", return_value=False),
    ):
        with pytest.raises(NetworkError, match="tombstones"):
            get_tombstones_remote()


def test_missing_remote_dirs_are_created_locally(tmp_path):
    remote = [{"path": "a"}, {"path": "a/b"}, {"path": "c/d/e"}]

    result = _create_missing_local_dirs(
        remote, direction="bidirectional", filter_path=None, local_root=tmp_path
    )

    assert result == {"a", "a/b", "c/d/e"}
    assert (tmp_path / "a" / "b").is_dir()
    assert (tmp_path / "c" / "d" / "e").is_dir()


def test_upload_only_records_the_set_without_creating(tmp_path):
    result = _create_missing_local_dirs(
        [{"path": "a/b"}], direction="upload-only", filter_path=None, local_root=tmp_path
    )

    assert result == {"a/b"}
    assert not (tmp_path / "a").exists()


def test_unsafe_missing_entries_are_skipped(tmp_path):
    result = _create_missing_local_dirs(
        [{"path": "../escape"}, {"path": ""}, "not-a-dict", {"path": 3}],
        direction="bidirectional",
        filter_path=None,
        local_root=tmp_path,
    )

    assert result == set()
    assert not (tmp_path.parent / "escape").exists()


def test_the_filter_limits_created_directories(tmp_path):
    result = _create_missing_local_dirs(
        [{"path": "sub/a"}, {"path": "other/b"}],
        direction="bidirectional",
        filter_path="sub",
        local_root=tmp_path,
    )

    assert result == {"sub/a"}
    assert (tmp_path / "sub" / "a").is_dir()
    assert not (tmp_path / "other").exists()


def test_single_file_metadata_reads_a_symlink(tmp_path):
    link = tmp_path / "link"
    link.symlink_to("target")
    payload = {"path": "link", "type": "symlink"}

    with patch(
        "hsync_common.models.symlink.Symlink.get",
        return_value=SimpleNamespace(to_dict=lambda: payload),
    ):
        assert _get_single_file_metadata(str(link)) == payload


def test_single_file_metadata_ignores_an_unreadable_symlink(tmp_path):
    link = tmp_path / "link"
    link.symlink_to("target")

    with patch("hsync_common.models.symlink.Symlink.get", return_value=None):
        assert _get_single_file_metadata(str(link)) is None


def test_single_file_metadata_reads_a_file(tmp_path):
    target = tmp_path / "file.txt"
    target.write_text("content")

    metadata = _get_single_file_metadata(str(target))

    assert metadata is not None
    assert metadata["filepath"].endswith("file.txt")


def test_single_file_metadata_retries_a_busy_file(tmp_path, monkeypatch):
    target = tmp_path / "file.txt"
    target.write_text("content")
    payload = {"path": "file.txt"}
    busy = OSError(errno.EACCES, "busy")

    monkeypatch.setattr("hsync_client.sync.listings.time.sleep", lambda _seconds: None)
    with patch(
        "hsync_common.models.file.File.get",
        side_effect=[busy, SimpleNamespace(to_dict=lambda: payload)],
    ):
        assert _get_single_file_metadata(str(target)) == payload


def test_single_file_metadata_counts_a_permanent_failure(tmp_path):
    target = tmp_path / "file.txt"
    target.write_text("content")
    counted: list[bool] = []

    with (
        patch(
            "hsync_common.models.file.File.get",
            side_effect=OSError(errno.EINVAL, "invalid"),
        ),
        patch_sync("_count_unreadable_file", lambda: counted.append(True)),
    ):
        assert _get_single_file_metadata(str(target)) is None

    assert counted == [True]


def test_single_file_metadata_counts_an_unexpected_failure(tmp_path):
    target = tmp_path / "file.txt"
    target.write_text("content")
    counted: list[bool] = []

    with (
        patch("hsync_common.models.file.File.get", side_effect=RuntimeError("boom")),
        patch_sync("_count_unreadable_file", lambda: counted.append(True)),
    ):
        assert _get_single_file_metadata(str(target)) is None

    assert counted == [True]


def test_post_missing_remote_dirs_posts_the_missing_parent(tmp_path):
    calls: list[dict] = []

    def _post(uri, **kwargs):
        calls.append({"uri": uri, **kwargs})
        return SimpleNamespace(status_code=201)

    with (
        patch_sync("CONFIG", _config()),
        patch_sync(
            "walk",
            return_value=[("/root", ["sub"], []), ("/root/sub", [], [])],
        ),
        patch_sync("get_permissions", return_value="600"),
        patch_sync("remote_post", side_effect=_post),
        patch("hsync_client.utils.http.get_ssl_verify", return_value=False),
    ):
        _post_missing_remote_dirs("/root", set(), None, "http://master/dirs", _CID)

    assert calls[0]["params"] == {"path": "sub", "cid": _CID, "permissions": "600"}


def test_post_missing_remote_dirs_warns_on_a_non_2xx(tmp_path):
    with (
        patch_sync("CONFIG", _config()),
        patch_sync(
            "walk",
            return_value=[("/root", ["sub"], []), ("/root/sub", [], [])],
        ),
        patch_sync("get_permissions", return_value="600"),
        patch_sync("remote_post", return_value=SimpleNamespace(status_code=500)),
        patch("hsync_client.utils.http.get_ssl_verify", return_value=False),
        patch("hsync_client.sync.directories.log.warning") as warning,
    ):
        _post_missing_remote_dirs("/root", set(), None, "http://master/dirs", None)

    assert warning.called


def test_post_missing_remote_dirs_warns_on_a_transport_error(tmp_path):
    with (
        patch_sync("CONFIG", _config()),
        patch_sync(
            "walk",
            return_value=[("/root", ["sub"], []), ("/root/sub", [], [])],
        ),
        patch_sync("get_permissions", return_value="600"),
        patch_sync("remote_post", side_effect=RequestException("down")),
        patch("hsync_client.utils.http.get_ssl_verify", return_value=False),
        patch("hsync_client.sync.directories.log.warning") as warning,
    ):
        _post_missing_remote_dirs("/root", set(), None, "http://master/dirs", None)

    assert warning.called


def test_post_missing_remote_dirs_omits_permissions_on_oserror(tmp_path):
    calls: list[dict] = []

    def _post(uri, **kwargs):
        calls.append(kwargs)
        return SimpleNamespace(status_code=201)

    with (
        patch_sync("CONFIG", _config()),
        patch_sync(
            "walk",
            return_value=[("/root", ["sub"], []), ("/root/sub", [], [])],
        ),
        patch_sync("get_permissions", side_effect=OSError("lost")),
        patch_sync("remote_post", side_effect=_post),
        patch("hsync_client.utils.http.get_ssl_verify", return_value=False),
    ):
        _post_missing_remote_dirs("/root", set(), None, "http://master/dirs", None)

    assert "permissions" not in calls[0]["params"]


def test_hidden_remote_directories_are_not_created(tmp_path):
    with patch_sync("is_hidden_dir", return_value=True):
        result = _create_missing_local_dirs(
            [{"path": ".hidden/sub"}],
            direction="bidirectional",
            filter_path=None,
            local_root=tmp_path,
        )

    assert result == {".hidden/sub"}
    assert not (tmp_path / ".hidden").exists()


def test_overlong_remote_directory_paths_are_skipped(tmp_path):
    with patch_sync("absolute_path_length_ok", return_value=False):
        result = _create_missing_local_dirs(
            [{"path": "very/long"}],
            direction="bidirectional",
            filter_path=None,
            local_root=tmp_path,
        )

    assert result == {"very/long"}
    assert not (tmp_path / "very").exists()


def test_directory_creation_errors_do_not_abort_the_reconcile(tmp_path):
    with patch("hsync_client.sync.directories.Path.mkdir", side_effect=OSError("denied")):
        result = _create_missing_local_dirs(
            [{"path": "sub"}],
            direction="bidirectional",
            filter_path=None,
            local_root=tmp_path,
        )

    assert result == {"sub"}
