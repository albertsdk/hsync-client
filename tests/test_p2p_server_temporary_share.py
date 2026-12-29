# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""Temporary-sharing direction policy on the serving data plane."""

from __future__ import annotations

import hashlib
import time
from contextlib import contextmanager
from unittest.mock import patch

import pytest

from hsync_client.p2p.endpoints.endpoints import P2PEndpointMixin
from hsync_client.p2p.peers import get_free_port
from hsync_client.p2p.server import P2PServer
from tests.peer_session import session_headers
from tests.sync_owner import patch_sync

from .p2p_helpers import unauth_write_config

_CID = "TestClientA1234567890"


@contextmanager
def _config(config):
    """Patch both the server's and the policy module's CONFIG reference."""
    with (
        patch("hsync_client.p2p.endpoints.core.CONFIG", config),
        patch_sync("CONFIG", config),
    ):
        yield


def _temporary_config(bucket, direction: str):
    return unauth_write_config(
        bucket,
        REMOTE_BUCKET="test",
        TEMPORARY_ACTIVE=True,
        TEMPORARY_HOST=True,
        TEMPORARY_CREATOR_CID=None,
        SYNC_DIRECTION=direction,
    )


def _form(name: str, content: bytes, *, declared: int | None = None) -> dict[str, str]:
    return {
        "cid": _CID,
        "path": "",
        "size": str(len(content) if declared is None else declared),
        "sha256sum": hashlib.sha256(content).hexdigest(),
        "permissions": "644",
        "offset": "0",
        "mtime": str(int(time.time())),
        "ctime": str(int(time.time())),
        "vclock": "",
        "version_id": "",
        "corrected_mtime": "0",
    }


@pytest.fixture
def server():
    port = get_free_port()
    instance = P2PServer(port=port)
    instance.start()
    yield instance, port
    instance.stop()


def _upload_url(port: int) -> str:
    return f"http://localhost:{port}/api/v1/buckets/test/files"


class TestReceiveOnly:
    def test_publishes_a_new_regular_file(self, server, tmp_path):
        import requests

        _, port = server
        config = _temporary_config(tmp_path, "download-only")
        with _config(config):
            response = requests.post(
                _upload_url(port),
                files={"file": ("new.txt", b"hello")},
                data=_form("new.txt", b"hello"),
            )
        assert response.status_code == 201, response.text
        assert (tmp_path / "new.txt").read_bytes() == b"hello"
        assert not list(tmp_path.glob("*.hsync-part"))

    def test_same_bytes_are_an_idempotent_success(self, server, tmp_path):
        import requests

        _, port = server
        target = tmp_path / "same.txt"
        config = _temporary_config(tmp_path, "download-only")
        with _config(config):
            first = requests.post(
                _upload_url(port),
                files={"file": ("same.txt", b"body")},
                data=_form("same.txt", b"body"),
            )
            assert first.status_code == 201
            before = target.stat()
            second = requests.post(
                _upload_url(port),
                files={"file": ("same.txt", b"body")},
                data=_form("same.txt", b"body"),
            )
        assert second.status_code == 200, second.text
        after = target.stat()
        assert after.st_mtime_ns == before.st_mtime_ns
        assert after.st_mode == before.st_mode
        assert target.read_bytes() == b"body"

    def test_different_bytes_conflict_and_keep_the_first_version(self, server, tmp_path):
        import requests

        _, port = server
        target = tmp_path / "kept.txt"
        target.write_bytes(b"first")
        config = _temporary_config(tmp_path, "download-only")
        with _config(config):
            response = requests.post(
                _upload_url(port),
                files={"file": ("kept.txt", b"second")},
                data=_form("kept.txt", b"second"),
            )
        assert response.status_code == 409
        assert "conflict_lost" in response.text
        assert target.read_bytes() == b"first"

    def test_a_directory_with_the_name_is_a_conflict(self, server, tmp_path):
        import requests

        _, port = server
        (tmp_path / "occupied").mkdir()
        config = _temporary_config(tmp_path, "download-only")
        with _config(config):
            response = requests.post(
                _upload_url(port),
                files={"file": ("occupied", b"x")},
                data=_form("occupied", b"x"),
            )
        assert response.status_code == 409
        assert (tmp_path / "occupied").is_dir()

    def test_incomplete_upload_is_refused_without_resume(self, server, tmp_path):
        import requests

        _, port = server
        config = _temporary_config(tmp_path, "download-only")
        content = b"short"
        with _config(config):
            response = requests.post(
                _upload_url(port),
                files={"file": ("partial.txt", content)},
                data=_form("partial.txt", content, declared=1000),
            )
        assert response.status_code == 400
        assert not (tmp_path / "partial.txt").exists()
        assert not list(tmp_path.glob("*.hsync-part"))

    def test_downloads_are_refused(self, server, tmp_path):
        import requests

        _, port = server
        (tmp_path / "secret.txt").write_bytes(b"secret")
        config = _temporary_config(tmp_path, "download-only")
        with _config(config):
            response = requests.get(
                f"{_upload_url(port)}/download",
                params={"filename": "secret.txt", "sha256": "a" * 64, "cid": _CID},
            )
        assert response.status_code == 403


class TestSendOnly:
    def test_uploads_are_refused(self, server, tmp_path):
        import requests

        _, port = server
        config = _temporary_config(tmp_path, "upload-only")
        with _config(config):
            response = requests.post(
                _upload_url(port), files={"file": ("x.txt", b"x")}, data=_form("x.txt", b"x")
            )
        assert response.status_code == 403
        assert not (tmp_path / "x.txt").exists()

    def test_downloads_are_served(self, server, tmp_path):
        import requests

        _, port = server
        payload = b"served"
        (tmp_path / "open.txt").write_bytes(payload)
        config = _temporary_config(tmp_path, "upload-only")
        with _config(config):
            response = requests.get(
                f"{_upload_url(port)}/download",
                params={
                    "filename": "open.txt",
                    "sha256": hashlib.sha256(payload).hexdigest(),
                    "cid": _CID,
                },
            )
        assert response.status_code == 200
        assert response.content == payload


class TestAllTemporaryDirections:
    @pytest.mark.parametrize("direction", ["upload-only", "download-only", "bidirectional"])
    def test_symlink_mutations_are_always_refused(self, server, tmp_path, direction):
        import requests

        _, port = server
        config = _temporary_config(tmp_path, direction)
        with _config(config):
            response = requests.post(
                f"http://localhost:{port}/api/v1/buckets/test/symlinks",
                params={"path": "link", "target": "target", "cid": _CID},
            )
        assert response.status_code == 403

    @pytest.mark.parametrize("direction", ["upload-only", "download-only", "bidirectional"])
    def test_delta_routes_are_always_refused(self, server, tmp_path, direction):
        import requests

        _, port = server
        config = _temporary_config(tmp_path, direction)
        with _config(config):
            response = requests.get(
                f"http://localhost:{port}/api/v1/buckets/test/files/delta/signatures",
                params={"filename": "x"},
            )
        assert response.status_code == 403


class TestTemporaryBucket:
    def test_only_the_active_bucket_is_reachable(self, server, tmp_path):
        import requests

        _, port = server
        (tmp_path / "file.txt").write_bytes(b"data")
        config = _temporary_config(tmp_path, "bidirectional")
        with _config(config):
            wrong = requests.get(
                f"http://localhost:{port}/api/v1/buckets/other/files",
                params={"path": ""},
            )
            right = requests.get(
                f"http://localhost:{port}/api/v1/buckets/test/files",
                params={"path": ""},
            )
        assert wrong.status_code == 404
        assert right.status_code == 200


class TestProtectedTemporaryHost:
    def test_credentials_are_checked_before_the_direction_policy(self, server, tmp_path):
        import requests

        _, port = server
        config = _temporary_config(tmp_path, "download-only")
        config["P2P_KEY"] = "share-secret"
        content = b"protected"
        with _config(config):
            missing = requests.post(
                _upload_url(port),
                files={"file": ("p.txt", content)},
                data=_form("p.txt", content),
            )
            allowed = requests.post(
                _upload_url(port),
                files={"file": ("p.txt", content)},
                data=_form("p.txt", content),
                headers=session_headers(_CID),
            )
            forbidden = requests.get(
                f"{_upload_url(port)}/download",
                params={"filename": "p.txt", "sha256": "a" * 64, "cid": _CID},
                headers=session_headers(_CID),
            )
        assert missing.status_code == 401
        assert allowed.status_code == 201
        assert forbidden.status_code == 403


class TestConcurrentReceiveOnly:
    def test_two_same_name_submissions_commit_one_version(self, server, tmp_path):
        import threading

        import requests

        _, port = server
        config = _temporary_config(tmp_path, "download-only")
        bodies = [b"first version", b"second version"]
        results: list[int] = []
        lock = threading.Lock()

        def submit(body: bytes) -> None:
            response = requests.post(
                _upload_url(port),
                files={"file": ("race.txt", body)},
                data=_form("race.txt", body),
            )
            with lock:
                results.append(response.status_code)

        with _config(config):
            threads = [threading.Thread(target=submit, args=(body,)) for body in bodies]
            for thread in threads:
                thread.start()
            for thread in threads:
                thread.join()
        assert sorted(results) == [201, 409]
        assert (tmp_path / "race.txt").read_bytes() in bodies
        assert not list(tmp_path.glob("*.hsync-part"))


class TestRefusalOrder:
    """A peer that reads the answer must never find the refused body on disk."""

    @pytest.mark.parametrize(
        ("direction", "existing", "overrides", "status"),
        [
            ("download-only", b"kept", {}, 409),
            ("download-only", b"incoming", {}, 200),
            ("download-only", None, {"size": "99"}, 400),
            ("bidirectional", None, {"sha256sum": "0" * 64}, 400),
            ("bidirectional", None, {"sha256sum": "bad"}, 400),
            ("bidirectional", None, {"sha256sum": ""}, 400),
            ("bidirectional", None, {"duplicate_cid": True}, 409),
        ],
        ids=[
            "conflict",
            "identical",
            "incomplete",
            "checksum-mismatch",
            "malformed-digest",
            "missing-digest",
            "duplicate-cid",
        ],
    )
    def test_the_staging_file_is_gone_before_the_answer(
        self, server, tmp_path, direction, existing, overrides, status
    ):
        import requests

        _, port = server
        if existing is not None:
            (tmp_path / "f.txt").write_bytes(existing)
        form = _form("f.txt", b"incoming")
        duplicate = overrides.get("duplicate_cid", False)
        form.update({k: v for k, v in overrides.items() if k != "duplicate_cid"})
        leftovers: list[list[str]] = []
        send = P2PEndpointMixin._send_json_response

        def record_then_send(handler, *args, **kwargs):
            leftovers.append([p.name for p in tmp_path.glob("*.hsync-part")])
            send(handler, *args, **kwargs)

        with (
            _config(_temporary_config(tmp_path, direction)),
            patch.object(P2PEndpointMixin, "_send_json_response", record_then_send),
            patch.object(P2PEndpointMixin, "_claims_duplicate_cid", return_value=duplicate),
        ):
            response = requests.post(
                _upload_url(port), files={"file": ("f.txt", b"incoming")}, data=form
            )
        assert response.status_code == status, response.text
        assert leftovers == [[]]


class TestTemporaryNoDelete:
    @pytest.mark.parametrize("direction", ["upload-only", "download-only", "bidirectional"])
    def test_delete_is_refused_in_every_direction(self, server, tmp_path, direction):
        import requests

        _, port = server
        (tmp_path / "keep.txt").write_bytes(b"data")
        config = _temporary_config(tmp_path, direction)
        with _config(config):
            response = requests.delete(f"{_upload_url(port)}?path=keep.txt&cid={_CID}")
        assert response.status_code == 403
        assert (tmp_path / "keep.txt").exists()

    @pytest.mark.parametrize("direction", ["upload-only", "download-only", "bidirectional"])
    def test_rename_is_refused_in_every_direction(self, server, tmp_path, direction):
        import requests

        _, port = server
        (tmp_path / "old.txt").write_bytes(b"data")
        config = _temporary_config(tmp_path, direction)
        with _config(config):
            response = requests.patch(
                f"{_upload_url(port)}?path=old.txt&new_name=new.txt&cid={_CID}"
            )
        assert response.status_code == 403
        assert (tmp_path / "old.txt").exists()
        assert not (tmp_path / "new.txt").exists()

    @pytest.mark.parametrize("direction", ["upload-only", "download-only", "bidirectional"])
    def test_permission_change_is_refused_in_every_direction(self, server, tmp_path, direction):
        import requests

        _, port = server
        (tmp_path / "mode.txt").write_bytes(b"data")
        config = _temporary_config(tmp_path, direction)
        with _config(config):
            response = requests.patch(
                f"{_upload_url(port)}/permissions",
                params={"path": "mode.txt", "permissions": "600", "cid": _CID},
            )
        assert response.status_code == 403
