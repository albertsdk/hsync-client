# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""Contract tests for the p2p master's metadata-only PATCH guard.

``PATCH …/files/permissions`` converges a chmod/touch without any payload, so
the peer cannot see the content. ``expected_sha256`` makes it verify that the
path still holds the content the slave compared against: a concurrent write
must not receive stale metadata (the slave then re-uploads instead).
"""

from hashlib import sha256 as _sha256
from unittest.mock import patch

import pytest

from hsync_client.p2p.peers import get_free_port
from hsync_client.p2p.server import P2PServer

from .p2p_helpers import unauth_write_config


@pytest.fixture
def server(tmp_path):
    port = get_free_port()
    srv = P2PServer(port=port)
    srv.start()
    with patch("hsync_client.p2p.endpoints.core.CONFIG", unauth_write_config(str(tmp_path))):
        yield port
    srv.stop()


def _patch_permissions(port: int, **params):
    import requests

    return requests.patch(
        f"http://localhost:{port}/api/v1/buckets/test/files/permissions",
        params=params,
        timeout=5,
    )


class TestMetadataContentGuard:
    def test_matching_content_applies_the_mode(self, server, tmp_path):
        (tmp_path / "doc.bin").write_bytes(b"guarded")

        response = _patch_permissions(
            server,
            filename="doc.bin",
            permissions="600",
            expected_sha256=_sha256(b"guarded").hexdigest(),
        )

        assert response.status_code == 200, response.text
        assert oct((tmp_path / "doc.bin").stat().st_mode & 0o777) == "0o600"

    def test_stale_content_is_a_conflict(self, server, tmp_path):
        (tmp_path / "doc.bin").write_bytes(b"new content")

        response = _patch_permissions(
            server,
            filename="doc.bin",
            permissions="600",
            expected_sha256=_sha256(b"what the slave saw").hexdigest(),
        )

        assert response.status_code == 409
        assert oct((tmp_path / "doc.bin").stat().st_mode & 0o777) != "0o600"

    def test_an_uppercase_digest_names_the_same_content(self, server, tmp_path):
        (tmp_path / "doc.bin").write_bytes(b"guarded")

        response = _patch_permissions(
            server,
            filename="doc.bin",
            permissions="600",
            expected_sha256=_sha256(b"guarded").hexdigest().upper(),
        )

        assert response.status_code == 200, response.text
        assert oct((tmp_path / "doc.bin").stat().st_mode & 0o777) == "0o600"

    def test_malformed_guard_is_rejected(self, server, tmp_path):
        (tmp_path / "doc.bin").write_bytes(b"bytes")

        response = _patch_permissions(
            server,
            filename="doc.bin",
            permissions="600",
            expected_sha256="not-a-digest",
        )

        assert response.status_code == 400


class TestRawMtime:
    """A clock-free slave pushes its raw on-disk mtime, not a corrected value."""

    def test_raw_mtime_is_applied_without_a_corrected_value(self, server, tmp_path):
        path = tmp_path / "raw.bin"
        path.write_bytes(b"same")
        target = 1_600_000_000

        response = _patch_permissions(
            server, filename="raw.bin", permissions="", raw_mtime=str(target)
        )

        assert response.status_code == 200, response.text
        assert int(path.stat().st_mtime) == target

    def test_far_future_raw_mtime_is_clamped_not_applied_verbatim(self, server, tmp_path):
        path = tmp_path / "raw.bin"
        path.write_bytes(b"same")

        response = _patch_permissions(
            server, filename="raw.bin", permissions="", raw_mtime=str(10**12)
        )

        assert response.status_code == 200, response.text
        assert int(path.stat().st_mtime) < 10**12

    @pytest.mark.parametrize("raw", ["not-int", "0", "-5"])
    def test_invalid_raw_mtime_is_rejected(self, server, tmp_path, raw):
        (tmp_path / "raw.bin").write_bytes(b"same")

        response = _patch_permissions(server, filename="raw.bin", permissions="", raw_mtime=raw)

        assert response.status_code == 400


class TestPatchValidation:
    """Malformed metadata requests are rejected before any filesystem change."""

    def test_missing_filename_and_metadata_is_rejected(self, server):
        response = _patch_permissions(server)

        assert response.status_code == 400

    @pytest.mark.parametrize("permissions", ["999", "rwx", "12345"])
    def test_invalid_permissions_are_rejected(self, server, tmp_path, permissions):
        (tmp_path / "doc.bin").write_bytes(b"bytes")

        response = _patch_permissions(server, filename="doc.bin", permissions=permissions)

        assert response.status_code == 400

    @pytest.mark.parametrize("mtime", ["not-int", "-1"])
    def test_invalid_corrected_mtime_is_rejected(self, server, tmp_path, mtime):
        (tmp_path / "doc.bin").write_bytes(b"bytes")

        response = _patch_permissions(server, filename="doc.bin", permissions="", mtime=mtime)

        assert response.status_code == 400

    def test_a_directory_is_not_a_metadata_target(self, server, tmp_path):
        (tmp_path / "dir").mkdir()

        response = _patch_permissions(server, filename="dir", permissions="600")

        assert response.status_code == 404

    def test_a_symlink_is_not_a_metadata_target(self, server, tmp_path):
        target = tmp_path / "target.bin"
        target.write_bytes(b"bytes")
        (tmp_path / "link.bin").symlink_to("target.bin")

        response = _patch_permissions(server, filename="link.bin", permissions="600")

        assert response.status_code == 404
        assert oct(target.stat().st_mode & 0o777) != "0o600"
