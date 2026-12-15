# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""Tests for ``p2p_server._open_regular_beneath`` (served-file open guard).

The guard opens a bucket file for serving with component-wise ``O_NOFOLLOW``
and refuses a link at the endpoint, so the seeder serves an in-bucket regular
file and never whatever a link points at. These tests pin the failure modes
that must surface as ``PermissionError`` (HTTP 403) and must not be masked by a
cleanup error.
"""

import pytest

from hsync_client.p2p.endpoints.core import _open_regular_beneath


def test_opens_regular_file_and_yields_readable_stream(tmp_path):
    (tmp_path / "f.txt").write_bytes(b"hello")
    with _open_regular_beneath(str(tmp_path), "f.txt") as (stream, opened):
        assert stream.read() == b"hello"
        assert opened.st_size == 5


def test_directory_endpoint_raises_permission_error(tmp_path):
    """A non-regular endpoint is refused with PermissionError, not an OSError.

    Regression: the cleanup used to close the descriptor a second time, so the
    intended PermissionError (403) was replaced by OSError(EBADF) (500).
    """
    (tmp_path / "adir").mkdir()
    with pytest.raises(PermissionError):
        with _open_regular_beneath(str(tmp_path), "adir"):
            pass


def test_final_symlink_endpoint_is_refused(tmp_path):
    (tmp_path / "real.txt").write_bytes(b"x")
    (tmp_path / "link.txt").symlink_to("real.txt")
    with pytest.raises(PermissionError):
        with _open_regular_beneath(str(tmp_path), "link.txt"):
            pass


def test_escaping_intermediate_symlink_is_refused(tmp_path):
    outside = tmp_path / "outside"
    outside.mkdir()
    (outside / "secret").write_bytes(b"leak")
    bucket = tmp_path / "bucket"
    bucket.mkdir()
    (bucket / "hop").symlink_to(outside, target_is_directory=True)
    with pytest.raises(PermissionError):
        with _open_regular_beneath(str(bucket), "hop/secret"):
            pass


def test_body_exception_propagates_unmasked(tmp_path):
    """An exception from the served body must propagate, not become EBADF.

    Regression: the double-close turned the caller's exception (e.g. a client
    disconnect while streaming) into OSError(EBADF).
    """
    (tmp_path / "f.txt").write_bytes(b"data")
    with pytest.raises(ValueError):
        with _open_regular_beneath(str(tmp_path), "f.txt"):
            raise ValueError("boom")
