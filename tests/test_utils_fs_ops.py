# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2026 Alberto Basso

"""Sync-engine symlink helper.

The replace/remove retry helpers now live in ``hsync_common.fs`` and are tested
there (``hsync-common/tests/test_fs_retry.py``); ``fs_ops`` re-exports them.
"""

from __future__ import annotations

import errno
import os

import hsync_common.fs as common_fs
import pytest

import hsync_client.utils.fs_ops as fs_ops


class TestSymlinkSkip:
    def test_supported_host_creates_the_link(self, tmp_path):
        if os.name == "nt":
            pytest.skip("needs symlink privilege on Windows")
        target = tmp_path / "target.bin"
        target.write_bytes(b"x")
        link = tmp_path / "link.bin"

        assert fs_ops.create_symlink_or_skip(str(target), str(link)) is True
        assert link.is_symlink()

    def test_windows_host_without_privilege_skips_instead_of_failing(self, tmp_path, monkeypatch):
        monkeypatch.setattr(common_fs, "_IS_WINDOWS", True)

        def denied(_target, _link):
            raise OSError(errno.EPERM, "A required privilege is not held", None, 1314)

        monkeypatch.setattr(common_fs.os, "symlink", denied)

        assert fs_ops.create_symlink_or_skip("t", str(tmp_path / "l")) is False

    def test_posix_permission_error_still_propagates(self, tmp_path, monkeypatch):
        """EACCES/EPERM on POSIX are real failures, not 'no symlink support'."""
        monkeypatch.setattr(common_fs, "_IS_WINDOWS", False)

        def denied(_target, _link):
            raise OSError(errno.EACCES, "permission denied")

        monkeypatch.setattr(common_fs.os, "symlink", denied)

        with pytest.raises(OSError):
            fs_ops.create_symlink_or_skip("t", str(tmp_path / "l"))

    def test_posix_filesystem_without_link_support_skips(self, tmp_path, monkeypatch):
        monkeypatch.setattr(common_fs, "_IS_WINDOWS", False)

        def unsupported(_target, _link):
            raise OSError(errno.ENOTSUP, "operation not supported")

        monkeypatch.setattr(common_fs.os, "symlink", unsupported)

        assert fs_ops.create_symlink_or_skip("t", str(tmp_path / "l")) is False

    def test_unrelated_errors_still_propagate(self, tmp_path, monkeypatch):
        def broken(_target, _link):
            raise OSError(errno.ENOENT, "missing parent")

        monkeypatch.setattr(common_fs.os, "symlink", broken)

        with pytest.raises(OSError):
            fs_ops.create_symlink_or_skip("t", str(tmp_path / "l"))
