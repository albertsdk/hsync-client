# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""Sync-engine filesystem helpers.

``replace_with_retry`` / ``remove_with_retry`` / ``clear_read_only`` live in
``hsync_common.fs`` (the Windows read-only/sharing retry policy shared across
projects) and are re-exported here for the sync engine's callers. This module
keeps the symlink helper, which is sync-engine specific.
"""

from __future__ import annotations

import errno
import os

from hsync_common.fs import clear_read_only, remove_with_retry, replace_with_retry
from hsync_common.labels import ActionLabel
from loguru import logger as log

__all__ = [
    "clear_read_only",
    "create_symlink_or_skip",
    "publish_without_replace",
    "remove_with_retry",
    "replace_with_retry",
]

_IS_WINDOWS = os.name == "nt"  # test seam

# Errors meaning "this host/filesystem cannot create symlinks": Windows without
# Developer Mode/elevation (WinError 1314, EPERM/EACCES) and a filesystem
# without link support. On POSIX only ENOTSUP qualifies: EACCES/EPERM there are
# ordinary permission failures (unwritable parent, ACL, immutable flag) that
# must keep propagating, or a broken bucket directory would silently drop every
# symlink.
_SYMLINK_UNSUPPORTED_ERRNOS = (errno.EPERM, errno.EACCES, errno.ENOTSUP)
_SYMLINK_UNSUPPORTED_POSIX_ERRNOS = (errno.ENOTSUP,)
_SYMLINK_UNSUPPORTED_WINERRORS = (1314,)  # ERROR_PRIVILEGE_NOT_HELD
_SYMLINK_WARNED: set[str] = set()
_SYMLINK_WARNED_CAP = 4096


def _symlink_unsupported(exc: OSError) -> bool:
    """Whether *exc* means the host cannot create a symlink at all."""
    if getattr(exc, "winerror", None) in _SYMLINK_UNSUPPORTED_WINERRORS:
        return True
    if _IS_WINDOWS:
        return exc.errno in _SYMLINK_UNSUPPORTED_ERRNOS
    return exc.errno in _SYMLINK_UNSUPPORTED_POSIX_ERRNOS


def create_symlink_or_skip(target: str, link_path: str) -> bool:
    """Create a symlink, or log once and skip when the host cannot.

    Windows only creates symlinks with Developer Mode (or elevation); a synced
    symlink is then skipped with one warning per path (bounded set) instead of
    failing the cycle. Returns True when the link exists.
    """
    try:
        os.symlink(target, link_path)
        return True
    except OSError as exc:
        if not _symlink_unsupported(exc):
            raise
        if link_path not in _SYMLINK_WARNED:
            if len(_SYMLINK_WARNED) >= _SYMLINK_WARNED_CAP:
                _SYMLINK_WARNED.clear()
            _SYMLINK_WARNED.add(link_path)
            log.warning(
                f"{ActionLabel.SYMLINK} {ActionLabel.SKIP} Cannot create symlink "
                f'"{link_path}" ({exc}); enable Windows Developer Mode to sync symlinks'
            )
        return False


def publish_without_replace(src: str, dst: str) -> None:
    """Publish *src* as *dst* atomically, refusing to replace an existing entry.

    ``os.replace`` would silently overwrite; a receive-only temporary share must
    keep the first committed version. ``os.link`` is the atomic no-replace
    primitive on the same filesystem, so a case-insensitive collision and a
    concurrent second submission both surface as ``FileExistsError`` at the
    commit boundary instead of a lost write. The staging inode is unlinked after
    a successful link; a filesystem without hard-link support fails closed with
    the original ``OSError`` (the caller refuses the upload).
    """
    os.link(src, dst)
    try:
        os.unlink(src)
    except OSError as exc:
        log.warning(f'Published "{dst}" but could not remove staging "{src}": {exc}')
