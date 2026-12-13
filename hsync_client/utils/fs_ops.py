# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""Sync-engine filesystem helpers.

``replace_with_retry`` / ``remove_with_retry`` / ``clear_read_only`` and the
symlink-creation policy live in ``hsync_common.fs`` (``create_symlink_or_skip``
is shared with the server endpoint) and are re-exported here for the sync
engine's callers. This module keeps only the atomic no-replace publish helper.
"""

from __future__ import annotations

import os

from hsync_common.fs import (
    clear_read_only,
    create_symlink_or_skip,
    remove_with_retry,
    replace_with_retry,
)
from loguru import logger as log

__all__ = [
    "clear_read_only",
    "create_symlink_or_skip",
    "publish_without_replace",
    "remove_with_retry",
    "replace_with_retry",
]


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
