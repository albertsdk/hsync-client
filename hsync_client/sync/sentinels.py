# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso
"""Folder sentinel maintenance."""

import os
from os import walk

from hsync_common.models.dir import is_hidden_dir
from hsync_common.models.sentinel import ensure_sentinel as common_ensure_sentinel
from hsync_common.models.sentinel import prune_sentinel as common_prune_sentinel
from loguru import logger as log

from hsync_client.config.constants import (
    HSYNCKEEP_FILENAME,
)
from hsync_client.sync import paths

# =============================================================================
# Sentinel File for Empty Directories
# =============================================================================


def ensure_sentinel(dir_path: str, *, label: str | None = None) -> bool:
    """Create a ``.hsynckeep`` sentinel in *dir_path* if it has no syncable entry.

    A directory is considered empty when it has no syncable (non-hidden)
    entries. An already-present sentinel is never recreated. Returns True when a
    sentinel was created.

    *label* is an optional ``ActionLabel`` prefix for the debug log line
    (e.g. the slave watcher passes ``ActionLabel.LOCAL_KEEP``); callers that
    create sentinels outside the watcher leave it unset.

    The emptiness rule is shared with the server (``hsync_common.models.sentinel``),
    so a delete on the P2P master and on the central server leave the same tree.
    """
    if not common_ensure_sentinel(dir_path):
        return False
    prefix = f"{label} " if label else ""
    log.debug(f'{prefix}Created sentinel "{os.path.join(dir_path, HSYNCKEEP_FILENAME)}"')
    return True


def prune_sentinel(dir_path: str, *, label: str | None = None) -> bool:
    """Drop the ``.hsynckeep`` marker of *dir_path* once it holds content.

    The inverse of :func:`ensure_sentinel`: a directory that was empty when a
    marker was created (a copy materialises the directory before its files) is
    no longer empty, and a marker left there would keep making status passes
    read the directory as an empty one. Returns True when a marker was removed.

    *label* is the optional ``ActionLabel`` prefix for the debug log line, like
    :func:`ensure_sentinel`.
    """
    if not common_prune_sentinel(dir_path):
        return False
    prefix = f"{label} " if label else ""
    log.debug(f'{prefix}Removed stale sentinel "{os.path.join(dir_path, HSYNCKEEP_FILENAME)}"')
    return True


def prune_parent_sentinel(path: str, *, label: str | None = None) -> bool:
    """Drop the stale marker of *path*'s parent directory.

    A new entry — a file or a subdirectory — is content for the directory that
    receives it, exactly as :func:`ensure_sentinel` counts it. Callers are the
    watchers, on the event that created the entry.
    """
    parent = os.path.dirname(path)
    if not parent:
        return False
    return prune_sentinel(parent, label=label)


def ensure_hsynckeep_files() -> None:
    """
    Keep the empty-directory markers of the local tree in line with its content.

    A directory with no syncable entry gets a sentinel `.hsynckeep` file so that
    the directory structure is preserved during sync; a directory that received
    content loses the marker a momentary emptiness left behind (a stale marker is
    what makes a status pass report a populated directory as empty).

    A directory is considered "empty" when it contains no syncable files (after
    filtering out hidden files). Already-existing `.hsynckeep` files are not
    content, so they neither block a creation nor survive one.
    """
    local_bucket = paths.CONFIG["LOCAL_BUCKET"]
    for root, dirs, _files in walk(local_bucket):
        # Skip hidden directories (same filter as get_files_local)
        dirs[:] = [d for d in dirs if not is_hidden_dir(os.path.join(root, d))]
        prune_sentinel(root)
        ensure_sentinel(root)
