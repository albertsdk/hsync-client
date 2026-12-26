# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""File/directory permission helpers (remote-value sanitization applied)."""

import os
from pathlib import Path

from hsync_common.permissions import (
    OWNER_DIRECTORY_ACCESS,
    apply_remote_permissions,
    octal_to_mode,
    sanitize_remote_permissions,
)
from loguru import logger as log

from hsync_client.config.constants import ActionLabel


def set_permissions(file_path: str, permissions: str) -> None:
    """
    Set file permissions from a canonical octal string.

    Converts the octal permission string (e.g., '644') to a numeric
    mode and applies it to the file.

    Every call site applies a value received from a remote peer (download
    metadata, inbound events, P2P uploads), so special bits
    (setuid/setgid/sticky) are always stripped: a synced file carrying
    ``4755`` must never become a setuid executable on this host.

    Args:
        file_path: Path to the file.
        permissions: Octal permission string (e.g., '644').
    """
    _apply_permissions(file_path, permissions)


def set_permissions_on_dir(dir_path: str, permissions: str) -> None:
    """Set directory permissions as received from a remote peer.

    Same sanitization contract as :func:`set_permissions` (special bits
    stripped — a synced directory must never become setuid/setgid/sticky),
    plus the owner rwx floor that keeps the directory traversable by the
    sync engine and its own storage.
    """
    _apply_permissions(dir_path, permissions, directory=True)


def make_dir_with_permissions(dir_path: str, permissions: str | None) -> None:
    """Create a directory a peer asked for, with the mode it sent.

    The directory is born with that mode instead of getting it a moment later: a
    listing served in between would report the default mode, and the peer would
    apply it to its own directory as if it were a newer change. Only the bits the
    umask refuses are added afterwards.

    Consumers: ``hsync_client/p2p/endpoints/mutation.py``.
    """
    mode = 0o777
    # Windows gives 0o700 a meaning of its own (an owner-only ACL).
    if permissions and os.name != "nt":
        mode = octal_to_mode(sanitize_remote_permissions(permissions)) | OWNER_DIRECTORY_ACCESS
    Path(dir_path).mkdir(mode=mode, parents=True, exist_ok=True)
    if permissions:
        set_permissions_on_dir(dir_path, permissions)


def _apply_permissions(path: str, permissions: str, *, directory: bool = False) -> None:
    """Apply remote permissions, logging only a real mode change."""
    applied = apply_remote_permissions(path, permissions, directory=directory, skip_if_equal=True)
    if applied is not None:
        log.debug(f'{ActionLabel.PERMISSION} Set permission "{applied}" to {path}')
