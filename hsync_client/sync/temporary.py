# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""Temporary-sharing host policy (desktop opt-in).

A temporary share has one fixed coordinator (the creator) and a direction the
creator chose once. The direction is the *creator's* ``--sync-direction``
(``upload-only`` = send only, ``download-only`` = receive only,
``bidirectional`` = exchange) and it is enforced by the creator's own data plane:
the invite configures the desktop but never authorizes an operation, so a
hand-written client with valid credentials is held to the same table.

The policy is deliberately independent from the ordinary P2P ``SYNC_DIRECTION``
gates: those say what *this* device initiates, while this table says what a
*peer* may ask the serving role to do. Temporary sessions never use the peer
mesh, delta transfer or symlink creation, and never propagate delete, rename or
permission-only changes, in every direction.

Consumers: ``hsync_client.p2p.server`` (request dispatch),
``hsync_client.cli.startup_checks`` (keyless startup policy).
"""

from __future__ import annotations

from hsync_client.config.model import CONFIG

__all__ = [
    "OPERATION_CREATE_DIR",
    "OPERATION_DELETE",
    "OPERATION_DELTA",
    "OPERATION_DOWNLOAD",
    "OPERATION_INVENTORY",
    "OPERATION_METADATA",
    "OPERATION_PERMISSIONS",
    "OPERATION_RENAME",
    "OPERATION_SOURCES",
    "OPERATION_SYMLINK",
    "OPERATION_TOMBSTONES_GET",
    "OPERATION_TOMBSTONES_MERGE",
    "OPERATION_UPLOAD",
    "temporary_active",
    "temporary_host",
    "temporary_host_direction",
    "temporary_operation_allowed",
]

# Operations a peer can request from the serving role. They are named after the
# intent, not the route, so the same table covers REST and the WebSocket paths.
OPERATION_METADATA = "metadata"  # health/time/presence/listings/upload-status
OPERATION_INVENTORY = "inventory"  # the WebSocket inventory channel
OPERATION_DOWNLOAD = "download"  # file contents
OPERATION_UPLOAD = "upload"  # new regular-file content
OPERATION_CREATE_DIR = "create_dir"
OPERATION_RENAME = "rename"
OPERATION_DELETE = "delete"
OPERATION_PERMISSIONS = "permissions"
OPERATION_SYMLINK = "symlink"
OPERATION_DELTA = "delta"
OPERATION_SOURCES = "sources"  # peer block source discovery (mesh)
OPERATION_TOMBSTONES_GET = "tombstones_get"
OPERATION_TOMBSTONES_MERGE = "tombstones_merge"

# Never available in a temporary share, whatever the direction.
_ALWAYS_DENIED = frozenset(
    {
        OPERATION_SYMLINK,
        OPERATION_DELTA,
        OPERATION_SOURCES,
    }
)

# What each creator direction admits on the serving side.
_UPLOAD_ONLY_ALLOWED = frozenset(
    {
        OPERATION_METADATA,
        OPERATION_INVENTORY,
        OPERATION_DOWNLOAD,
        OPERATION_TOMBSTONES_GET,
    }
)
_DOWNLOAD_ONLY_ALLOWED = frozenset(
    {
        OPERATION_METADATA,
        OPERATION_INVENTORY,
        OPERATION_UPLOAD,
        OPERATION_CREATE_DIR,
        # Read-only deletion metadata: the upload-only participant never applies
        # a deletion locally, but its initial pass still fetches the list. Refusing
        # it aborts the pass before the first upload.
        OPERATION_TOMBSTONES_GET,
    }
)
_BIDIRECTIONAL_ALLOWED = frozenset(
    {
        OPERATION_METADATA,
        OPERATION_INVENTORY,
        OPERATION_DOWNLOAD,
        OPERATION_UPLOAD,
        OPERATION_CREATE_DIR,
        # Exchange is additions/modifications only: delete/rename/permission
        # changes and tombstone merges are refused like every other temp mode.
        OPERATION_TOMBSTONES_GET,
    }
)


def temporary_active() -> bool:
    """Whether this run is a temporary-share creator or participant."""
    return bool(CONFIG.get("TEMPORARY_ACTIVE", False))


def temporary_host() -> bool:
    """Whether this run is the temporary-share creator (the serving role)."""
    return bool(CONFIG.get("TEMPORARY_HOST", False))


def temporary_host_direction() -> str | None:
    """The creator's chosen direction while hosting; ``None`` for any other run."""
    if not temporary_active() or not temporary_host():
        return None
    return str(CONFIG.get("SYNC_DIRECTION") or "bidirectional")


def temporary_operation_allowed(direction: str, operation: str) -> bool:
    """Whether a peer may perform *operation* on a host serving *direction*.

    Unknown operations are denied: the policy is a closed vocabulary, so a new
    route cannot become reachable by omission. Exchange admits additions and
    content modifications only; delete, rename, permission-only changes,
    tombstones, mesh, symlink and delta are refused everywhere.
    """
    if operation in _ALWAYS_DENIED:
        return False
    if direction == "upload-only":
        return operation in _UPLOAD_ONLY_ALLOWED
    if direction == "download-only":
        return operation in _DOWNLOAD_ONLY_ALLOWED
    if direction == "bidirectional":
        return operation in _BIDIRECTIONAL_ALLOWED
    return False
