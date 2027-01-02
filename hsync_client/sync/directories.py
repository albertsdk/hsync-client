# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso
"""Directory reconciliation and permissions."""

import os
from collections.abc import Iterable
from contextlib import suppress
from os import walk
from pathlib import Path
from typing import Any

from hsync_common.models.dir import Dir, is_hidden_dir
from hsync_common.models.sentinel import is_sentinel_file
from hsync_common.path_validation import (
    resolve_within,
    validate_remote_relpath,
)
from hsync_common.permissions import (
    get_permissions,
    same_shared_permissions,
    sanitize_remote_permissions,
)
from loguru import logger as log
from requests import RequestException

from hsync_client.config.constants import (
    HSYNCKEEP_FILENAME,
    ActionLabel,
)
from hsync_client.config.model import deletions_are_kept
from hsync_client.p2p.inventory import NOOP_INVENTORY_OBSERVER, InventoryObserver
from hsync_client.sync import paths
from hsync_client.sync.folder_size import _bucket_key
from hsync_client.sync.paths import _directory_permissions_diverge, _in_subdir_rel
from hsync_client.sync.sentinels import ensure_sentinel
from hsync_client.utils.http import bucket_uri, remote_post
from hsync_client.utils.paths import absolute_path_length_ok
from hsync_client.utils.permissions import set_permissions_on_dir

# ── Directory permission converge (dir chmod) ─────────────────────────────
# Directories carry no content hash and never appear in the /files listing, so
# the reconcile compares the dedicated /dirs listing against the local tree and
# applies the authoritative peer's mode when it diverges. This runs only inside
# sync() — never in previews: a dry-run calls get_sync_actions(persist_state=False)
# directly and never reaches this path.


def _dir_converge_enabled(p2p_mode: bool) -> bool:
    """Whether the current cycle reconciles directory modes from the peer.

    The authoritative peer (central server in download-only, P2P master
    always) owns directory modes; this node mirrors them.

    * ``upload-only`` — never: this node pushes content and takes nothing
      back, so a remote mode must not be forced onto the local tree.
    * P2P (``p2p_mode``) — always otherwise. The master is the guaranteed
      source of the whole tree and the slave is its replica, but a directory
      mode has no representation in the /files listing: it travels as a live
      dir event only. Any dropped event (WSS drop during a burst, watcher
      gap, reconnect window) would therefore leave a divergence no later
      cycle could ever repair — the periodic reconcile makes mode parity
      eventually consistent instead of event-delivery dependent.
    * Remote central server — only in ``download-only``: there mirroring the
      server *is* the contract. In bidirectional mode the local modes are
      user intent (the server only stores file-backed parents whose modes are
      mkdir defaults), so they are never rewritten from the listing.
    """
    direction = paths.CONFIG.get("SYNC_DIRECTION", "bidirectional")
    if direction == "upload-only":
        return False
    return p2p_mode or direction == "download-only"


def converge_directory_permissions(remote_dirs: list[dict]) -> None:
    """Apply divergent remote directory permissions locally.

    Each entry is validated (untrusted wire input) and compared against the
    local directory mode; on divergence the authoritative peer's mode wins.
    A directory that does not exist locally yet is skipped — the caller runs
    this after the transfers, so every directory of the replicated tree is
    already present and a missing entry can only be a directory the peer
    itself does not materialise. Every chmod is best-effort — a failure is
    logged and never aborts the cycle.
    """
    for info in remote_dirs:
        remote_permissions = info.get("permissions") if isinstance(info, dict) else None
        if not isinstance(remote_permissions, str):
            continue
        rel = _safe_remote_dir_rel(info, log_unsafe=True)
        if rel is None:
            continue
        # Hidden check on the ABSOLUTE path: the ignore matcher compares
        # slash-joined patterns, so a relative path could miss (or falsely
        # match) directory-prefix rules.
        if is_hidden_dir(str(Path(paths.CONFIG["LOCAL_BUCKET"]) / rel)):
            continue
        local_dir = Dir.get(rel, paths.CONFIG["LOCAL_BUCKET"])
        if local_dir is None or not local_dir.path:
            continue
        try:
            sanitized = sanitize_remote_permissions(remote_permissions)
        except ValueError:
            continue
        if same_shared_permissions(local_dir.permissions or "", sanitized):
            continue
        if not _directory_permissions_diverge(local_dir.permissions, sanitized):
            # A lossy host cannot represent a non-writable directory (it always
            # keeps its tree traversable), so converging would ping-pong 555/755.
            log.debug(
                'Skipping directory permission converge on a lossy host: "{}" ({} -> {})',
                local_dir.path,
                local_dir.permissions,
                sanitized,
            )
            continue
        try:
            set_permissions_on_dir(local_dir.path, sanitized)
            log.debug('Permission-only converge (remote): "{}" ({})', local_dir.path, sanitized)
        except OSError as e:
            log.warning(f'Could not set directory permissions for "{local_dir.path}": {e}')


def _safe_remote_dir_rel(info: object, *, log_unsafe: bool) -> str | None:
    """Return the safe bucket-relative path of one ``/dirs`` entry.

    The entry is peer-supplied: normalize the separator, then reject anything
    ``validate_remote_relpath`` considers absolute, traversal or out of scope.
    Refusals are logged only for the creation path; the read-only callers skip
    them silently.
    """
    if not isinstance(info, dict):
        return None
    rel = info.get("path")
    if not isinstance(rel, str):
        return None
    rel = rel.replace("\\", "/").strip("/")
    if not rel:
        return None
    if validate_remote_relpath(rel) is None:
        if log_unsafe:
            log.warning(f"{ActionLabel.SECURITY} Ignoring unsafe remote directory entry: {rel!r}")
        return None
    bucket = paths.CONFIG.get("LOCAL_BUCKET")
    if bucket and resolve_within(bucket, rel) is None:
        if log_unsafe:
            log.warning(
                f"{ActionLabel.SECURITY} Remote directory leaves the bucket through a "
                f"symlink, ignoring: {rel!r}"
            )
        return None
    return rel


def _remote_dir_rels(remote_dirs: list[dict]) -> set[str]:
    """Return the safe, in-scope relative paths of a ``/dirs`` listing."""
    filter_path = paths.CONFIG.get("FILTER_PATH")
    rels: set[str] = set()
    for info in remote_dirs:
        rel = _safe_remote_dir_rel(info, log_unsafe=False)
        if rel is None:
            continue
        if filter_path and not _in_subdir_rel(rel, filter_path):
            continue
        rels.add(rel)
    return rels


def _listed_dirs(local_files: Iterable[dict], local_bucket: str) -> set[str]:
    """Bucket-relative directories holding, at any depth, an entry of *local_files*."""
    dirs: set[str] = set()
    for entry in local_files:
        parent = _bucket_key(str(entry.get("filepath") or ""), local_bucket).rpartition("/")[0]
        while parent and parent not in dirs:
            dirs.add(parent)
            parent = parent.rpartition("/")[0]
    return dirs


def _marked_dirs(local_files: Iterable[dict], local_bucket: str) -> set[str]:
    """Bucket-relative directories whose ``.hsynckeep`` *local_files* names."""
    dirs: set[str] = set()
    for entry in local_files:
        key = _bucket_key(str(entry.get("filepath") or ""), local_bucket)
        if key and is_sentinel_file(key):
            dirs.add(key.rpartition("/")[0])
    return dirs


def _remove_marked_dir(directory: str, inventory_observer: InventoryObserver) -> bool:
    """Remove *directory* when its ``.hsynckeep`` is its only entry.

    Ignored files count as entries here: they are user data the sync never saw.
    """
    marker = os.path.join(directory, HSYNCKEEP_FILENAME)
    try:
        if os.listdir(directory) != [HSYNCKEEP_FILENAME]:
            return False
        os.unlink(marker)
    except OSError:
        return False
    try:
        os.rmdir(directory)
    except OSError:
        ensure_sentinel(directory)
        return False
    # The watcher may not run yet (first cycle), so the inventory is told here:
    # the master would otherwise keep reporting the directory as pending.
    inventory_observer.remove_file(marker)
    return True


def sweep_empty_local_dirs(
    remote_dirs: list[dict],
    *,
    local_files: list[dict],
    p2p_mode: bool = False,
    inventory_observer: InventoryObserver = NOOP_INVENTORY_OBSERVER,
) -> int:
    """Remove local directories that are empty and absent from the peer.

    A directory has no tombstone, so a folder whose last file was deleted on
    another device leaves an empty shell here. It runs before the directory
    reconcile of the same cycle, so the shell is removed rather than published
    back to the peer as a missing directory. The sweep runs only with a
    *successful* ``/dirs`` listing (fail-closed: an unreachable or older peer
    never triggers a removal), only removes a directory the OS refuses to keep
    because it is non-empty (``rmdir`` fails, nothing is touched), and is
    suspended when deletions are kept (``keep`` policy) or when this node is
    the source (``upload-only``, where a local empty folder is user intent).

    Only a directory that held an entry of *local_files*, the listing this cycle
    started from, can be such a shell: the cycle marks every directory that is
    empty at its start. One missing from that listing was created meanwhile, and
    *remote_dirs* may simply predate it.

    A ``.hsynckeep`` marker keeps its directory, because it may be a folder
    created here on purpose. The exception is a P2P ``download-only`` device: it
    mirrors the master, so a directory holding only its marker goes like any
    local-only file, when *local_files* names the marker.

    Consumers: hsync-client's ``sync()`` only (the desktop and Android drive the
    same engine, so they inherit it).

    Returns:
        The number of removed directories.
    """
    if deletions_are_kept(paths.CONFIG):
        return 0
    direction = paths.CONFIG.get("SYNC_DIRECTION", "bidirectional")
    if direction == "upload-only":
        return 0
    if paths.CONFIG.get("DRYRUN"):
        return 0

    remote_rels = _remote_dir_rels(remote_dirs)
    local_bucket = paths.CONFIG["LOCAL_BUCKET"]
    filter_path = paths.CONFIG.get("FILTER_PATH")
    mirrors_master = p2p_mode and direction == "download-only"
    listed = _listed_dirs(local_files, local_bucket)
    marked = _marked_dirs(local_files, local_bucket) if mirrors_master else set()
    removed = 0
    for root, _dirs, _files in os.walk(local_bucket, topdown=False):
        rel = os.path.relpath(root, local_bucket).replace("\\", "/")
        if rel == "." or rel in remote_rels or rel not in listed:
            continue
        if filter_path and not _in_subdir_rel(rel, filter_path):
            continue
        if validate_remote_relpath(rel) is None:
            continue
        # Fail-safe for a destructive operation: a dot-directory is never swept,
        # whatever the ignore matcher's root happens to be.
        if any(part.startswith(".") for part in rel.split("/")):
            continue
        if is_hidden_dir(root):
            continue
        if rel in marked:
            if not _remove_marked_dir(root, inventory_observer):
                continue
        else:
            try:
                os.rmdir(root)
            except OSError:
                # Non-empty (still holds content) or not removable: keep it.
                continue
        # Reconciled, not watched: that is why the label carries no origin
        # prefix. INFO because a folder the user could see is gone.
        log.info(f'{ActionLabel.DELETE} "{root}" (empty directory not on the peer)')
        removed += 1
    return removed


def _create_missing_local_dirs(
    remote_dirs: list[dict], *, direction: str, filter_path: Any, local_root: Path
) -> set[str]:
    """Create every safe remote directory missing locally; return the remote set.

    Skipped per-entry in ``upload-only``, where this node takes nothing back.
    """
    remote_paths: set[str] = set()
    for info in remote_dirs:
        rel = _safe_remote_dir_rel(info, log_unsafe=True)
        if rel is None:
            continue
        if filter_path and not _in_subdir_rel(rel, filter_path):
            continue
        remote_paths.add(rel)
        if direction == "upload-only":
            continue
        full = local_root / rel
        if is_hidden_dir(str(full)):
            continue
        if full.is_dir():
            continue
        if not absolute_path_length_ok(str(full)):
            log.warning(
                f'{ActionLabel.SKIP} Directory path exceeds this platform limit; skipping "{full}"'
            )
            continue
        try:
            full.mkdir(parents=True, exist_ok=True)
            log.debug(f'Reconciled directory (remote): "{full}"')
        except OSError as e:
            log.warning(f'Could not create directory "{full}": {e}')
    return remote_paths


def _post_missing_remote_dirs(
    local_bucket: str, remote_set: set[str], filter_path: Any, uri: str, cid: Any
) -> None:
    """POST every safe local directory missing remotely to the peer (P2P only)."""
    for root, dirs, _files in walk(local_bucket):
        # Hidden check on the absolute path: the matcher compares path
        # components, so a bare basename can miss (or falsely match) a rule.
        dirs[:] = [d for d in dirs if not is_hidden_dir(os.path.join(root, d))]
        rel = os.path.relpath(root, local_bucket).replace("\\", "/")
        if rel == "." or rel in remote_set:
            continue
        if filter_path and not _in_subdir_rel(rel, filter_path):
            continue
        if not rel or validate_remote_relpath(rel) is None:
            continue
        params: dict[str, str] = {"path": rel}
        if cid:
            params["cid"] = str(cid)
        # Canonical reader: on a lossy host the synthetic NTFS 666/777 must
        # never reach a POSIX peer (it would chmod its tree to them).
        with suppress(OSError):
            params["permissions"] = get_permissions(root)
        try:
            response = remote_post(uri, params=params)
            if response.status_code not in (200, 201, 204):
                log.warning(f'Create directory request failed for "{rel}": {response.status_code}')
            else:
                log.debug(f'Reconciled directory (local): "{root}"')
        except RequestException as e:
            log.warning(f'Could not create remote directory "{rel}": {e}')


def reconcile_directories(remote_dirs: list[dict], *, p2p_mode: bool) -> None:
    """Create the directory entries that exist on only one side (create-only).

    Directories have no content hash and no tombstones, so a periodic
    bidirectional creation could resurrect one that a peer deleted while the
    other side still holds it. This runs only on the first cycle of a process
    (``sync(reconcile_dirs=True)``): it closes the startup gap — directories
    that existed before the realtime channel connected — while later changes
    keep travelling as live events. Nothing is ever deleted here.

    * remote → local: create every safe remote directory missing locally
      (skipped in ``upload-only``, where this node takes nothing back).
    * local → remote: POST every safe local directory missing remotely to the
      peer's ``/dirs`` endpoint (P2P only; skipped in ``download-only``).
    """
    direction = paths.CONFIG.get("SYNC_DIRECTION", "bidirectional")
    filter_path = paths.CONFIG.get("FILTER_PATH")
    local_bucket = paths.CONFIG["LOCAL_BUCKET"]
    local_root = Path(local_bucket)

    remote_paths = _create_missing_local_dirs(
        remote_dirs, direction=direction, filter_path=filter_path, local_root=local_root
    )
    if not p2p_mode or direction == "download-only":
        return
    uri = bucket_uri(paths.CONFIG, "dirs")
    _post_missing_remote_dirs(
        local_bucket,
        {p.rstrip("/") for p in remote_paths},
        filter_path,
        uri,
        paths.CONFIG.get("CID"),
    )
