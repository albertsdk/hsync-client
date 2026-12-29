# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso
"""File and directory update application."""

from pathlib import Path

from hsync_common.fs import atomic_copy
from hsync_common.models.arbitration import unused_conflicted_copy_name
from hsync_common.models.dir import Dir
from hsync_common.models.file import (
    File,
    invalidate_sha256_cache,
)
from hsync_common.models.version import (
    SyncDecision,
    resolve_three_way,
)
from hsync_common.path_validation import (
    is_safe_symlink_target,
    resolve_within,
)
from hsync_common.symlink_fs import SymlinkResult, materialize_symlink
from loguru import logger as log

from hsync_client.config.constants import (
    ActionLabel,
)
from hsync_client.p2p.inventory import NOOP_INVENTORY_OBSERVER, InventoryObserver
from hsync_client.p2p.sources import P2PSourceResolver
from hsync_client.runtime.errors import (
    ConflictCopyError,
    DownloadPostponedError,
    PermanentDownloadError,
    RemoteVersionChangedError,
)
from hsync_client.state import sync_state
from hsync_client.state.local_plan import plan_local_content
from hsync_client.sync import paths
from hsync_client.sync.failures import (
    _clear_download_deferral,
    record_download_error,
    should_skip_download,
)
from hsync_client.sync.paths import (
    _directory_permissions_diverge,
    _parse_advertised_version,
    _permissions_diverge,
)
from hsync_client.sync.reconcile import (
    _apply_decided_metadata,
    _chronological_inputs,
    _metadata_only_decision,
)
from hsync_client.sync.trash import delete_local_file, store_for_folder
from hsync_client.telemetry.events import (
    UiEventName,
    emit_event,
)
from hsync_client.utils.paths import absolute_path_length_ok, make_dirs_recorded
from hsync_client.utils.permissions import set_permissions, set_permissions_on_dir


def _save_conflict_copy(file: File) -> str | None:
    """
    Preserve a locally-modified file before a conflicting download overwrites it.

    Invoked on ``conflict_download`` (the remote won the causal tie-break):
    local and remote diverged concurrently and the remote content is taken, so
    the local content is copied to
    ``<stem>_conflicted_copy_<ISO8601-UTC>_<cid>.<ext>`` — the same naming
    convention the server uses (``arbitration.py``) so conflict copies are
    consistent regardless of which side detected the divergence.

    Args:
        file: The file whose local content is about to be overwritten.

    Returns:
        The path of the conflict copy, or None when there is nothing to save.

    Raises:
        ConflictCopyError: The local content exists but could not be copied; the
            caller must leave it in place.
    """
    if not file.filepath:
        return None

    # ``file.filepath`` may be bucket-relative (files parsed from a remote
    # listing in get_sync_actions) or absolute (real-time events). The guard
    # and the copy below must operate on the *actual local file*, so a
    # relative path is resolved against LOCAL_BUCKET first — a raw relative
    # path would be evaluated against the process cwd and silently skip the
    # preservation, losing the divergent local content.
    raw = Path(file.filepath)
    if raw.is_absolute():
        src_path = raw
    else:
        from hsync_client.transfer.download import _local_dest_path

        resolved = _local_dest_path(file)
        if resolved is None:
            log.warning(
                f"{ActionLabel.SECURITY} Refusing to preserve unsafe conflict path "
                f'"{file.filepath}"'
            )
            return None
        src_path = Path(resolved)

    if not src_path.exists():
        return None
    conflict_path = unused_conflicted_copy_name(str(src_path), paths.CONFIG.get("CID", ""))
    try:
        atomic_copy(src_path, conflict_path)
        log.warning(
            f'{ActionLabel.CONFLICT} "{src_path}" lost the causal tie-break; '
            f'local copy saved as "{conflict_path}"'
        )
        emit_event(
            UiEventName.conflict_resolved,
            file=str(src_path),
            conflict_copy=conflict_path,
            winner="remote",
        )
        return conflict_path
    except OSError as e:
        raise ConflictCopyError(f'Could not save conflict copy for "{src_path}": {e}') from e


def materialize_symlink_preserving(link_path: str, target: str, bucket: str) -> SymlinkResult:
    """Materialise an inbound symlink without losing a regular file in its place.

    A file still equal to the last-synced version goes to the trash, like any
    deletion a peer sent; one edited here since then is kept as a conflicted copy.

    Consumers: the reconcile (``hsync_client/transfer/symlink.py``), the live
    events (``hsync_client/sync/event_dispatch.py``) and the p2p master
    (``hsync_client/p2p/endpoints/mutation.py``).

    Raises:
        ConflictCopyError: The edited file could not be kept; it is untouched.
    """
    path = Path(link_path)
    if (
        path.is_file()
        and not path.is_symlink()
        and target
        and is_safe_symlink_target(link_path, target, bucket)
    ):
        local = File.get(link_path)
        synced_hash = sync_state.get_synced_hash(link_path)
        if local is not None and synced_hash and local.sha256sum == synced_hash:
            delete_local_file(store_for_folder(bucket), link_path)
        else:
            _save_conflict_copy(File(filepath=link_path))
    return materialize_symlink(link_path, target, bucket)


def update_dir(data: dict, *, create: bool = True) -> Dir | None:
    """
    Update a local directory based on remote event data.

    Creates the directory if it doesn't exist, or updates its
    permissions if they differ from remote.

    Args:
        data: Dictionary with directory metadata from remote event.
        create: Whether a missing directory may be materialised. Callers pass
            ``False`` for a ``modified`` event: it presupposes the directory
            exists, so a stale one (the ``IN_ATTRIB`` burst a deletion emits on
            each directory it empties) must never bring back a removed tree.

    Returns:
        Dir object representing the local directory, or None if invalid or
        absent while ``create`` is False.
    """
    # Remote event data is untrusted input: ``resolve_within`` refuses unsafe
    # relpaths and, beyond lexical safety, a symlink *inside* the bucket that
    # could redirect the mkdir/permission change outside it.
    if resolve_within(paths.CONFIG["LOCAL_BUCKET"], str(data.get("path", ""))) is None:
        log.warning(
            f'{ActionLabel.SECURITY} Rejected unsafe remote directory: "{data.get("path")}"'
        )
        return None

    # Get local directory if it exists
    dir = Dir.get(data["path"], paths.CONFIG["LOCAL_BUCKET"])

    if dir:
        # Directory exists - check if permissions need updating
        dir_data = Dir.from_dict(data, paths.CONFIG["LOCAL_BUCKET"])
        remote_permissions = dir_data.permissions
        if (
            dir.path
            and remote_permissions
            and _directory_permissions_diverge(dir.permissions, remote_permissions)
        ):
            dir.permissions = remote_permissions
            set_permissions_on_dir(dir.path, remote_permissions)
    else:
        if not create:
            log.debug(
                f"{ActionLabel.SKIP} Directory absent, not re-created by a modification: "
                f'"{data.get("path")}"'
            )
            return None
        # Directory doesn't exist - create it
        dir = Dir.from_dict(data, paths.CONFIG["LOCAL_BUCKET"])
        if dir.path:
            if not absolute_path_length_ok(dir.path):
                log.warning(
                    f"{ActionLabel.SKIP} Directory path exceeds this platform limit; "
                    f'skipping "{dir.path}"'
                )
                return dir
            make_dirs_recorded(dir.path)
            emit_event(UiEventName.dir_created, path=dir.path)
            if dir.permissions:
                set_permissions_on_dir(dir.path, dir.permissions)

    return dir


def _download_remote_version(
    file_data: File,
    inventory_observer: InventoryObserver,
    source_resolver: P2PSourceResolver | None,
) -> bool:
    """Download one remote version; True on success, False when skipped/failed.

    Skips a file that already failed permanently in this cycle (a realtime event
    re-queuing while the full sync runs) and records new permanent failures.
    """
    if should_skip_download(file_data):
        log.debug('Skipping failed or deferred download: "{}"', file_data.filepath)
        return False
    # Import here to avoid circular import
    from hsync_client.transfer.download import download_file

    try:
        downloaded = download_file(
            file_data,
            inventory_observer=inventory_observer,
            source_resolver=source_resolver,
            refresh_peer_sources=source_resolver is not None,
        )
    except DownloadPostponedError as e:
        log.debug(str(e))
        return False
    except (RemoteVersionChangedError, PermanentDownloadError) as e:
        record_download_error(file_data, e)
        return False
    if downloaded is False:
        return False
    _clear_download_deferral(file_data)
    return True


def _replace_local_with_remote(
    file: File,
    data: dict,
    file_data: File,
    inventory_observer: InventoryObserver,
    source_resolver: P2PSourceResolver | None,
) -> None:
    """Content differs: decide via the causal matrix (ADR-0022), then download."""
    # The remote side is the advertised version (if any) on the event's src
    # File; the local side is the effective stored version. The wall clock is
    # never consulted.
    remote_vclock, remote_corrected = _parse_advertised_version(data.get("version"))
    local_vclock = None
    local_corrected = 0
    base_hash = None
    if file.filepath:
        eff, base_hash = sync_state.local_version_and_base(
            file.filepath, file.sha256sum, remote_vclock
        )
        local_vclock = eff["vclock"] if eff else None
        local_corrected = eff.get("corrected_mtime", 0) if eff else 0
    local_corrected, remote_corrected, mtime_uncertainty = _chronological_inputs(
        int(local_corrected), int(remote_corrected)
    )
    decision = resolve_three_way(
        file.sha256sum or None,
        local_vclock,
        file_data.sha256sum or None,
        remote_vclock,
        base_hash,
        local_corrected_mtime=local_corrected,
        remote_corrected_mtime=remote_corrected,
        mtime_uncertainty=mtime_uncertainty,
    )
    # upload: the event carries content the local edit already descends from.
    # conflict_upload: local wins the tie-break. Either way the local content stays
    # and is uploaded on the next reconcile. No conflict copy is saved.
    if decision in (SyncDecision.upload, SyncDecision.conflict_upload):
        log.debug(
            'Keeping the local version of "{}" ({}): it is uploaded on the next reconcile',
            file_data.filepath,
            decision.value,
        )
        inventory_observer.upsert(file)
        return
    # conflict_download: remote wins tie-break — preserve the local copy first.
    if decision is SyncDecision.conflict_download:
        try:
            _save_conflict_copy(file)
        except ConflictCopyError as e:
            log.error(f'Not downloading "{file_data.filepath}": {e}')
            return
    # download / dominance: take the remote version silently.
    file_data = File.from_dict(data, paths.CONFIG["LOCAL_BUCKET"])
    plan_local_content(file_data, file.sha256sum)
    if not _download_remote_version(file_data, inventory_observer, source_resolver):
        return
    # Invalidate cached SHA-256 — file content has changed
    if file_data.filepath:
        invalidate_sha256_cache(file_data.filepath)


def _converge_identical_content(
    file: File, data: dict, file_data: File, inventory_observer: InventoryObserver
) -> None:
    """Content identical: converge metadata by logical version, then upsert.

    A plain ``touch`` announced by a peer still converges by *logical version*,
    never by the wall clock (ADR-0054): adopt the peer's mtime when it wins,
    decided by the same helper as the reconcile (``_metadata_only_decision``) so
    the realtime and reconcile paths never disagree. An ahead local side pushes
    its own metadata on the next reconcile.
    """
    remote_vclock, remote_corrected = _parse_advertised_version(data.get("version"))
    if file.filepath:
        local_eff, _base = sync_state.local_version_and_base(file.filepath, file.sha256sum)
        adopt, apply_corrected = _metadata_only_decision(
            direction=paths.CONFIG.get("SYNC_DIRECTION", "bidirectional"),
            adopt_on_tie=True,
            local_vclock=local_eff["vclock"] if local_eff else None,
            remote_vclock=remote_vclock,
            # The live on-disk corrected mtime is the local claim (the stored
            # snapshot can be stale).
            local_corrected=int(sync_state._corrected_mtime_of(file.filepath)),
            remote_corrected=int(remote_corrected),
            abs_path=file.filepath,
            remote_raw_mtime=int(file_data.mtime or 0),
        )
        if adopt:
            _apply_decided_metadata(
                file.filepath,
                apply_corrected=apply_corrected,
                corrected_mtime=int(remote_corrected),
                raw_mtime=int(file_data.mtime or 0),
            )
            sync_state.merge_and_record(file.filepath, file.sha256sum, remote_vclock)
    if _permissions_diverge(file.permissions, file_data.permissions):
        # Only permissions differ - update them
        if file_data.permissions:
            set_permissions(file_data.filepath, file_data.permissions)
    else:
        log.debug('File not changed: "{}"', file_data.filepath)
    inventory_observer.upsert(file)


def update_file(
    data: dict,
    inventory_observer: InventoryObserver = NOOP_INVENTORY_OBSERVER,
    source_resolver: P2PSourceResolver | None = None,
) -> None:
    """
    Update a local file based on remote event data.

    Downloads the file if it doesn't exist locally or if the
    SHA-256 checksum differs. Updates permissions if only they differ.

    Args:
        data: Dictionary with file metadata from remote event.
    """
    # Remote event data is untrusted input: ``resolve_within`` refuses unsafe
    # relpaths and, beyond lexical safety, a symlink *inside* the bucket that
    # could redirect local metadata operations outside it.
    if resolve_within(paths.CONFIG["LOCAL_BUCKET"], str(data.get("filepath", ""))) is None:
        log.warning(f'{ActionLabel.SECURITY} Rejected unsafe remote file: "{data.get("filepath")}"')
        return

    file_data = File.from_dict(data, paths.CONFIG["LOCAL_BUCKET"], False)

    if not file_data.filepath:
        log.error("Invalid file data: missing filepath")
        return

    if not Path(file_data.filepath).exists():
        # File doesn't exist locally - download it
        _download_remote_version(
            File.from_dict(data, paths.CONFIG["LOCAL_BUCKET"]), inventory_observer, source_resolver
        )
        return

    file = File.get(file_data.filepath)
    if file and file.sha256sum != file_data.sha256sum:
        _replace_local_with_remote(file, data, file_data, inventory_observer, source_resolver)
    elif file is not None:
        _converge_identical_content(file, data, file_data, inventory_observer)
