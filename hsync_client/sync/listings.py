# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso
"""Local/remote listings, dirs and tombstone transport."""

import os
import stat
import time
from collections.abc import Mapping
from concurrent.futures import ThreadPoolExecutor, as_completed
from errno import EACCES, EBUSY, EIO, ENOENT, ENOTDIR
from os import walk
from pathlib import Path
from typing import NamedTuple, cast
from unicodedata import normalize

from hsync_common.ignore import should_skip
from hsync_common.listing import iter_bucket_entries
from hsync_common.models.file import File, is_hidden_file
from hsync_common.models.symlink import Symlink
from hsync_common.models.tombstone import TombstoneEntry, relpath_in_bucket
from hsync_common.path_validation import (
    is_internal_name,
    resolve_within,
    validate_remote_relpath,
)
from loguru import logger as log
from requests import RequestException

from hsync_client.config.constants import (
    WORKER_MEMORY_BUDGET_BYTES,
    ActionLabel,
)
from hsync_client.p2p.inventory import InventoryObserver
from hsync_client.runtime.errors import (
    BucketMissingError,
    NetworkError,
    ServerError,
)
from hsync_client.runtime.retry import retry_on_network_error, transfer_retry_params
from hsync_client.state import sync_state
from hsync_client.sync import paths
from hsync_client.sync.collisions import _raw_entry_relpath
from hsync_client.sync.folder_size import emit_folder_size
from hsync_client.sync.maintenance import (
    _count_unreadable_file,
    _unreadable_lock,
    _unreadable_total,
    _warn_invalid_names,
    _warn_unreadable_files,
)
from hsync_client.sync.paths import _check_auth_status, _in_subdir, _in_subdir_rel
from hsync_client.telemetry.events import (
    emit_warning_cleared,
    event_channel_ready,
    set_link_status,
)
from hsync_client.utils.http import bucket_uri, remote_get, remote_post


def _collect_listings(
    inventory_observer: InventoryObserver,
) -> tuple[list[dict], list[dict]]:
    """Snapshot local and remote file lists and publish folder-size status."""
    local_files = get_files_local()
    inventory_observer.replace_snapshot(local_files)
    remote_files = get_files_remote()
    emit_folder_size(local_files, remote_files)
    if not paths.CONFIG.get("P2P_MODE") and event_channel_ready():
        # The REST round proves the data plane works, so report "connected" here
        # instead of waiting for the event channel, which connects *after* the
        # initial sync. A refused channel keeps the status at "waiting".
        set_link_status("connected")
    return local_files, remote_files


class DiskSnapshot(NamedTuple):
    """What the disk holds, and the directories whose content could not be listed.

    ``unreadable`` holds bucket-relative paths (``""`` is the bucket itself): a
    file missing from ``paths`` may still exist under one of them, so its absence
    is no proof of a deletion.
    """

    paths: list[str]
    unreadable: list[str]

    def hides(self, relpath: str) -> bool:
        """Whether *relpath* lies under a directory that could not be listed."""
        rel = normalize("NFC", relpath)
        return any(not d or rel.startswith(f"{d}/") for d in self.unreadable)


def _outside_unreadable(remote_files: list[dict], disk: DiskSnapshot) -> list[dict]:
    """The remote entries this device can judge.

    What sits in a directory it cannot list looks missing here: planning it would
    download over a copy, maybe edited, that nobody could read.
    """
    if not disk.unreadable:
        return remote_files
    bucket = paths.CONFIG["LOCAL_BUCKET"]
    return [e for e in remote_files if not disk.hides(_raw_entry_relpath(e, bucket) or "")]


def _retain_merge_bases(local_files: list[dict], disk: DiskSnapshot) -> None:
    """Drop merge bases for vanished files so the version store stays bounded.

    An incomplete snapshot drops nothing: the store is keyed by hash, so the
    entries of an unreadable directory cannot be told from the vanished ones.
    Neither can those outside ``--subdir``, whose deletions wait for a full run.
    An ignored path keeps no merge base: it is outside the sync scope, so
    deleting it later never propagates.
    """
    if disk.unreadable or paths.CONFIG.get("FILTER_PATH"):
        return
    # Drop merge-base records for files that no longer exist locally so the
    # version store stays bounded (downloads re-record after transfer).
    # ``local_files`` entries carry bucket-relative paths, so resolve them
    # against LOCAL_BUCKET: ``retain`` expects absolute paths and a bare
    # relative path would never match a recorded entry, silently dropping
    # every merge base at the end of each cycle. The existence snapshot adds
    # what is on disk but could not be listed; ignored paths stay out of it.
    listed_abs = []
    for file_info in local_files:
        fp = str(file_info.get("filepath", ""))
        if not fp:
            continue
        p = Path(fp)
        listed_abs.append(
            str(p) if p.is_absolute() else str(Path(paths.CONFIG["LOCAL_BUCKET"]) / fp)
        )
    sync_state.retain(listed_abs + [p for p in disk.paths if not is_hidden_file(p)])


# =============================================================================
# File List Retrieval
# =============================================================================


def _get_single_file_metadata(file_path: str) -> dict | None:
    """
    Get metadata for a single file or symlink (used for parallel processing).

    Retries up to 3 times with exponential backoff if the file is
    temporarily locked or inaccessible (common with files being written).

    Args:
        file_path: Full path to the file.

    Returns:
        File or Symlink metadata dictionary or None if file cannot be read.
    """
    # Symlink first: emit a symlink entry without computing a content hash.
    if os.path.islink(file_path):
        link = Symlink.get(file_path)
        if link is not None:
            return link.to_dict()
        return None

    # Retry up to 3 times for transient file access errors
    max_retries = 3
    retry_errors = (
        EACCES,
        EBUSY,
        EIO,
        ENOENT,
    )  # Permission denied, resource busy, I/O error, no such file

    for attempt in range(max_retries):
        try:
            file_obj = File.get(file_path)
            if file_obj:
                # The listing is the untyped wire shape (``list[dict]``).
                return cast(dict, file_obj.to_dict())
            # No coherent snapshot: gone, unreadable, or still being written
            # (``File.get`` never publishes a torn size/digest pair). The next
            # cycle or watcher event retries, so there is nothing to retry here.
            return None
        except OSError as e:
            if e.errno in retry_errors and attempt < max_retries - 1:
                wait_time = 0.1 * (2**attempt)  # Exponential backoff: 0.1s, 0.2s, 0.4s
                log.debug(
                    f"Retry {attempt + 1}/{max_retries} for {file_path}: {e} (waiting {wait_time}s)"
                )
                time.sleep(wait_time)
                continue
            # Non-retryable error or max retries reached
            log.warning(f"Error reading file metadata for {file_path}: {e}")
            _count_unreadable_file()
            return None
        except Exception as e:
            # Unexpected error - log and return None
            log.warning(f"Error reading file metadata for {file_path}: {e}")
            _count_unreadable_file()
            return None

    return None


def _cached_file_metadata(file_path: str) -> dict | None:
    """The metadata of a regular file whose digest the cache already holds.

    ``None`` sends the path to :func:`_get_single_file_metadata`, which owns the
    symlink re-check, the hashing and the retries. A warm entry costs one
    ``lstat`` (for a non-link it equals the ``stat`` the digest check needs, and
    it never follows a link swapped in after the walk), and answering it on the
    calling thread spares a pool task: under the GIL, eight workers contending
    over stat-sized tasks are several times slower than one thread.
    """
    try:
        file_stat = os.lstat(file_path)
    except OSError:
        return None
    if stat.S_ISLNK(file_stat.st_mode):
        return None
    hit = File._cached_from_stat(file_path, file_stat)
    return cast(dict, hit.to_dict()) if hit is not None else None


def _get_optimal_workers(file_count: int) -> int:
    """
    Calculate optimal number of worker threads for parallel file processing.

    Uses the effective CPU quota (cgroup-aware, reflects container limits)
    to determine parallelism, with a configurable maximum and sensible
    defaults for different workload sizes. When a cgroup memory limit is
    detected (containers), it additionally caps parallelism so the worker
    pool's combined memory footprint stays within the limit; on bare metal
    the memory probe is None and only the CPU quota applies.

    Args:
        file_count: Number of files to process.

    Returns:
        Optimal number of worker threads.
    """
    # Resolve the effective CPU core count. Inside a container the cgroup
    # quota bounds the host cores; on bare metal the host count applies.
    # Default to 4 if every probe fails.
    try:
        from hsync_common.runtime import effective_cpu_count, get_memory_limit_bytes

        cpu_cores = effective_cpu_count()
        mem_limit = get_memory_limit_bytes()
    except Exception:
        cpu_cores = 4
        mem_limit = None

    # Memory-derived worker cap: bounded by the per-worker working set
    # (``WORKER_MEMORY_BUDGET_BYTES``). Floor of 1 worker; None (bare metal or
    # unknown) leaves the CPU-derived cap untouched.
    resource_cap = cpu_cores
    if mem_limit is not None:
        mem_workers = max(1, mem_limit // WORKER_MEMORY_BUDGET_BYTES)
        resource_cap = min(resource_cap, mem_workers)

    # Allow configuration via environment variable
    env_max = os.environ.get("HSYNC_MAX_FILE_WORKERS")
    if env_max:
        try:
            max_allowed = int(env_max)
            return min(max_allowed, file_count, resource_cap)
        except ValueError:
            pass

    # For small file counts, don't over-parallelize. The resource cap is
    # intentionally not applied to this trivial 2-worker floor (mirroring the
    # existing non-application of the CPU quota here).
    if file_count < 10:
        return min(2, file_count)

    # For medium file counts, use moderate parallelism
    if file_count < 100:
        return min(4, file_count, resource_cap)

    # For large file counts, use more parallelism but cap at 8
    # to avoid overwhelming the system with too many threads
    return min(8, file_count, resource_cap)


def get_files_local() -> list[dict]:
    """
    Get list of all local files with their metadata.

    Walks the local bucket directory recursively, skipping hidden
    files and directories. Returns file metadata sorted by mtime
    ascending (oldest first) to prioritize updating older files.

    Uses parallel processing for SHA-256 computation to improve performance
    on systems with multiple CPU cores. The number of worker threads
    is automatically determined based on CPU cores and file count.

    Returns:
        List of file metadata dictionaries.
    """
    # An unavailable folder lists nothing: the cycle, preview and serving pass
    # gate on bucket_availability() and report the condition once. Re-anchoring a
    # marker-less tracked folder here would reopen its state against an empty
    # mount point (ADR-0025).
    if not Path(paths.CONFIG["LOCAL_BUCKET"]).is_dir():
        log.warning(
            f"Local directory '{paths.CONFIG['LOCAL_BUCKET']}' does not exist during synchronization"
        )
        return []

    # The walk already classifies every entry as a safe symlink (it yields the
    # Symlink) or a regular file (None). Reuse that classification: symlinks
    # need no second lstat/readlink and no worker task; only regular files go
    # through the metadata pool.
    filter_path = paths.CONFIG.get("FILTER_PATH")
    symlink_entries: list[dict] = []
    regular_paths: list[str] = []
    invalid_names: list[str] = []
    for abs_path, link in iter_bucket_entries(paths.CONFIG["LOCAL_BUCKET"]):
        if filter_path and not _in_subdir(abs_path, filter_path):
            continue
        relative = relpath_in_bucket(abs_path, paths.CONFIG["LOCAL_BUCKET"])
        if relative and validate_remote_relpath(relative) is None:
            # A name one device cannot store must not travel: the copy that
            # arrived (or the one that could not) would stop matching the
            # sender's. Leave the entry on disk and report it instead.
            invalid_names.append(relative)
            continue
        if link is not None:
            symlink_entries.append(link.to_dict())
        else:
            regular_paths.append(abs_path)
    if invalid_names:
        _warn_invalid_names(invalid_names)
    else:
        emit_warning_cleared("names")

    # Early return if no files
    if not regular_paths and not symlink_entries:
        return []

    file_list = list(symlink_entries)
    # Unchanged files are answered from the digest cache inline; only the ones
    # that need reading (new, changed, or no longer plain files) go to the pool.
    to_read: list[str] = []
    for file_path in regular_paths:
        entry = _cached_file_metadata(file_path)
        if entry is None:
            to_read.append(file_path)
        else:
            file_list.append(entry)

    with _unreadable_lock:
        unreadable_before = _unreadable_total

    if to_read:
        # Determine optimal number of workers based on file count and CPU cores
        max_workers = _get_optimal_workers(len(to_read))
        log.debug(f"Using {max_workers} workers for {len(to_read)} files")
        with ThreadPoolExecutor(max_workers=max_workers) as executor:
            # Submit all file metadata fetches in parallel
            futures = [executor.submit(_get_single_file_metadata, fp) for fp in to_read]

            # Collect results as they complete: as_completed avoids head-of-line
            # blocking on the first submitted (and potentially slowest) hash and
            # keeps every worker busy for the whole batch. The dict key in the old
            # future->path mapping was never read.
            for future in as_completed(futures):
                result = future.result()
                if result:
                    file_list.append(result)

    # Sort by mtime ascending (oldest first) to prioritize updating older files
    file_list.sort(key=lambda x: x.get("mtime", 0))

    with _unreadable_lock:
        unreadable = _unreadable_total - unreadable_before
    _warn_unreadable_files(unreadable)

    return file_list


def _admissible_entries(entries: list[dict]) -> list[dict]:
    """Drop the remote entries this device must not touch.

    An ignored path is outside the sync scope, and a path that reaches outside
    the bucket through a symlink must not be read, hashed, chmodded or uploaded.
    A name that fails lexical validation is left to the planner, which reports it.
    """
    bucket = paths.CONFIG["LOCAL_BUCKET"]
    admissible = []
    for entry in entries:
        rel = _raw_entry_relpath(entry, bucket)
        if rel and validate_remote_relpath(rel) is not None:
            if should_skip(rel):
                continue
            link = entry.get("type") == "symlink"
            if resolve_within(bucket, rel, resolve_final=not link) is None:
                log.warning(
                    f"{ActionLabel.SECURITY} Remote path leaves the bucket through a "
                    f"symlink, ignoring: {rel!r}"
                )
                continue
        admissible.append(entry)
    return admissible


def get_files_remote() -> list[dict]:
    """
    Get list of all remote files from the server.

    Makes an HTTP GET request to retrieve file metadata from the
    remote bucket, sorted by the configured sync order. Retries
    automatically on network errors with exponential backoff (attempt
    count, min/max wait read from CONFIG so autotune and env vars
    apply).

    Returns:
        List of file metadata dictionaries from server.

    Raises:
        NetworkError: If the request fails after retries.
        AuthenticationError: If authentication fails (401/403).
        ServerError: If server returns an error response.
    """
    max_attempts, min_wait, max_wait = transfer_retry_params(paths.CONFIG)

    def _attempt() -> list[dict]:
        uri = bucket_uri(paths.CONFIG, "files")
        try:
            # Build query parameters
            params: dict[str, str] = {}
            filter_path = paths.CONFIG.get("FILTER_PATH")
            if filter_path:
                params["path"] = filter_path

            response = remote_get(uri, params=params)

            if response.status_code == 404 and filter_path:
                # Also the answer for a subdirectory the bucket does not hold
                # yet: only the bucket's own answer tells the two apart.
                response = remote_get(bucket_uri(paths.CONFIG, "dirs"))
                if response.status_code == 200:
                    return []

            _check_auth_status(response.status_code)
            if response.status_code == 404:
                # The server answers 404 both for a missing bucket and for one
                # the account cannot reach, and the listing is the first call of
                # a cycle: the upload that would create the bucket never runs.
                # Name the bucket and the fix instead of a bare status code.
                bucket = str(paths.CONFIG["REMOTE_BUCKET"])
                raise BucketMissingError(
                    message=(
                        f"Bucket '{bucket}' does not exist on the server or the account "
                        f"has no access to it; create it with "
                        f"'hsync-server admin bucket create --bucket {bucket}'"
                    ),
                    details={"bucket": bucket, "status_code": 404},
                )
            if response.status_code != 200:
                raise ServerError(
                    message=f"Server returned status {response.status_code}",
                    details={"status_code": response.status_code, "response": response.text},
                )

            files: list[dict] = _admissible_entries(response.json())
            # The listing is streamed in path order (server) / walk order (P2P
            # master); restore the oldest-first priority the sync scheduler was
            # written against, and surface a truncated body (invalid JSON) as the
            # normal download error instead of an unhandled decode error.
            files.sort(key=lambda entry: entry.get("mtime", 0))
            if filter_path:
                # The peer's own filter is a transfer saving, not the scope.
                bucket_dir = paths.CONFIG["LOCAL_BUCKET"]
                return [
                    entry
                    for entry in files
                    if _in_subdir_rel(_raw_entry_relpath(entry, bucket_dir) or "", filter_path)
                ]
            return files
        except RequestException as e:
            raise NetworkError(
                message=f"Error downloading files list: {e}",
                details={"url": uri},
            ) from e
        except ValueError as e:
            # A truncated stream (mid-walk failure) or a non-JSON body: never a
            # silently partial listing acted upon as if it were complete.
            raise NetworkError(
                message=f"Invalid files list response: {e}",
                details={"url": uri},
            ) from e

    attempt = retry_on_network_error(max_attempts, min_wait, max_wait)(_attempt)
    return attempt()


def get_tombstones_remote() -> dict[str, dict]:
    """
    Get deletion markers (tombstones) from the server.

    Makes an HTTP GET request to retrieve the tombstone payload: a mapping
    of hashed bucket-relative path to the causal marker
    ``{"sha256", "version_id", "origin_cid", "ts", "vclock"}`` (ADR-0003).
    Clients use these markers to avoid resurrecting files deleted while
    they were offline: a marker whose vector clock dominates the local
    version is positive proof the deletion descends from the common history.

    A 404 (no such bucket yet) means no marker exists. Any other failure is
    raised: a cycle planned without the markers would upload back every file
    deleted elsewhere.

    Retries transient network errors with exponential backoff (attempt
    count, min/max wait read from CONFIG so autotune and env vars apply).

    Returns:
        Mapping of hashed path to tombstone entry (possibly empty).

    Raises:
        NetworkError: If the request fails after retries.
        AuthenticationError: If authentication fails (401/403).
        ServerError: If the server returns any other error response.
    """
    max_attempts, min_wait, max_wait = transfer_retry_params(paths.CONFIG)

    def _attempt() -> dict[str, dict]:
        uri = bucket_uri(paths.CONFIG, "tombstones")
        try:
            response = remote_get(uri)

            _check_auth_status(response.status_code)
            if response.status_code == 404:
                return {}
            if response.status_code != 200:
                raise ServerError(
                    message=f"Tombstones unavailable (status {response.status_code})",
                    details={"status_code": response.status_code},
                )

            data = response.json()
            return data if isinstance(data, dict) else {}
        except RequestException as e:
            raise NetworkError(
                message=f"Error downloading tombstones: {e}",
                details={"url": uri},
            ) from e

    attempt = retry_on_network_error(max_attempts, min_wait, max_wait)(_attempt)
    return attempt()


def push_tombstones_remote(payload: Mapping[str, TombstoneEntry]) -> None:
    """
    Push this peer's deletion markers to the current P2P master (gossip up).

    Best-effort by design: a master that does not expose the endpoint (older
    version), an empty payload, or any transport/HTTP failure is swallowed so
    the rest of the sync proceeds unchanged. This is only used in P2P mode,
    where every peer persists its own store and a freshly elected master must
    converge to the union of all known deletions.

    Args:
        payload: Mapping of hashed path to tombstone entry to send.
    """
    if not payload:
        return

    uri = bucket_uri(paths.CONFIG, "tombstones")
    try:
        remote_post(uri, json=dict(payload))
    except RequestException as e:
        log.debug(f"Tombstone push failed (non-fatal): {e}")


def _existing_file_paths(bucket_dir: str) -> DiskSnapshot:
    """Snapshot every real file under ``bucket_dir``, ignore-agnostic.

    Deliberately bypasses the active :class:`hsync_common.ignore.IgnoreMatcher`:
    a file hidden by ``.hsyncignore`` still exists on disk and must never be
    mistaken for an offline deletion — "exclude protects, it does not delete"
    (rsync ``--exclude``, Syncthing ``.stignore`` semantics). Only internal
    engine artifacts are filtered out: they never hold a sync merge base and
    must never mint tombstones.

    Returns:
        The absolute paths of the physically present, non-engine files, with the
        directories that could not be listed.
    """
    found: list[str] = []
    unreadable: list[str] = []

    def _unlisted(error: OSError) -> None:
        # A directory removed during the walk is gone, not unreadable.
        if error.errno not in (ENOENT, ENOTDIR):
            unreadable.append(relpath_in_bucket(str(error.filename), bucket_dir) or "")

    for root, dirs, files in walk(bucket_dir, onerror=_unlisted):
        # is_internal_name() covers engine side-cars AND the .hsync-part suffix.
        dirs[:] = [d for d in dirs if not is_internal_name(d)]
        found.extend(os.path.join(root, name) for name in files if not is_internal_name(name))
    if unreadable:
        examples = ", ".join(f'"{rel or bucket_dir}"' for rel in unreadable[:3])
        log.warning(
            f"{len(unreadable)} folder(s) could not be read and stay out of the sync "
            f"until their permissions allow it: {examples}"
        )
        _warn_unreadable_files(len(unreadable))
    return DiskSnapshot(found, unreadable)


def get_dirs_remote() -> list[dict] | None:
    """Fetch the remote directory metadata (path + permissions) listing.

    Returns ``None`` when the listing is unavailable (peer without the endpoint
    or a non-200 response), and an empty list for a genuinely empty bucket. The
    distinction matters to the directory reconcile: pushing the whole local
    tree to a peer that cannot accept ``/dirs`` would be pointless noise.
    Mirrors the tombstone listing availability contract.
    """
    uri = bucket_uri(paths.CONFIG, "dirs")
    try:
        response = remote_get(uri)
    except RequestException as e:
        log.debug(f"Dirs listing unavailable: {e}")
        return None
    if response.status_code != 200:
        log.debug(f"Dirs listing unavailable (status {response.status_code})")
        return None
    data = response.json()
    return data if isinstance(data, list) else None
