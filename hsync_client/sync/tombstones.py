# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso
"""Rename pairing and tombstone dominance."""

from collections import deque
from pathlib import Path

from hsync_common.models.file import (
    File,
)
from loguru import logger as log

from hsync_client.config.constants import (
    ActionLabel,
)
from hsync_client.state import sync_state
from hsync_client.state.local_plan import local_copy_changed
from hsync_client.sync.collisions import _is_case_only_rename, _rename_abs_path, _replace_case_only
from hsync_client.sync.paths import _parse_advertised_version
from hsync_client.telemetry.events import (
    UiEventName,
    emit_event,
)
from hsync_client.utils.fs_ops import replace_with_retry


def _content_key(file: File) -> tuple[str, int] | None:
    """``(sha256, size)`` pairing key, or None for a file that must never pair.

    Zero-byte files never pair: every empty file shares the same SHA-256, so two
    unrelated empty paths would be indistinguishable (and moving an empty file
    saves nothing over recreating it).
    """
    size = int(file.size or 0)
    if not file.sha256sum or size <= 0:
        return None
    return file.sha256sum, size


def split_rename_pairs(
    new_entries: list[File], old_entries: list[File]
) -> tuple[list[tuple[File, File]], list[File], list[File]]:
    """Pair each vacated path with the new path carrying the same content.

    A rename reaches a reconcile loop as two independent actions — the old path
    must disappear and the new one must appear — in one of two shapes:

    * the rename happened *elsewhere*: tombstone-confirmed delete + download;
    * the rename happened *here* while offline: ``delete_remote`` + upload.

    Pairing them on ``(sha256, size)`` collapses the pair into a single move on
    the side that still holds the bytes, so identical content never crosses the
    wire in either direction. Returns ``(pairs, new_entries, old_entries)`` with
    the paired entries removed; anything unpaired keeps its ordinary path.
    Shared with the preview, so the plan a confirmation shows is the plan the
    run executes.
    """
    by_content: dict[tuple[str, int], deque[File]] = {}
    for file in new_entries:
        if (key := _content_key(file)) is not None:
            by_content.setdefault(key, deque()).append(file)

    pairs: list[tuple[File, File]] = []
    paired: set[int] = set()
    remaining_old: list[File] = []
    for old_file in old_entries:
        key = _content_key(old_file)
        candidates = by_content.get(key) if key is not None else None
        if not candidates:
            remaining_old.append(old_file)
            continue
        new_file = candidates.popleft()
        paired.add(id(new_file))
        pairs.append((old_file, new_file))

    remaining_new = [file for file in new_entries if id(file) not in paired]
    return pairs, remaining_new, remaining_old


def _apply_local_rename(old_file: File, new_file: File) -> bool:
    """Move the local copy of a renamed file and record the new state.

    The content is identical on both sides (the pair is built on hash + size),
    so a rename is the whole operation: the destination directory is created if
    the rename also moved the file, the old path's base is dropped (its deletion
    marker stays) and the new path is recorded with the advertised version.
    Returns False when the move fails, so the caller can fall back to the plain
    delete + download pair.
    """

    old_path = old_file.filepath or ""
    new_path = new_file.filepath or ""
    if not old_path or not new_path:
        return False
    old_path = _rename_abs_path(old_path)
    new_path = _rename_abs_path(new_path)
    # Same rule as the remote rename: the scan predates this move, so an edit made
    # since then, on either path, sends the pair back to the ordinary actions.
    source = File.get(old_path)
    if source is None or source.sha256sum != new_file.sha256sum:
        log.debug(f'[RENAME] "{old_path}" changed since the scan; downloading instead')
        return False
    if local_copy_changed(new_file, new_path):
        log.debug(f'[RENAME] "{new_path}" changed since the scan; not replacing it')
        return False
    try:
        Path(new_path).parent.mkdir(parents=True, exist_ok=True)
        if _is_case_only_rename(old_path, new_path):
            _replace_case_only(old_path, new_path)
        else:
            replace_with_retry(old_path, new_path)
    except OSError as exc:
        log.warning(
            f'{ActionLabel.RENAME} Could not move "{old_path}" to "{new_path}" ({exc}); '
            "falling back to delete + download"
        )
        return False

    sync_state.clear_base(old_path)
    vclock, corrected_mtime = _parse_advertised_version(getattr(new_file, "version", None))
    sync_state.merge_and_record(new_path, new_file.sha256sum or "", vclock, corrected_mtime)
    log.info(f'{ActionLabel.RENAME} "{old_path}" -> "{new_path}"')
    emit_event(UiEventName.rename, src=old_path, dst=new_path)
    return True


def _apply_remote_rename(old_file: File, new_file: File) -> bool:
    """Move the remote copy of a file that was renamed locally while offline.

    The pair is built on identical content (hash + size), so the remote move is
    the whole operation and no bytes leave this host. The local file is re-hashed
    first: the listing was captured before the transfer phase, and moving the
    remote copy of a file that changed meanwhile would publish the *old* content
    at the new path, which the next cycle would then download back over the
    fresh local edit. Returns False when the move cannot be proven, so the
    caller falls back to the ordinary delete + upload pair.
    """
    from hsync_client.transfer.upload import rename_file_remote

    old_path = old_file.filepath or ""
    new_path = new_file.filepath or ""
    if not old_path or not new_path or not new_file.sha256sum:
        return False

    current = File.get(new_path)
    if current is None or current.sha256sum != new_file.sha256sum:
        log.debug(f'[RENAME] "{new_path}" changed since the scan; uploading instead')
        return False

    try:
        response = rename_file_remote(old_file, current)
    except Exception as e:
        log.warning(
            f'{ActionLabel.RENAME} Could not move "{old_path}" -> "{new_path}" on the '
            f"remote ({e}); falling back to delete + upload"
        )
        return False
    if response is None:
        return False

    sync_state.clear_base(old_path)
    vclock, corrected_mtime = _parse_advertised_version(response.get("version"))
    sync_state.merge_and_record(new_path, current.sha256sum or "", vclock, corrected_mtime)
    log.info(f'{ActionLabel.RENAME} "{old_path}" -> "{new_path}" (on remote)')
    emit_event(UiEventName.rename, src=old_path, dst=new_path)
    return True
