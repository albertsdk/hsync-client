# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso
"""Recursive directory deletions: what the sender lists and the receiver removes.

A directory ``deleted`` event lists every descendant the sender removed. Only
those are deleted here: a file the sender never saw, or one that is newer than
the listed version, stays together with its parents, and the next reconcile
advertises it again. Shared by the inbound event dispatch and the P2P master.
"""

from __future__ import annotations

import json
import os
from collections.abc import Callable, Mapping
from contextlib import suppress
from pathlib import Path

from hsync_common.constants import WS_MAX_MESSAGE_BYTES
from hsync_common.deletions import deletion_covers
from hsync_common.ignore import IgnoreMatcher, get_active_matcher
from hsync_common.models.file import File
from hsync_common.models.version import relpath_in_bucket

from hsync_client.config.constants import HSYNCKEEP_FILENAME
from hsync_client.state import sync_state
from hsync_client.state.lineage import files_under, last_known_version


def holds_unsent_edit(filepath: str, deleted_hash: object = None) -> bool:
    """Whether *filepath* holds content no peer has: deleting it would lose the edit.

    The known content is the last one both sides agreed on and the one the peer
    says it deleted. A path without either gives nothing to compare.
    """
    path = Path(filepath)
    if path.name == HSYNCKEEP_FILENAME or path.is_symlink() or not path.is_file():
        return False
    synced = sync_state.get_synced_hash(filepath)
    known = {h.lower() for h in (synced, deleted_hash) if isinstance(h, str) and h}
    if not known and sync_state.get_base_hash(filepath) is None:
        return False
    current = File.get(filepath)
    # No coherent snapshot: a program is still writing the file.
    return current is None or (current.sha256sum or "").lower() not in known


def _disposition(path: str, bucket: str, listed: Mapping[str, File] | None) -> str:
    """Return ``"delete"``, ``"keep"`` or ``"expendable"`` for one file of the tree.

    ``listed=None`` stands for a tree the peer removed as a whole (it left the
    synced scope), where only unsent edits and user-ignored files stay.
    """
    matcher = get_active_matcher() or IgnoreMatcher("")
    reason = matcher.explain(path)
    if Path(path).name == HSYNCKEEP_FILENAME or (reason and reason.kind in ("default", "internal")):
        # OS and engine artifacts live and die with their directory.
        return "expendable"
    if reason:
        return "keep"
    if listed is None:
        return "keep" if holds_unsent_edit(path) else "delete"
    entry = listed.get(relpath_in_bucket(path, bucket) or "")
    if entry is None:
        return "keep"
    if Path(path).is_symlink():
        return "delete"
    current = File.get(path)
    if current is None:
        return "keep"
    version = last_known_version(path)[1]
    covered = deletion_covers(
        entry.sha256sum,
        entry.version["vclock"] if entry.version else None,
        current.sha256sum,
        version["vclock"] if version else None,
    )
    return "delete" if covered and not holds_unsent_edit(path, entry.sha256sum) else "keep"


def remove_listed_tree(
    root: str,
    listed: list[File] | None,
    bucket: str,
    *,
    remove_file: Callable[[str, str | None], bool],
    remove_whole: Callable[[list[str]], None],
) -> bool:
    """Remove from the tree at *root* what the deletion covers.

    Args:
        root: Confined absolute path of the directory.
        bucket: The synced folder holding it.
        listed: The event's ``files`` (bucket-relative), or ``None`` to cover
            every file without an unsent edit.
        remove_file: Deletes one covered file (recording it), returning False
            when it must stay after all.
        remove_whole: Removes the whole tree (recording the given files), used
            when nothing has to stay.

    Returns:
        True when the directory is gone, False when something was kept.
    """
    by_rel = None if listed is None else {str(f.filepath).strip("/"): f for f in listed}
    links = [
        os.path.join(current, name)
        for current, dirs, _files in os.walk(root)
        for name in dirs
        if os.path.islink(os.path.join(current, name))
    ]
    verdicts = {path: _disposition(path, bucket, by_rel) for path in files_under(root) + links}
    covered = [path for path, verdict in verdicts.items() if verdict == "delete"]
    if "keep" not in verdicts.values():
        remove_whole(covered)
        return True

    expendable = {path for path, verdict in verdicts.items() if verdict == "expendable"}
    for path in covered:
        entry = by_rel.get(relpath_in_bucket(path, bucket) or "") if by_rel is not None else None
        remove_file(path, entry.sha256sum if entry else None)
    for current, _dirs, _files in os.walk(root, topdown=False):
        with suppress(OSError):  # still holds a kept entry
            leftovers = [os.path.join(current, name) for name in os.listdir(current)]
            if all(path in expendable for path in leftovers):
                for path in leftovers:
                    os.unlink(path)
                os.rmdir(current)
    return False


# Room a directory event needs besides its list (envelope, path, CID).
_EVENT_ENVELOPE_BYTES = 64 * 1024


def deleted_entries(directory: str, pending: list[tuple[str, bool]], bucket: str) -> list[File]:
    """List the descendants of *directory* among the *pending* deletes.

    Each carries the hash and version this device last knew, which is what a
    receiver compares its own copy against. Call it before the deletions are
    recorded: a marker holds the clock of the deletion, not of the content.
    """
    prefix = directory.rstrip("/") + "/"
    entries = []
    for path, is_directory in pending:
        if is_directory or not path.startswith(prefix):
            continue
        relpath = relpath_in_bucket(path, bucket)
        if not relpath:
            continue
        entry = File(relpath)
        entry.sha256sum, entry.version = last_known_version(path)
        entries.append(entry)
    return entries


def split_oversize(entries: list[File]) -> tuple[list[File], list[File]]:
    """Split a deletion list into ``(sent_first, listed)`` for one message.

    Entries that do not fit in a directory event travel before it as ordinary
    file deletions; the directory event lists the rest.
    """
    budget = WS_MAX_MESSAGE_BYTES - _EVENT_ENVELOPE_BYTES
    for index in range(len(entries) - 1, -1, -1):
        entry = entries[index]
        wire = {"filepath": entry.filepath, "sha256sum": entry.sha256sum, "version": entry.version}
        budget -= len(json.dumps(wire)) + 2
        if budget < 0:
            return entries[: index + 1], entries[index + 1 :]
    return [], entries
