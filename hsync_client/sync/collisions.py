# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso
"""Case-insensitive path collision resolution."""

import os
import unicodedata
from pathlib import Path

from loguru import logger as log

from hsync_client.config.constants import (
    ActionLabel,
)
from hsync_client.sync import paths
from hsync_client.sync.paths import _RENAME_TEMP_SUFFIX
from hsync_client.telemetry.events import (
    WarningReason,
    WarningSource,
    emit_warning,
    emit_warning_cleared,
)
from hsync_client.utils.fs_ops import replace_with_retry
from hsync_client.utils.paths import is_case_insensitive

# A collision is a steady state, not a transient: each (loser, winner) decision
# is logged once so a persistent collision does not flood the log every cycle.
# Bounded, so a hostile listing cannot grow it without limit.
_collision_warned: set[tuple[str, str]] = set()
_COLLISION_WARNED_CAP = 4096


def _raw_entry_relpath(info: dict, bucket: str) -> str | None:
    """Return a listing entry's bucket-relative path with its on-disk spelling.

    Unlike the version/tombstone identity this is NOT NFC-folded: collision
    detection must see the raw spelling, otherwise two canonically-equivalent
    local names already fold to one string before the grouping.
    """
    fp = str(info.get("filepath") or "")
    if not fp:
        return None
    if not os.path.isabs(fp):
        return fp
    try:
        rel = os.path.relpath(fp, bucket)
    except ValueError:  # a different drive on Windows
        return None
    if rel == os.pardir or rel.startswith(os.pardir + os.sep):
        return None
    return rel.replace(os.sep, "/")


def _collision_winner(rels: set[str]) -> str:
    """The spelling every peer picks for a case/normalization group.

    Deterministic over the *union* of the two listings so two case-insensitive
    peers whose local spellings differ still agree: the case-folded spelling
    first, the NFC form before its compatibility twin, the raw spelling last.
    """
    return min(
        rels,
        key=lambda rel: (
            unicodedata.normalize("NFC", rel).casefold(),
            0 if unicodedata.normalize("NFC", rel) == rel else 1,
            rel,
        ),
    )


def _replace_case_only(old_path: str, new_path: str) -> None:
    """Rename *old_path* to a spelling that differs only by case.

    On a case-insensitive filesystem both spellings address the same file, so a
    direct replace is a self-overwrite that leaves the stored name unchanged
    (NTFS). Moving through a marker first makes the new spelling the stored one;
    the startup sweep restores the original name if the process dies in between.
    """
    temporary = f"{new_path}{_RENAME_TEMP_SUFFIX}"
    replace_with_retry(old_path, temporary)
    try:
        replace_with_retry(temporary, new_path)
    except OSError:
        replace_with_retry(temporary, old_path)  # best-effort rollback
        raise


def _align_case_spelling(bucket: str, info: dict, winner: str) -> bool:
    """Rename a local file to *winner* when only the spelling differs.

    Safe only on a filesystem that folds case (the two spellings are the same
    file there). Returns False when the rename failed, so the caller can leave
    the group alone instead of planning a write that would loop.
    """
    old_abs = str(info.get("filepath") or "")
    new_abs = os.path.join(bucket, *winner.split("/"))
    if old_abs and os.path.lexists(old_abs):
        try:
            if old_abs != new_abs and old_abs.casefold() == new_abs.casefold():
                _replace_case_only(old_abs, new_abs)
            else:
                replace_with_retry(old_abs, new_abs)
        except OSError as exc:
            log.warning(f'{ActionLabel.SKIP} could not align "{old_abs}" to "{new_abs}": {exc}')
            return False
    info["filepath"] = new_abs
    info["name"] = winner.rsplit("/", 1)[-1]
    return True


def _warn_case_collision(rel: str, winner: str) -> None:
    """Warn (bounded, per pair) that *rel* collides with *winner* and is skipped."""
    if len(_collision_warned) >= _COLLISION_WARNED_CAP:
        _collision_warned.clear()
    if (rel, winner) not in _collision_warned:
        _collision_warned.add((rel, winner))
        log.warning(
            f'{ActionLabel.SKIP} "{rel}" collides with "{winner}" on this filesystem; skipping it'
        )


def _resolve_collision_groups(
    groups: dict, fold_case: bool, bucket: str, local_by_rel: dict
) -> tuple[dict, set, dict, set, list]:
    """Resolve every case/normalization collision group for one cycle."""
    losers: dict[str, str] = {}
    conflicted: set[str] = set()
    rewrites: dict[str, str] = {}
    local_winners: set[str] = set()
    conflicts: list[tuple[str, str]] = []
    for group in groups.values():
        distinct = {rel for rel, _ in group}
        if len(distinct) < 2:
            continue
        local_rels = {rel for rel, is_local in group if is_local}
        remote_rels = {rel for rel, is_local in group if not is_local}
        winner = _collision_winner(distinct)
        if len(remote_rels) >= 2 and fold_case:
            # Real twins: the bucket holds two files this device cannot both
            # materialise. Keep both sides untouched and report the group. On a
            # case-sensitive filesystem the two spellings are distinct files, so
            # the deterministic winner is reconciled instead.
            conflicted |= distinct
            conflicts.append((winner, min(distinct - {winner})))
            log.warning(
                f'{ActionLabel.SKIP} "{winner}" and another name differ only by case; '
                "both stay out of this device's sync"
            )
            continue
        aligned = True
        if local_rels and fold_case:
            for rel in local_rels:
                if rel == winner:
                    continue
                info = local_by_rel.get(rel)
                if info is None or not _align_case_spelling(bucket, info, winner):
                    aligned = False
                    break
                rewrites[rel] = winner
        if not aligned:
            conflicted |= distinct
            conflicts.append((winner, min(distinct - {winner})))
            continue
        if local_rels:
            local_winners.add(winner)
        for rel in distinct - {winner}:
            # A spelling rewritten in place is converged, not dropped.
            if rewrites.get(rel) == winner:
                continue
            losers[rel] = winner
            _warn_case_collision(rel, winner)
    return losers, conflicted, rewrites, local_winners, conflicts


def _emit_case_conflict_warning(conflicts: list[tuple[str, str]]) -> None:
    """Emit (or clear) the aggregated case-conflict warning for this cycle."""
    if not conflicts:
        emit_warning_cleared("case-conflict")
        return
    examples = ", ".join(f'"{a}" / "{b}"' for a, b in conflicts[:3])
    more = f" (+{len(conflicts) - 3} more)" if len(conflicts) > 3 else ""
    emit_warning(
        f"{len(conflicts)} name(s) differ only by letter case and cannot be stored "
        f"together on this device: {examples}{more}. They are left as they are; "
        "rename one of each pair on a device that supports both.",
        source=WarningSource.case_conflict,
        reason=WarningReason.case_conflict,
        count=len(conflicts),
    )


def _drop_case_collisions(
    local_files: list[dict], remote_files: list[dict]
) -> tuple[list[dict], list[dict]]:
    """Converge names that collide on the local filesystem.

    The index is case-sensitive: ``foo`` and ``Foo`` are different files, and a
    device with a case-sensitive filesystem keeps both. A device whose
    filesystem folds case can hold one per group, so the group converges on a
    spelling every peer computes identically (``_collision_winner``):

    - one remote spelling: the local file is renamed to it when only the case
      differs (the same file on such a filesystem), then reconciled normally;
    - several remote spellings (real twins created on a case-sensitive peer): a
      device that folds case cannot hold both, and overwriting either loses
      content, so the group is left untouched and reported instead.

    Unicode-normalization twins are grouped as well (the engine's identity folds
    them); there the rename is skipped because the two spellings can be distinct
    files even on a case-insensitive filesystem.
    """
    bucket = paths.CONFIG.get("LOCAL_BUCKET", "")
    if not bucket:
        return local_files, remote_files
    fold_case = is_case_insensitive(bucket)

    # Tag every entry once: the raw spelling is the on-disk name, while the
    # grouping key is the version/tombstone identity (NFC, case-folded only
    # where the filesystem itself folds).
    entries = [(info, True, _raw_entry_relpath(info, bucket)) for info in local_files]
    entries += [(info, False, _raw_entry_relpath(info, bucket)) for info in remote_files]

    groups: dict[str, list[tuple[str, bool]]] = {}
    for _info, is_local, rel in entries:
        if not rel:
            continue
        key = unicodedata.normalize("NFC", rel)
        groups.setdefault(key.casefold() if fold_case else key, []).append((rel, is_local))

    local_by_rel = {rel: info for info, is_local, rel in entries if is_local and rel}

    losers, conflicted, rewrites, local_winners, conflicts = _resolve_collision_groups(
        groups, fold_case, bucket, local_by_rel
    )
    _emit_case_conflict_warning(conflicts)

    if not losers and not conflicted:
        return local_files, remote_files

    kept_local = [
        info
        for info, is_local, rel in entries
        if is_local
        and rel
        and rewrites.get(rel, rel) not in losers
        and rewrites.get(rel, rel) not in conflicted
        and rel not in conflicted
    ]
    kept_remote_rels = {
        rel
        for _info, is_local, rel in entries
        if not is_local and rel and rel not in losers and rel not in conflicted
    }
    kept_remote: list[dict] = []
    repointed: set[str] = set()
    for info, is_local, rel in entries:
        if is_local:
            continue
        if not rel or rel in conflicted:
            continue
        if rel not in losers:
            kept_remote.append(info)
            continue
        winner = losers[rel]
        if winner not in local_winners:
            continue
        if winner in kept_remote_rels or winner in repointed:
            continue
        repointed.add(winner)
        kept_remote.append({**info, "filepath": winner, "name": winner.rsplit("/", 1)[-1]})
    return kept_local, kept_remote


def _is_case_only_rename(old_path: str, new_path: str) -> bool:
    """Whether *old_path* -> *new_path* differs only by case on this filesystem."""
    return (
        old_path != new_path
        and old_path.casefold() == new_path.casefold()
        and is_case_insensitive(paths.CONFIG.get("LOCAL_BUCKET", ""))
    )


def _rename_abs_path(path: str) -> str:
    """Resolve a rename-pair path against the local bucket when it is relative.

    A rename pair mixes forms: the vacated path of a local rename is absolute,
    while a remote-derived path is bucket-relative. Resolving both before the
    move and the state update keeps the operation inside the tree instead of
    addressing the process working directory.
    """
    if Path(path).is_absolute():
        return path
    return str(Path(paths.CONFIG["LOCAL_BUCKET"]) / path)
