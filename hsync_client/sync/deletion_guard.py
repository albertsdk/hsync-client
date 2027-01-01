# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso
"""Mass-deletion guard: limits, confirmation and the deletions it holds (ADR-0015).

Every batch of deletions is judged against the count and percentage limits:
those a cycle would apply or send, and those the realtime handlers see, which
are accumulated over a short window. A batch over the limits is *held*: nothing
is deleted or sent until the operator confirms, or until the files are back.
Holding is sticky, so a later pass never sends the remainder of a held batch just
because that remainder is small.

"Sides": ``"remote"`` holds deletions this device would send to the others,
``"local"`` those it would apply to its own files.
"""

from __future__ import annotations

import threading
import time
from collections import OrderedDict
from collections.abc import Mapping

from hsync_common.defaults import MASS_DELETE_PERCENT_MIN_FILES
from hsync_common.models.tombstone import tombstone_key
from loguru import logger as log

from hsync_client.config.constants import ActionLabel
from hsync_client.telemetry.events import UiEventName, emit_event

LIVE_WINDOW_S = 10.0

_lock = threading.Lock()
_override_armed = False
# side -> {tombstone key: (when it was seen, files tracked then)}, oldest first
_recent: dict[str, OrderedDict[str, tuple[float, int]]] = {}
# side -> {tombstone key: content hash}
_held: dict[str, dict[str, str]] = {}


def allow_deletion_once() -> None:
    """Confirm the next batch the guard would hold.

    Consumers: the stdin command ``ALLOW_EMPTY_FOLDER_DELETION``. A run without
    a command channel uses ``--no-mass-delete-guard`` instead.
    """
    global _override_armed
    with _lock:
        _override_armed = True


def consume_override() -> bool:
    """Take the armed confirmation: True exactly once per confirmation."""
    global _override_armed
    with _lock:
        armed, _override_armed = _override_armed, False
    return armed


def limit_reason(config: Mapping[str, object], count: int, population: int) -> str:
    """Return why *count* deletions out of *population* exceed the limits, or ``""``.

    The percentage is judged from ``MASS_DELETE_PERCENT_MIN_FILES`` deletions up:
    below that, removing one of two files would read as half the folder.
    """
    if not config.get("MASS_DELETE_GUARD", True) or count == 0:
        return ""
    threshold = int(str(config.get("MASS_DELETE_THRESHOLD", 0) or 0))
    if threshold and count >= threshold:
        return f"{count} deletions reach the absolute threshold ({threshold})"
    percent = int(str(config.get("MASS_DELETE_PERCENT", 0) or 0))
    if (
        percent
        and count >= MASS_DELETE_PERCENT_MIN_FILES
        and population > 0
        and count * 100 >= percent * population
    ):
        return f"{count}/{population} deletions reach {percent}% of the files"
    return ""


def held(side: str) -> dict[str, str]:
    """Return a copy of the deletions held on *side*."""
    with _lock:
        return dict(_held.get(side, {}))


def hold(side: str, entries: Mapping[str, str]) -> None:
    """Replace what is held on *side*; an empty mapping releases it."""
    with _lock:
        if entries:
            _held[side] = dict(entries)
        else:
            _held.pop(side, None)
            _recent.pop(side, None)


def reset() -> None:
    """Forget every held deletion, window and confirmation."""
    global _override_armed
    with _lock:
        _override_armed = False
        _recent.clear()
        _held.clear()


def upload_is_held(relpath: str, sha256sum: str | None) -> bool:
    """Whether an upload would bring back a file whose deletion is held here.

    Consumer: the P2P master, whose peers still hold the file.
    """
    expected = held("remote").get(tombstone_key(relpath))
    return expected is not None and expected == (sha256sum or "")


def live_batch_held(
    config: Mapping[str, object], side: str, entries: Mapping[str, str], population: int
) -> bool:
    """Judge a batch of realtime deletions, holding it when over the limits.

    Args:
        config: The run configuration.
        side: ``"remote"`` or ``"local"``.
        entries: ``{tombstone key: content hash}`` of the files in the batch.
        population: The files the folder tracks.

    Returns:
        True when the batch must not be applied or sent.
    """
    if not config.get("MASS_DELETE_GUARD", True) or not entries:
        return False
    now = time.monotonic()
    with _lock:
        holding = side in _held
        window = _recent.setdefault(side, OrderedDict())
        for key in entries:
            # A file reported twice (on its own, then with its directory) is one.
            window[key] = (now, population)
            window.move_to_end(key)
        while now - next(iter(window.values()))[0] > LIVE_WINDOW_S:
            window.popitem(last=False)
        count = len(window)
        # Deletions already let through no longer count as tracked files: judge
        # the burst against the folder as it was when the burst began.
        population = max(population, next(iter(window.values()))[1])
    reason = "a deletion batch is waiting for confirmation" if holding else ""
    reason = reason or limit_reason(config, count, population)
    if not reason:
        return False
    if consume_override():
        hold(side, {})
        return False
    with _lock:
        _held.setdefault(side, {}).update(entries)
        total = len(_held[side])
    if not holding:
        report_held(side, reason, total, population)
    return True


def report_held(side: str, reason: str, deletes: int, population: int) -> None:
    """Log and publish that the guard holds *deletes* deletions on *side*."""
    what = "sending" if side == "remote" else "applying"
    log.warning(
        f"{ActionLabel.GUARD} Mass-deletion guard tripped ({reason}); not {what} "
        f"{deletes} deletion(s). Confirm in the hsync-desktop window (problems badge) "
        "or rerun with --no-mass-delete-guard, or restore the files"
    )
    emit_event(UiEventName.sync_paused, reason=reason, deletes=deletes, local=population, side=side)
