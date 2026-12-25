# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""
Structured UI-event emitter for hsync-client.

A parent process (e.g. the Desktop GUI) passes a writable file descriptor via
``--events-json-fd``; the client then writes one JSON object per line to it
(see :mod:`hsync_common.protocol.events` for the schema): a stable, versioned
channel, so a front-end never parses log wording for state.

The emitter is a process-wide singleton, mirroring the global client-id pattern
in :mod:`hsync_client.telemetry.logger`, so any module can publish an event through the
module-level :func:`emit_event` without threading an object around. When no fd
is configured (CLI invocation, tests) every call is a cheap no-op, and write
errors are swallowed so the diagnostic channel can never crash a sync.
"""

from __future__ import annotations

import os
import threading
from time import monotonic
from typing import Any, TextIO

from hsync_common.protocol.events import (
    UiEventName,
    WarningReason,
    WarningSource,
    build_event,
    serialize_event,
)

from hsync_client.runtime.known_devices import known_device_name

__all__ = [
    "EventEmitter",
    "UiEventName",
    "WarningReason",
    "WarningSource",
    "begin_activity",
    "emit_event",
    "emit_progress",
    "emit_warning",
    "emit_warning_cleared",
    "end_activity",
    "event_channel_ready",
    "get_activity",
    "get_emitter",
    "get_link_status",
    "init_emitter",
    "note_condition_standing",
    "reset_warning_dedup",
    "set_event_channel_ready",
    "set_link_status",
]

# Atomicity unit of a pipe write (POSIX ``PIPE_BUF``): a line no longer than
# this is written all-or-nothing, so concurrent threads never interleave two
# lines without needing a lock.
_PIPE_ATOMIC_WRITE = 4096

# Warnings are episodic by nature (a discovery server that flaps, a watcher that
# degrades and recovers): the structured channel carries at most one entry per
# ``(source, message)`` per window. Without it a flapping condition would turn
# into a notification storm, which is worse than the silence it replaces. The
# engine still logs every occurrence.
_WARNING_DEDUP_WINDOW_S = 600.0
_WARNING_DEDUP_MAX_ENTRIES = 128
_warning_seen: dict[tuple[str, str], float] = {}
# The sources whose condition is currently standing: ``emit_warning_cleared``
# publishes only the transition out of this set.
_warning_sources: set[str] = set()
_warning_lock = threading.Lock()


class EventEmitter:
    """Thread-safe JSON-Lines writer bound to a single output fd."""

    def __init__(self, fd: int | None = None) -> None:
        self._lock = threading.Lock()
        self._fobj: TextIO | None = None
        # Second handle on the same pipe for the high-frequency ``progress``
        # samples: non-blocking and lock-free (see ``emit_progress``), so a
        # reader that falls behind can never block the threads that serve or
        # move the bytes. Structured events keep the blocking handle below.
        self._progress_fd: int | None = None
        if fd is not None:
            try:
                self._progress_fd = os.dup(fd)
                os.set_blocking(self._progress_fd, False)
            except OSError:
                self._progress_fd = None
            try:
                self._fobj = os.fdopen(fd, "w", encoding="utf-8")
            except OSError:
                self._fobj = None

    @property
    def active(self) -> bool:
        """True when a usable output fd is attached."""
        return self._fobj is not None

    def emit(self, event: UiEventName | str, **payload: Any) -> None:
        """Serialize and write one event line; never raises."""
        if self._fobj is None:
            return
        try:
            line = serialize_event(build_event(event, **payload))
        except (TypeError, ValueError):
            return
        with self._lock:
            if self._fobj is None:
                return
            try:
                self._fobj.write(line + "\n")
                self._fobj.flush()
            except (OSError, ValueError):
                # Broken pipe (parent gone) or closed fd: drop the diagnostic
                # event silently — it must never interrupt the sync itself.
                pass

    def emit_progress(self, event: UiEventName | str, **payload: Any) -> None:
        """Write one best-effort event line without blocking or locking.

        Progress is a *sample* stream, not a state transition: the consumer
        derives rate and ETA from consecutive samples, and the terminal
        ``transfer`` event carries the outcome, so dropping a sample while the
        reader is behind is harmless. The line goes out as a single
        ``os.write`` on the non-blocking handle — atomic for lines up to
        ``PIPE_BUF``, so concurrent threads cannot interleave — which means a
        stalled GUI can never block the threads serving or transferring the
        bytes. Use :meth:`emit` for everything the consumer must never lose.
        """
        fd = self._progress_fd
        if fd is None:
            return
        try:
            line = serialize_event(build_event(event, **payload))
            data = (line + "\n").encode("utf-8")
        except (TypeError, ValueError):
            return
        if len(data) > _PIPE_ATOMIC_WRITE:
            # Splitting the line would tear it for the reader and blocking is
            # exactly what this path must never do: drop the oversized sample.
            return
        try:
            os.write(fd, data)
        except (BlockingIOError, OSError, ValueError):
            # Full pipe (reader behind), closed fd or broken pipe: this sample
            # is expendable and must never interrupt the transfer.
            pass

    def close(self) -> None:
        """Close the underlying fds (idempotent)."""
        with self._lock:
            if self._progress_fd is not None:
                try:
                    os.close(self._progress_fd)
                except OSError:
                    pass
                self._progress_fd = None
            if self._fobj is not None:
                try:
                    self._fobj.close()
                except OSError:
                    pass
                self._fobj = None


# Process-wide singleton. ``None`` means "no events channel configured".
_emitter: EventEmitter | None = None

# Last link status published through :func:`set_link_status` (``None`` before the
# first report), so only transitions reach the consumer.
_link_status: str | None = None

# Data-movement phase, derived from the number of sync cycles in flight: a p2p
# master can serve several devices at once and the periodic resync can overlap a
# running cycle, so ``idle`` is published only when the last one ends.
_activity: str | None = None
_activity_depth: int = 0
_activity_lock = threading.Lock()

# Whether the realtime event channel is usable. In server mode a successful REST
# round reports ``connected`` (the data plane works) and must never override a
# refused event channel: the status a front-end reads means the channel is live,
# exactly as in p2p mode.
_event_channel_ready: bool = True


def init_emitter(fd: int | None) -> EventEmitter:
    """Install the process-wide emitter bound to *fd* (replacing any prior one)."""
    global _emitter, _link_status, _event_channel_ready, _activity
    if _emitter is not None:
        _emitter.close()
    _emitter = EventEmitter(fd)
    # A fresh channel starts from "nothing published yet".
    _link_status = None
    _activity = None
    _event_channel_ready = True
    return _emitter


def get_emitter() -> EventEmitter | None:
    """Return the installed emitter, or ``None`` if no channel is configured."""
    return _emitter


def emit_event(event: UiEventName | str, **payload: Any) -> None:
    """Publish an event through the installed emitter (no-op if none/inactive).

    An event about a peer also carries its ``peer_name`` when one is known, so a
    front-end can name a device that is not in the current roster.
    """
    em = _emitter
    if em is not None:
        name = known_device_name(payload.get("peer_cid"))
        if name is not None:
            payload["peer_name"] = name
        em.emit(event, **payload)


def emit_progress(event: UiEventName | str, **payload: Any) -> None:
    """Publish a best-effort sample (see :meth:`EventEmitter.emit_progress`)."""
    em = _emitter
    if em is not None:
        em.emit_progress(event, **payload)


def emit_warning(
    message: str,
    *,
    source: WarningSource,
    reason: WarningReason,
    needed: int | None = None,
    limit: int | None = None,
    path: str | None = None,
    count: int | None = None,
    port: int | None = None,
    fingerprint: str | None = None,
    peer_cid: str | None = None,
    url: str | None = None,
    transient: bool = False,
) -> None:
    """Publish a non-fatal warning on the structured channel, deduplicated.

    The engine already logs the same fact (``[WATCHER FALLBACK]``, an
    unreachable discovery server, …): this is its structured counterpart, which a
    front-end surfaces as an in-app banner and — when the window is not focused
    — as a system notification. A non-fatal condition must never be reported as
    ``error``: the run continues.

    One entry per ``(source, message)`` per :data:`_WARNING_DEDUP_WINDOW_S`
    reaches the channel, so a flapping condition cannot become a notification
    storm; the caller keeps logging every occurrence. ``message`` is this
    process's English diagnostic sentence: a front-end logs it and renders the
    user-facing text from the vocabulary instead, so it must stay stable (no
    varying detail) and free of the facts that travel as fields.

    ``source``/``reason`` are :class:`~hsync_common.protocol.events.WarningSource`
    and :class:`~hsync_common.protocol.events.WarningReason` members, enforced by
    ``build_event``. ``transient`` marks a condition that heals itself (shown as
    an auto-hiding notice, never as a problem), and the remaining arguments carry
    the structured facts a front-end interpolates into its localized sentence:
    ``needed``/``limit`` for a bounded resource (inotify watches, descriptors),
    ``path`` (folder root or watched folder), ``count`` (invalid names, case
    collisions), ``port`` (a NAT mapping), ``fingerprint``/``peer_cid``/``url``
    (a first-use identity, a peer, a rendezvous or server authority).

    Consumers: hsync-desktop (``warning_occurred`` → banner + notification).
    """
    key = (str(source), message)
    now = monotonic()
    with _warning_lock:
        last = _warning_seen.get(key)
        if last is not None and now - last < _WARNING_DEDUP_WINDOW_S:
            return
        if len(_warning_seen) >= _WARNING_DEDUP_MAX_ENTRIES:
            expired = [k for k, ts in _warning_seen.items() if now - ts >= _WARNING_DEDUP_WINDOW_S]
            for stale in expired or [min(_warning_seen, key=_warning_seen.__getitem__)]:
                _warning_seen.pop(stale, None)
        _warning_seen[key] = now
        # The condition is now standing: ``emit_warning_cleared`` publishes the
        # transition out of this set, never a retraction that was never raised.
        _warning_sources.add(str(source))
    emit_event(
        UiEventName.warning,
        message=message,
        source=str(source),
        reason=str(reason),
        needed=needed,
        limit=limit,
        path=path,
        count=count,
        port=port,
        fingerprint=fingerprint,
        peer_cid=peer_cid,
        url=url,
        transient=True if transient else None,
    )


def reset_warning_dedup() -> None:
    """Clear the warning dedup window (tests / a new run in one process)."""
    with _warning_lock:
        _warning_seen.clear()
        _warning_sources.clear()


def note_condition_standing(source: str) -> None:
    """Mark *source* as a condition that is standing, without a ``warning`` event.

    A condition with a bespoke event — ``no_master`` carries its own payload and
    its own front-end rendering — still needs a retraction, and
    :func:`emit_warning_cleared` publishes only the transition out of a standing
    source. Calling this where the bespoke event is emitted keeps that transition
    reachable.
    """
    with _warning_lock:
        _warning_sources.add(source)


def emit_warning_cleared(source: str) -> None:
    """Retract the warning *source* last reported, if it is still standing.

    A warning is a state, not a moment: the condition it describes can end (the
    watcher was restored to inotify, an election gave the group a primary, the
    rendezvous answered again). The front-end retracts the entry it keyed on
    ``source``, so it never reports a problem that is gone. Only the transition
    is published: clearing a source that was never reported carries no
    information, so it is dropped.
    """
    with _warning_lock:
        if source not in _warning_sources:
            return
        _warning_sources.discard(source)
    emit_event(UiEventName.warning_cleared, source=source)


def get_link_status() -> str | None:
    """Return the last published link status (``None`` before the first one)."""
    return _link_status


def set_link_status(status: str) -> None:
    """Publish a *transition* of the link status (``connected``/``waiting``…).

    The status describes the link itself, never the sync activity (that is
    :func:`begin_activity` / :func:`end_activity`), and this is the only
    publisher of ``status`` events: a publisher that bypassed it would move the
    front-end without moving :data:`_link_status`, and the next real transition
    would then be dropped as a repeat.
    """
    global _link_status
    if status == _link_status:
        return
    _link_status = status
    emit_event(UiEventName.status, status=status)


def get_activity() -> str | None:
    """Return the last published activity phase (``None`` before the first one)."""
    return _activity


def begin_activity() -> None:
    """Mark one sync cycle as moving data; publishes ``syncing`` on the first.

    Consumers: hsync-desktop (activity indicator of the file-set bar). Every
    caller pairs it with :func:`end_activity` in the cycle's ``finally``, so a
    failed, aborted or cancelled cycle can never leave the front-end claiming
    work that is not running.
    """
    global _activity, _activity_depth
    with _activity_lock:
        _activity_depth += 1
        publish = _activity_depth == 1 and _activity != "syncing"
        if publish:
            _activity = "syncing"
    if publish:
        emit_event(UiEventName.activity, activity="syncing")


def end_activity() -> None:
    """Release a cycle taken by :func:`begin_activity`; publishes ``idle`` at zero."""
    global _activity, _activity_depth
    with _activity_lock:
        if _activity_depth == 0:
            return
        _activity_depth -= 1
        publish = _activity_depth == 0 and _activity != "idle"
        if publish:
            _activity = "idle"
    if publish:
        emit_event(UiEventName.activity, activity="idle")


def event_channel_ready() -> bool:
    """Whether the realtime event channel is usable.

    Read by the REST round before it reports ``connected``: a refused handshake
    leaves the status at ``waiting`` until the channel is established again.
    """
    return _event_channel_ready


def set_event_channel_ready(ready: bool) -> None:
    """Record whether the realtime event channel is usable.

    The event channel owns this fact: ``False`` while it is refused,
    unreachable or closed, ``True`` once it is authenticated.
    """
    global _event_channel_ready
    _event_channel_ready = ready
