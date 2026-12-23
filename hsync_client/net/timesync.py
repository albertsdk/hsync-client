# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""
Clock-offset rendezvous for the HSYNC client (ADR-0023 / ADR-0055).

Resolves the process-wide offset used to compute ``corrected_mtime`` through one
ranked trust chain:

* **The group authority** — ``CONFIG["API"]["buckets"]`` points at the sync server
  (client-server mode) or at the elected master (p2p). Both answer the same
  ``/api/v1/time`` body (``hsync_common.models.time.TimeSyncReply``), so the
  probe measures it identically and reads trust from the single ``reference``
  field: a p2p master reports ``local`` when its own clock is the group basis,
  or the external anchor it measured itself (``ntp``/``rendezvous``); the sync
  server must name ``server``. A slave adopts the master's clock, which keeps a
  group on one basis — it does not mix an anchor of its own into the mesh.
* **Alignment check** — a ``local`` basis carries no measurement, so the slave
  adopts it only when its own round trip places the two clocks within
  ``CORRECTED_MTIME_TIE_BREAK_BOUND_SECONDS``. A wider gap is a real mismatch:
  the slave records no trust and reports ``clock_mismatch`` instead of entering
  the group basis.
* **Explicit SNTP (opt-in)** — ``HSYNC_NTP_HOSTS`` is probed only when set: it is
  a deployment override (air-gapped/enterprise, or a serving node with no
  rendezvous), never a silent public-pool default.
* **Rendezvous echo** — ``ack.server_time`` establishes a coarse (one-second)
  anchor for a host that reaches a rendezvous but no measured reference.

A serving node with none of those anchors declares its own clock the group
basis (``ClockSource.LOCAL``): the store does not expire it, and every consumer
verifies the agreement itself. A host with no authority and no local basis
publishes no corrected mtime and the deterministic hash fallback covers the
difference.

The store ranks those anchors (``hsync_common.clock.ClockSource``): a measurement
is adopted only when it outranks the one in force, and a failing source revokes
only the trust it established. The offset lives process-wide in
``hsync_common.clock.offset_store``, expires after
``CLOCK_OFFSET_MAX_AGE_SECONDS`` when measured, and is re-probed from the sync
cycle or the maintenance tick, so a long-lived process never silently degrades.
Losing the basis is reported once as a structured ``clock`` warning and
retracted when a reference answers again.

Consumers: ``hsync_client.main_logic`` (server mode),
``hsync_client.p2p.handler`` (P2P mode), ``hsync_client.sync`` (per-cycle
refresh), ``hsync_client.p2p.master_maintenance`` (serving node) and
``hsync_client.p2p.server`` (serving ``/api/v1/time``).
"""

from __future__ import annotations

import math
import os
import threading
import time
from collections.abc import Callable
from typing import Any

from hsync_common.clock import (
    CLOCK_OFFSET_MAX_AGE_SECONDS,
    ClockSource,
    compute_clock_offset,
    measure_clock_offset_ntp_multi,
    offset_store,
    parse_ntp_targets,
)
from hsync_common.constants import CORRECTED_MTIME_TIE_BREAK_BOUND_SECONDS
from hsync_common.labels import ActionLabel
from hsync_common.models.time import TimeSyncReply, WireReference, parse_time_sync_reply
from hsync_common.protocol.rest import rest_time_url
from hsync_common.time_utils import parse_iso_seconds
from loguru import logger as log

from hsync_client.telemetry.events import WarningReason, WarningSource, emit_warning
from hsync_client.utils.http import get_ssl_verify

# Retry floor for :func:`maybe_refresh_clock_offset`: an offline host must not
# spawn one probe thread per maintenance tick.
_PROBE_RETRY_SECONDS = 900.0
# "Never probed" sentinel for the two floors below. It must not be ``0.0``:
# ``time.monotonic()`` is the host uptime, not the process age, so right after a
# boot ``now - 0.0`` is still inside the floor and the first probe of a process
# would be skipped for up to ``_PROBE_RETRY_SECONDS``.
_NEVER_PROBED = -math.inf
_last_probe_monotonic = _NEVER_PROBED
# The standing clock problem is one episode: it is reported once per cause and
# re-armed when an anchor is adopted again, so a maintenance tick every few
# minutes cannot become a notification storm. ``None`` means no standing
# problem; ``"unanchored"`` and ``"mismatch"`` are the two causes a front-end
# localizes.
_clock_problem: str | None = None
# A serving node declared its local basis but the round trip is outside the
# tie-break resolution. The flag keeps the per-cycle refresh from falling back
# to the slave's own SNTP source: the group has a basis, this host just cannot
# align with it.
_authority_basis_mismatch = False
# Separate floor for the authority probe (server/master): an explicit NTP probe
# must not throttle the per-cycle authority refresh, and vice versa.
_last_authority_probe_monotonic = _NEVER_PROBED

# ``ack.server_time`` is the shared one-second ISO wire form
# (``hsync_common.time_utils.parse_iso_seconds``): the reference truncates to
# the second, which is the quantization the recorded uncertainty must carry.
_ACK_TIME_QUANTUM_S = 1.0
# A reference whose clock is off by more than this is not credible (a
# misconfigured peer must not shift the mesh): the host stays degraded.
_MAX_OFFSET_S = 3600.0

# Generation of the in-flight P2P NTP probe. A newer start_ntp_clock_offset_probe
# call invalidates older workers so a slow probe cannot overwrite a fresher result.
_probe_generation = 0
_probe_lock = threading.Lock()

# Authority probe (server/master): at most one background probe runs at a time.
# A request that arrives while one is in flight is coalesced (pending) and re-run
# with a fresh generation; a stale result is discarded. ``*_generation`` also
# lets the synchronous per-cycle refresh supersede a background result.
_authority_probe_generation = 0
_authority_probe_inflight = False
_authority_probe_pending = False


def ntp_configured() -> bool:
    """Whether an explicit SNTP source is configured (``HSYNC_NTP_HOSTS``).

    Explicit NTP is a deployment override, not a default: without it the basis
    is the server, the elected master's own clock, or the rendezvous echo only.
    """
    return bool(os.environ.get("HSYNC_NTP_HOSTS", "").strip())


def _ntp_targets() -> tuple[tuple[str, int], ...]:
    """SNTP targets: ``HSYNC_NTP_HOSTS`` CSV with ``host[:port]`` entries.

    Only reached when :func:`ntp_configured` is true. Never falls back to the
    public defaults: a malformed explicit source yields no target (the probe then
    degrades) instead of silently contacting ``pool.ntp.org`` and friends.
    """
    return parse_ntp_targets(os.environ.get("HSYNC_NTP_HOSTS"), fallback_to_defaults=False)


def _authority_time_url(server_url: str | None = None) -> str | None:
    """The current authority's ``/api/v1/time`` URL.

    ``CONFIG["API"]["buckets"]`` points at ``…/api/v1/buckets`` for the authority
    in force (the sync server in server mode, the master in p2p; both are set by
    the config layer / ``p2p_handler``), so the time endpoint is the same base.
    """
    if server_url:
        return rest_time_url(server_url)
    from hsync_client.config.model import CONFIG

    buckets = str((CONFIG.get("API") or {}).get("buckets") or "").rstrip("/")
    if not buckets:
        return None
    buckets = buckets.removesuffix("/buckets")
    return f"{buckets}/time"


def _parse_reply(response, logger) -> TimeSyncReply | None:
    """Decode and validate the authority's ``/api/v1/time`` body."""
    try:
        payload = response.json()
    except ValueError:
        payload = None
    reply = parse_time_sync_reply(payload)
    if reply is None:
        logger.warning(f"{ActionLabel.CLOCK_DEGRADED} clock endpoint returned no usable reference")
    return reply


def _vouches(reply: TimeSyncReply, *, authority_is_master: bool) -> bool:
    """Whether the reply names an anchor this mode is allowed to adopt.

    The two authorities are not interchangeable: a sync server *is* the
    reference and must say so, while a p2p master is a peer and may only relay
    an anchor it measured itself (``ntp``/``rendezvous``) or declare its own
    clock the group basis (``local``). A ``local`` basis carries no measurement,
    so :func:`probe_authority_clock_offset` verifies the round trip before
    adopting it. Anything else — including a chained ``master`` — is a protocol
    violation and leaves the host unanchored instead of adopting a clock the
    group cannot order by.
    """
    if authority_is_master:
        return reply.reference in (
            WireReference.LOCAL,
            WireReference.NTP,
            WireReference.RENDEZVOUS,
        )
    return reply.reference is WireReference.SERVER


def _wire_reference(source: ClockSource | None) -> WireReference | None:
    """Map a store anchor to the wire vocabulary this node may report.

    Only the anchors a node can back itself are reportable: ``LOCAL`` (its own
    clock is the group basis), ``NTP`` and ``RENDEZVOUS`` (it measured them).
    ``MASTER`` describes a consumer that adopted a peer's clock and ``SERVER``
    the sync authority, so neither can be relayed as *this* node's reference (a
    chained reference is exactly what the contract forbids). The two enums share
    their values, so the mapping is a value lookup.
    """
    if source in (ClockSource.LOCAL, ClockSource.NTP, ClockSource.RENDEZVOUS):
        return WireReference(source.value)
    return None


def _emit_warning(message: str, reason: WarningReason) -> None:
    """Publish the structured counterpart of the clock log line (UI banner)."""
    emit_warning(message, source=WarningSource.clock, reason=reason)


def _report_clock_problem(
    logger,
    *,
    kind: str,
    message: str,
    reason: WarningReason,
    detail: str,
) -> None:
    """Report one clock cause once per episode, keeping the varying detail in the log.

    A persistent condition is one event, not one per maintenance tick: the
    structured warning carries a stable message so a front-end can recognise it,
    and the varying detail (ages, offsets, error text) stays in the log, as the
    events contract requires. A change of cause is a new episode, so the
    front-end replaces the reason it was showing.
    """
    global _clock_problem
    with _probe_lock:
        changed = _clock_problem != kind
        _clock_problem = kind
    label = ActionLabel.CLOCK_MISMATCH if kind == "mismatch" else ActionLabel.CLOCK_DEGRADED
    if not changed:
        logger.debug(f"{label} still {kind} ({detail})")
        return
    logger.warning(f"{label} {message} ({detail})")
    _emit_warning(message, reason)


def _report_degraded(logger, detail: str) -> None:
    """Report that the group has no anchor, once per unanchored episode."""
    global _authority_basis_mismatch
    with _probe_lock:
        _authority_basis_mismatch = False
    message = (
        "The group clock is not anchored: corrected mtimes are unknown and "
        "conflicts resolve by content."
    )
    _report_clock_problem(
        logger,
        kind="unanchored",
        message=message,
        reason=WarningReason.clock_unanchored,
        detail=detail,
    )


def _report_mismatch(logger, offset: float, rtt: float, detail: str) -> None:
    """Report that the serving node's local basis is outside the tie-break resolution.

    The host records no trust (a group has one basis and this node cannot use
    it), so its corrected mtimes are unknown until the clocks agree. The
    measured skew travels in the log, never in the stable structured message.
    """
    message = (
        "The group clock is not aligned: corrected mtimes differ beyond the "
        "tie-break resolution, so conflicts resolve by content."
    )
    _report_clock_problem(
        logger,
        kind="mismatch",
        message=message,
        reason=WarningReason.clock_mismatch,
        detail=f"offset {offset:+.3f}s, round trip {rtt:.3f}s; {detail}",
    )


def _note_anchor_adopted() -> None:
    """Re-arm both clock reports now that a trusted basis is in force again."""
    global _clock_problem, _authority_basis_mismatch
    with _probe_lock:
        _clock_problem = None
        _authority_basis_mismatch = False


def _degrade(logger, *, source: ClockSource, detail: str) -> None:
    """Report that the authority did not vouch, revoking only its own trust.

    A failing source invalidates the trust *it* established and never a better
    anchor this host measured elsewhere (``ClockOffsetStore.revoke``), so an
    unanchored or flapping peer never leaves the host worse off than before.
    """
    if not offset_store.revoke(source) and offset_store.is_trusted():
        logger.debug(
            f"Authority did not vouch for its clock ({detail}); keeping the "
            f"{offset_store.source()} anchor"
        )
        return
    _report_degraded(logger, detail)


def _local_basis_inside_resolution(offset: float, rtt: float, reply: TimeSyncReply) -> bool:
    """Whether the round trip proves the serving node's local basis is aligned.

    ``offset`` is the peer clock minus this host's clock. The tie-break guard is
    fixed and protocol-wide, so the two clocks must agree within it *including*
    the probe's own uncertainty: a coarse round trip that cannot prove alignment
    is not alignment.
    """
    uncertainty = (reply.uncertainty_s or 0.0) + max(rtt, 0.0) / 2.0
    return abs(offset) + uncertainty <= CORRECTED_MTIME_TIE_BREAK_BOUND_SECONDS


def _reject_local_basis(logger, offset: float, rtt: float, detail: str) -> None:
    """Refuse a serving node's local basis that the round trip cannot align.

    A group has one basis, so this host drops any anchor of its own instead of
    publishing timestamps the group would order on a different clock. A
    standing mismatch is re-probed on the next cycle so a fixed clock clears it
    promptly.
    """
    global _authority_basis_mismatch
    offset_store.record_untrusted()
    with _probe_lock:
        _authority_basis_mismatch = True
    _report_mismatch(logger, offset, rtt, detail)


def _adopt_measurement(
    *,
    offset: float,
    rtt: float,
    source: ClockSource,
    logger,
    reference_uncertainty: float = 0.0,
    relayed: WireReference | None = None,
) -> bool:
    """Record a trusted measurement, reporting the anchor it established.

    ``relayed`` is the anchor a p2p master named for *its* clock (``ntp`` or
    ``rendezvous``): it is what the slave now orders timestamps by, so the log
    states it next to the local source. A weaker anchor than the one in force is
    dropped with a ``debug`` line: the host keeps the stronger reference it
    already had.
    """
    adopted = offset_store.record_measured(
        offset, source=source, rtt=rtt, reference_uncertainty=reference_uncertainty
    )
    if not adopted:
        logger.debug(
            f"Keeping the stronger {offset_store.source()} anchor; "
            f"the {source.value} measurement was not adopted"
        )
        return False
    _note_anchor_adopted()
    relay = f" (relayed {relayed.value})" if relayed is not None else ""
    logger.info(
        f"{ActionLabel.CLOCK_SYNC} anchor via {source.value}{relay}: offset {offset:+.3f}s "
        f"(±{offset_store.uncertainty():.3f}s, age {offset_store.age():.0f}s)"
    )
    from hsync_client.telemetry.events import emit_warning_cleared

    emit_warning_cleared("clock")
    return True


def _verify_local_basis(
    logger,
    reply: TimeSyncReply,
    offset: float,
    rtt: float,
    *,
    current: Callable[[], bool],
) -> bool:
    """Adopt a serving node's local basis only when the round trip proves alignment."""
    if _local_basis_inside_resolution(offset, rtt, reply):
        return True
    if current():
        _reject_local_basis(
            logger,
            offset,
            rtt,
            "the serving node's local clock is the group basis",
        )
    return False


def probe_authority_clock_offset(
    logger: Any = log,
    *,
    server_url: str | None = None,
    generation: int | None = None,
) -> bool:
    """Measure the offset against the current time authority.

    Returns whether the authority produced a **trusted** measurement. A network
    error, a non-200 reply, a body the shared model rejects, a reference the
    authority is not allowed to name, an expired anchor or an implausible offset
    degrades instead (see :func:`_degrade`) and returns ``False`` so the caller
    can fall back to an explicit NTP source. A p2p master that declares its own
    clock the group basis (``local``) is adopted only when the round trip places
    the two clocks within ``CORRECTED_MTIME_TIE_BREAK_BOUND_SECONDS``; a wider
    gap records no trust and reports ``clock_mismatch`` instead.

    ``generation`` is set by :func:`start_authority_clock_offset_probe`: a result
    from a superseded probe (a newer request arrived) is discarded because a
    slower older request must not overwrite the fresher one.
    """
    from hsync_client.config.model import CONFIG
    from hsync_client.utils.http import http_get

    global _last_authority_probe_monotonic
    time_url = _authority_time_url(server_url)
    if time_url is None:
        logger.debug("Clock authority URL is not configured")
        return False
    with _probe_lock:
        _last_authority_probe_monotonic = time.monotonic()

    authority_is_master = bool(CONFIG.get("MASTER_CERT_FINGERPRINT"))
    authority_source = ClockSource.MASTER if authority_is_master else ClockSource.SERVER

    def _current() -> bool:
        if generation is None:
            return True
        with _probe_lock:
            return generation == _authority_probe_generation

    def _did_not_vouch(detail: str) -> None:
        if _current():
            _degrade(logger, source=authority_source, detail=detail)

    try:
        t1 = time.time()
        # Send the credential this client already holds: the sync server's
        # ``/api/v1/time`` is public, but a p2p master's is an authenticated GET
        # (``REQUEST_HEADERS`` carries the p2p key in Direct mode, the API key in
        # server mode). Without it the master answers 401 and the coarse
        # rendezvous echo is never refined by the master's exact measurement.
        response = http_get(
            time_url,
            headers=CONFIG.get("REQUEST_HEADERS") or {},
            verify=get_ssl_verify(),
            timeout=10,
        )
        t3 = time.time()
    except Exception as exc:
        _did_not_vouch(f"clock probe failed: {exc}")
        return False

    if response.status_code != 200:
        _did_not_vouch(f"clock endpoint unavailable (HTTP {response.status_code})")
        return False

    reply = _parse_reply(response, logger)
    if reply is None:
        _did_not_vouch("the reply carries no usable reference")
        return False
    if not _vouches(reply, authority_is_master=authority_is_master):
        named = reply.reference.value if reply.reference is not None else "none"
        _did_not_vouch(f"the authority named the reference '{named}'")
        return False
    if reply.age_s is not None and reply.age_s > CLOCK_OFFSET_MAX_AGE_SECONDS:
        _did_not_vouch(f"the authority's own anchor is {reply.age_s:.0f}s old")
        return False

    offset, rtt = compute_clock_offset(t1, reply.timestamp, t3)
    if authority_is_master and reply.reference is WireReference.LOCAL:
        if not _verify_local_basis(logger, reply, offset, rtt, current=_current):
            return False
    elif abs(offset) > _MAX_OFFSET_S:
        _did_not_vouch(f"authority clock implausible (offset {offset:+.0f}s)")
        return False

    if not _current():
        return True
    _adopt_measurement(
        offset=offset,
        rtt=rtt,
        source=authority_source,
        logger=logger,
        reference_uncertainty=reply.uncertainty_s or 0.0,
        relayed=reply.reference if authority_is_master else None,
    )
    return True


def probe_server_clock_offset(server_url: str, logger: Any = log) -> None:
    """Measure the offset against the sync server (authoritative by definition)."""
    probe_authority_clock_offset(logger, server_url=server_url)


def serving_time_reply() -> dict[str, object]:
    """The ``/api/v1/time`` body this node serves as master.

    Reports the anchor behind *this* node's clock and the clock basis itself
    (``timestamp`` is corrected by that anchor, identity for ``server``/``local``),
    never the anchor it may have adopted from another master: a group that
    chained references would order its timestamps against a clock nobody vouched
    for. With no external anchor the serving node declares its own clock the
    group basis (``local``); consumers measure the round trip and adopt it only
    within the tie-break resolution. A node whose only anchor is a previous master
    serves ``reference: null`` and its slaves fall back to their own sources.

    Consumers: ``hsync_client.p2p.server`` (``GET /api/v1/time``).
    """
    # Report the clock this node orders by, not its raw wall clock: a master
    # that measured an external anchor has a corrected basis, and a slave that
    # adopts it must land on the same basis. ``observe`` samples the step
    # detector first, so a stepped clock is revoked before it can be served.
    offset_store.observe()
    trusted = offset_store.is_trusted()
    offset = offset_store.get() if trusted else None
    timestamp = time.time() + (offset or 0.0)
    reference = _wire_reference(offset_store.source() if trusted else None)
    if reference is None:
        return TimeSyncReply(timestamp=timestamp).to_wire()
    if reference is WireReference.LOCAL:
        return TimeSyncReply(timestamp=timestamp, reference=reference).to_wire()
    return TimeSyncReply(
        timestamp=timestamp,
        reference=reference,
        uncertainty_s=offset_store.uncertainty(),
        age_s=offset_store.age(),
    ).to_wire()


def start_authority_clock_offset_probe(logger: Any = log) -> threading.Thread | None:
    """Measure the current authority on a background daemon thread.

    A slave adopts the master's clock after every reconnect; doing it inline
    would block the reconnect loop for up to the request timeout, so it runs
    beside the loop. At most one probe runs at a time: a request that arrives
    while one is in flight is coalesced and re-run once it finishes, and a result
    from a superseded probe is discarded (generation), so a rapidly changing
    master cannot stack threads or let a stale result win. Returns ``None`` when
    the request was coalesced.
    """
    global _authority_probe_generation, _authority_probe_inflight, _authority_probe_pending
    with _probe_lock:
        _authority_probe_generation += 1
        if _authority_probe_inflight:
            _authority_probe_pending = True
            return None
        _authority_probe_inflight = True
        generation = _authority_probe_generation

    def _run() -> None:
        global _authority_probe_inflight, _authority_probe_pending
        current = generation
        try:
            while True:
                probe_authority_clock_offset(logger, generation=current)
                with _probe_lock:
                    if not _authority_probe_pending:
                        return
                    _authority_probe_pending = False
                    current = _authority_probe_generation
        finally:
            with _probe_lock:
                _authority_probe_inflight = False

    thread = threading.Thread(target=_run, daemon=True, name="hsync-authority-probe")
    thread.start()
    return thread


def _measure_ntp_offset(logger: Any) -> tuple[float, float | None, str | None]:
    """Probe SNTP hosts; return ``(offset, rtt, host)`` (host None when offline)."""
    targets = _ntp_targets()
    fallback = offset_store.source() if offset_store.is_trusted() else None
    keep_fallback = fallback is not None and fallback is not ClockSource.NTP
    try:
        result = measure_clock_offset_ntp_multi(targets)
    except Exception as exc:
        if keep_fallback:
            logger.debug(f"NTP probe failed: {exc}; keeping the {fallback} anchor")
        else:
            logger.warning(f"{ActionLabel.CLOCK_DEGRADED} NTP probe failed: {exc}")
        result = None
    if result is None:
        if keep_fallback:
            logger.debug(
                f"no NTP answer from {', '.join(h for h, _ in targets)}; "
                f"keeping the {fallback} anchor"
            )
        else:
            logger.warning(
                f"{ActionLabel.CLOCK_DEGRADED} no NTP answer from "
                f"{', '.join(h for h, _ in targets)}; corrected mtimes are unknown "
                "and conflicts resolve by content"
            )
        _mark_probe_attempt()
        return 0.0, None, None
    offset, rtt, host = result
    _mark_probe_attempt()
    return offset, rtt, host


def _mark_probe_attempt() -> None:
    """Record when a probe finished, for the retry floor of the maintenance tick."""
    global _last_probe_monotonic
    with _probe_lock:
        _last_probe_monotonic = time.monotonic()


def record_rendezvous_clock_offset(
    server_time: object, *, sent_at: float, received_at: float, logger: Any = log
) -> bool:
    """Take the clock offset from a validated ``ack.server_time`` echo.

    The rendezvous is a TLS-pinned control-plane node the client already trusts
    (ADR-0034) whose answer travels the same QUIC/TLS path that already crosses
    the NAT, so it is reachable exactly where UDP/123 is filtered. Its timestamp
    has one-second resolution, so the recorded uncertainty carries that
    quantization: this measurement can *establish* trust for a degraded host,
    replaces only the serving node's local basis, and never refines a better
    source. Returns whether a measurement was recorded.

    Consumers: ``hsync_client.p2p.rendezvous.rdv.RdvRendezvous._register``.
    """
    if offset_store.is_trusted() and offset_store.source() is not ClockSource.LOCAL:
        return False
    if not isinstance(server_time, str):
        return False
    parsed = parse_iso_seconds(server_time)
    if parsed is None:
        logger.debug(f"Rendezvous ack carries no usable server_time: {server_time!r}")
        return False
    rtt = max(received_at - sent_at, 0.0)
    # The reference truncates to the second, so its true instant is the value
    # plus half a quantum on average; that quantum is the echo's own error and
    # is composed with this hop, not hidden in the round-trip.
    offset = parsed.timestamp() + _ACK_TIME_QUANTUM_S / 2 - (sent_at + rtt / 2)
    if abs(offset) > _MAX_OFFSET_S:
        logger.warning(
            f"{ActionLabel.CLOCK_DEGRADED} rendezvous clock implausible "
            f"(offset {offset:+.0f}s); corrected mtimes stay unknown"
        )
        return False
    return _adopt_measurement(
        offset=offset,
        rtt=rtt,
        source=ClockSource.RENDEZVOUS,
        logger=logger,
        reference_uncertainty=_ACK_TIME_QUANTUM_S / 2,
    )


def refresh_authority_clock_offset(logger: Any = log, *, force: bool = False) -> None:
    """Re-anchor against the highest anchor this host can reach.

    Called at the start of each ``sync()`` cycle (server mode and P2P slave). The
    authority is the sync server or the elected master, both reached through
    ``CONFIG["API"]``; an explicit NTP source is the fallback and the rendezvous
    echo the last resort. The sync server is re-probed when it outranks the
    anchor in force, and the p2p master at every cycle so the group basis is
    re-verified against its clock. ``_PROBE_RETRY_SECONDS`` bounds the server and
    implicit probes so an unreachable peer is not contacted synchronously on
    every cycle. ``force`` bypasses the floor (a detected clock step revokes
    trust and must re-anchor immediately).

    A standing ``clock_mismatch`` also bypasses the floor, so fixing the clock
    clears the warning at the next cycle. When the authority's local basis is
    outside the tie-break resolution, the host keeps no anchor of its own: the
    group has one basis and a second SNTP source would order the same conflict
    on a different clock.
    """
    from hsync_client.config.model import CONFIG

    authority_source = (
        ClockSource.MASTER if CONFIG.get("MASTER_CERT_FINGERPRINT") else ClockSource.SERVER
    )
    current = offset_store.source() if offset_store.is_trusted() else None
    now = time.monotonic()
    master_authority = authority_source is ClockSource.MASTER
    with _probe_lock:
        mismatch_due = _authority_basis_mismatch
        authority_due = (
            force
            or master_authority
            or mismatch_due
            or (now - _last_authority_probe_monotonic) >= _PROBE_RETRY_SECONDS
        )
        ntp_due = ntp_configured() and (now - _last_probe_monotonic) >= _PROBE_RETRY_SECONDS
    wants_authority = master_authority or current is None or current.rank < authority_source.rank
    if wants_authority and authority_due:
        if probe_authority_clock_offset(logger):
            return
        with _probe_lock:
            rejected_basis = _authority_basis_mismatch
        if rejected_basis:
            return
    if not offset_store.is_trusted() and ntp_due:
        start_ntp_clock_offset_probe(logger)


def maybe_refresh_clock_offset(logger: Any = log) -> None:
    """Maintain the serving node's clock basis.

    The serving node has no authority above it. When no external anchor is in
    force (nothing measured yet, or a stale anchor adopted while this node was
    a slave), it declares its own clock the group basis and lets every consumer
    verify the agreement. An explicit NTP source, when configured, is probed in
    the background as an opt-in upgrade; a failed probe keeps the local basis.

    Called from the master maintenance tick and from every master activation.
    """
    # A serving node re-establishes its basis after a clock step; the store's
    # LOCAL source does not expire, so this is the sample that notices the step.
    offset_store.observe()
    current = offset_store.source() if offset_store.is_trusted() else None
    if current in (ClockSource.NTP, ClockSource.RENDEZVOUS, ClockSource.SERVER):
        return
    if current is not ClockSource.LOCAL:
        offset_store.record_local_basis()
        _note_anchor_adopted()
        logger.info(
            f"{ActionLabel.CLOCK_SYNC} anchor via local: the serving node's clock "
            "is the group basis"
        )
        from hsync_client.telemetry.events import emit_warning_cleared

        emit_warning_cleared("clock")
    if not ntp_configured():
        return
    with _probe_lock:
        since_last = time.monotonic() - _last_probe_monotonic
    if since_last < _PROBE_RETRY_SECONDS:
        return
    logger.debug("local basis in force; re-probing NTP")
    start_ntp_clock_offset_probe(logger)


def start_ntp_clock_offset_probe(logger: Any = log) -> threading.Thread:
    """Start the SNTP offset probe on a background daemon thread.

    Callers gate this on :func:`ntp_configured`: explicit NTP is an opt-in
    override, never a silent default. A newer call invalidates in-flight workers
    (generation token) so a slow probe cannot overwrite a fresher result.
    ``sync()`` freezes the offset for one cycle, so a probe that finishes
    mid-cycle applies only to the next cycle.

    Returns the started thread so callers (and tests) can join it.
    """
    global _probe_generation
    with _probe_lock:
        _probe_generation += 1
        generation = _probe_generation

    def _run() -> None:
        offset, rtt, host = _measure_ntp_offset(logger)
        adopted = False
        with _probe_lock:
            if generation != _probe_generation:
                return
            if host is not None:
                adopted = offset_store.record_measured(offset, source=ClockSource.NTP, rtt=rtt)
            elif not offset_store.revoke(ClockSource.NTP) and not offset_store.is_trusted():
                # Every probe failed and NTP owned no trust: record the degraded
                # state. A stronger anchor (the master) is untouched, because it
                # was not granted by NTP.
                offset_store.record_untrusted()
        if adopted:
            _note_anchor_adopted()
            logger.info(
                f"{ActionLabel.CLOCK_SYNC} anchor via ntp: offset {offset:+.3f}s "
                f"(±{offset_store.uncertainty():.3f}s)"
            )
            from hsync_client.telemetry.events import emit_warning_cleared

            emit_warning_cleared("clock")

    thread = threading.Thread(target=_run, daemon=True, name="hsync-ntp-probe")
    thread.start()
    return thread
