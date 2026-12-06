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
  field: a p2p master anchors a slave only when it names its *own* anchor
  (``ntp``/``rendezvous``), the sync server must name ``server``. Adopting the
  master's clock is what keeps a group on one basis — a slave does not mix an
  anchor of its own into the mesh.
* **Explicit SNTP (opt-in)** — ``HSYNC_NTP_HOSTS`` is probed only when set: it is
  a deployment override (air-gapped/enterprise, or a serving node with no
  rendezvous), never a silent public-pool default.
* **Rendezvous echo** — ``ack.server_time`` establishes a coarse (one-second)
  anchor for a host that reaches a rendezvous but no measured reference.
* **Offline / air-gapped** — nothing records a trusted offset: the host publishes
  no corrected mtime and the deterministic hash fallback covers the difference.

The store ranks those anchors (``hsync_common.clock.ClockSource``): a measurement
is adopted only when it outranks the one in force, and a failing source revokes
only the trust it established. The offset lives process-wide in
``hsync_common.clock.offset_store``, expires after
``CLOCK_OFFSET_MAX_AGE_SECONDS`` and is re-probed from the sync cycle or the
maintenance tick, so a long-lived process never silently degrades. Losing the
anchor is reported once as a structured ``clock`` warning and retracted when a
reference answers again.

Consumers: ``hsync_client.main_logic`` (server mode),
``hsync_client.p2p_handler`` (P2P mode), ``hsync_client.sync`` (per-cycle
refresh), ``hsync_client.master_maintenance`` (serving node) and
``hsync_client.p2p_server`` (serving ``/api/v1/time``).
"""

from __future__ import annotations

import math
import os
import threading
import time
from typing import Any

from hsync_common.clock import (
    CLOCK_OFFSET_MAX_AGE_SECONDS,
    ClockSource,
    compute_clock_offset,
    measure_clock_offset_ntp_multi,
    offset_store,
    parse_ntp_targets,
)
from hsync_common.labels import ActionLabel
from hsync_common.models.time import TimeSyncReply, WireReference, parse_time_sync_reply
from hsync_common.time_utils import parse_iso_seconds
from loguru import logger as log

from hsync_client.events import WarningReason, WarningSource, emit_warning
from hsync_client.utils import get_ssl_verify

# Retry floor for :func:`maybe_refresh_clock_offset`: an offline host must not
# spawn one probe thread per maintenance tick.
_PROBE_RETRY_SECONDS = 900.0
# "Never probed" sentinel for the two floors below. It must not be ``0.0``:
# ``time.monotonic()`` is the host uptime, not the process age, so right after a
# boot ``now - 0.0`` is still inside the floor and the first probe of a process
# would be skipped for up to ``_PROBE_RETRY_SECONDS``.
_NEVER_PROBED = -math.inf
_last_probe_monotonic = _NEVER_PROBED
# The standing "not anchored" condition is one episode: it is reported once and
# re-armed when an anchor is adopted again, so a maintenance tick every few
# minutes cannot become a notification storm.
_degraded_reported = False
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

    Explicit NTP is a deployment override, not a default: without it the offset
    is anchored by the server/master and the rendezvous echo only.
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
        return f"{server_url.rstrip('/')}/api/v1/time"
    from hsync_client.config import CONFIG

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
    an anchor it measured itself (``ntp``/``rendezvous``). Anything else —
    including a chained ``master`` — is a protocol violation and leaves the host
    unanchored instead of adopting a clock the group cannot order by.
    """
    if authority_is_master:
        return reply.reference in (WireReference.NTP, WireReference.RENDEZVOUS)
    return reply.reference is WireReference.SERVER


def _wire_reference(source: ClockSource | None) -> WireReference | None:
    """Map a store anchor to the wire vocabulary this node may report.

    Only the anchors a node measured itself are reportable: ``MASTER`` describes
    a consumer that adopted a peer's clock and ``SERVER`` the sync authority, so
    neither can be relayed as *this* node's reference (a chained reference is
    exactly what the contract forbids). The two enums share their values, so the
    mapping is a value lookup.
    """
    if source is ClockSource.NTP or source is ClockSource.RENDEZVOUS:
        return WireReference(source.value)
    return None


def _emit_warning(message: str, reason: WarningReason) -> None:
    """Publish the structured counterpart of the clock log line (UI banner)."""
    emit_warning(message, source=WarningSource.clock, reason=reason)


def _report_degraded(logger, detail: str) -> None:
    """Report that the group has no anchor, once per unanchored episode.

    A persistent condition is one event, not one per maintenance tick: the
    structured warning carries a stable message so a front-end can recognise it,
    and the varying detail (ages, error text) stays in the log, as the events
    contract requires. ``_adopt_measurement`` re-arms the report, so a host that
    anchors again and then loses its source reports the new episode.
    """
    global _degraded_reported
    with _probe_lock:
        first = not _degraded_reported
        _degraded_reported = True
    message = (
        "The group clock is not anchored: corrected mtimes are unknown and "
        "conflicts resolve by content."
    )
    if not first:
        logger.debug(f"{ActionLabel.CLOCK_DEGRADED} still unanchored ({detail})")
        return
    logger.warning(f"{ActionLabel.CLOCK_DEGRADED} {message} ({detail})")
    _emit_warning(message, WarningReason.clock_unanchored)


def _note_anchor_adopted() -> None:
    """Re-arm the degradation report now that a measurement is trusted again."""
    global _degraded_reported
    with _probe_lock:
        _degraded_reported = False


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
    from hsync_client.events import emit_warning_cleared

    emit_warning_cleared("clock")
    return True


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
    can fall back to an explicit NTP source.

    ``generation`` is set by :func:`start_authority_clock_offset_probe`: a result
    from a superseded probe (a newer request arrived) is discarded because a
    slower older request must not overwrite the fresher one.
    """
    from hsync_client.config import CONFIG
    from hsync_client.utils import http_get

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
    if abs(offset) > _MAX_OFFSET_S:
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

    Reports the anchor behind *this* node's clock, never the one it may have
    adopted from another master: a group that chained references would order its
    timestamps against a clock nobody vouched for. A node whose only anchor is a
    previous master therefore serves ``reference: null`` and its slaves fall back
    to their own sources.

    Consumers: ``hsync_client.p2p_server`` (``GET /api/v1/time``).
    """
    reference = _wire_reference(offset_store.source() if offset_store.is_trusted() else None)
    if reference is None:
        return TimeSyncReply(timestamp=time.time()).to_wire()
    return TimeSyncReply(
        timestamp=time.time(),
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
    try:
        result = measure_clock_offset_ntp_multi(targets)
    except Exception as exc:
        logger.warning(f"{ActionLabel.CLOCK_DEGRADED} NTP probe failed: {exc}")
        result = None
    if result is None:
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
    quantization: this measurement can *establish* trust for a degraded host but
    never refine a better source, and it is therefore taken only while the stored
    offset is untrusted. Returns whether a measurement was recorded.

    Consumers: ``hsync_client.p2p_rendezvous_rdv.RdvRendezvous._register``.
    """
    if offset_store.is_trusted():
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
    echo the last resort. The authority is re-probed whenever it outranks the
    anchor in force, so a host holding a coarser reference converges on the
    better one instead of keeping it until it expires. ``_PROBE_RETRY_SECONDS``
    bounds both probes so an unreachable peer is not contacted synchronously on
    every cycle. ``force`` bypasses the floor (a detected clock step revokes
    trust and must re-anchor immediately).
    """
    from hsync_client.config import CONFIG

    authority_source = (
        ClockSource.MASTER if CONFIG.get("MASTER_CERT_FINGERPRINT") else ClockSource.SERVER
    )
    current = offset_store.source() if offset_store.is_trusted() else None
    now = time.monotonic()
    with _probe_lock:
        authority_due = force or (now - _last_authority_probe_monotonic) >= _PROBE_RETRY_SECONDS
        ntp_due = ntp_configured() and (now - _last_probe_monotonic) >= _PROBE_RETRY_SECONDS
    wants_authority = current is None or current.rank < authority_source.rank
    if wants_authority and authority_due and probe_authority_clock_offset(logger):
        return
    if not offset_store.is_trusted() and ntp_due:
        start_ntp_clock_offset_probe(logger)


def maybe_refresh_clock_offset(logger: Any = log) -> None:
    """Re-measure the serving node's anchor when it is no longer a reference.

    Called from the master maintenance tick. The serving node has no authority
    above it: it re-probes the explicit NTP source when one is configured, and
    otherwise relies on the rendezvous echo (``record_rendezvous_clock_offset``),
    which re-establishes a coarse anchor at the next registration. Without
    either, the mesh it serves is unanchored until a reference becomes
    available — reported once, at warning level, because every slave reads its
    answer.
    """
    if offset_store.is_trusted():
        return
    with _probe_lock:
        since_last = time.monotonic() - _last_probe_monotonic
    if since_last < _PROBE_RETRY_SECONDS:
        return
    if not ntp_configured():
        # This branch has no probe to pay for, so the retry floor is recorded
        # here: the tick stays cheap and the log repeats at most every interval.
        _mark_probe_attempt()
        _report_degraded(
            logger,
            f"the serving node's anchor expired or was revoked (age {offset_store.age():.0f}s)"
            " and no NTP source is configured",
        )
        return
    logger.info(
        f"{ActionLabel.CLOCK_DEGRADED} offset expired or revoked "
        f"(age {offset_store.age():.0f}s); re-probing NTP"
    )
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

    thread = threading.Thread(target=_run, daemon=True, name="hsync-ntp-probe")
    thread.start()
    return thread
