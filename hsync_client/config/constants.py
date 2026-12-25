# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""
Constants for HSYNC Client.

This module contains all magic numbers and constant values used
throughout the application, making them easy to find and modify.
"""

# =============================================================================
# Application Info
# =============================================================================
from typing import Final, Literal

from hsync_common import defaults as _defaults

# Re-export shared constants from hsync-common. The plain names keep the
# module's public re-export API consumed across hsync_client (HSYNC_VERSION,
# HSYNCKEEP_FILENAME, PARTIAL_DOWNLOAD_SUFFIX, WS_MAX_MESSAGE_BYTES); the
# aliased header names are re-typed below as string literals because mypy
# requires literal keys for TypedDicts. RENDEZVOUS_DEFAULT_PORT (above) is the
# rdv/1 UDP default (QUIC, not HTTPS) — one SSOT with the rendezvous's `--port`.
from hsync_common.constants import (  # noqa: F401
    CORRECTED_MTIME_MAX_FUTURE_SKEW,
    HSYNC_VERSION,
    HSYNCKEEP_FILENAME,
    PARTIAL_DOWNLOAD_SUFFIX,
    WS_MAX_MESSAGE_BYTES,
)
from hsync_common.constants import HEADER_CLIENT_ID as _HEADER_CLIENT_ID
from hsync_common.constants import HEADER_CLIENT_NAME as _HEADER_CLIENT_NAME
from hsync_common.constants import HEADER_CLIENT_VERSION as _HEADER_CLIENT_VERSION
from hsync_common.constants import (
    HEADER_PROTOCOL_VERSION as _HEADER_PROTOCOL_VERSION,
)
from hsync_common.constants import RDV_DEFAULT_PORT as RENDEZVOUS_DEFAULT_PORT  # noqa: F401
from hsync_common.constants import (
    SERVER_DEFAULT_PORT as _SERVER_DEFAULT_PORT,
)

# Re-export shared action labels from hsync-common
from hsync_common.labels import ActionLabel  # noqa: F401

# Application name sent as the X-Client-Name REST header. Identifies the
# originating product (the CLI / sync daemon), never an internal module.
CLIENT_NAME = "hsync-client"

# The header names feed TypedDict keys in ``main_logic.py`` (REQUEST_HEADERS),
# which mypy accepts only as string literals. hsync-common ships no ``py.typed``
# marker, so mypy sees its symbols as ``Any`` and rejects them as keys; the
# re-annotations below restore the literal type while the VALUE keeps coming
# from the SSOT import.
HEADER_CLIENT_NAME: Final[Literal["X-Client-Name"]] = _HEADER_CLIENT_NAME
HEADER_CLIENT_VERSION: Final[Literal["X-Client-Version"]] = _HEADER_CLIENT_VERSION
HEADER_CLIENT_ID: Final[Literal["X-Client-Id"]] = _HEADER_CLIENT_ID
HEADER_PROTOCOL_VERSION: Final[Literal["X-Protocol-Version"]] = _HEADER_PROTOCOL_VERSION


# =============================================================================
# Sync Direction
# =============================================================================

# The sync-direction vocabulary (``SYNC_DIRECTIONS``) is the wire SSOT in
# hsync_common.protocol.pairing; validators import it from there.

# CLI/GUI default direction (shared with the desktop via hsync_common.defaults).
SYNC_DIRECTION_DEFAULT = _defaults.SYNC_DIRECTION_DEFAULT


# =============================================================================
# File Stability Check
# =============================================================================

# Default interval (seconds) to wait between file size/mtime checks
# before considering a file stable and ready for upload.
# 5 seconds is a reasonable compromise.
FILE_STABILITY_INTERVAL_DEFAULT = _defaults.STABILITY_DELAY_DEFAULT

# Fast re-check interval (seconds) used when an upload is triggered by an
# on_closed (IN_CLOSE_WRITE) event: the close already signals write completion,
# so a single short re-check is enough to absorb edge cases (NFS chunked writes,
# rapid multi-close, non-atomic saves) before trusting the close and uploading.
STABILITY_DELAY_ON_CLOSED = 0.3

# Limits for stability delay configuration
STABILITY_DELAY_MIN = _defaults.STABILITY_DELAY_MIN
STABILITY_DELAY_MAX = _defaults.STABILITY_DELAY_MAX

# Max wait timeout for file stability (seconds)
# Maximum time to wait for a file to stop being written before giving up
MAX_WAIT_TIMEOUT_MIN = _defaults.MAX_WAIT_TIMEOUT_MIN
MAX_WAIT_TIMEOUT_MAX = _defaults.MAX_WAIT_TIMEOUT_MAX
MAX_WAIT_TIMEOUT_DEFAULT = _defaults.MAX_WAIT_TIMEOUT_DEFAULT

# When a file never stabilizes within MAX_WAIT_TIMEOUT the upload is rescheduled
# for a later attempt instead of being forced, avoiding a "torn" upload of
# a file still being written. After UPLOAD_MAX_RESCHEDULES deferrals the file is
# skipped and left to the next file-system event (on_closed) or periodic resync.
UPLOAD_RESCHEDULE_DELAY_DEFAULT = 30  # seconds between deferred attempts
UPLOAD_MAX_RESCHEDULES_DEFAULT = 5


# =============================================================================
# Parallel Transfer Settings
# =============================================================================

# Maximum number of concurrent file transfers (downloads/uploads), which is
# also the concurrency bound of the inbound event stream: both draw on one
# bandwidth budget.
# Can be overridden via HSYNC_MAX_CONCURRENT_TRANSFERS environment variable
# or --max-concurrent-transfers CLI option.
MAX_CONCURRENT_TRANSFERS_DEFAULT = _defaults.MAX_CONCURRENT_TRANSFERS_DEFAULT
MAX_CONCURRENT_TRANSFERS_MIN = _defaults.MAX_CONCURRENT_TRANSFERS_MIN
MAX_CONCURRENT_TRANSFERS_MAX = _defaults.MAX_CONCURRENT_TRANSFERS_MAX

# Hard cap on inbound mutation events queued by a WebSocket receive loop. The
# stream is peer-driven, so beyond this bound the loop waits for capacity
# instead of buffering an unbounded backlog it could never catch up with.
INBOUND_MAX_PENDING_EVENTS_DEFAULT = 256

# Concurrency bound while the data plane rides the rendezvous relay. The tunnel
# multiplexes every loopback connection over one relay session, so the fan-out no
# longer costs a relay_connect each; capping it still keeps the parallel streams
# inside the session's flow-control window and avoids head-of-line stalls on the
# relayed path. A direct path never applies the cap.
MAX_CONCURRENT_TRANSFERS_RELAY = 2

# Bound on how long a node waits for the rendezvous's first answered query before
# claiming incumbency. Without it a node that has not yet seen an already-serving
# peer advertises ``server_ready`` first and out-ranks it, splitting the bucket
# until the next election; the bound keeps an unreachable rendezvous from
# blocking a lone node from serving.
MASTER_CLAIM_SETTLE_S = 3.0

# =============================================================================
# Per-File Transfer Retry/Backoff
# =============================================================================

# A single transient network blip (timeout, connection reset, 5xx) must not
# leave a file unsynced until the next full sync: each download/upload is
# retried with exponential backoff. Permanent errors (4xx) are never retried.
TRANSFER_RETRY_ATTEMPTS_DEFAULT = 3
TRANSFER_RETRY_MIN_WAIT_DEFAULT = 1  # seconds
TRANSFER_RETRY_MAX_WAIT_DEFAULT = 10  # seconds
# A transfer refused with a ``Retry-After`` (the peer shedding load) is deferred
# for that delay without spending a retry attempt, for at most this long from the
# file's first attempt; past it the file waits for the next cycle like any
# exhausted retry.
TRANSFER_BUSY_BUDGET_S = 30.0

# =============================================================================
# Server Connectivity Check Retry
# =============================================================================

# The initial connectivity check (health endpoint) must be more patient than
# per-file transfer retries: a server restart can take 15-30 s. Exponential
# backoff with multiplier=1: 1s → 2s → 4s → 8s → 16s (~31 s across 5 attempts).
CONNECTIVITY_RETRY_ATTEMPTS_DEFAULT = 7
CONNECTIVITY_RETRY_MIN_WAIT_DEFAULT = 1  # seconds
CONNECTIVITY_RETRY_MAX_WAIT_DEFAULT = 30  # seconds

# =============================================================================
# Mass-Deletion Guard
# =============================================================================

# A master that (temporarily) exposes an empty or wrong bucket must not be able
# to wipe valid local data in a single reconciliation cycle. When a cycle would
# delete more than an absolute count or a percentage of the local files, the
# deletions are paused (skipped) and surfaced for confirmation instead. A master
# with 0 files is always treated as a suspect state, never as a delete command.
MASS_DELETE_GUARD_DEFAULT = _defaults.MASS_DELETE_GUARD_DEFAULT
MASS_DELETE_THRESHOLD_DEFAULT = _defaults.MASS_DELETE_THRESHOLD_DEFAULT
MASS_DELETE_PERCENT_DEFAULT = _defaults.MASS_DELETE_PERCENT_DEFAULT

# =============================================================================
# Server Connection
# =============================================================================

# Default HTTPS port of the remote hsync server when `--server-url` names no
# port (SSOT: ``hsync_common.constants.SERVER_DEFAULT_PORT``).
SERVER_DEFAULT_PORT = _SERVER_DEFAULT_PORT

# =============================================================================
# CLI Validation Limits
# =============================================================================

# Bandwidth limits for CLI validation (bytes per second)
BANDWIDTH_MIN = _defaults.BANDWIDTH_MIN_BPS
BANDWIDTH_MAX = _defaults.BANDWIDTH_MAX_BPS

# Reconnection delay limits (seconds)
RECONNECT_DELAY_MIN = _defaults.RECONNECT_DELAY_MIN
RECONNECT_DELAY_MAX = _defaults.RECONNECT_DELAY_MAX
RECONNECT_DELAY_DEFAULT = _defaults.RECONNECT_DELAY_DEFAULT

# Resync interval limits (seconds)
RESYNC_MIN = _defaults.RESYNC_MIN
RESYNC_MAX = _defaults.RESYNC_MAX
# Periodic resync is enabled by default as a safety net against silently missed
# file-system events (e.g. inotify queue overflow). ``-i 0`` (or
# ``HSYNC_RESYNC=0``) disables it. The value is the shared default so the GUI,
# the CLI and the NAS package cannot drift apart.
RESYNC_DEFAULT = _defaults.RESYNC_DEFAULT

# HTTP timeout limits (seconds)
HTTP_TIMEOUT_MIN = _defaults.HTTP_TIMEOUT_MIN
HTTP_TIMEOUT_MAX = _defaults.HTTP_TIMEOUT_MAX
HTTP_TIMEOUT_DEFAULT = _defaults.HTTP_TIMEOUT_DEFAULT

# Stall timeout for an upload request (seconds). It is not a total budget: the
# socket timer resets on every byte, so a slow link uploads to completion while
# a silent peer — or a dropped relay that never forwards the body — fails the
# request instead of leaving the transfer (and its Desktop row) in flight
# forever. The window is derived from the body size at the conservative minimum
# bandwidth below, exactly like the WebSocket drain budget
# (``hsync_client/p2p/ws/handlers.py::P2PSlaveFileEventHandler.wait_pending``): ``UPLOAD_STALL_TIMEOUT_S`` is the floor
# for a small body, ``UPLOAD_STALL_TIMEOUT_MAX_S`` the hard cap.
UPLOAD_STALL_TIMEOUT_S = 60.0
UPLOAD_STALL_TIMEOUT_MAX_S = 30 * 60

# Conservative minimum effective bandwidth (bytes/second) assumed when a timeout
# is derived from a byte count instead of a fixed budget: the WebSocket drain
# budget uses it for the bytes still in flight, the upload stall window for the
# request body.
MIN_BANDWIDTH_BPS = 10 * 1024 * 1024

# P2P heartbeat / peer timeout defaults (seconds)
HEARTBEAT_INTERVAL = 5
PEER_TIMEOUT = 15
# A master that closed its WSS with ``P2P_WS_CLOSE_GOING_AWAY`` is ignored for
# this long: its last mDNS updates (sent while it shuts down) must not re-add it
# to the roster and re-elect it. A master that restarts is re-added by its next
# heartbeat announce after the window.
DEPARTED_PEER_QUARANTINE_S = 5.0

# After its WebSocket to the master drops, a slave dials the master's port once
# with this timeout: a refused connection (the host is up, nothing listens) is
# proof the master process is gone and the successor is elected at once. A
# timeout proves nothing (a link blip looks the same) and leaves the master to
# the heartbeat window.
MASTER_REFUSAL_PROBE_TIMEOUT_S = 1.0

# A slave's structural request to the master (dir create, delete, rename) that
# is refused transiently (5xx, 429) is retried by the transfer retry policy with
# these bounds; a ``Retry-After`` refusal (the master shedding load) is a
# deferral that spends no attempt. Dropping it leaves the two sides diverged:
# the master later creates the folder implicitly with its own mode, or a removed
# path is re-downloaded.
MASTER_MUTATION_RETRY_ATTEMPTS = 5
MASTER_MUTATION_RETRY_MIN_WAIT_S = 0.25
MASTER_MUTATION_RETRY_MAX_WAIT_S = 2.0
# A metadata change (touch) the master could not take even after those attempts
# is re-sent at this cadence for as long as the session lasts.
METADATA_RETRY_INTERVAL_S = 15.0

# mDNS announce burst. A peer that is already running learns about this node only
# from an announce, so a fresh record (process start, network change, recovered
# interface) is repeated every second for the first few cycles — RFC 6762's
# query-burst behaviour — before settling on ``HEARTBEAT_INTERVAL``. The burst is
# a multicast TXT update, so it costs nothing and takes LAN discovery from a
# heartbeat interval to about a second.
MDNS_ANNOUNCE_BURST_INTERVAL = 1.0
MDNS_ANNOUNCE_BURST_COUNT = 10

# Bounds for the configurable HSYNC_HEARTBEAT_INTERVAL / HSYNC_PEER_TIMEOUT
# overrides. The peer timeout must stay comfortably above the heartbeat so a
# single missed announce (packet loss, transient congestion) never marks a live
# peer stale and triggers a needless re-election. The effective relationship is
# enforced as ``PEER_TIMEOUT >= 2 * HEARTBEAT_INTERVAL`` in ``config.EnvSettings``.
HEARTBEAT_INTERVAL_MIN = 1
HEARTBEAT_INTERVAL_MAX = 60
PEER_TIMEOUT_MIN = 3
PEER_TIMEOUT_MAX = 600

# rdv/1 lease cadence (spec ``rdv-1.md``: TTL 60 s, client refresh every 30 s).
# A lease cycle costs one register plus two refreshes and a couple of queries per
# minute — a small fraction of the node's per-source budgets (§Auth of the spec:
# the per-(IP, bucket) limits always admit the fastest cadence a client may set),
# so the cadence is a freshness choice, not a rate-limit limit. Distinct from
# ``HEARTBEAT_INTERVAL`` (mDNS liveness, 5 s): the rendezvous cadence is its own
# loop, overridable via ``HSYNC_RENDEZVOUS_SERVER_REFRESH_INTERVAL``.
RENDEZVOUS_REFRESH_INTERVAL = 30
RENDEZVOUS_REFRESH_INTERVAL_MIN = 1
RENDEZVOUS_REFRESH_INTERVAL_MAX = 300

# Answered rendezvous samples a peer may be missing before it is expired. The
# node answers a random sample of the group, so a single sample without the peer
# says little; two *answered* samples do. A refused or unanswered query is not a
# sample at all and never counts (see ``p2p_peers.LivenessSource``).
RENDEZVOUS_MISSED_SAMPLES = 2

# How long a discovery server's own evidence stays valid without a new answer.
# The node keeps a record for its TTL (spec ``rdv-1.md``: 60 s) and the client
# refreshes it every ``RENDEZVOUS_REFRESH_INTERVAL``: a server silent for two
# TTLs has forgotten the group, so a peer it once introduced cannot be held by it
# any more (a node that went away must not keep a dead master alive).
RENDEZVOUS_SOURCE_LEASE_S = 120.0

# Sampling cadence. A node joins (or loses its master) and must find the group
# quickly, so the first samples run in a burst; the cadence then settles on the
# fastest sustainable rate while a master is missing, and on the lease cadence
# once the group is complete. Both stay well inside the node's per-source query
# budget (§Auth of the spec), so the burst can never be the reason a group forms
# slowly. The jitter decorrelates the clients behind one public address: they
# share the node's per-IP budget and are typically started together (a reboot, a
# rollout, a router that came back), which would otherwise arrive as one spike.
RENDEZVOUS_QUERY_BURST_INTERVAL = 1.0
RENDEZVOUS_QUERY_BURST_COUNT = 8
RENDEZVOUS_QUERY_BURST_JITTER_S = 2.0
RENDEZVOUS_QUERY_ACTIVE_INTERVAL = 12.0

# Bounded re-samples while a drawn peer is still not dialable (its endpoint
# publication lands one lease tick after the first register, and the master is
# in exactly that state right after admitting the peer's WebSocket). Each retry
# spends a query token, so a peer that never publishes (block serving disabled)
# cannot spend the source's budget indefinitely.
RENDEZVOUS_UNPUBLISHED_SAMPLE_RETRIES = 3

# How often a serving master re-confirms its UPnP port mapping. A router reboot
# drops every mapping while the lease keeps the external endpoint advertised, so
# a bounded re-check (AddPortMapping is idempotent) re-creates it and reports a
# router that no longer accepts one. It is a cheap safety net spanning many lease
# refreshes (``RENDEZVOUS_REFRESH_INTERVAL``), not a liveness probe.
UPNP_VERIFY_INTERVAL_S = 300.0

# Budget of one STUN binding exchange on the direct data plane's own UDP socket:
# a single datagram to the node and its answer, retried a few times because the
# first one can be lost while a NAT mapping is being created. Each attempt is a
# blocking send/recv pair on the socket, kept short so publication is never
# delayed by a firewall silently dropping the probe.
STUN_TIMEOUT_S = 2.0
STUN_RETRIES = 2

# The direct data plane's QUIC ALPN. It is deliberately *not* the rendezvous
# ALPN: the peer connection is a data tunnel, never a discovery exchange.
DIRECT_ALPN = "hsync-p2p/1"

# Punch budget: a path that is not open yet still completes, because the QUIC
# client retransmits its Initials on its own loss-recovery ladder while the
# window lasts (the responder bursts its own probes to open the far NAT). The
# window bounds how long a dialer may spend before falling back to TCP/relay.
P2P_QUIC_PUNCH_WINDOW_S = 10.0
# One handshake attempt costs at most this long inside the window; it only has to
# exceed one RTT of a workable path, not the whole punch budget.
P2P_QUIC_HANDSHAKE_TIMEOUT_S = 3.0
# A tunnel whose session dropped re-punches at once; only a failed attempt waits,
# so a peer that is gone (or NAT that refuses) is not hammered.
P2P_QUIC_RETRY_BACKOFF_S = 5.0

# Bound applied to a STUN binding request the *client* answers on its own data
# socket (the master role): same wire rule as the node's, same reason.
STUN_MAX_REQUEST_BYTES = 64

# Reply budget for one rendezvous exchange (the ack/response answering a
# register/refresh/query). It must cover the transport's own loss recovery: a
# QUIC reply lost on a saturated uplink is retransmitted by its PTO ladder
# (~1+2+4+8 s), so a shorter wait abandons rounds that would have succeeded —
# observed as "timed out waiting for an ack" warnings during every large upload.
# It stays below the node's 30 s idle reaper
# (hsync_common.protocol.rendezvous.RDV_IDLE_TIMEOUT), so a silent peer is still
# detected within one connection lifetime. The dial phase keeps its own, shorter
# bound (RDV_TCP_CONNECT_TIMEOUT_S) so a dead node fails fast.
RDV_REPLY_TIMEOUT_S = 20.0

# Consecutive failed lease rounds before a slow round is reported as a warning
# and surfaced to the UI. One failed round is what a busy uplink looks like; a
# run of them is a node or path problem the operator must see.
RDV_FAILURE_WARN_AFTER = 3
# Exponential backoff between failed lease rounds, with jitter: peers behind one
# public IP share the node's per-(IP, bucket) budget, so un-jittered retries
# would synchronize into a thundering herd.
RDV_FAILURE_BACKOFF_BASE_S = 5.0
RDV_FAILURE_BACKOFF_MAX_S = 30.0

# Data relay over rdv/1 (peers behind CGNAT). The forwarding chunk is the
# substream frame's payload bound (hsync_common.protocol.relay_tunnel). The node
# enforces the session idle timeout (--relay-idle-timeout, default 120 s); the
# keepalive below keeps the session alive.
RELAY_IDLE_TIMEOUT_S = 180.0
# Keepalive cadence on the relay's QUIC connection. The effective QUIC idle
# timeout is the minimum of the two peers' advertised values, and the node's is
# RDV_IDLE_TIMEOUT (30 s): a cadence of a third of it leaves room for one lost
# ping datagram (or its ACK, on lossy CGNAT/mobile UDP) without the connection
# idling out between two pings and tearing the tunnel — and every bridged
# transfer with it — down within one idle window.
RELAY_KEEPALIVE_INTERVAL = 10.0
# How long a slave waits for the node to pair a relay session before giving up
# and returning to the rendezvous loop.
RELAY_OPEN_TIMEOUT_S = 15.0
# Bounded per-candidate probe budget the relay replaces only as a last resort.
RELAY_ACCEPT_TIMEOUT_S = 10.0
# The rendezvous relays only the first `MAX_RELAY_ENDPOINTS` (4) endpoints a peer
# declares (rdv-1.md), so advertising more is wasted. Publishing exactly that
# many keeps the list ordered by usefulness: the observed public address, then
# the default-route interface, then the other interfaces.
MAX_ADVERTISED_ENDPOINTS = 4

# Master-candidate probing. A candidate that is dialable at all answers in
# milliseconds (LAN) or a few hundred (routable WAN), so the first round is short
# and only the candidates that stayed silent get the full budget: a peer that
# advertises several undialable endpoints — two peers behind carrier-grade NAT —
# then costs one short round plus one full round instead of a timeout per
# candidate.
MASTER_PROBE_FAST_TIMEOUT_S = 0.7
# How long a caller waits for a tunnel that is repairing its session to have one
# again. The tunnel keeps its loopback port, so waiting is what avoids replacing
# it (a new port strands the pooled connections the HTTP client and the WebSocket
# hold on the old one); the budget stays well inside the callers' own timeouts.
RELAY_SESSION_WAIT_S = 5.0
# After a refused/failed relay attempt, wait this long before trying again: the
# rendezvous loop re-enters the role functions every second, and a node without
# the relay enabled would otherwise be re-dialled once per second.
RELAY_RETRY_BACKOFF_S = 30.0

# Slave WSS liveness/timeout, tuned per network class (``P2P_NET_CLASS``, set
# from the autotune RTT probe to the master). The ``websockets`` library
# defaults — open 10 s, ping every 60 s with a 30 s pong budget — suit a
# LAN/broadband path; a high-RTT mobile path gets a longer open window and a
# more tolerant keepalive so a single latency spike (or a lost ping) does not
# tear down a healthy link (the network-change watcher still closes a link
# whose interface actually changed).
WS_OPEN_TIMEOUT_S = 10.0
WS_PING_INTERVAL_S = 60.0
WS_PING_TIMEOUT_S = 30.0
WS_MOBILE_OPEN_TIMEOUT_S = 20.0
WS_MOBILE_PING_INTERVAL_S = 45.0
WS_MOBILE_PING_TIMEOUT_S = 60.0

# P2P rendezvous timeout (seconds). Default is 0 = "wait indefinitely",
# mirroring the client-server behaviour (the client keeps retrying the
# connection forever by default). A finite positive value bounds how long
# the client waits for the initial peer rendezvous before reporting no peer.
RENDEZVOUS_TIMEOUT_DEFAULT = 0

# Free-space reserve, in bytes (the unit every consumer stores). The operator
# surfaces accept a size string such as "500MB" (``hsync_common.format.parse_size``).
MIN_FREE_DISK_SPACE_MIN = _defaults.MIN_FREE_DISK_SPACE_MIN  # 0 = disabled
MIN_FREE_DISK_SPACE_MAX = _defaults.MIN_FREE_DISK_SPACE_MAX  # 100 GiB
MIN_FREE_DISK_SPACE_DEFAULT = _defaults.MIN_FREE_DISK_SPACE_DEFAULT  # 500 MiB

# Maximum size of a single inbound file (MB), applied to downloads and to
# received P2P uploads as an absolute cap on top of the peer-declared size:
# the effective anti-bomb cap is min(declared, MAX_INBOUND_SIZE). Without an
# absolute cap a hostile peer could declare an arbitrary size and expand a
# decompression bomb up to it on disk before the SHA-256 check discards it.
# The default mirrors the server's max_upload_size (10 GB): larger files
# require raising both.
MAX_INBOUND_SIZE_MB_MIN = (
    _defaults.MAX_INBOUND_SIZE_MB_MIN
)  # 0 = disabled (cap = declared size only)
MAX_INBOUND_SIZE_MB_MAX = _defaults.MAX_INBOUND_SIZE_MB_MAX  # 10 TB
MAX_INBOUND_SIZE_MB_DEFAULT = _defaults.MAX_INBOUND_SIZE_MB_DEFAULT

# P2P peer-mesh defaults (ADR-0028/0029): one key per capability, plus the caps
# that bound the serving side.
P2P_SERVE_BLOCKS_DEFAULT = _defaults.P2P_SERVE_BLOCKS_DEFAULT
P2P_FETCH_FROM_PEERS_DEFAULT = _defaults.P2P_FETCH_FROM_PEERS_DEFAULT
P2P_PUBLISH_INVENTORY_DEFAULT = _defaults.P2P_PUBLISH_INVENTORY_DEFAULT
P2P_PEER_READ_CAP_DEFAULT = _defaults.P2P_PEER_READ_CAP_DEFAULT
P2P_PEER_READ_CAP_MIN = _defaults.P2P_PEER_READ_CAP_MIN
P2P_PEER_READ_CAP_MAX = _defaults.P2P_PEER_READ_CAP_MAX
P2P_PEER_SOURCES_MAX_DEFAULT = _defaults.P2P_PEER_SOURCES_MAX_DEFAULT
P2P_PEER_SOURCES_MAX_MIN = _defaults.P2P_PEER_SOURCES_MAX_MIN
P2P_PEER_SOURCES_MAX_MAX = _defaults.P2P_PEER_SOURCES_MAX_MAX

# Per-worker memory budget for the parallel local-file scan/hash pool
# (``sync._get_optimal_workers`` → ``get_files_local``). Each worker runs
# ``_get_single_file_metadata`` → ``File.get`` → ``compute_sha256``
# (``hashlib.file_digest``, streaming) plus a thread stack and a small
# ``File``/``dict``; peak per-worker RSS is a few MiB at most. This pool only
# scans and hashes — compression/transfer buffers live on the transfer path,
# not here — so the budget is a streaming-hash working-set upper bound. Used
# together with the cgroup CPU quota to bound parallelism inside containers
# (``hsync_common.runtime.get_memory_limit_bytes``); on bare metal the memory
# probe returns None and this budget is not applied.
WORKER_MEMORY_BUDGET_BYTES = 8 * 1024 * 1024  # 8 MiB

# =============================================================================
# inotify Watch-Limit Diagnostics (Linux only)
# =============================================================================
# The recursive watcher schedules one inotify watch per sub-directory. When the
# tree approaches fs.inotify.max_user_watches, the kernel drops events silently
# (watchdog does not surface IN_Q_OVERFLOW), so we proactively warn the user.
# Periodic resync (RESYNC) remains the safety net that recovers missed events.
INOTIFY_MAX_USER_WATCHES_PATH = "/proc/sys/fs/inotify/max_user_watches"
# Fraction of the limit at which we emit the warning.
INOTIFY_WATCH_WARN_RATIO = 0.9

# Seconds to back off before attempting to start the file watcher again after a
# WatcherStartError (kernel inotify limits exhausted — Errno 24 instances /
# Errno 28 watches — or descriptor exhaustion that also defeated the polling
# fallback). Retrying at the normal rendezvous cadence cannot clear a per-user
# kernel limit, and each attempt re-runs an initial sync against the
# master/server, so a long bounded wait keeps the log readable and avoids
# hammering the peer while another process frees resources.
WATCHER_START_RETRY_DELAY_S = 60.0

# =============================================================================
# File-watcher degradation (PollingObserver fallback & inotify recovery)
# =============================================================================
# When an inotify limit is exhausted the watcher downgrades to a PollingObserver
# (higher CPU, ~1 s event latency) instead of blocking realtime sync. While
# degraded, a supervisor periodically probes whether inotify is available again
# and restores it. The first probe fires after this many seconds, then backs off
# exponentially up to the cap, to avoid thrashing while the kernel limit is
# still saturated.
WATCHER_UPGRADE_PROBE_INITIAL_S = 30.0
WATCHER_UPGRADE_PROBE_MAX_S = 300.0
WATCHER_UPGRADE_BACKOFF_FACTOR = 2.0

# Seconds the supervisor waits after a runtime limit is hit before performing the
# deferred downgrade. The delay lets the watchdog dispatch thread finish the
# current event before the observer is swapped from a separate thread.
WATCHER_DOWNGRADE_DELAY_S = 1.0

# =============================================================================
# Adaptive poller (mounts whose native watcher sees only this host's writes)
# =============================================================================
# On a filesystem whose native watcher cannot observe every change (network/FUSE
# mounts, FsProfile.realtime_complete False) a bounded poller supplements the
# watcher. Per-directory activity is an exponentially-decayed counter: a change
# adds ACTIVITY_EVENT_WEIGHT, and the score halves every ACTIVITY_HALF_LIFE_S.
# Hot directories are polled at POLL_MIN_INTERVAL_S, cold ones back off up to
# RESYNC; the per-tick directory budget bounds total cost.
POLL_TICK_INTERVAL_S = 1.0
POLL_MIN_INTERVAL_S = 2.0
ACTIVITY_HALF_LIFE_S = 60.0
ACTIVITY_EVENT_WEIGHT = 64
ACTIVITY_TTL_S = 600.0
ACTIVITY_MAX_ENTRIES = 4096
# Per-tick directory budget, scaled by the storage class probed from the sync
# root (autotune.StorageType): a rotational disk takes fewer directories per
# tick (seek penalty) than an SSD or NVMe; the value is the UNKNOWN default.
POLL_MAX_DIRS_PER_TICK = 512
POLL_BUDGET_HDD = 128
POLL_BUDGET_SSD = 512
POLL_BUDGET_NVME = 1024

# Fraction of the soft RLIMIT_NOFILE at which warn_if_open_fds_high warns.
OPEN_FDS_WARN_RATIO = 0.9

# Smallest growing file sent before its writer closes it (ADR-0070): below this
# the ordinary upload after the close is quick enough.
EARLY_TRANSFER_MIN_SIZE_DEFAULT = 64 * 1024 * 1024
# Two transfer blocks: only finished blocks are sent, one behind the end.
EARLY_TRANSFER_MIN_SIZE_MIN = 8 * 1024 * 1024
EARLY_TRANSFER_MIN_SIZE_MAX = 1024 * 1024 * 1024 * 1024  # 1 TiB
