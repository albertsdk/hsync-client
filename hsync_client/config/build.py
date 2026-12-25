# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""``HsyncConfig`` assembly from CLI options and resolved env settings.

The value getters, the default/provenance resolver, the resolved secrets/tuning
dataclasses and ``_build_config`` form the configuration layer; the runtime
wiring (resolvers that produce the inputs and ``run_sync``) stays in
``hsync_client.main_logic``.
"""

from dataclasses import dataclass
from typing import Any, Literal

from hsync_common.protocol.handshake import PROTOCOL_VERSION_REST
from hsync_common.protocol.pairing import FingerprintPins
from hsync_common.protocol.rest import rest_buckets_url
from hsync_common.protocol.tls_trust import (
    TrustPolicy,
    resolve_self_signed_policy,
)

from hsync_client.cli.run_options import RunOptions, SafetyOptions
from hsync_client.config.constants import (
    CLIENT_NAME,
    FILE_STABILITY_INTERVAL_DEFAULT,
    HEADER_CLIENT_ID,
    HEADER_CLIENT_NAME,
    HEADER_CLIENT_VERSION,
    HEADER_PROTOCOL_VERSION,
    HEARTBEAT_INTERVAL,
    HSYNC_VERSION,
    PEER_TIMEOUT,
    RENDEZVOUS_REFRESH_INTERVAL,
    RENDEZVOUS_TIMEOUT_DEFAULT,
    RESYNC_DEFAULT,
    TRANSFER_RETRY_ATTEMPTS_DEFAULT,
    TRANSFER_RETRY_MAX_WAIT_DEFAULT,
    TRANSFER_RETRY_MIN_WAIT_DEFAULT,
)
from hsync_client.config.model import (
    HsyncConfig,
    RequestHeaders,
    get_env_settings,
    get_ignore_patterns,
    get_rendezvous_server_extra_ports,
    get_rendezvous_server_pins,
    get_server_fingerprints,
    resolve_deletion_policy,
)
from hsync_client.p2p.peer_roles import peer_role_capabilities
from hsync_client.runtime.identity import resolve_device_name
from hsync_client.trust.server_resolution import (
    _flatten_pins,
    _resolve_rendezvous_server_trust,
    _resolve_server_trust,
)

# Provenance of a resolved tuning value; feeds AUTOTUNE_MANAGED_KEYS so the P2P
# post-rendezvous refresh re-derives only autotune/default-sourced keys and never
# clobbers explicit CLI/env overrides. Single encode site: the resolvers below.
TuningSource = Literal["cli", "env", "autotune", "default"]


def _resolve_with_provenance[T](
    cli: T | None,
    env: T | None,
    default: T,
    autotune: T | None = None,
) -> tuple[T, TuningSource]:
    """CLI > env > autotune > default, with a provenance tag."""
    if cli is not None:
        return cli, "cli"
    if env is not None:
        return env, "env"
    if autotune is not None:
        return autotune, "autotune"
    return default, "default"


def _first_defined[T](cli: T | None, env: T | None, default: T) -> T:
    """CLI > env > default."""
    return _resolve_with_provenance(cli, env, default)[0]


def _pick[T](value: T | None, fallback: T) -> T:
    """``value`` unless it is ``None`` (``0`` and ``False`` are kept)."""
    return fallback if value is None else value


def _get_stability_delay_value(cli_value: int | None) -> int:
    """Priority: CLI argument > environment variable > default constant."""
    return _first_defined(
        cli_value, get_env_settings().stability_delay, FILE_STABILITY_INTERVAL_DEFAULT
    )


def _get_peer_rendezvous_timeout_value(cli_value: int | None) -> int:
    """Priority: CLI > env > default. ``0`` means wait indefinitely."""
    return _first_defined(
        cli_value, get_env_settings().peer_rendezvous_timeout, RENDEZVOUS_TIMEOUT_DEFAULT
    )


def _get_resync_value(cli_value: int | None) -> int | None:
    """Priority: CLI > env > default. Env ``0`` disables periodic resync."""
    if cli_value is not None:
        return cli_value
    env_value = get_env_settings().resync
    if env_value is not None:
        return env_value or None
    return RESYNC_DEFAULT


def _get_max_concurrent_transfers_value(
    cli_value: int | None, autotune: int | None = None
) -> tuple[int, TuningSource]:
    """Priority: CLI > env > autotune > default. Provenance feeds AUTOTUNE_MANAGED_KEYS."""
    from hsync_client.config.constants import MAX_CONCURRENT_TRANSFERS_DEFAULT

    return _resolve_with_provenance(
        cli_value,
        get_env_settings().max_concurrent_transfers,
        MAX_CONCURRENT_TRANSFERS_DEFAULT,
        autotune,
    )


def _get_http_timeout_value(
    cli_value: int | None, autotune: int | None = None
) -> tuple[int, TuningSource]:
    """Priority: CLI > env > autotune > default."""
    from hsync_client.config.constants import HTTP_TIMEOUT_DEFAULT

    return _resolve_with_provenance(
        cli_value, get_env_settings().http_timeout, HTTP_TIMEOUT_DEFAULT, autotune
    )


def _get_reconnect_delay_value(
    cli_value: int | None, autotune: int | None = None
) -> tuple[int, TuningSource]:
    """Priority: CLI > env > autotune > default."""
    from hsync_client.config.constants import RECONNECT_DELAY_DEFAULT

    return _resolve_with_provenance(
        cli_value, get_env_settings().reconnect_delay, RECONNECT_DELAY_DEFAULT, autotune
    )


def _resolve_env_only(
    raw: int | float | None,
    default: int | float,
    autotune: int | None,
) -> tuple[float, TuningSource]:
    """Priority: env > autotune > default, for the knobs with no CLI flag."""
    env: float | None = None if raw is None else float(raw)
    return _resolve_with_provenance(None, env, float(default), autotune)


def _get_transfer_retry_min_wait_value(autotune: int | None = None) -> tuple[float, TuningSource]:
    """Priority: env > autotune > default (no CLI flag)."""
    return _resolve_env_only(
        get_env_settings().transfer_retry_min_wait, TRANSFER_RETRY_MIN_WAIT_DEFAULT, autotune
    )


def _get_transfer_retry_max_wait_value(autotune: int | None = None) -> tuple[float, TuningSource]:
    """Priority: env > autotune > default (no CLI flag)."""
    return _resolve_env_only(
        get_env_settings().transfer_retry_max_wait, TRANSFER_RETRY_MAX_WAIT_DEFAULT, autotune
    )


@dataclass(frozen=True, slots=True)
class _ResolvedSecrets:
    """Key material and authorization postures resolved at startup."""

    api_key: str
    p2p_key: str | None
    allow_deletions: bool
    allow_unauthenticated_p2p: bool
    allow_unauthenticated_p2p_writes: bool


@dataclass(frozen=True, slots=True)
class _ResolvedTuning:
    """Autotune outcome and resolved tuning values (provenance-tagged)."""

    autotune_enabled: bool
    profile: Any | None
    tuning_keys: Any
    resolved_http_timeout: Any
    resolved_reconnect_delay: Any
    resolved_retry_min: Any
    resolved_retry_max: Any
    resolved_max_concurrent: Any
    conn_retry_attempts: int
    conn_retry_min: float
    conn_retry_max: float


def _configured_server_trust(safety: SafetyOptions) -> TrustPolicy:
    """The server trust policy selected by the CLI flags and the environment."""
    return _resolve_server_trust(
        safety.server_trust,
        safety.server_fingerprints or get_server_fingerprints(),
        safety.server_tofu or get_env_settings().server_tofu,
        safety.verify_ssl,
    )


def _build_config(
    options: RunOptions,
    resolved: _ResolvedSecrets,
    cid: str,
    effective_server_url: str,
    ws_url: str,
    t: _ResolvedTuning,
) -> HsyncConfig:
    """Resolve the TLS pins and build the global CONFIG payload."""
    endpoints = options.endpoints
    safety = options.safety
    sync = options.sync
    transfers = options.transfers
    p2p = options.p2p
    env = get_env_settings()
    log_cfg = options.logging
    role_serve_blocks, role_fetch_from_peers, role_publish_inventory = peer_role_capabilities(
        p2p.peer_role
    )

    # Pins are keyed by endpoint (CLI/config resolved); a missing map means "read
    # the environment", which is also the single-endpoint configuration path.
    pins: FingerprintPins = (
        p2p.rendezvous_server_pins
        if p2p.rendezvous_server_pins is not None
        else get_rendezvous_server_pins()
    )

    # The P2P master keys its per-peer admission buckets on the requester CID:
    # relayed peers all reach it from the loopback address, so a request without
    # the CID would share one bucket with every other relayed peer. Central mode
    # sends nothing extra (the server does not key on it).
    request_headers: RequestHeaders = {
        "accept": "application/json",
        HEADER_CLIENT_NAME: CLIENT_NAME,
        HEADER_CLIENT_VERSION: HSYNC_VERSION,
        HEADER_PROTOCOL_VERSION: PROTOCOL_VERSION_REST,
    }
    if not p2p.p2p_mode:
        request_headers["Authorization"] = f"Bearer {resolved.api_key}"
    if p2p.p2p_mode and cid:
        request_headers[HEADER_CLIENT_ID] = cid

    # Temporary sharing (desktop, opt-in): one fixed coordinator, no peer mesh
    # and no delta. The joiner is always a slave and the host is the only
    # candidate in the election; every other peer stays discovery/presence only.
    temporary_creator_cid = p2p.temporary_creator_cid
    temporary_mode = bool(p2p.p2p_mode) and (
        p2p.temporary_host or temporary_creator_cid is not None
    )
    temporary_host = temporary_mode and bool(p2p.temporary_host)
    eligible_master_cid: str | None = None
    if temporary_host:
        eligible_master_cid = cid
    elif temporary_mode:
        eligible_master_cid = temporary_creator_cid

    config: HsyncConfig = {
        "API": {
            "buckets": rest_buckets_url(effective_server_url),
            "events": rest_buckets_url(ws_url),
        },
        "API_KEY": resolved.api_key,
        "CID": cid,
        "DEVICE_NAME": resolve_device_name(options.device_name or env.device_name),
        "DRYRUN": sync.dryrun,
        "LOCAL_BUCKET": sync.local_path,
        "LOGFILE": log_cfg.logfile,
        "NO_VERIFY_SSL": not safety.verify_ssl,
        "CA_CERT": safety.ca_cert,
        "QUIET": log_cfg.quiet,
        "REMOTE_BUCKET": endpoints.bucket,
        "REQUEST_HEADERS": request_headers,
        "RECONNECT_DELAY": t.resolved_reconnect_delay,
        "RESYNC": _get_resync_value(sync.resync),
        "FILTER_PATH": sync.filter_path,
        "STABILITY_DELAY": _get_stability_delay_value(sync.stability_delay),
        "HTTP_TIMEOUT": t.resolved_http_timeout,
        "MAX_WAIT_TIMEOUT": sync.max_wait_timeout,
        "P2P_MODE": p2p.p2p_mode,
        "P2P_LISTEN_PORT": p2p.p2p_listen_port or env.p2p_listen_port or 0,
        "RENDEZVOUS_SERVER_ENDPOINTS": tuple(endpoints.rendezvous_server_endpoints),
        "RENDEZVOUS_SERVER_EXTRA_PORTS": get_rendezvous_server_extra_ports(),
        # Rendezvous-server transport selector: CLI override (``--rendezvous-transport``)
        # > the env value (``HSYNC_RENDEZVOUS_TRANSPORT``) > the ``auto`` default.
        "RENDEZVOUS_TRANSPORT": endpoints.rendezvous_transport or env.rendezvous_transport,
        # Rendezvous-server TLS trust (ADR-0034): explicit fingerprints or opt-in TOFU.
        # Pins are keyed by endpoint: a pin only ever describes a server the
        # client dials, and two independent servers keep their own identity.
        "RENDEZVOUS_SERVER_PINS": pins,
        "RENDEZVOUS_SERVER_TRUST": _resolve_rendezvous_server_trust(
            p2p.rendezvous_server_trust,
            _flatten_pins(pins),
            p2p.rendezvous_server_tofu or env.rendezvous_server_tofu,
            safety.verify_ssl,
        ),
        "MAP_DATA_PORT": bool(_pick(endpoints.map_data_port, env.map_data_port)),
        "P2P_QUIC": bool(_pick(endpoints.p2p_quic, env.p2p_quic)),
        # Discover peers over mDNS on the local network (False = discovery servers
        # only). Both the CLI flag/env and the RunOptions field can disable it.
        "MDNS_ENABLED": p2p.mdns_enabled and env.mdns,
        "PEER_RENDEZVOUS_TIMEOUT": _get_peer_rendezvous_timeout_value(p2p.peer_rendezvous_timeout),
        "HEARTBEAT_INTERVAL": env.heartbeat_interval or HEARTBEAT_INTERVAL,
        "RENDEZVOUS_SERVER_REFRESH_INTERVAL": env.rendezvous_server_refresh_interval
        or RENDEZVOUS_REFRESH_INTERVAL,
        "PEER_TIMEOUT": env.peer_timeout or PEER_TIMEOUT,
        "P2P_KEY": resolved.p2p_key,
        "P2P_GROUP": p2p.p2p_group or env.p2p_group,
        # One-shot is derived solely from --once: continuous is the default
        # and no env/flag knob for "persistence" exists.
        "ONE_SHOT": not sync.continuous,
        "P2P_PREFER_MASTER": p2p.prefer_master,
        # A temporary host must be able to win its own election; a joiner must
        # never win one.
        "P2P_NEVER_MASTER": (False if temporary_host else p2p.never_master or env.never_master),
        "TEMPORARY_ACTIVE": temporary_mode,
        "TEMPORARY_HOST": temporary_host,
        "TEMPORARY_CREATOR_CID": temporary_creator_cid,
        "TEMPORARY_RENDEZVOUS": p2p.temporary_rendezvous,
        "P2P_ELIGIBLE_MASTER_CID": eligible_master_cid,
        "P2P_TRUST": resolve_self_signed_policy(p2p.p2p_trust, env_default=env.p2p_trust),
        "P2P_SERVE_BLOCKS": (
            not temporary_mode and role_serve_blocks and p2p.serve_blocks and env.p2p_serve_blocks
        ),
        "P2P_FETCH_FROM_PEERS": (
            not temporary_mode
            and role_fetch_from_peers
            and p2p.fetch_from_peers
            and env.p2p_fetch_from_peers
        ),
        "P2P_PUBLISH_INVENTORY": (
            role_publish_inventory and p2p.publish_inventory and env.p2p_publish_inventory
        ),
        "P2P_PEER_READ_CAP": env.p2p_peer_read_cap,
        "P2P_PEER_SOURCES_MAX": env.p2p_peer_sources_max,
        "P2P_ALLOW_UNAUTHENTICATED_WRITES": resolved.allow_unauthenticated_p2p_writes,
        "P2P_ALLOW_UNAUTHENTICATED": resolved.allow_unauthenticated_p2p,
        "ALLOW_DELETIONS": resolved.allow_deletions,
        "MASTER_CERT_FINGERPRINT": None,
        # Server TLS trust (ADR-0036): resolved from flags/env; the pin itself is
        # set at connect time by _evaluate_server_trust.
        "SERVER_TRUST": _configured_server_trust(safety),
        "SERVER_FINGERPRINTS": safety.server_fingerprints or get_server_fingerprints(),
        "SERVER_CERT_FINGERPRINT": None,
        "DELETION_POLICY": resolve_deletion_policy(sync.deletion_policy),
        "COMPRESSION_ENABLED": transfers.compression_enabled and env.compression_enabled,
        "SERVER_COMPRESSION_ENABLED": False,  # Set during WebSocket handshake
        "DELTA_ENABLED": (not temporary_mode) and transfers.delta_enabled and env.delta_enabled,
        "SERVER_DELTA_ENABLED": False,  # Set during WebSocket handshake / master election
        "EARLY_TRANSFER_ENABLED": (
            env.early_transfer if transfers.early_transfer is None else transfers.early_transfer
        ),
        "EARLY_TRANSFER_MIN_SIZE": (
            env.early_transfer_min_size
            if transfers.early_transfer_min_size is None
            else transfers.early_transfer_min_size
        ),
        "SERVER_EARLY_TRANSFER_ENABLED": False,  # Set during the WebSocket handshake
        "REMOTE_READONLY_PERMISSIONS": False,  # Set from the handshake / master election
        # CLI overrides for the delta size floor (None = use env settings)
        "DELTA_MIN_FILE_SIZE": transfers.delta_min_file_size,
        "DELTA_MIN_FILE_SIZE_P2P": transfers.delta_min_file_size_p2p,
        "SYNC_DIRECTION": sync.sync_direction,
        "MAX_BANDWIDTH_UPLOAD": transfers.max_bandwidth_upload,
        "MAX_BANDWIDTH_DOWNLOAD": transfers.max_bandwidth_download,
        "MIN_FREE_DISK_SPACE": transfers.min_free_disk_space,
        # Absolute cap (bytes) on a single inbound file, applied on top of the
        # peer-declared size (anti decompression-bomb); 0 = disabled.
        "MAX_INBOUND_SIZE": transfers.max_inbound_size * 1024 * 1024,
        "IGNORE_PATTERNS": transfers.ignore_patterns
        if transfers.ignore_patterns is not None
        else get_ignore_patterns(),
        "MASS_DELETE_GUARD": _pick(transfers.mass_delete_guard, env.mass_delete_guard),
        "MASS_DELETE_THRESHOLD": _pick(transfers.mass_delete_threshold, env.mass_delete_threshold),
        "MASS_DELETE_PERCENT": _pick(transfers.mass_delete_percent, env.mass_delete_percent),
        # Sync trash (ADR-0056): the store is device-local; these bound it.
        # None = the value came from the environment.
        "TRASH_ENABLED": _pick(transfers.trash_enabled, env.trash_enabled),
        "TRASH_DIR": transfers.trash_dir or env.trash_dir,
        "TRASH_RETENTION_DAYS": _pick(transfers.trash_retention_days, env.trash_retention_days),
        "TRASH_MAX_SIZE": _pick(transfers.parsed_trash_max_size, env.trash_max_size),
        "MAX_CONCURRENT_TRANSFERS": t.resolved_max_concurrent,
        "TRANSFER_RETRY_ATTEMPTS": TRANSFER_RETRY_ATTEMPTS_DEFAULT,
        "TRANSFER_RETRY_MIN_WAIT": t.resolved_retry_min,
        "TRANSFER_RETRY_MAX_WAIT": t.resolved_retry_max,
        "CONNECTIVITY_RETRY_ATTEMPTS": t.conn_retry_attempts,
        "CONNECTIVITY_RETRY_MIN_WAIT": t.conn_retry_min,
        "CONNECTIVITY_RETRY_MAX_WAIT": t.conn_retry_max,
        # Auto-tuning runtime state (updated below after set_config)
        "AUTOTUNE_ENABLED": t.autotune_enabled,
        "AUTOTUNE_STORAGE_TYPE": t.profile.storage_type.value
        if (t.autotune_enabled and t.profile)
        else "",
        # Network class from the autotune RTT probe to the master (set at runtime
        # by ``_refresh_p2p_network_tuning``; "" until measured).
        "P2P_NET_CLASS": "",
        # Keys the P2P post-rendezvous refresh AND the per-cycle concurrency
        # refresh may re-derive: only those resolved from autotune/default
        # (CLI/env overrides are preserved). Derived from `_tuning_keys` so it
        # stays in sync with the user-override log above.
        "AUTOTUNE_MANAGED_KEYS": [
            key
            for key, _label, _value, src, _unit in t.tuning_keys
            if src in ("autotune", "default")
        ],
    }
    return config
