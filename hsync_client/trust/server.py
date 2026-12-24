# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""Durable sync-server trust store and certificate probes (SSH-style).

The sync server can authenticate with a built-in self-signed certificate (typical
on a LAN) or sit behind a reverse proxy with a public-CA certificate. The server
therefore uses the standard CA chain as its default anchor (``chain``), while the
SSH-style pinning policies (``ask``/``accept-new``/``strict``/``none``) are opt-in
for self-signed deployments (the flag/env precedence lives in
``hsync_client.trust.server_resolution``). This module owns:

* :class:`ServerTrustStore` — the ``server_known_hosts.json`` ``known_hosts`` map
  (the persistence half of :func:`hsync_common.protocol.tls_trust.evaluate_tls_trust`);
* :func:`fetch_server_fingerprint` / :func:`probe_server_trust` — raw TLS probes
  that read the presented certificate fingerprint *without* trusting it.

The trust decision itself is the shared SSOT in ``hsync-common`` (ADR-0036).

Consumers: ``hsync-client`` (server connect path, ``hsync trust server``).
"""

from __future__ import annotations

import ssl
from pathlib import Path

from hsync_common.state_paths import state_path
from hsync_common.tls_context import (
    fetch_peer_certificate,
    unverified_ssl_context,
    verified_ssl_context,
)

from hsync_client.trust.known_hosts import KnownHostsStore
from hsync_client.trust.store import StoreError

__all__ = [
    "SERVER_TRUST_FILE_ENV",
    "ServerTrustStore",
    "ServerTrustStoreError",
    "default_server_trust_path",
    "default_server_trust_store",
    "fetch_server_fingerprint",
    "probe_server_trust",
]

# Environment override for the server trust store (tests, operators keeping state
# elsewhere).
SERVER_TRUST_FILE_ENV = "HSYNC_SERVER_TRUST_FILE"

# Default timeout (seconds) for the raw TLS fingerprint probe.
_FINGERPRINT_PROBE_TIMEOUT = 10.0


class ServerTrustStoreError(StoreError):
    """The durable server trust store could not be read or updated safely."""


def default_server_trust_path() -> Path:
    """Resolve the trust-store path: ``$HSYNC_SERVER_TRUST_FILE`` or the state dir."""
    return state_path("server_known_hosts.json", override_env=SERVER_TRUST_FILE_ENV)


class ServerTrustStore(KnownHostsStore):
    """Disk-backed map of ``host:port`` to a pinned sync-server certificate fingerprint."""

    error_cls = ServerTrustStoreError
    label = "server trust store"
    records_key = "servers"

    def __init__(self, path: Path | None = None) -> None:
        super().__init__(path or default_server_trust_path())


def default_server_trust_store() -> ServerTrustStore:
    """Return a :class:`ServerTrustStore` at the default (env-overridable) location."""
    return ServerTrustStore()


def _der_fingerprint(der: object) -> str | None:
    """Return the bare lowercase SHA-256 hex digest of a DER certificate."""
    if not isinstance(der, bytes) or not der:
        return None
    # Lazy import: ``hsync_common.ssl_utils`` pulls ``cryptography``, which must
    # not be loaded just by importing the CLI/trust surface.
    from hsync_common.ssl_utils import fingerprint_from_der

    return fingerprint_from_der(der)


def fetch_server_fingerprint(
    host: str, port: int, timeout: float = _FINGERPRINT_PROBE_TIMEOUT
) -> str | None:
    """Read the SHA-256 fingerprint of the certificate *host:port* presents now.

    A raw TLS handshake with chain/hostname verification disabled, used to show the
    operator (or the store) the presented fingerprint *without* trusting it. The
    actual request still enforces the pin (or the chain) on its own connection.
    Returns the bare lowercase hex digest, or ``None`` on any failure (unreachable,
    no certificate, bad port) — never raises.
    """
    try:
        der = fetch_peer_certificate(host, port, unverified_ssl_context(), timeout)
    except (OSError, ssl.SSLError):
        return None
    return _der_fingerprint(der)


def probe_server_trust(
    host: str,
    port: int,
    *,
    ca_cert: str | None = None,
    timeout: float = _FINGERPRINT_PROBE_TIMEOUT,
) -> tuple[str | None, bool]:
    """Return ``(observed_fingerprint, chain_trusted)`` for *host:port*.

    The verified handshake runs first (system CA, or *ca_cert* as the anchor, with
    the same SNI hostname as the real request); on success the peer certificate of
    that same connection is the fingerprint, so a later pin can never disagree with
    the validated chain. Only a certificate verification failure falls back to the
    unverified probe that feeds TOFU. Any other failure returns ``(None, False)``
    so the caller reports that it could not read the fingerprint.
    """
    try:
        context = verified_ssl_context(ca_cert)
    except (OSError, ssl.SSLError):
        return None, False
    try:
        der = fetch_peer_certificate(host, port, context, timeout)
    except ssl.SSLCertVerificationError:
        return fetch_server_fingerprint(host, port, timeout), False
    except (OSError, ssl.SSLError):
        return None, False
    return _der_fingerprint(der), True
