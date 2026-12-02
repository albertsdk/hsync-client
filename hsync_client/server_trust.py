# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""Durable sync-server trust store and policy resolution (SSH-style).

The sync server can authenticate with a built-in self-signed certificate (typical
on a LAN) or sit behind a reverse proxy with a public-CA certificate. The server
therefore uses the standard CA chain as its default anchor (``chain``), while the
SSH-style pinning policies (``ask``/``accept-new``/``strict``/``none``) are opt-in
for self-signed deployments. This module owns:

* :class:`ServerTrustStore` — the ``server_known_hosts.json`` ``known_hosts`` map
  (the persistence half of :func:`hsync_common.protocol.tls_trust.evaluate_tls_trust`);
* :func:`fetch_server_fingerprint` — a raw TLS probe that reads the presented
  certificate fingerprint *without* trusting it;
* :func:`resolve_server_trust` — the flag/env precedence for the effective policy.

The trust decision itself is the shared SSOT in ``hsync-common`` (ADR-0036).

Consumers: ``hsync-client`` (server connect path, ``hsync trust server``).
"""

from __future__ import annotations

import socket
import ssl
from pathlib import Path

from hsync_common.protocol.tls_trust import TrustPolicy, resolve_trust_policy
from hsync_common.state_paths import state_path
from hsync_common.tls_context import unverified_ssl_context, verified_ssl_context

from hsync_client._trust_store import StoreError
from hsync_client.known_hosts import KnownHostsStore

__all__ = [
    "SERVER_TRUST_FILE_ENV",
    "ServerTrustStore",
    "ServerTrustStoreError",
    "default_server_trust_path",
    "default_server_trust_store",
    "fetch_server_fingerprint",
    "probe_server_trust",
    "resolve_server_trust",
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


def _peer_certificate_der(
    host: str, port: int, context: ssl.SSLContext, timeout: float
) -> bytes | None:
    """Open a TLS socket to *host*:*port* and return the presented DER certificate.

    One handshake, one SNI hostname, one timeout source for every probe; the
    context decides verification. Raises the underlying ``OSError``/``ssl.SSLError``
    so each caller keeps its own fallback (the chain probe falls back to TOFU on
    ``SSLCertVerificationError``).
    """
    with socket.create_connection((host, port), timeout=timeout) as sock:
        with context.wrap_socket(sock, server_hostname=host) as tls:
            return tls.getpeercert(binary_form=True)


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
        der = _peer_certificate_der(host, port, unverified_ssl_context(), timeout)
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
        der = _peer_certificate_der(host, port, context, timeout)
    except ssl.SSLCertVerificationError:
        return fetch_server_fingerprint(host, port, timeout), False
    except (OSError, ssl.SSLError):
        return None, False
    return _der_fingerprint(der), True


def resolve_server_trust(
    policy: str | None,
    fingerprints: tuple[str, ...],
    tofu: bool,
    verify_ssl: bool,
    *,
    env_default: str | None = None,
) -> TrustPolicy:
    """Resolve the effective server trust policy from flags/env.

    Precedence: ``--insecure`` (``none``) > ``--server-fingerprint`` (``strict``) >
    ``--server-tofu`` (``accept-new``) > the ``--server-trust`` flag >
    ``HSYNC_SERVER_TRUST`` (``env_default``) > the ``chain`` default.

    The precedence itself is the shared SSOT
    (:func:`hsync_common.protocol.tls_trust.resolve_trust_policy`); only the
    ``chain`` fallback is server-specific.
    """
    return resolve_trust_policy(
        policy,
        fingerprints,
        tofu,
        verify_ssl,
        env_default=env_default,
        fallback=TrustPolicy.chain,
    )
