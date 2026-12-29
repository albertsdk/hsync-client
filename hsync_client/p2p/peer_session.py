# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso
"""Mutually authenticated P2P sessions, both sides.

The exchange and its transcript are defined in
:mod:`hsync_common.protocol.peer_auth`; here are its two ends:

- the **serving** side, :data:`authority`: pending challenges and the session
  credentials of this process's one listener, bound to the requester's CID;
- the **requesting** side: :func:`challenge_peer` (the peer proves the key over
  the certificate of this very connection) then :func:`open_session` (this
  device proves it in turn), with a small credential cache.

A requester sends nothing derived from the key to a peer whose proof it has not
verified.
"""

from __future__ import annotations

import json
import threading
from collections import OrderedDict
from collections.abc import Callable
from dataclasses import dataclass
from time import monotonic
from typing import Any

from hsync_common.constants import HEADER_CLIENT_ID
from hsync_common.protocol.peer_auth import (
    P2P_AUTH_CHALLENGE_PATH,
    P2P_AUTH_MAX_BODY_BYTES,
    P2P_AUTH_NONCE_TTL_S,
    P2P_AUTH_SESSION_PATH,
    P2P_SESSION_IDLE_TTL_S,
    ElectionState,
    PeerAuthTranscript,
    build_challenge_request,
    build_challenge_response,
    build_session_request,
    client_proof,
    new_nonce,
    new_session_token,
    parse_challenge_response,
    parse_session_response,
    server_proof,
    verify_client_proof,
    verify_server_proof,
)
from hsync_common.text import compact_json_bytes
from loguru import logger as log
from requests import RequestException

from hsync_client.utils.http import http_post

# Bounds on serving-side state; the oldest entry gives way.
MAX_PENDING_CHALLENGES = 256
MAX_SESSIONS = 512

# What a front-end shows when a device fails to prove the key.
UNPROVEN_DEVICE_MESSAGE = (
    "A device was refused because it did not prove it knows the group password"
)


@dataclass(slots=True)
class _Session:
    cid: str
    expires: float
    # Live WebSockets using it: a held session does not expire.
    holds: int = 0


class PeerSessionAuthority:
    """Challenges and session credentials of the serving side."""

    def __init__(self, clock: Callable[[], float] = monotonic) -> None:
        self._clock = clock
        self._lock = threading.Lock()
        # server_nonce -> (transcript, expiry)
        self._pending: OrderedDict[str, tuple[PeerAuthTranscript, float]] = OrderedDict()
        self._sessions: OrderedDict[str, _Session] = OrderedDict()
        self._state_provider: Callable[[], ElectionState] | None = None

    def set_state_provider(self, provider: Callable[[], ElectionState] | None) -> None:
        """Install the source of this node's election state."""
        self._state_provider = provider

    def challenge(
        self,
        *,
        key: str,
        client_cid: str,
        client_nonce: str,
        server_cid: str,
        bucket: str,
        group: str | None,
        server_fp: str,
    ) -> dict[str, Any] | None:
        """The challenge response body, or ``None`` while this node has no state yet."""
        provider = self._state_provider
        if provider is None:
            return None
        state = provider()
        transcript = PeerAuthTranscript(
            client_nonce=client_nonce,
            server_nonce=new_nonce(),
            bucket=bucket,
            group=group,
            server_cid=server_cid,
            client_cid=client_cid,
            server_fp=server_fp,
        )
        with self._lock:
            self._pending[transcript.server_nonce] = (
                transcript,
                self._clock() + P2P_AUTH_NONCE_TTL_S,
            )
            while len(self._pending) > MAX_PENDING_CHALLENGES:
                self._pending.popitem(last=False)
        return build_challenge_response(
            cid=server_cid,
            server_nonce=transcript.server_nonce,
            state=state,
            proof=server_proof(key, transcript, state),
        )

    def redeem(
        self, *, key: str, client_cid: str, client_nonce: str, server_nonce: str, proof: str
    ) -> str | None:
        """A session credential for a valid client proof; a challenge works once."""
        with self._lock:
            pending = self._pending.pop(server_nonce, None)
        if pending is None:
            return None
        transcript, expiry = pending
        if (
            expiry < self._clock()
            or transcript.client_cid != client_cid
            or transcript.client_nonce != client_nonce
            or not verify_client_proof(key, transcript, proof)
        ):
            return None
        return self.mint(client_cid)

    def mint(self, cid: str) -> str:
        """Open a session for the authenticated *cid*."""
        token = new_session_token()
        with self._lock:
            self._sessions[token] = _Session(cid, self._clock() + P2P_SESSION_IDLE_TTL_S)
            excess = len(self._sessions) - MAX_SESSIONS
            if excess > 0:
                idle = [t for t, s in self._sessions.items() if not s.holds and t != token]
                for stale in idle[:excess]:
                    del self._sessions[stale]
        return token

    def _live(self, token: str) -> _Session | None:
        session = self._sessions.get(token)
        if session is None:
            return None
        now = self._clock()
        if not session.holds and session.expires < now:
            del self._sessions[token]
            return None
        session.expires = now + P2P_SESSION_IDLE_TTL_S
        return session

    def session_cid(self, token: str) -> str | None:
        """The CID *token* was issued to, renewing it; ``None`` when unknown."""
        with self._lock:
            session = self._live(token)
            return session.cid if session else None

    def authorize(self, authorization: str, cid: str | None) -> str | None:
        """The session credential of an ``Authorization`` header used by *cid*."""
        scheme, _, token = authorization.partition(" ")
        if scheme != "Bearer" or not token or not cid or self.session_cid(token) != cid:
            return None
        return token

    def hold(self, token: str) -> None:
        with self._lock:
            session = self._live(token)
            if session is not None:
                session.holds += 1

    def release(self, token: str) -> None:
        with self._lock:
            session = self._sessions.get(token)
            if session is not None:
                session.holds = max(0, session.holds - 1)
                session.expires = self._clock() + P2P_SESSION_IDLE_TTL_S

    def clear(self) -> None:
        """Forget every challenge and session (the serving role is retired)."""
        with self._lock:
            self._pending.clear()
            self._sessions.clear()


authority = PeerSessionAuthority()


# -- Requesting side ----------------------------------------------------------


class PeerAuthError(Exception):
    """A peer could not be authenticated.

    ``unreachable`` says nothing about the peer's identity (no answer, or not
    ready); otherwise the peer answered and did not authenticate.
    """

    def __init__(self, reason: str, *, unreachable: bool = False) -> None:
        super().__init__(reason)
        self.unreachable = unreachable


@dataclass(frozen=True, slots=True)
class VerifiedPeer:
    """A peer that proved the group key on the certificate *fingerprint*."""

    base_url: str
    fingerprint: str
    cid: str
    state: ElectionState
    transcript: PeerAuthTranscript


def _post(url: str, fingerprint: str, cid: str, body: dict[str, Any], timeout: float) -> object:
    try:
        response = http_post(
            url,
            cert_fingerprint=fingerprint,
            headers={"Content-Type": "application/json", HEADER_CLIENT_ID: cid},
            data=compact_json_bytes(body),
            verify=False,
            timeout=timeout,
            stream=True,
            allow_redirects=False,
        )
    except (RequestException, OSError, ValueError) as exc:
        raise PeerAuthError(f"no answer ({type(exc).__name__})", unreachable=True) from exc
    try:
        if response.status_code in (429, 502, 503, 504):
            raise PeerAuthError(f"not ready (HTTP {response.status_code})", unreachable=True)
        if response.status_code != 200:
            raise PeerAuthError(f"authentication refused (HTTP {response.status_code})")
        content = response.raw.read(P2P_AUTH_MAX_BODY_BYTES + 1, decode_content=True)
        if len(content) > P2P_AUTH_MAX_BODY_BYTES:
            raise PeerAuthError("oversized authentication response")
        return json.loads(content)
    except ValueError as exc:
        raise PeerAuthError("malformed authentication response") from exc
    finally:
        response.close()


def challenge_peer(
    base_url: str,
    fingerprint: str,
    *,
    expected_cid: str,
    key: str,
    cid: str,
    bucket: str,
    group: str | None,
    timeout: float,
) -> VerifiedPeer:
    """Make the peer at *base_url* prove the key for the certificate *fingerprint*.

    The connection is pinned to *fingerprint*, and the proof names it: a peer
    that relays the challenge to another device obtains a proof for that
    device's certificate, which fails here.
    """
    client_nonce = new_nonce()
    payload = _post(
        f"{base_url}{P2P_AUTH_CHALLENGE_PATH}",
        fingerprint,
        cid,
        build_challenge_request(cid=cid, client_nonce=client_nonce),
        timeout,
    )
    parsed = parse_challenge_response(payload)
    if parsed is None:
        raise PeerAuthError("malformed or incompatible authentication response")
    server_cid, server_nonce, state, proof = parsed
    if server_cid != expected_cid:
        raise PeerAuthError(f"the peer is {server_cid}, not {expected_cid}")
    transcript = PeerAuthTranscript(
        client_nonce=client_nonce,
        server_nonce=server_nonce,
        bucket=bucket,
        group=group,
        server_cid=server_cid,
        client_cid=cid,
        server_fp=fingerprint,
    )
    if not verify_server_proof(key, transcript, state, proof):
        raise PeerAuthError("the peer did not prove it holds the group key")
    return VerifiedPeer(base_url, fingerprint, server_cid, state, transcript)


def open_session(peer: VerifiedPeer, *, key: str, timeout: float) -> str:
    """Prove the key to a verified *peer* and cache the credential it issues."""
    transcript = peer.transcript
    payload = _post(
        f"{peer.base_url}{P2P_AUTH_SESSION_PATH}",
        peer.fingerprint,
        transcript.client_cid,
        build_session_request(
            cid=transcript.client_cid,
            client_nonce=transcript.client_nonce,
            server_nonce=transcript.server_nonce,
            proof=client_proof(key, transcript),
        ),
        timeout,
    )
    token = parse_session_response(payload)
    if token is None:
        raise PeerAuthError("malformed session response")
    with _cache_lock:
        _cache[(peer.base_url, peer.fingerprint)] = token
    log.debug(f"Authenticated session opened with {peer.cid}")
    return token


_cache: dict[tuple[str, str], str] = {}
_cache_lock = threading.Lock()


def cached_session(base_url: str, fingerprint: str) -> str | None:
    """The credential this device holds for the peer at *base_url*."""
    with _cache_lock:
        return _cache.get((base_url, fingerprint))


def forget_session(base_url: str, fingerprint: str) -> None:
    with _cache_lock:
        _cache.pop((base_url, fingerprint), None)


def bearer(token: str) -> str:
    """The ``Authorization`` header value of a session credential."""
    return f"Bearer {token}"
