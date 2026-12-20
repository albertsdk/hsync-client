# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""Builders for the ``rdv/1`` rendezvous wire frames.

Pure frame construction kept separate from the ``RendezvousClient`` transport:
each builder fills the envelope (``protocol_version``/``type``) of one strict
``hsync_common.protocol.rendezvous`` model, so a frame that does not satisfy the
contract raises ``pydantic.ValidationError`` here, before it can be sent. An
absent optional value stays ``None`` and is omitted on the wire
(``RendezvousClient`` serializes with ``exclude_none``).
"""

from __future__ import annotations

from hsync_common.protocol.rdv_tokens import advertisement_mac
from hsync_common.protocol.rendezvous import (
    PROTOCOL_VERSION_RDV,
    QUERY_LIMIT_DEFAULT,
    Endpoint,
    RdvLeave,
    RdvQuery,
    RdvRefresh,
    RdvRegister,
    RdvRelayAttach,
    RdvRelayConnect,
    RdvRelayListen,
    RdvRelayPing,
    SyncDirection,
)


def build_register_frame(
    *,
    cid: str,
    bucket: str,
    cert_fp: str,
    version: str,
    group: str | None = None,
    bucket_token: str | None = None,
    capacity: int = 0,
    endpoints: list[Endpoint] | None = None,
    connected: int | None = None,
    server_ready: bool = False,
    prefer_master: bool = False,
    never_master: bool = False,
    inbound: bool = False,
    epoch: int = 0,
    sync_direction: SyncDirection = "bidirectional",
    adv_key: bytes | None = None,
) -> RdvRegister:
    """Build a ``register`` frame.

    ``server_ready``/``prefer_master``/``never_master``/``inbound``/
    ``epoch``/``sync_direction`` are the election advertisement the node
    relays verbatim in its ``query`` peers (the same values the mDNS TXT record
    carries), so a rendezvous-discovered peer ranks in the master election
    exactly like a LAN-discovered one.

    With ``adv_key`` (the group key) the frame carries ``adv_mac``, computed
    from the frame's own fields so the MAC cannot disagree with what is sent.
    """
    adv_mac = None
    if adv_key is not None:
        adv_mac = advertisement_mac(
            adv_key,
            cid=cid,
            bucket=bucket,
            group=group,
            cert_fp=cert_fp,
            server_ready=server_ready,
            prefer_master=prefer_master,
            never_master=never_master,
            inbound=inbound,
            epoch=epoch,
            sync_direction=sync_direction,
        )
    return RdvRegister(
        protocol_version=PROTOCOL_VERSION_RDV,
        type="register",
        cid=cid,
        bucket=bucket,
        group=group,
        bucket_token=bucket_token,
        cert_fp=cert_fp,
        version=version,
        capacity=capacity,
        endpoints=list(endpoints or []),
        connected=connected,
        server_ready=server_ready,
        prefer_master=prefer_master,
        never_master=never_master,
        inbound=inbound,
        epoch=epoch,
        sync_direction=sync_direction,
        adv_mac=adv_mac,
    )


def build_refresh_frame(
    *,
    cid: str,
    bucket: str,
    group: str | None = None,
    bucket_token: str | None = None,
    connected: int | None = None,
) -> RdvRefresh:
    """Build a ``refresh`` frame (TTL + ``connected`` only; no endpoints)."""
    return RdvRefresh(
        protocol_version=PROTOCOL_VERSION_RDV,
        type="refresh",
        cid=cid,
        bucket=bucket,
        group=group,
        bucket_token=bucket_token,
        connected=connected,
    )


def build_leave_frame(
    *,
    cid: str,
    bucket: str,
    bucket_token: str | None = None,
) -> RdvLeave:
    """Build a ``leave`` frame."""
    return RdvLeave(
        protocol_version=PROTOCOL_VERSION_RDV,
        type="leave",
        cid=cid,
        bucket=bucket,
        bucket_token=bucket_token,
    )


def build_query_frame(
    *,
    bucket: str,
    group: str | None = None,
    bucket_token: str | None = None,
    limit: int = QUERY_LIMIT_DEFAULT,
) -> RdvQuery:
    """Build a ``query`` frame (generic sample request; no file targeting)."""
    return RdvQuery(
        protocol_version=PROTOCOL_VERSION_RDV,
        type="query",
        bucket=bucket,
        group=group,
        bucket_token=bucket_token,
        limit=limit,
    )


def build_relay_listen_frame(
    *,
    cid: str,
    bucket: str,
    group: str | None = None,
    bucket_token: str | None = None,
) -> RdvRelayListen:
    """Build a ``relay_listen`` frame (the serving peer's control stream)."""
    return RdvRelayListen(
        protocol_version=PROTOCOL_VERSION_RDV,
        type="relay_listen",
        cid=cid,
        bucket=bucket,
        group=group,
        bucket_token=bucket_token,
    )


def build_relay_ping_frame(*, cid: str, bucket: str) -> RdvRelayPing:
    """Build a ``relay_ping`` keepalive (control stream, no reply)."""
    return RdvRelayPing(
        protocol_version=PROTOCOL_VERSION_RDV,
        type="relay_ping",
        cid=cid,
        bucket=bucket,
    )


def build_relay_connect_frame(
    *,
    cid: str,
    bucket: str,
    target_cid: str,
    group: str | None = None,
    bucket_token: str | None = None,
) -> RdvRelayConnect:
    """Build a ``relay_connect`` frame (requester side of one session)."""
    return RdvRelayConnect(
        protocol_version=PROTOCOL_VERSION_RDV,
        type="relay_connect",
        cid=cid,
        bucket=bucket,
        target_cid=target_cid,
        group=group,
        bucket_token=bucket_token,
    )


def build_relay_attach_frame(
    *,
    cid: str,
    bucket: str,
    relay_id: str,
    bucket_token: str | None = None,
) -> RdvRelayAttach:
    """Build a ``relay_attach`` frame (serving peer's per-session stream)."""
    return RdvRelayAttach(
        protocol_version=PROTOCOL_VERSION_RDV,
        type="relay_attach",
        cid=cid,
        bucket=bucket,
        relay_id=relay_id,
        bucket_token=bucket_token,
    )
