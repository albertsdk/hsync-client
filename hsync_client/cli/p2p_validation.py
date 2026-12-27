"""Validation of the ``p2p`` subcommand's mode-specific options.

Pure functions over the parsed option values: each raises
:class:`typer.BadParameter` on a usage error and returns the effective value
the command forwards to ``run_sync``. The order of the checks is the order the
command applies them, so the first reported error is stable.
"""

from __future__ import annotations

import typer
from hsync_common.defaults import TCP_PORT_MAX
from hsync_common.endpoint import HostPort
from hsync_common.ids import is_valid_cid
from hsync_common.path_validation import INVALID_GROUP_NAME_MESSAGE, normalize_group_name
from hsync_common.protocol.pairing import FingerprintPins
from hsync_common.protocol.tls_trust import (
    PINNING_POLICIES,
    TrustPolicy,
    resolve_self_signed_policy,
)

from hsync_client.cli.options import (
    _build_rendezvous_server_pins,
    _require_in_range,
    _validate_choice,
)


def validate_role_flags(
    *,
    peer_rendezvous_timeout: int | None,
    sync_direction: str,
    prefer_master: bool,
    never_master: bool,
    temporary_host: bool,
    temporary_creator_cid: str | None,
    subdir: str | None,
) -> bool:
    """Check the master-election and temporary-share role flags.

    Returns the effective ``never_master``: a temporary-share participant is
    forced out of the election, since a participant that could win would
    become a second coordinator and the invite names the only eligible one. A
    ``--subdir`` run is too: the master serves its whole folder to the group.
    """
    if peer_rendezvous_timeout is not None and peer_rendezvous_timeout < 0:
        raise typer.BadParameter(
            "Peer rendezvous timeout must be 0 or greater (0 = wait indefinitely)."
        )
    if prefer_master and sync_direction != "bidirectional":
        raise typer.BadParameter(
            f"--prefer-master is incompatible with --sync-direction={sync_direction}. "
            f"The P2P master always operates in bidirectional mode."
        )
    if prefer_master and never_master:
        raise typer.BadParameter(
            "--prefer-master and --never-master are mutually exclusive: a client "
            "cannot both prefer the master role and be forbidden from it."
        )
    if subdir is not None:
        if prefer_master or temporary_host:
            flag = "--prefer-master" if prefer_master else "--temporary-host"
            raise typer.BadParameter(
                f"--subdir is incompatible with {flag}: the P2P master serves its "
                "whole folder to every device."
            )
        never_master = True
    if temporary_host and temporary_creator_cid is not None:
        raise typer.BadParameter(
            "--temporary-host and --temporary-creator-cid are mutually exclusive: "
            "a run is either the creator or a participant of a temporary share."
        )
    if temporary_creator_cid is not None:
        if not is_valid_cid(temporary_creator_cid):
            raise typer.BadParameter(
                "invalid --temporary-creator-cid value: expected the creator's "
                "device identifier from the invite."
            )
        if prefer_master:
            raise typer.BadParameter(
                "--temporary-creator-cid is incompatible with --prefer-master: a "
                "participant never coordinates a temporary share."
            )
        never_master = True
    if temporary_host and never_master:
        raise typer.BadParameter(
            "--temporary-host is incompatible with --never-master: the creator is "
            "the only eligible coordinator of its temporary share."
        )
    return never_master


def validate_listen_port(port: int) -> None:
    """Refuse a ``--listen-port`` no socket can bind (0 = auto)."""
    _require_in_range(
        port, 0, TCP_PORT_MAX, f"--listen-port must be between 0 and {TCP_PORT_MAX} (0 = auto)."
    )


def validate_mdns_request(*, no_mdns: bool, rendezvous_endpoints: tuple[HostPort, ...]) -> None:
    """Refuse ``--no-mdns`` when no discovery server remains to find peers.

    The flag is a per-command request, so a missing server is a usage error.
    The ``HSYNC_MDNS`` env is a *persistent* setting: a misconfigured value
    there falls back to mDNS at the plan level (``build_rendezvous_plan``)
    instead of breaking a daemon that starts on boot.
    """
    if no_mdns and not rendezvous_endpoints:
        raise typer.BadParameter(
            "--no-mdns requires at least one --rendezvous-server endpoint: without "
            "a discovery server there would be no way to find peers."
        )


def validate_temporary_share(
    *,
    once: bool,
    temporary_rendezvous: bool,
    rendezvous_endpoints: tuple[HostPort, ...],
    rendezvous_server_fingerprint: list[str] | None,
    rendezvous_server_tofu: bool,
    rendezvous_transport: str | None,
    rendezvous_server_trust: str | None,
    effective_mdns: bool,
    no_publish_inventory: bool,
) -> None:
    """Check a temporary share (``--temporary-host``/``--temporary-creator-cid``).

    A temporary share is a LAN-only, mDNS-discovered, continuously running
    session: a discovery server, a one-shot run or a disabled inventory would
    contradict the fixed-host contract the desktop advertises in its invite.
    """
    if once:
        raise typer.BadParameter(
            "temporary sharing is continuous: --once is incompatible with "
            "--temporary-host/--temporary-creator-cid."
        )
    if not temporary_rendezvous and (
        rendezvous_endpoints or rendezvous_server_fingerprint or rendezvous_server_tofu
    ):
        raise typer.BadParameter(
            "temporary sharing is discovered over mDNS only unless "
            "--temporary-rendezvous is set; rendezvous-server options are "
            "incompatible with --temporary-host/--temporary-creator-cid."
        )
    if not temporary_rendezvous and (
        rendezvous_transport is not None or rendezvous_server_trust is not None
    ):
        raise typer.BadParameter(
            "temporary sharing is discovered over mDNS only unless "
            "--temporary-rendezvous is set; rendezvous transport and trust "
            "options are incompatible with --temporary-host/"
            "--temporary-creator-cid."
        )
    if not effective_mdns:
        raise typer.BadParameter(
            "temporary sharing requires mDNS discovery; --no-mdns (or "
            "HSYNC_MDNS=0) cannot be used with --temporary-host/"
            "--temporary-creator-cid."
        )
    if no_publish_inventory:
        raise typer.BadParameter(
            "temporary sharing requires inventory publication for its completion "
            "detection; --no-publish-inventory and --peer-role leech/off are "
            "incompatible with it."
        )


def validate_rendezvous_trust(
    *,
    ca_cert: str | None,
    insecure: bool,
    rendezvous_endpoints: tuple[HostPort, ...],
    rendezvous_server_fingerprint: list[str] | None,
    rendezvous_server_tofu: bool,
    rendezvous_transport: str | None,
    rendezvous_server_trust: str | None,
) -> FingerprintPins | None:
    """Check the rendezvous-server TLS trust options (ADR-0034).

    Returns the per-endpoint pin map, bound to the configured endpoints so a
    pin for a server the client never dials is a usage error rather than a
    silently ignored value (``None`` when the flag was not given).
    """
    # --ca-cert is a server-mode knob: refuse it rather than silently ignore it.
    if ca_cert:
        raise typer.BadParameter(
            "--ca-cert is not used for the rendezvous-server channel; pin the server "
            "with --rendezvous-server-fingerprint (or use --rendezvous-server-tofu) instead."
        )
    pins = _build_rendezvous_server_pins(rendezvous_server_fingerprint, rendezvous_endpoints)
    if insecure and (pins or rendezvous_server_tofu):
        raise typer.BadParameter(
            "--insecure is mutually exclusive with "
            "--rendezvous-server-fingerprint/--rendezvous-server-tofu."
        )
    if (pins or rendezvous_server_tofu) and not rendezvous_endpoints:
        raise typer.BadParameter(
            "--rendezvous-server-fingerprint/--rendezvous-server-tofu require at least "
            "one --rendezvous-server endpoint."
        )
    # A rendezvous certificate is self-signed: ``chain`` would proceed without
    # verifying anything, so only an explicit ``none`` may disable the check.
    _validate_choice(
        rendezvous_server_trust, "--rendezvous-server-trust", (*PINNING_POLICIES, TrustPolicy.none)
    )
    if rendezvous_transport is not None:
        from hsync_common.constants import RDV_TRANSPORTS

        if rendezvous_transport not in RDV_TRANSPORTS:
            allowed = ", ".join(RDV_TRANSPORTS)
            raise typer.BadParameter(
                f"invalid --rendezvous-transport value: {rendezvous_transport!r}; "
                f"use one of: {allowed}"
            )
    return pins


def validate_p2p_trust(p2p_trust: str | None) -> None:
    """Refuse an unknown ``--p2p-trust`` policy before the run starts."""
    if p2p_trust is not None:
        try:
            resolve_self_signed_policy(p2p_trust)
        except ValueError as exc:
            raise typer.BadParameter(f"invalid --p2p-trust value: {exc}") from exc


def normalize_group(p2p_group: str | None) -> str | None:
    """Return the stripped ``--group`` value, refusing an invalid name."""
    if p2p_group is None:
        return None
    try:
        group = normalize_group_name(p2p_group)
        if group is None:
            # An explicit blank ``--group`` is a mistake, unlike a blank env value.
            raise ValueError(INVALID_GROUP_NAME_MESSAGE)
    except ValueError as exc:
        raise typer.BadParameter(f"invalid --group value: {exc}") from exc
    return group
