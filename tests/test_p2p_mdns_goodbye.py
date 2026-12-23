# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""An mDNS goodbye removes a peer only when it withdraws the share's own record.

One device identity may serve several buckets, one process and one record each.
"""

import time
from types import SimpleNamespace

import pytest
from hsync_common.protocol.handshake import PROTOCOL_VERSION_P2P

from hsync_client.p2p.peers import PeerManager
from hsync_client.p2p.rendezvous.mdns_listener import HsyncServiceListener

TYPE = "_hsync._tcp.local."
CID = "B" * 21


class _Network:
    """The records on the wire, delivered to a listener as zeroconf would."""

    def __init__(self, grace: float = 0.0) -> None:
        self.manager = PeerManager("A" * 21, "photos")
        self.listener = HsyncServiceListener(
            self.manager, goodbye_grace_s=grace, local_ips=lambda: ["10.0.0.1"]
        )
        self._records: dict[str, SimpleNamespace] = {}

    def get_service_info(self, _type: str, name: str) -> SimpleNamespace | None:
        return self._records.get(name)

    def announce(self, instance: str, bucket: str) -> None:
        name = f"{instance}.{TYPE}"
        properties = {
            b"cid": CID.encode(),
            b"bucket": bucket.encode(),
            b"protocol": PROTOCOL_VERSION_P2P.encode(),
            b"server_ready": b"true",
        }
        self._records[name] = SimpleNamespace(
            name=name, port=9000, properties=properties, parsed_addresses=lambda: ["10.0.0.2"]
        )
        self.listener.add_service(self, TYPE, name)

    def goodbye(self, instance: str) -> None:
        name = f"{instance}.{TYPE}"
        self._records.pop(name, None)
        self.listener.remove_service(self, TYPE, name)

    def master(self) -> str | None:
        return self.manager.get_master_cid()


@pytest.fixture
def network() -> _Network:
    return _Network()


def test_the_goodbye_of_another_bucket_keeps_the_peer(network):
    network.announce(f"photos-{CID}", "photos")
    network.announce(f"docs-{CID}", "docs")

    network.goodbye(f"docs-{CID}")

    assert network.master() == CID


@pytest.mark.parametrize("instance", [f"photos-{CID}", f"Hsync-{CID}"], ids=["desktop", "android"])
def test_the_goodbye_of_this_share_removes_the_peer(network, instance):
    network.announce(instance, "photos")

    network.goodbye(instance)

    assert network.manager.get_alive_peers() == []


def test_an_announce_of_another_bucket_does_not_cancel_the_goodbye():
    network = _Network(grace=0.1)
    network.announce(f"photos-{CID}", "photos")
    network.goodbye(f"photos-{CID}")

    network.announce(f"docs-{CID}", "docs")
    time.sleep(0.4)

    assert network.manager.get_alive_peers() == []


@pytest.mark.parametrize("instance", [f"Hsync-{CID}", f"Hsync-{CID} (2)"], ids=["same", "renamed"])
def test_a_heartbeat_re_registration_cancels_the_goodbye(instance):
    """NSD may rename the new registration while the old one is still cached."""
    network = _Network(grace=0.1)
    network.announce(f"Hsync-{CID}", "photos")
    network.goodbye(f"Hsync-{CID}")

    network.announce(instance, "photos")
    time.sleep(0.4)

    assert network.master() == CID


def test_a_late_goodbye_of_a_replaced_record_keeps_the_peer(network):
    network.announce(f"Hsync-{CID}", "photos")
    network.announce(f"Hsync-{CID} (2)", "photos")

    network.goodbye(f"Hsync-{CID}")

    assert network.master() == CID
