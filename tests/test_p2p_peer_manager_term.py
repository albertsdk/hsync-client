"""The leadership term never leaves the wire domain (``EPOCH_MAX``)."""

from __future__ import annotations

from hsync_common.protocol.p2p import EPOCH_MAX

from hsync_client.p2p.peers import Peer, PeerManager


def test_the_next_term_is_clamped_at_the_wire_bound() -> None:
    """Regression: a peer at EPOCH_MAX pushed this node's term out of domain."""
    manager = PeerManager(local_cid="A1b2C3d4E5f6G7h8I9j0K", bucket="shared", group="home")
    manager.add_peer(
        Peer(
            cid="B2c3D4e5F6g7H8i9J0k1L",
            bucket="shared",
            group="home",
            address="192.168.1.20",
            port=8443,
            use_https=True,
            cert_fingerprint="ab" * 32,
            epoch=EPOCH_MAX,
        )
    )
    manager.set_local_server_ready(True)
    assert manager.epoch == EPOCH_MAX
