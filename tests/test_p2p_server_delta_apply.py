"""In-process HTTP contract for the P2P delta-apply endpoint (CI, no BB)."""

import hashlib
import json
import threading
from concurrent.futures import ThreadPoolExecutor
from unittest.mock import patch

import pytest
import requests
from hsync_common.delta import compute_signatures, find_matches, optimal_block_size

from hsync_client.p2p.peers import get_free_port
from hsync_client.p2p.server import P2PServer

from .p2p_helpers import unauth_write_config

_CID = "s" * 21
_BLOCK = 4096


def _sha(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _base() -> bytes:
    return b"".join(bytes([i]) * _BLOCK for i in range(5))


def _new() -> bytes:
    base = _base()
    return base[:_BLOCK] + b"A" * _BLOCK + base[2 * _BLOCK :]


def _metadata(
    base: bytes,
    new: bytes,
    *,
    base_sha: str | None = None,
    payload_size: int = 0,
    ops: list[dict] | None = None,
) -> dict:
    return {
        "cid": _CID,
        "base_sha256": base_sha or _sha(base),
        "new_sha256": _sha(new),
        "new_size": len(new),
        "block_size": _BLOCK,
        "compressed": False,
        "payload_size": payload_size,
        "ops": ops if ops is not None else [],
    }


def _data_op(length: int) -> list[dict]:
    return [{"type": "data", "offset": 0, "length": length, "data_offset": 0}]


@pytest.fixture
def server(tmp_path):
    port = get_free_port()
    srv = P2PServer(port=port, use_https=False)
    srv.start()
    config = unauth_write_config(str(tmp_path), DELTA_ENABLED=True)
    with (
        patch("hsync_client.p2p.endpoints.core.CONFIG", config),
        patch("hsync_client.p2p.delta.CONFIG", config),
    ):
        yield port, tmp_path
    srv.stop()


def _apply(port: int, path: str, metadata: dict, literals: bytes | None):
    files = (
        {"file": ("literal", literals, "application/octet-stream")}
        if literals is not None
        else None
    )
    return requests.post(
        f"http://localhost:{port}/api/v1/buckets/test/files/delta/apply",
        data={"path": path, "metadata": json.dumps(metadata)},
        files=files,
        timeout=10,
    )


def test_delta_apply_reconstructs_the_file(server):
    port, root = server
    base = _base()
    new = _new()
    (root / "file.bin").write_bytes(base)
    sigs = compute_signatures(str(root / "file.bin"), optimal_block_size(len(base)))
    ops, literals = find_matches(new, sigs, optimal_block_size(len(base)))
    metadata = _metadata(base, new)
    metadata.update(
        {
            "block_size": optimal_block_size(len(base)),
            "payload_size": len(literals),
            "ops": [op.to_dict() for op in ops],
        }
    )

    response = _apply(port, "file.bin", metadata, literals)

    assert response.status_code == 200, response.text
    assert response.json()["sha256"] == _sha(new)
    assert (root / "file.bin").read_bytes() == new


def test_a_missing_base_is_404(server):
    port, _ = server
    response = _apply(
        port, "missing.bin", _metadata(b"", b"x", payload_size=1, ops=_data_op(1)), b"x"
    )

    assert response.status_code == 404


def test_a_changed_base_is_409(server):
    port, root = server
    base = _base()
    (root / "file.bin").write_bytes(base)
    response = _apply(
        port,
        "file.bin",
        _metadata(
            base,
            b"new",
            base_sha=_sha(b"stale"),
            payload_size=3,
            ops=_data_op(3),
        ),
        b"new",
    )

    assert response.status_code == 409, response.text


def test_invalid_metadata_is_400(server):
    port, root = server
    (root / "file.bin").write_bytes(_base())

    response = requests.post(
        f"http://localhost:{port}/api/v1/buckets/test/files/delta/apply",
        data={"path": "file.bin", "metadata": "not-json"},
        files={"file": ("literal", b"x", "application/octet-stream")},
        timeout=10,
    )

    assert response.status_code == 400


def test_a_missing_literal_is_400(server):
    port, root = server
    base = _base()
    (root / "file.bin").write_bytes(base)

    response = _apply(port, "file.bin", _metadata(base, _new()), None)

    assert response.status_code == 400


@pytest.mark.parametrize("field", ["new_size", "payload_size"])
def test_a_boolean_size_is_400(server, field):
    """Regression: a JSON boolean is not a size (the REST server refuses it too)."""
    port, root = server
    base = _base()
    (root / "file.bin").write_bytes(base)
    metadata = _metadata(base, b"x", payload_size=1, ops=_data_op(1))
    metadata[field] = True

    response = _apply(port, "file.bin", metadata, b"x")

    assert response.status_code == 400, response.text
    assert (root / "file.bin").read_bytes() == base


def test_concurrent_applies_of_one_path_are_serialized(server):
    """A second apply never rebuilds into the first one's ``.delta.hsync-part``."""
    from hsync_client.p2p import delta

    port, root = server
    base = _base()
    first, second = b"X" * 8192, b"Y" * 5000
    (root / "file.bin").write_bytes(base)
    original = delta._mark_inbound_origin
    first_verified, second_verified = threading.Event(), threading.Event()

    def _hook(*args):
        if first_verified.is_set():
            second_verified.set()
        else:
            first_verified.set()
            second_verified.wait(1)
        return original(*args)

    def _send(new: bytes):
        metadata = _metadata(base, new, payload_size=len(new), ops=_data_op(len(new)))
        return _apply(port, "file.bin", metadata, new)

    with (
        patch("hsync_client.p2p.delta._mark_inbound_origin", _hook),
        ThreadPoolExecutor(2) as pool,
    ):
        winner = pool.submit(_send, first)
        assert first_verified.wait(5)
        loser = pool.submit(_send, second)
        assert winner.result().status_code == 200
        assert loser.result().status_code == 409

    assert (root / "file.bin").read_bytes() == first
