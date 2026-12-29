# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""Focused immutable-snapshot, ranking, and REST tests for P2P sources."""

from __future__ import annotations

import http.client
import json
import threading
import time
from dataclasses import FrozenInstanceError, replace
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest
from hsync_common.models.file import File
from hsync_common.protocol.peer_download import (
    P2P_SOURCES_MAX_BODY_BYTES,
    P2PSourceFile,
    P2PSourcesResponseFile,
    build_p2p_inventory_frame,
    build_p2p_sources_response,
)
from hsync_common.protocol.tls_trust import TrustPolicy
from hsync_common.text import compact_json_bytes

from hsync_client.net.nat import TCP_PROTO, CandidateEndpoint
from hsync_client.p2p import peer_session
from hsync_client.p2p.inventory import P2PInventoryStore
from hsync_client.p2p.peers import Peer, PeerManager, PeerSnapshot
from hsync_client.p2p.server import P2PServer
from hsync_client.p2p.sources import (
    _SOURCE_FILE_JSON_OVERHEAD,
    BUSY_DEFAULT_BACKOFF_S,
    P2PPeerSource,
    P2PSourceResolver,
    P2PSourceService,
    P2PSourceTelemetry,
    PeerFailureKind,
)
from hsync_client.p2p.ws.server import SlaveCidRegistry
from hsync_client.trust.pinning import PinStore

MASTER_CID = "M" * 21
REQUESTER_CID = "R" * 21
PEER_B = "B" * 21
PEER_C = "C" * 21
PEER_D = "D" * 21
PEER_E = "E" * 21
DIGEST = "a" * 64
CERT = "c" * 64


def test_source_batch_json_overhead_matches_the_models() -> None:
    """The batch sizer derives the response item size; keep it byte-exact."""
    request_item = P2PSourceFile(path="a/b.txt", sha256=DIGEST)
    response_item = P2PSourcesResponseFile(path="a/b.txt", sha256=DIGEST, sources=[])
    assert (
        len(compact_json_bytes(response_item)) - len(compact_json_bytes(request_item))
        == _SOURCE_FILE_JSON_OVERHEAD
    )


class NoShuffle:
    def shuffle(self, values: list) -> None:
        return


class StaticSourceService:
    bucket = "bucket"

    def __init__(self) -> None:
        self.calls: list[tuple[str, str, list[dict[str, str]]]] = []

    def resolve(
        self,
        *,
        requester_cid: str,
        requester_address: str,
        files: list[dict[str, str]],
    ) -> dict:
        self.calls.append((requester_cid, requester_address, files))
        return build_p2p_sources_response(
            files=[
                {"path": file["path"], "sha256": file["sha256"], "sources": []} for file in files
            ]
        )


def _post(
    port: int,
    path: str,
    body: bytes,
    *,
    content_type: str = "application/json",
    declared_length: int | None = None,
) -> tuple[int, dict]:
    connection = http.client.HTTPConnection("127.0.0.1", port, timeout=3)
    connection.putrequest("POST", path)
    connection.putheader("Content-Type", content_type)
    connection.putheader(
        "Content-Length",
        str(len(body) if declared_length is None else declared_length),
    )
    connection.endheaders()
    if body:
        connection.send(body)
    response = connection.getresponse()
    payload = json.loads(response.read())
    status = response.status
    connection.close()
    return status, payload


def _commit_holder(store: P2PInventoryStore, cid: str, address: str) -> None:
    token = store.begin_session(cid, serve_slots=2, remote_address=address)
    frame = build_p2p_inventory_frame(
        gen=1,
        seq=0,
        mode="snapshot",
        more=False,
        entries=[{"path": "docs/file.txt", "sha256": DIGEST, "size": 7}],
    )
    assert store.apply_frame(cid, token, frame)["status"] == "ok"


def _snapshot(cid: str, address: str) -> PeerSnapshot:
    return PeerSnapshot(
        cid=cid,
        address=address,
        port=8443,
        use_https=True,
        cert_fingerprint=CERT,
        compression_enabled=True,
        serves_blocks=True,
    )


def _multi_homed_snapshot(cid: str, primary: str, *other: str) -> PeerSnapshot:
    """A snapshot for a peer that announced several interfaces."""
    return replace(
        _snapshot(cid, primary),
        endpoints=(
            CandidateEndpoint(TCP_PROTO, primary, 8443),
            *(CandidateEndpoint(TCP_PROTO, address, 8443) for address in other),
        ),
    )


def test_peer_manager_returns_immutable_detached_snapshots() -> None:
    manager = PeerManager(MASTER_CID, "bucket")
    manager.add_peer(
        Peer(
            cid=PEER_B,
            bucket="bucket",
            address="192.168.1.10",
            port=8443,
            serves_blocks=True,
        )
    )
    snapshot = manager.get_alive_peer_snapshots()[0]
    with pytest.raises(FrozenInstanceError):
        snapshot.address = "192.168.1.99"  # type: ignore[misc]

    manager.add_peer(
        Peer(
            cid=PEER_B,
            bucket="bucket",
            address="192.168.1.11",
            port=8443,
        )
    )
    assert snapshot.address == "192.168.1.10"
    assert manager.get_alive_peer_snapshots()[0].address == "192.168.1.11"


def test_source_ranking_prefers_same_subnet_and_requires_exact_live_holder(
    tmp_path: Path,
) -> None:
    store = P2PInventoryStore(tmp_path / "inventory.sqlite3", "bucket")
    store.activate()
    holder_addresses = {
        PEER_B: "192.168.1.20",
        PEER_C: "198.51.100.20",
        PEER_D: "192.168.1.30",
        PEER_E: "192.168.1.50",
    }
    for cid, address in holder_addresses.items():
        _commit_holder(store, cid, address)

    snapshots = (
        _snapshot(PEER_B, "192.168.1.20"),
        _snapshot(PEER_C, "198.51.100.20"),
        _snapshot(PEER_D, "192.168.1.30"),
        _snapshot(PEER_E, "192.168.1.50"),
        _snapshot("N" * 21, "192.168.1.40"),
    )
    service = P2PSourceService(
        bucket="bucket",
        master_cid=MASTER_CID,
        inventory_store=store,
        peer_snapshot_provider=lambda: snapshots,
        rng=NoShuffle(),
    )
    response = service.resolve(
        requester_cid=REQUESTER_CID,
        requester_address="192.168.1.50",
        files=[{"path": "docs/file.txt", "sha256": DIGEST}],
    )
    sources = response["files"][0]["sources"]
    assert [source["cid"] for source in sources] == [PEER_B, PEER_D, PEER_E, PEER_C]
    assert all(source["download_url"].startswith("https://") for source in sources)
    assert all(source["cert_fp"] == CERT for source in sources)

    spoofed = P2PSourceService(
        bucket="bucket",
        master_cid=MASTER_CID,
        inventory_store=store,
        peer_snapshot_provider=lambda: (
            _snapshot(PEER_B, "192.168.1.99"),
            _snapshot(PEER_C, "198.51.100.20"),
        ),
        rng=NoShuffle(),
    ).resolve(
        requester_cid=REQUESTER_CID,
        requester_address="192.168.1.50",
        files=[{"path": "docs/file.txt", "sha256": DIGEST}],
    )
    assert [source["cid"] for source in spoofed["files"][0]["sources"]] == [PEER_C]

    missing = service.resolve(
        requester_cid=REQUESTER_CID,
        requester_address="192.168.1.50",
        files=[{"path": "docs/file.txt", "sha256": "f" * 64}],
    )
    assert missing["files"][0]["sources"] == []
    store.close()


def test_resolve_reads_live_capacity_once_per_peer(tmp_path: Path) -> None:
    """A 500-file sources request reads each peer's capacity once, not per file."""
    store = P2PInventoryStore(tmp_path / "inventory.sqlite3", "bucket")
    store.activate()
    token = store.begin_session(PEER_B, serve_slots=2, remote_address="192.168.1.20")
    entries = [
        {"path": f"docs/f{index}.txt", "sha256": f"{index:064x}", "size": index}
        for index in range(500)
    ]
    frame = build_p2p_inventory_frame(gen=1, seq=0, mode="snapshot", more=False, entries=entries)
    assert store.apply_frame(PEER_B, token, frame)["status"] == "ok"
    service = P2PSourceService(
        bucket="bucket",
        master_cid=MASTER_CID,
        inventory_store=store,
        peer_snapshot_provider=lambda: (_snapshot(PEER_B, "192.168.1.20"),),
        rng=NoShuffle(),
    )

    queries: list[str] = []
    store._conn.set_trace_callback(
        lambda sql: queries.append(sql) if "serve_slots" in sql else None
    )
    try:
        response = service.resolve(
            requester_cid=REQUESTER_CID,
            requester_address="192.168.1.50",
            files=[{"path": entry["path"], "sha256": entry["sha256"]} for entry in entries],
        )
    finally:
        store._conn.set_trace_callback(None)

    assert sum("serve_slots" in sql for sql in queries) == 1
    assert all(file["sources"] for file in response["files"])
    store.close()


def test_multi_homed_peer_matches_any_address_it_announced(tmp_path: Path) -> None:
    """A peer discovered on one interface and connected from another is a source.

    A multi-homed node publishes its discovery record on one address and opens
    its master WebSocket from the interface that routes to the master. The
    source lookup matches the session against every address the peer
    announced, so such a host still serves its holders instead of falling back
    to the master.
    """
    store = P2PInventoryStore(tmp_path / "inventory.sqlite3", "bucket")
    store.activate()
    # The session arrives from the peer's second interface, not the announced one.
    _commit_holder(store, PEER_B, "10.108.38.1")
    service = P2PSourceService(
        bucket="bucket",
        master_cid=MASTER_CID,
        inventory_store=store,
        peer_snapshot_provider=lambda: (
            _multi_homed_snapshot(PEER_B, "192.168.1.20", "10.108.38.1"),
        ),
        rng=NoShuffle(),
    )

    response = service.resolve(
        requester_cid=REQUESTER_CID,
        requester_address="192.168.1.50",
        files=[{"path": "docs/file.txt", "sha256": DIGEST}],
    )

    sources = response["files"][0]["sources"]
    assert [source["cid"] for source in sources] == [PEER_B]
    # The endpoint stays the announced one: the session address is only evidence.
    assert sources[0]["download_url"] == (
        "https://192.168.1.20:8443/api/v1/buckets/bucket/files/download"
    )
    store.close()


def test_session_from_an_unannounced_address_is_dropped(tmp_path: Path) -> None:
    """Announced interfaces widen the match; an unrelated one is still a spoof."""
    store = P2PInventoryStore(tmp_path / "inventory.sqlite3", "bucket")
    store.activate()
    _commit_holder(store, PEER_B, "203.0.113.9")
    service = P2PSourceService(
        bucket="bucket",
        master_cid=MASTER_CID,
        inventory_store=store,
        peer_snapshot_provider=lambda: (
            _multi_homed_snapshot(PEER_B, "192.168.1.20", "10.108.38.1"),
        ),
        rng=NoShuffle(),
    )

    response = service.resolve(
        requester_cid=REQUESTER_CID,
        requester_address="192.168.1.50",
        files=[{"path": "docs/file.txt", "sha256": DIGEST}],
    )

    assert response["files"][0]["sources"] == []
    store.close()


def test_sources_endpoint_strict_validation_and_cid_ownership() -> None:
    service = StaticSourceService()
    registry = SlaveCidRegistry(master_cid=MASTER_CID)
    server = P2PServer(
        0,
        cid_guard=registry,
        source_service=service,  # type: ignore[arg-type]
    )
    with patch("hsync_client.p2p.endpoints.core.CONFIG", {"P2P_KEY": None}):
        server.start()
        port = server.port
        path = "/api/v1/buckets/bucket/files/sources"
        body = json.dumps(
            {
                "cid": REQUESTER_CID,
                "files": [{"path": "docs/file.txt", "sha256": DIGEST}],
            }
        ).encode()
        try:
            status, payload = _post(port, path, body)
            assert status == 200
            assert payload["files"][0]["sources"] == []

            status, _ = _post(port, path, body, content_type="text/plain")
            assert status == 400

            status, _ = _post(port, path, b"{}")
            assert status == 400

            status, _ = _post(
                port,
                path,
                b"",
                declared_length=P2P_SOURCES_MAX_BODY_BYTES + 1,
            )
            assert status == 413

            status, _ = _post(port, "/api/v1/buckets/other/files/sources", body)
            assert status == 404

            registry.try_reserve(REQUESTER_CID, "192.0.2.20", object())
            status, _ = _post(port, path, body)
            assert status == 403
        finally:
            server.stop()


def _source_resolver(tmp_path: Path, **overrides) -> P2PSourceResolver:
    values = {
        "master_url": "https://10.0.0.1:8443",
        "master_cert_fingerprint": "f" * 64,
        "requester_cid": REQUESTER_CID,
        "bucket": "bucket",
        "p2p_key": "shared-key",
        "local_bucket": str(tmp_path),
        "enabled": True,
        "pin_store": PinStore(tmp_path / "pins.json"),
        "source_pin_store": PinStore(tmp_path / "source-pins.json"),
        "trust_policy": TrustPolicy.accept_new,
    }
    values.update(overrides)
    for url, fingerprint in (
        ("https://10.0.0.1:8443", "f" * 64),
        *(("https://10.0.0.2:8443", digit * 64) for digit in "bcd"),
    ):
        peer_session._cache[(url, fingerprint)] = fingerprint[0] * 64
    return P2PSourceResolver(**values)


def _maximum_remote_path(index: int) -> str:
    """Return a unique valid path at the 4096-byte wire boundary."""
    parts = ["a" * 255] * 15
    parts.extend(("b" * 127, f"{index:03d}" + "c" * 125))
    return "/".join(parts)


def _empty_sources_response(_url: str, **kwargs) -> MagicMock:
    request = json.loads(kwargs["data"])
    response = MagicMock(status_code=200)
    payload = build_p2p_sources_response(
        files=[
            {"path": item["path"], "sha256": item["sha256"], "sources": []}
            for item in request["files"]
        ]
    )
    content = json.dumps(payload, separators=(",", ":")).encode()
    response.headers = {"Content-Length": str(len(content))}
    response.iter_content.return_value = [content]
    return response


def test_requester_batches_once_per_500_and_pins_master_session(tmp_path: Path) -> None:
    """Small wantlists use count bounds, compact JSON, auth, and the master pin."""
    files = [
        File(filepath=f"docs/{index}.bin", sha256sum=f"{index:064x}", size=1)
        for index in range(501)
    ]

    resolver = _source_resolver(tmp_path)
    with patch(
        "hsync_client.p2p.sources.http_post", side_effect=_empty_sources_response
    ) as mock_post:
        candidates = resolver.resolve(files)

    assert len(candidates) == 501
    assert [len(json.loads(call.kwargs["data"])["files"]) for call in mock_post.call_args_list] == [
        500,
        1,
    ]
    for call in mock_post.call_args_list:
        assert len(call.kwargs["data"]) <= P2P_SOURCES_MAX_BODY_BYTES
        assert "json" not in call.kwargs
        assert call.kwargs["cert_fingerprint"] == "f" * 64
        assert call.kwargs["headers"]["Authorization"] == f"Bearer {'f' * 64}"
        assert call.kwargs["stream"] is True


def test_eligibility_does_not_depend_on_file_size(tmp_path: Path) -> None:
    """An empty file is as eligible as a large one: capacity decides, not size.

    A size threshold would route every small file straight to the master and
    turn a burst of small files into a master-only workload (ADR-0030).
    """
    resolver = _source_resolver(tmp_path)
    empty = File(filepath="data/a.bin", sha256sum="c" * 64, size=0)
    tiny = File(filepath="data/a.bin", sha256sum="c" * 64, size=1)
    huge = File(filepath="data/a.bin", sha256sum="c" * 64, size=8 * 1024 * 1024)

    assert resolver._identity(tiny) == ("data/a.bin", "c" * 64)
    assert resolver._identity(empty) == resolver._identity(tiny)
    assert resolver._identity(huge) == resolver._identity(tiny)


def test_maximum_paths_bound_request_and_guaranteed_empty_response(tmp_path: Path) -> None:
    """A 500-item max-path wantlist splits before its empty response exceeds 2 MiB."""
    files = [
        File(
            filepath=str(tmp_path / _maximum_remote_path(index)),
            sha256sum=f"{index:064x}",
            size=1,
        )
        for index in range(500)
    ]
    assert all(len(_maximum_remote_path(index).encode("utf-8")) == 4096 for index in range(500))

    resolver = _source_resolver(tmp_path)
    with patch(
        "hsync_client.p2p.sources.http_post", side_effect=_empty_sources_response
    ) as mock_post:
        candidates = resolver.resolve(files)

    assert len(candidates) == 500
    batches = [json.loads(call.kwargs["data"])["files"] for call in mock_post.call_args_list]
    assert [len(batch) for batch in batches] == [499, 1]
    for call, batch in zip(mock_post.call_args_list, batches, strict=True):
        assert len(call.kwargs["data"]) <= P2P_SOURCES_MAX_BODY_BYTES
        empty_response = build_p2p_sources_response(
            files=[{**item, "sources": []} for item in batch]
        )
        encoded = json.dumps(empty_response, separators=(",", ":")).encode()
        assert len(encoded) <= P2P_SOURCES_MAX_BODY_BYTES


def test_authenticated_capability_overrides_stale_txt_hint(tmp_path: Path) -> None:
    """Authenticated WSS capability may enable lookup after TXT advertised false."""
    resolver = _source_resolver(tmp_path, master_capable=False)
    assert resolver.enabled is False

    resolver.set_authenticated_master_capability(True)

    assert resolver.enabled is True

    locally_disabled = _source_resolver(tmp_path, enabled=False, master_capable=True)
    locally_disabled.set_authenticated_master_capability(True)
    assert locally_disabled.enabled is False


@pytest.mark.parametrize(
    "failure_target",
    (
        "hsync_client.p2p.sources.build_p2p_sources_request",
        "hsync_client.p2p.sources.compact_json_bytes",
    ),
)
def test_source_builder_and_serialization_faults_are_master_only(
    tmp_path: Path, failure_target: str
) -> None:
    file = File(filepath="docs/file.bin", sha256sum=DIGEST, size=1)
    resolver = _source_resolver(tmp_path)

    with (
        patch(failure_target, side_effect=ValueError("invalid wire payload")),
        patch("hsync_client.p2p.sources.http_post") as mock_post,
    ):
        assert resolver.resolve([file]) == {}
    mock_post.assert_not_called()


def test_source_response_content_length_is_rejected_before_buffering(tmp_path: Path) -> None:
    """A master cannot make requester source lookup buffer beyond the 2 MiB cap."""
    response = MagicMock(status_code=200)
    response.headers = {"Content-Length": str(P2P_SOURCES_MAX_BODY_BYTES + 1)}
    file = File(filepath="docs/file.bin", sha256sum=DIGEST, size=1)
    resolver = _source_resolver(tmp_path)

    with patch("hsync_client.p2p.sources.http_post", return_value=response):
        assert resolver.resolve([file]) == {}

    response.iter_content.assert_not_called()
    response.close.assert_called_once()


def test_resolved_candidate_map_expires_after_ten_minutes(tmp_path: Path) -> None:
    """A long-running sync falls back instead of reusing stale peer coordinates."""
    now = [0.0]
    file = File(filepath="docs/file.bin", sha256sum=DIGEST, size=1)
    payload = build_p2p_sources_response(
        files=[
            {
                "path": "docs/file.bin",
                "sha256": DIGEST,
                "sources": [
                    {
                        "cid": PEER_B,
                        "download_url": (
                            "https://10.0.0.2:8443/api/v1/buckets/bucket/files/download"
                        ),
                        "cert_fp": "b" * 64,
                        "compression": False,
                        "serve_slots": 2,
                    }
                ],
            }
        ]
    )
    content = json.dumps(payload, separators=(",", ":")).encode()
    response = MagicMock(
        status_code=200,
        headers={"Content-Length": str(len(content))},
    )
    response.iter_content.return_value = [content]
    resolver = _source_resolver(tmp_path, clock=lambda: now[0])

    with patch("hsync_client.p2p.sources.http_post", return_value=response):
        candidates = resolver.resolve([file])

    assert [source.cid for source in resolver.candidates_for(file, candidates)] == [PEER_B]
    now[0] = 601.0
    assert resolver.candidates_for(file, candidates) == ()


def test_wrong_bucket_source_is_rejected_before_tofu(tmp_path: Path) -> None:
    file = File(filepath="docs/file.bin", sha256sum=DIGEST, size=1)
    payload = build_p2p_sources_response(
        files=[
            {
                "path": "docs/file.bin",
                "sha256": DIGEST,
                "sources": [
                    {
                        "cid": PEER_B,
                        "download_url": (
                            "https://10.0.0.2:8443/api/v1/buckets/other/files/download"
                        ),
                        "cert_fp": "b" * 64,
                        "compression": False,
                        "serve_slots": 2,
                    }
                ],
            }
        ]
    )
    content = json.dumps(payload, separators=(",", ":")).encode()
    response = MagicMock(status_code=200, headers={"Content-Length": str(len(content))})
    response.iter_content.return_value = [content]
    resolver = _source_resolver(tmp_path)

    with patch("hsync_client.p2p.sources.http_post", return_value=response):
        candidates = resolver.resolve([file])

    assert candidates[("docs/file.bin", DIGEST)] == ()
    assert PinStore(tmp_path / "pins.json").get(PEER_B, "bucket") is None


def test_requester_tofu_pins_each_source_and_refuses_rotation(tmp_path: Path) -> None:
    """Seeder TOFU is per (source CID, bucket), independent from master pairing."""
    resolver = _source_resolver(tmp_path)
    source = P2PPeerSource(
        cid=PEER_B,
        download_url="https://10.0.0.2:8443/api/v1/buckets/bucket/files/download",
        cert_fingerprint="b" * 64,
        compression=True,
        serve_slots=2,
    )

    assert resolver.authorize(source) is True
    assert PinStore(tmp_path / "source-pins.json").get(PEER_B, "bucket") == "b" * 64
    assert PinStore(tmp_path / "pins.json").get(PEER_B, "bucket") is None

    rotated = P2PPeerSource(
        cid=PEER_B,
        download_url=source.download_url,
        cert_fingerprint="d" * 64,
        compression=True,
        serve_slots=2,
    )
    with patch("hsync_client.p2p.sources.log") as mock_log:
        assert resolver.authorize(rotated) is False
    file = File(filepath="docs/file.bin", sha256sum=DIGEST, size=1)
    assert resolver.candidates_for(file, {("docs/file.bin", DIGEST): (rotated,)}) == ()

    # The refusal logs the SSH-style source line with the exact forget command.
    expected = (
        f"[FINGERPRINT CHANGED] peer source {PEER_B} presented a certificate that "
        "does not match the pinned one (possible man-in-the-middle). Forget the pin "
        f"with 'hsync trust peer remove {PEER_B} --bucket bucket' and reconnect."
    )
    mock_log.warning.assert_called_once_with(expected)


def test_source_request_headers_never_leak_master_session_state(tmp_path: Path) -> None:
    """Each peer request derives only P2P auth plus explicit identity/zstd negotiation."""
    resolver = _source_resolver(tmp_path)
    source = P2PPeerSource(
        cid=PEER_B,
        download_url="https://10.0.0.2:8443/api/v1/buckets/bucket/files/download",
        cert_fingerprint="b" * 64,
        compression=True,
        serve_slots=2,
    )

    assert resolver.request_headers(
        source,
        resumed=False,
        compression_enabled=True,
    ) == {
        "X-Client-Id": REQUESTER_CID,
        "Authorization": f"Bearer {'b' * 64}",
        "Accept-Encoding": "zstd",
    }
    assert resolver.request_headers(
        source,
        resumed=True,
        compression_enabled=True,
    ) == {
        "X-Client-Id": REQUESTER_CID,
        "Authorization": f"Bearer {'b' * 64}",
        "Accept-Encoding": "identity",
    }


def test_permanent_source_failure_lasts_for_role_session(tmp_path: Path) -> None:
    resolver = _source_resolver(tmp_path)
    file = File(filepath="docs/file.bin", sha256sum=DIGEST, size=1)
    source = P2PPeerSource(
        cid=PEER_B,
        download_url="https://10.0.0.2:8443/api/v1/buckets/bucket/files/download",
        cert_fingerprint="b" * 64,
        compression=False,
        serve_slots=2,
    )
    candidates = {("docs/file.bin", DIGEST): (source,)}
    # A first refusal renews the session; a second one excludes the source.
    resolver.record_failure(source, PeerFailureKind.unauthorized)
    assert "Authorization" not in resolver.request_headers(
        source, resumed=False, compression_enabled=False
    )
    resolver.record_failure(source, PeerFailureKind.unauthorized)
    assert resolver.candidates_for(file, candidates) == ()


def test_ranking_uses_predicted_cost_so_size_does_not_bias_the_order() -> None:
    """A nearby peer wins small files; a fatter pipe wins large ones.

    Regression for the raw-throughput ordering: ``bytes/body_seconds`` alone made
    whichever peer had served a large file outrank a lower-latency one, because it
    hides the fixed setup cost inside a rate. The ranking now compares the
    predicted time to fetch the file at hand.
    """
    telemetry = P2PSourceTelemetry(clock=lambda: 0.0)
    far_fast = P2PPeerSource(
        cid=PEER_B,
        download_url="https://10.0.0.2:8443/api/v1/buckets/bucket/files/download",
        cert_fingerprint="b" * 64,
        compression=False,
        serve_slots=2,
    )
    near_slow = P2PPeerSource(
        cid=PEER_C,
        download_url="https://10.0.0.3:8443/api/v1/buckets/bucket/files/download",
        cert_fingerprint="c" * 64,
        compression=False,
        serve_slots=2,
    )
    telemetry.record_success(
        PEER_B, rtt_seconds=0.20, bytes_transferred=100_000_000, body_seconds=1.0
    )
    telemetry.record_success(
        PEER_C, rtt_seconds=0.01, bytes_transferred=1_000_000, body_seconds=1.0
    )
    sources = (far_fast, near_slow)

    small = 4 * 1024
    assert [source.cid for source in telemetry.rank(sources, size=small)] == [PEER_C, PEER_B]

    large = 64 * 1024 * 1024
    assert [source.cid for source in telemetry.rank(sources, size=large)] == [PEER_B, PEER_C]

    # Without a size the setup term decides, and an unmeasured source sorts last.
    unmeasured = P2PPeerSource(
        cid=PEER_D,
        download_url="https://10.0.0.4:8443/api/v1/buckets/bucket/files/download",
        cert_fingerprint="d" * 64,
        compression=False,
        serve_slots=2,
    )
    assert [source.cid for source in telemetry.rank((*sources, unmeasured))] == [
        PEER_C,
        PEER_B,
        PEER_D,
    ]


def test_telemetry_ranking_cooldown_and_ttl_are_deterministic() -> None:
    """Health, RTT, bandwidth, original rank, and TTL follow the frozen tuple."""
    now = [0.0]
    telemetry = P2PSourceTelemetry(clock=lambda: now[0])
    sources = tuple(
        P2PPeerSource(
            cid=cid,
            download_url=f"https://10.0.0.{index}:8443/api/v1/buckets/bucket/files/download",
            cert_fingerprint=f"{index:064x}",
            compression=False,
            serve_slots=2,
        )
        for index, cid in enumerate((PEER_B, PEER_C, PEER_D), start=2)
    )
    telemetry.record_success(
        PEER_C,
        rtt_seconds=0.2,
        bytes_transferred=100,
        body_seconds=1.0,
    )
    telemetry.record_success(
        PEER_D,
        rtt_seconds=0.1,
        bytes_transferred=50,
        body_seconds=1.0,
    )
    assert [source.cid for source in telemetry.rank(sources)] == [PEER_D, PEER_C, PEER_B]

    telemetry.record_failure(PEER_D, PeerFailureKind.conflict)
    assert [source.cid for source in telemetry.rank(sources)] == [PEER_C, PEER_B]

    now[0] = 1.01
    assert [source.cid for source in telemetry.rank(sources)] == [PEER_C, PEER_B, PEER_D]

    telemetry.record_failure(PEER_B, PeerFailureKind.not_found)
    now[0] = 602.0
    assert telemetry.rank(sources) == sources


def test_busy_deferral_is_scheduling_not_a_health_failure() -> None:
    """A ``503`` defers its source for the asked interval, never punishing it.

    Regression for the exponential exclusion a saturated seeder used to
    accumulate: with a narrow read cap and a wide worker pool, every later file of
    the cycle went to the master for up to a minute (ADR-0030).
    """
    now = [0.0]
    telemetry = P2PSourceTelemetry(clock=lambda: now[0])
    fast = P2PPeerSource(
        cid=PEER_B,
        download_url="https://10.0.0.2:8443/api/v1/buckets/bucket/files/download",
        cert_fingerprint="b" * 64,
        compression=False,
        serve_slots=1,
    )
    slow = P2PPeerSource(
        cid=PEER_C,
        download_url="https://10.0.0.3:8443/api/v1/buckets/bucket/files/download",
        cert_fingerprint="c" * 64,
        compression=False,
        serve_slots=1,
    )
    telemetry.record_success(PEER_B, rtt_seconds=0.01, bytes_transferred=1000, body_seconds=1.0)
    telemetry.record_success(PEER_C, rtt_seconds=0.50, bytes_transferred=1000, body_seconds=1.0)
    sources = (fast, slow)
    assert [source.cid for source in telemetry.rank(sources)] == [PEER_B, PEER_C]

    telemetry.record_failure(PEER_B, PeerFailureKind.busy, retry_after_s=0.25)
    assert [source.cid for source in telemetry.rank(sources)] == [PEER_C]

    # Back as the first choice right after the interval the seeder asked for: no
    # exponential cooldown, because being full is not being broken.
    now[0] = 0.26
    assert [source.cid for source in telemetry.rank(sources)] == [PEER_B, PEER_C]

    # A real failure is priced differently: it earns the exponential exclusion and
    # also demotes the source behind the healthy one, unlike a busy deferral.
    telemetry.record_failure(PEER_B, PeerFailureKind.transport)
    assert [source.cid for source in telemetry.rank(sources)] == [PEER_C]
    now[0] = 1.27
    assert [source.cid for source in telemetry.rank(sources)] == [PEER_C, PEER_B]


def test_busy_without_a_retry_after_uses_the_short_default() -> None:
    """A ``503`` with no usable delay still only defers, and briefly."""
    now = [0.0]
    telemetry = P2PSourceTelemetry(clock=lambda: now[0])
    source = P2PPeerSource(
        cid=PEER_D,
        download_url="https://10.0.0.4:8443/api/v1/buckets/bucket/files/download",
        cert_fingerprint="d" * 64,
        compression=False,
        serve_slots=1,
    )
    telemetry.record_success(PEER_D, rtt_seconds=0.01, bytes_transferred=1000, body_seconds=1.0)
    telemetry.record_failure(PEER_D, PeerFailureKind.busy)

    assert telemetry.rank((source,)) == ()
    now[0] = BUSY_DEFAULT_BACKOFF_S + 0.01
    assert telemetry.rank((source,)) == (source,)


def test_admission_never_exceeds_the_advertised_capacity(tmp_path: Path) -> None:
    """Concurrent reads stay within a seeder's advertised slots, per CID.

    Regression for the probing behaviour ADR-0030 removed: the requester used to
    fire one attempt per worker and discover the cap by provoking ``503``s, which
    saturated the seeder's failure accounting.
    """
    resolver = _source_resolver(tmp_path)
    narrow = P2PPeerSource(
        cid=PEER_B,
        download_url="https://10.0.0.2:8443/api/v1/buckets/bucket/files/download",
        cert_fingerprint="b" * 64,
        compression=False,
        serve_slots=1,
    )
    wide = P2PPeerSource(
        cid=PEER_C,
        download_url="https://10.0.0.3:8443/api/v1/buckets/bucket/files/download",
        cert_fingerprint="c" * 64,
        compression=False,
        serve_slots=2,
    )

    assert resolver.acquire_slot([narrow], timeout_s=0.05) is narrow
    assert resolver.acquire_slot([narrow], timeout_s=0.05) is None
    # A second seeder is unaffected by the first one's saturation.
    assert resolver.acquire_slot([wide], timeout_s=0.05) is wide
    assert resolver.acquire_slot([wide], timeout_s=0.05) is wide
    assert resolver.acquire_slot([wide], timeout_s=0.05) is None
    # Releasing a slot makes it available again (no leak on the fallback path).
    resolver.release_slot(narrow)
    assert resolver.acquire_slot([narrow], timeout_s=0.05) is narrow
    resolver.release_slot(narrow)
    resolver.release_slot(wide)


def test_a_saturated_top_seeder_spreads_to_the_next(tmp_path: Path) -> None:
    """Regression: every worker queued on the top-ranked seeder's slots while the
    next seeder sat idle, so one seeder served a whole late joiner."""
    resolver = _source_resolver(tmp_path)
    top, second = (
        P2PPeerSource(
            cid=cid,
            download_url=f"https://{host}:8443/api/v1/buckets/bucket/files/download",
            cert_fingerprint=fp * 64,
            compression=False,
            serve_slots=1,
        )
        for cid, host, fp in ((PEER_B, "10.0.0.2", "b"), (PEER_C, "10.0.0.3", "c"))
    )

    assert resolver.acquire_slot([top, second], timeout_s=0.05) is top
    started = time.monotonic()
    assert resolver.acquire_slot([top, second], timeout_s=5.0) is second
    assert time.monotonic() - started < 1.0, "a free seeder must be taken without waiting"
    assert resolver.acquire_slot([top, second], timeout_s=0.05) is None


def test_a_waiting_worker_takes_whichever_seeder_frees_first(tmp_path: Path) -> None:
    resolver = _source_resolver(tmp_path)
    top, second = (
        P2PPeerSource(
            cid=cid,
            download_url=f"https://{host}:8443/api/v1/buckets/bucket/files/download",
            cert_fingerprint=fp * 64,
            compression=False,
            serve_slots=1,
        )
        for cid, host, fp in ((PEER_B, "10.0.0.2", "b"), (PEER_C, "10.0.0.3", "c"))
    )
    assert resolver.acquire_slot([top, second], timeout_s=0.05) is top
    assert resolver.acquire_slot([top, second], timeout_s=0.05) is second

    timer = threading.Timer(0.1, resolver.release_slot, args=(second,))
    timer.start()
    try:
        assert resolver.acquire_slot([top, second], timeout_s=5.0) is second
    finally:
        timer.join()


def test_admission_is_closed_when_peer_download_is_disabled(tmp_path: Path) -> None:
    """A requester that opted out never claims a slot and takes the master."""
    resolver = _source_resolver(tmp_path, enabled=False)
    source = P2PPeerSource(
        cid=PEER_B,
        download_url="https://10.0.0.2:8443/api/v1/buckets/bucket/files/download",
        cert_fingerprint="b" * 64,
        compression=False,
        serve_slots=2,
    )

    assert resolver.acquire_slot([source], timeout_s=0.05) is None
    assert resolver.release_slot(source) is None
