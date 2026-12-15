"""POST /files/sources: strict request validation and empty-list degradation."""

import json
from unittest.mock import patch

import pytest
import requests

from hsync_client.p2p.peers import get_free_port
from hsync_client.p2p.server import P2PServer

from .p2p_helpers import unauth_write_config

_CID = "s" * 21
_SHA = "a" * 64


class _Service:
    bucket = "test"

    def __init__(self, *, response=None, error: Exception | None = None) -> None:
        self._response = response
        self._error = error
        self.calls: list[dict] = []

    def resolve(self, **kwargs):
        self.calls.append(kwargs)
        if self._error is not None:
            raise self._error
        return self._response


def _payload(path: str = "file.txt") -> dict:
    return {"cid": _CID, "files": [{"path": path, "sha256": _SHA}]}


def _response(path: str = "file.txt") -> dict:
    return {"files": [{"path": path, "sha256": _SHA, "sources": []}]}


@pytest.fixture
def server(tmp_path):
    port = get_free_port()
    service = _Service(response=_response())
    srv = P2PServer(port=port, use_https=False, source_service=service)
    srv.start()
    with patch("hsync_client.p2p.endpoints.core.CONFIG", unauth_write_config(str(tmp_path))):
        yield srv, port, tmp_path, service
    srv.stop()


def _url(port: int, bucket: str = "test") -> str:
    return f"http://localhost:{port}/api/v1/buckets/{bucket}/files/sources"


def _post(port: int, *, payload, content_type: str | None = "application/json"):
    headers = {"Content-Type": content_type} if content_type is not None else {}
    body = payload if isinstance(payload, str) else json.dumps(payload)
    return requests.post(_url(port), headers=headers, data=body, timeout=5)


def test_a_resolved_batch_is_returned(server):
    srv, port, _, service = server
    service._response = _response()

    response = _post(port, payload=_payload())

    assert response.status_code == 200
    assert response.json()["files"][0]["path"] == "file.txt"


def test_no_source_service_is_not_found(tmp_path):
    port = get_free_port()
    srv = P2PServer(port=port, use_https=False)
    srv.start()
    try:
        with patch("hsync_client.p2p.endpoints.core.CONFIG", unauth_write_config(str(tmp_path))):
            assert _post(port, payload=_payload()).status_code == 404
    finally:
        srv.stop()


def test_a_foreign_bucket_is_not_found(server):
    srv, port, _, service = server
    service._response = _response()

    response = requests.post(
        _url(port, "other"),
        headers={"Content-Type": "application/json"},
        data=json.dumps(_payload()),
        timeout=5,
    )

    assert response.status_code == 404


def test_a_non_json_content_type_is_rejected(server):
    srv, port, _, service = server
    service._response = _response()

    assert _post(port, payload=_payload(), content_type="text/plain").status_code == 400


def test_a_malformed_json_body_is_rejected(server):
    srv, port, _, service = server
    service._response = _response()

    assert _post(port, payload="not-json").status_code == 400


def test_an_invalid_request_shape_is_rejected(server):
    srv, port, _, service = server
    service._response = _response()

    assert _post(port, payload={"cid": _CID, "files": []}).status_code == 400


def test_a_lookup_failure_returns_an_empty_source_list(server):
    srv, port, _, service = server
    service._error = RuntimeError("lookup failed")

    response = _post(port, payload=_payload())

    assert response.status_code == 200
    assert response.json()["files"][0]["sources"] == []
