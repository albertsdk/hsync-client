"""Response status, header and framing validation before a body is written."""

from types import SimpleNamespace
from unittest.mock import patch

import pytest
from hsync_common.constants import HEADER_CHECKSUM_SHA256, HEADER_UNCOMPRESSED_SIZE
from hsync_common.models.file import File

from hsync_client.runtime.errors import RemoteVersionChangedError
from hsync_client.transfer.download import (
    _accept_download_response,
    _discard_partial,
    _RestartMasterDownload,
    _validate_download_headers,
)

_VALID = "a" * 64
_OTHER = "b" * 64


class _Response:
    def __init__(self, status: int = 200, headers: dict | None = None) -> None:
        self.status_code = status
        self.headers = headers or {}
        self.closed = False

    def close(self) -> None:
        self.closed = True


def _file(size: int = 10, sha: str = _VALID) -> File:
    return File(filepath="file.bin", size=size, sha256sum=sha)


def _accept(response, *, resume: int = 0, discard: bool = True):
    with (
        patch(
            "hsync_client.transfer.download._discard_partial", return_value=discard
        ) as discard_mock,
        patch("hsync_client.transfer.download._valid_content_range", return_value=False),
        patch("hsync_client.transfer.download._peer_only_failure") as peer_failure,
        patch("hsync_client.transfer.download._emit_auth_error"),
    ):
        result = _accept_download_response(response, _file(), None, resume, "file.bin.hsync-part")
    return result, discard_mock, peer_failure


def test_416_without_a_resume_is_an_unexpected_range():
    response = _Response(416)

    result, _discard, _peer = _accept(response, resume=0)

    assert result is None
    assert response.closed is True


def test_416_with_a_resume_restarts_when_the_partial_is_discarded():
    with pytest.raises(_RestartMasterDownload):
        _accept(_Response(416), resume=10)


def test_416_with_a_resume_skips_when_the_partial_cannot_be_discarded():
    result, discard, _peer = _accept(_Response(416), resume=10, discard=False)

    assert result is None
    discard.assert_called_once_with("file.bin.hsync-part")


def test_an_unexpected_status_is_skipped():
    response = _Response(418)

    result, _discard, _peer = _accept(response)

    assert result is None
    assert response.closed is True


def test_invalid_content_range_on_206_is_malformed():
    response = _Response(206, {"Content-Range": "bytes 0-9/10"})

    result, discard, peer = _accept(response, resume=5)

    assert result is None
    discard.assert_called_once_with("file.bin.hsync-part")
    peer.assert_called_once()
    assert peer.call_args.kwargs["discard_partial"] is True


def test_a_206_of_a_newer_version_discards_the_partial_and_defers():
    response = _Response(
        206, {"Content-Range": "bytes 5-19/20", HEADER_CHECKSUM_SHA256: _OTHER.upper()}
    )

    with (
        patch("hsync_client.transfer.download._discard_partial") as discard,
        pytest.raises(RemoteVersionChangedError),
    ):
        _accept_download_response(response, _file(), None, 5, "file.bin.hsync-part")

    assert response.closed is True
    discard.assert_called_once_with("file.bin.hsync-part")


@pytest.mark.parametrize(("enabled", "coding"), [(True, "zstd"), (False, "identity")])
def test_the_master_request_names_the_coding_it_accepts(monkeypatch, enabled, coding):
    from hsync_client.transfer import download

    config = {
        "API": {"buckets": "http://localhost/api/v1/buckets"},
        "REMOTE_BUCKET": "test",
        "REQUEST_HEADERS": {},
        "COMPRESSION_ENABLED": enabled,
    }
    monkeypatch.setattr(download, "CONFIG", config)

    def headers(offset: int) -> dict:
        return download._build_download_request(_file(), "file.bin", None, None, offset, None)[1]

    assert headers(0)["Accept-Encoding"] == coding
    assert headers(5)["Accept-Encoding"] == "identity"


def test_a_200_for_a_ranged_request_restarts_from_zero():
    result, discard, _peer = _accept(_Response(200), resume=5)

    assert result == 0
    discard.assert_called_once_with("file.bin.hsync-part")


def test_a_200_for_a_ranged_request_skips_when_the_partial_cannot_be_removed():
    result, discard, _peer = _accept(_Response(200), resume=5, discard=False)

    assert result is None
    discard.assert_called_once_with("file.bin.hsync-part")


def _validate(response, *, source=None, accept_encoding="identity", file=None):
    with patch("hsync_client.transfer.download._peer_only_failure") as peer_failure:
        result = _validate_download_headers(
            response,
            file or _file(),
            source,
            {"Accept-Encoding": accept_encoding},
        )
    return result, peer_failure


def test_invalid_content_length_is_malformed():
    result, peer = _validate(_Response(headers={"Content-Length": "12x"}))

    assert result is None
    peer.assert_called_once()
    assert peer.call_args.args[2] == "Invalid Content-Length"


def test_unsupported_content_encoding_is_malformed():
    result, peer = _validate(_Response(headers={"Content-Length": "10", "Content-Encoding": "br"}))

    assert result is None
    assert peer.call_args.args[2].startswith("Unsupported Content-Encoding")


def test_compressed_range_is_not_negotiated():
    source = SimpleNamespace()
    response = _Response(
        206,
        {"Content-Length": "10", "Content-Encoding": "zstd", HEADER_CHECKSUM_SHA256: _VALID},
    )

    result, peer = _validate(response, source=source, accept_encoding="zstd")

    assert result is None
    assert peer.call_args.args[2] == "Compressed response was not negotiated"


def test_unnegotiated_compressed_body_is_malformed():
    source = SimpleNamespace()
    response = _Response(
        200,
        {"Content-Length": "10", "Content-Encoding": "zstd", HEADER_CHECKSUM_SHA256: _VALID},
    )

    result, peer = _validate(response, source=source, accept_encoding="identity")

    assert result is None
    assert peer.call_args.args[2] == "Compressed response was not negotiated"


def test_invalid_uncompressed_size_is_malformed():
    response = _Response(
        200,
        {
            "Content-Encoding": "zstd",
            HEADER_UNCOMPRESSED_SIZE: "nope",
        },
    )

    result, peer = _validate(response, accept_encoding="zstd")

    assert result is None
    assert peer.call_args.args[2] == "Invalid X-Uncompressed-Size"


def test_a_peer_checksum_that_is_not_the_listing_records_a_source_failure():
    source = SimpleNamespace()
    response = _Response(200, {"Content-Length": "10", HEADER_CHECKSUM_SHA256: "zz"})

    result, peer = _validate(response, source=source)

    assert result is not None
    assert peer.call_count >= 1


def test_a_peer_checksum_in_uppercase_records_a_source_failure():
    source = SimpleNamespace()
    response = _Response(200, {"Content-Length": "10", HEADER_CHECKSUM_SHA256: _VALID.upper()})

    result, peer = _validate(response, source=source)

    assert result is not None
    assert peer.call_count == 1


def test_a_master_body_that_changed_since_the_listing_is_deferred():
    response = _Response(200, {"Content-Length": "10", HEADER_CHECKSUM_SHA256: _OTHER})

    with pytest.raises(RemoteVersionChangedError, match="no longer the version"):
        _validate(response)


def test_an_undeletable_partial_is_reported_not_raised(tmp_path):
    """Regression: a partial that cannot be removed returns False, never raises."""
    partial = tmp_path / "file.bin.hsync-part"
    partial.write_bytes(b"x")
    with patch("hsync_client.transfer.download.remove", side_effect=PermissionError("denied")):
        assert _discard_partial(str(partial)) is False
