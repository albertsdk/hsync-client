"""Downloaded bytes are accepted only when length and digest agree."""

import hashlib
from unittest.mock import patch

import pytest
from hsync_common.models.file import File
from requests import RequestException

from hsync_client.runtime.errors import RemoteVersionChangedError
from hsync_client.transfer.download import _verify_download_digests

_EXPECTED = hashlib.sha256(b"payload").hexdigest()
_OTHER = "0" * 64


def _file(size: int = 10) -> File:
    return File(filepath="file.bin", size=size, sha256sum=_EXPECTED)


def _digest():
    return hashlib.sha256(b"payload")


def _call(file: File, **overrides):
    kwargs = {
        "written": 10,
        "wire_bytes": 10,
        "content_length": 10,
        "stored_length": None,
        "sha256": _digest(),
        "server_sha256": None,
        "expected_sha": _EXPECTED,
        "resume_offset": 0,
        "source": None,
    }
    kwargs.update(overrides)
    with patch("hsync_client.transfer.download._peer_only_failure") as peer_failure:
        result = _verify_download_digests(file, **kwargs)
    return result, peer_failure


def test_matching_digest_accepts_and_reconciles_the_listing_size():
    file = _file(size=5)

    result, peer_failure = _call(file, written=10)

    assert result is True
    assert file.size == 10
    peer_failure.assert_not_called()


def test_short_wire_body_is_a_transport_failure():
    with pytest.raises(RequestException, match="Incomplete wire body"):
        _call(_file(), wire_bytes=5, content_length=10)


def test_long_wire_body_is_malformed_and_discards_the_partial():
    result, peer_failure = _call(_file(), wire_bytes=11, content_length=10)

    assert result is False
    peer_failure.assert_called_once()
    assert peer_failure.call_args.kwargs["discard_partial"] is True


def test_stored_length_mismatch_is_rejected():
    result, peer_failure = _call(_file(), written=9, stored_length=10)

    assert result is False
    assert peer_failure.call_args.kwargs["discard_partial"] is True


def test_digest_mismatch_short_of_the_listing_is_rejected():
    result, peer_failure = _call(_file(size=10), written=5, expected_sha=_OTHER)

    assert result is False
    peer_failure.assert_called_once()
    assert peer_failure.call_args.kwargs["discard_partial"] is True


def test_digest_mismatch_longer_than_the_listing_defers_the_file():
    with pytest.raises(RemoteVersionChangedError, match="more bytes than the listing"):
        _call(_file(size=5), written=10, expected_sha=_OTHER)
