# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""Client half of the STUN exchange (RFC 5389 codec, no sockets).

The node's answer is the only datagram that may set the public udp endpoint, so
the parser is pinned on the exact wire shape: same transaction id, one
``XOR-MAPPED-ADDRESS``, IPv4 and IPv6, and every malformed variant rejected.
"""

from __future__ import annotations

import struct
from ipaddress import IPv4Address, IPv6Address

import pytest

from hsync_client.net.stun import (
    STUN_HEADER_BYTES,
    ObservedAddress,
    binding_request,
    parse_xor_mapped_address,
)

COOKIE = b"\x21\x12\xa4\x42"
MAGIC = 0x2112A442
TXID = bytes(range(12))
ATTR_XOR_MAPPED = 0x0020


def _attribute(attr_type: int, value: bytes) -> bytes:
    padded = value + b"\x00" * (-len(value) % 4)
    return struct.pack("!HH", attr_type, len(value)) + padded


def _xor_value(host: str, port: int, txid: bytes = TXID) -> bytes:
    address = IPv4Address(host) if ":" not in host else IPv6Address(host)
    x_port = port ^ (MAGIC >> 16)
    if address.version == 4:
        return struct.pack("!BBH", 0, 0x01, x_port) + (int(address) ^ MAGIC).to_bytes(4, "big")
    key = MAGIC.to_bytes(4, "big") + txid
    return struct.pack("!BBH", 0, 0x02, x_port) + bytes(
        byte ^ mask for byte, mask in zip(address.packed, key, strict=True)
    )


def _response(
    host: str = "198.51.100.7",
    port: int = 54321,
    *,
    txid: bytes = TXID,
    attributes: bytes | None = None,
) -> bytes:
    body = (
        attributes
        if attributes is not None
        else _attribute(ATTR_XOR_MAPPED, _xor_value(host, port, txid))
    )
    return struct.pack("!HH", 0x0101, len(body)) + COOKIE + txid + body


class TestBindingRequest:
    def test_the_request_is_the_bare_twenty_byte_header(self):
        request = binding_request(TXID)
        assert request.transaction_id == TXID
        assert len(request.payload) == STUN_HEADER_BYTES
        assert request.payload[0:2] == b"\x00\x01"
        assert int.from_bytes(request.payload[2:4], "big") == 0
        assert request.payload[4:8] == COOKIE
        assert request.payload[8:] == TXID

    def test_a_fresh_transaction_id_is_minted_each_time(self):
        first, second = binding_request(), binding_request()
        assert len(first.transaction_id) == 12
        assert first.transaction_id != second.transaction_id

    def test_a_transaction_id_must_be_twelve_bytes(self):
        with pytest.raises(ValueError):
            binding_request(b"short")


class TestParseXorMappedAddress:
    def test_ipv4_answer(self):
        assert parse_xor_mapped_address(_response(), TXID) == ObservedAddress(
            host="198.51.100.7", port=54321
        )

    def test_ipv6_answer(self):
        response = _response("2001:db8::7", 54321)
        assert parse_xor_mapped_address(response, TXID) == ObservedAddress(
            host="2001:db8::7", port=54321
        )

    def test_an_unknown_attribute_before_the_answer_is_skipped(self):
        body = _attribute(0x8022, b"node") + _attribute(
            ATTR_XOR_MAPPED, _xor_value("198.51.100.7", 54321)
        )
        assert parse_xor_mapped_address(_response(attributes=body), TXID) == ObservedAddress(
            host="198.51.100.7", port=54321
        )

    def test_an_unpadded_attribute_advances_by_the_padding(self):
        """A 3-byte attribute value is padded to 4 on the wire (RFC 5389 §15)."""
        body = _attribute(0x8022, b"abc") + _attribute(
            ATTR_XOR_MAPPED, _xor_value("198.51.100.7", 54321)
        )
        assert parse_xor_mapped_address(_response(attributes=body), TXID) is not None

    def test_a_response_echoing_another_transaction_id_is_ignored(self):
        """Anti-spoofing: an off-path datagram cannot name our request."""
        assert parse_xor_mapped_address(_response(), b"\x00" * 12) is None

    @pytest.mark.parametrize(
        "response",
        [
            b"",
            b"\x01\x01" + b"\x00" * 10,  # shorter than the header
            struct.pack("!HH", 0x0102, 0) + COOKIE + TXID,  # not a success
            struct.pack("!HH", 0x0101, 0) + b"\xde\xad\xbe\xef" + TXID,  # bad cookie
            _response(attributes=b""),  # no mapped address at all
            struct.pack("!HH", 0x0101, 8) + COOKIE + TXID + b"\x00\x20\x00\x08\x00\x01\x00\x00",
        ],
    )
    def test_malformed_answers_are_rejected(self, response):
        assert parse_xor_mapped_address(response, TXID) is None

    def test_a_truncated_attribute_is_rejected(self):
        body = struct.pack("!HH", ATTR_XOR_MAPPED, 8) + b"\x00\x01\x00\x00"
        response = struct.pack("!HH", 0x0101, len(body)) + COOKIE + TXID + body
        assert parse_xor_mapped_address(response, TXID) is None

    def test_a_zero_port_is_rejected(self):
        response = _response(port=0)
        assert parse_xor_mapped_address(response, TXID) is None

    def test_an_unknown_address_family_is_rejected(self):
        value = struct.pack("!BBH", 0, 0x05, 54321 ^ (MAGIC >> 16)) + b"\x01\x02\x03\x04"
        assert (
            parse_xor_mapped_address(_response(attributes=_attribute(ATTR_XOR_MAPPED, value)), TXID)
            is None
        )
