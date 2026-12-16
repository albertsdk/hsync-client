# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""Client half of the STUN exchange (RFC 5389 codec, no sockets).

The answer parser is the shared ``hsync_common.stun.parse_binding_response``,
pinned on its wire variants in hsync-common's own test suite.
"""

from __future__ import annotations

import pytest

from hsync_client.net.stun import STUN_HEADER_BYTES, binding_request

COOKIE = b"\x21\x12\xa4\x42"
TXID = bytes(range(12))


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
