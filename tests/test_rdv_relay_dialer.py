"""State machine of the relay dialer/acceptor, without a live rendezvous."""

import asyncio
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

from hsync_client.p2p.transport.relay import RelayAcceptor, RelayDialer
from hsync_client.runtime.asyncio_utils import sleep_or_stop

_CID = "c" * 21
_TARGET = "t" * 21


def _dialer() -> RelayDialer:
    return RelayDialer(
        MagicMock(),
        cid=_CID,
        bucket="bucket",
        target_cid=_TARGET,
    )


def test_the_dialer_exposes_its_target_and_starts_idle():
    dialer = _dialer()

    assert dialer.target_cid == _TARGET
    assert dialer.endpoint is None
    assert dialer.alive is False
    assert dialer.session_up is False
    assert dialer.repairing is False
    assert dialer.refusal is None


def test_wait_session_returns_the_bound_endpoint_when_up():
    dialer = _dialer()
    dialer._tunnel = SimpleNamespace(endpoint=("127.0.0.1", 41234))
    dialer._session_up.set()

    assert dialer.wait_session(0.01) == ("127.0.0.1", 41234)


def test_wait_session_times_out_without_a_session():
    dialer = _dialer()

    assert dialer.wait_session(0) is None


def test_close_is_idempotent_and_clears_the_session_flag():
    dialer = _dialer()
    dialer._session_up.set()

    dialer.close()
    dialer.close()

    assert dialer.session_up is False


def test_a_repairing_tunnel_is_alive_without_a_session_and_without_refusal():
    dialer = _dialer()
    dialer._tunnel = SimpleNamespace(endpoint=("127.0.0.1", 1))
    dialer._thread = MagicMock()
    dialer._thread.is_alive.return_value = True

    assert dialer.alive is True
    assert dialer.repairing is True

    dialer._refusal = "relay_unavailable"
    assert dialer.repairing is False


def test_session_loss_is_counted_once_per_episode():
    dialer = _dialer()

    dialer._note_session_lost()
    dialer._note_session_lost()

    assert dialer._drops == 2


def test_the_connect_frame_names_the_target_and_bucket():
    dialer = _dialer()
    dialer._client.bucket_token.return_value = None
    frame = dialer._connect_frame()

    assert frame.target_cid == _TARGET
    assert frame.bucket == "bucket"


@pytest.mark.asyncio
async def test_sleep_or_stop_returns_immediately_when_stopped():
    import time

    dialer = _dialer()
    dialer._stop = asyncio.Event()
    dialer._stop.set()
    start = time.monotonic()

    await asyncio.wait_for(sleep_or_stop(dialer._stop, 60), timeout=1)

    assert time.monotonic() - start < 0.5


def test_an_acceptor_starts_inactive_and_stops_idempotently():
    acceptor = RelayAcceptor(
        MagicMock(),
        cid=_CID,
        bucket="bucket",
        local_port=9000,
    )

    assert acceptor.active is False
    acceptor.stop()
    acceptor.stop()
    assert acceptor.active is False
