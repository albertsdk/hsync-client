# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""The measures of ``scripts/benchmark_p2p_transfers.py``."""

import http.client
import importlib.util
import multiprocessing
import sys
from pathlib import Path

import pytest

from hsync_client.p2p.endpoints import core
from hsync_client.p2p.server import P2PServer

_SCRIPT = Path(__file__).resolve().parents[1] / "scripts" / "benchmark_p2p_transfers.py"
_SIZE = 1024 * 1024
_URL = "/api/v1/buckets/test/files/download?filename=big.txt"


@pytest.fixture
def benchmark(monkeypatch):
    # The script puts the repository first on the import path; the process it
    # spawns imports it by name.
    monkeypatch.setattr(sys, "path", [str(_SCRIPT.parent), *sys.path])
    spec = importlib.util.spec_from_file_location("benchmark_p2p_transfers", _SCRIPT)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    monkeypatch.setitem(sys.modules, spec.name, module)
    spec.loader.exec_module(module)
    return module


@pytest.fixture
def source(benchmark, tmp_path, monkeypatch):
    path = tmp_path / "big.txt"
    benchmark.write_text_file(path, _SIZE)
    config = {"LOCAL_BUCKET": str(tmp_path), "P2P_KEY": None, "COMPRESSION_ENABLED": True}
    monkeypatch.setattr(core, "CONFIG", config)
    return path


@pytest.fixture
def port(benchmark, source):
    server = P2PServer(port=0)
    server.start()
    yield server.port
    server.stop()


def test_each_encoding_is_measured_as_served(benchmark, source, port):
    samples = benchmark.measure_encodings(port, _URL, source, rounds=2)

    assert {encoding: len(collected) for encoding, collected in samples.items()} == {
        "zstd": 2,
        "identity": 2,
    }
    assert all(sample.wire_bytes == _SIZE for sample in samples["identity"])
    # Text, not a repeated pattern: smaller on the wire by a realistic factor.
    assert all(_SIZE / 10 < sample.wire_bytes < _SIZE / 1.5 for sample in samples["zstd"])


def test_a_master_that_does_not_compress_fails_the_measure(benchmark, source, port):
    core.CONFIG["COMPRESSION_ENABLED"] = False
    with pytest.raises(RuntimeError, match="asked for zstd"):
        benchmark.measure_encodings(port, _URL, source, rounds=1)


@pytest.mark.parametrize(("keep_alive", "connections"), [(True, 1), (False, 5)])
def test_each_mode_opens_the_connections_it_measures(
    benchmark, port, monkeypatch, keep_alive, connections
):
    opened = []
    connect = http.client.HTTPConnection.connect

    def counting_connect(self):
        opened.append(self)
        connect(self)

    monkeypatch.setattr(http.client.HTTPConnection, "connect", counting_connect)
    latencies = benchmark.request_latencies(port, "/api/v1/health", keep_alive=keep_alive, n=5)

    assert len(latencies) == 5
    assert len(opened) == connections


def test_the_master_is_measured_in_its_own_process(benchmark, tmp_path):
    before = set(multiprocessing.active_children())
    with benchmark.serving_master(tmp_path) as port:
        assert set(multiprocessing.active_children()) - before
        per_request, reused = benchmark.measure_connections(port, "/api/v1/health", n=4, rounds=2)
    assert (len(per_request), len(reused)) == (4, 4)
    assert set(multiprocessing.active_children()) <= before
