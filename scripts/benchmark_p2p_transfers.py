#!/usr/bin/env python3
# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""HTTP-level LAN transfer benchmark (see hsync-client docs/internal/stress-test-plan.md).

Measures the LAN master's per-request latency with a reused connection and with
one connection per request (the client sends ``Connection: close``), plus the
zstd and raw download throughput of a large text file, decoding included.

The master runs in its own process: sharing the interpreter lock with the client
would add the client's own work to every latency. It serves plain HTTP, so the
cost of a new connection is the TCP handshake alone, without TLS.

Run with the client's virtualenv from the repository root:

    .venv/bin/python scripts/benchmark_p2p_transfers.py
"""

import hashlib
import http.client
import multiprocessing
import random
import shutil
import statistics
import sys
import tempfile
import time
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from multiprocessing.connection import Connection
from pathlib import Path

import zstandard as zstd

REPO_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO_ROOT))

from hsync_client.p2p.endpoints import core
from hsync_client.p2p.server import P2PServer

N_HEALTH = 1500
N_STATUS = 500
N_SMALL_DOWNLOADS = 500
REQUEST_ROUNDS = 10
BIG_FILE_MB = 200
BIG_FILE_ROUNDS = 5

_MIB = 1024 * 1024
_READ_SIZE = 256 * 1024
# Longer than the window of the serving zstd level, so repeating the block does
# not make the file more compressible than the text itself.
_TEXT_BLOCK_BYTES = 8 * _MIB


def request_latencies(port: int, path: str, *, keep_alive: bool, n: int) -> list[float]:
    """Run *n* sequential GETs; return the seconds each one took.

    ``keep_alive`` reuses one connection; otherwise every request pays for
    opening its own.
    """
    latencies = []
    headers = {} if keep_alive else {"Connection": "close"}
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=30)
    try:
        for _ in range(n):
            started = time.perf_counter()
            conn.request("GET", path, headers=headers)
            response = conn.getresponse()
            response.read()
            # http.client reopens a closed connection on the next request.
            if not keep_alive:
                conn.close()
            latencies.append(time.perf_counter() - started)
            if response.status != 200:
                raise RuntimeError(f"GET {path} answered HTTP {response.status}")
            if keep_alive and response.will_close:
                raise RuntimeError(f"GET {path} did not keep the connection open")
    finally:
        conn.close()
    return latencies


def measure_connections(
    port: int, path: str, *, n: int, rounds: int
) -> tuple[list[float], list[float]]:
    """Return *n* latencies with a connection per request and *n* with a reused one.

    The modes alternate over *rounds*, swapping which goes first, so a slow
    moment of the machine does not land on one of them only.
    """
    samples: dict[bool, list[float]] = {False: [], True: []}
    request_latencies(port, path, keep_alive=True, n=min(50, n))
    for index in range(rounds):
        for keep_alive in (False, True) if index % 2 == 0 else (True, False):
            samples[keep_alive] += request_latencies(
                port, path, keep_alive=keep_alive, n=n // rounds
            )
    return samples[False], samples[True]


def write_text_file(path: Path, size: int) -> None:
    """Write *size* bytes of reproducible text that zstd shrinks a few times."""
    rng = random.Random(0)
    letters = "abcdefghijklmnopqrstuvwxyz"
    words = ["".join(rng.choices(letters, k=rng.randint(2, 10))) for _ in range(5000)]
    block_size = min(size, _TEXT_BLOCK_BYTES)
    # Every word takes at least three bytes, its separator included.
    block = " ".join(rng.choices(words, k=block_size // 3 + 1)).encode()[:block_size]
    with path.open("wb") as f:
        for start in range(0, size, block_size):
            f.write(block[: size - start])


@dataclass(frozen=True)
class DownloadSample:
    """One full download: elapsed time, body bytes on the wire, decoded content."""

    elapsed: float
    wire_bytes: int
    decoded_bytes: int
    sha256: str | None


def download_once(port: int, path: str, encoding: str, *, digest: bool = False) -> DownloadSample:
    """Download *path* asking for *encoding* (``zstd``/``identity``) and decode it.

    Raises when the master answers with another encoding: the sample would be
    attributed to a mode that never ran. ``digest`` also hashes the content,
    which costs more than the transfer, so timed samples leave it out.
    """
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=120)
    try:
        started = time.perf_counter()
        # http.client sends "Accept-Encoding: identity" unless told otherwise.
        conn.request("GET", path, headers={"Accept-Encoding": encoding})
        response = conn.getresponse()
        served = response.getheader("Content-Encoding", "identity")
        if response.status != 200 or served != encoding:
            raise RuntimeError(f"asked for {encoding}, got HTTP {response.status} as {served}")
        decoder = zstd.ZstdDecompressor().decompressobj() if encoding == "zstd" else None
        hasher = hashlib.sha256() if digest else None
        wire = decoded = 0
        while chunk := response.read(_READ_SIZE):
            wire += len(chunk)
            data = decoder.decompress(chunk) if decoder is not None else chunk
            decoded += len(data)
            if hasher is not None:
                hasher.update(data)
        elapsed = time.perf_counter() - started
    finally:
        conn.close()
    return DownloadSample(elapsed, wire, decoded, hasher.hexdigest() if hasher else None)


def measure_encodings(
    port: int, path: str, source: Path, *, rounds: int
) -> dict[str, list[DownloadSample]]:
    """Return *rounds* timed downloads of *source* per encoding.

    An unmeasured download per encoding checks the content and warms the page
    cache and the master's checksum cache, which the first request fills. The
    rounds alternate the encodings, so a drift of the machine affects both.
    """
    size = source.stat().st_size
    with source.open("rb") as f:
        expected = hashlib.file_digest(f, "sha256").hexdigest()
    samples: dict[str, list[DownloadSample]] = {"zstd": [], "identity": []}
    for encoding in samples:
        if download_once(port, path, encoding, digest=True).sha256 != expected:
            raise RuntimeError(f"the {encoding} download does not match the source file")
    for _ in range(rounds):
        for encoding, collected in samples.items():
            sample = download_once(port, path, encoding)
            if sample.decoded_bytes != size:
                raise RuntimeError(f"the {encoding} download is truncated")
            collected.append(sample)
    return samples


def _report_encodings(samples: dict[str, list[DownloadSample]]) -> None:
    for encoding, collected in samples.items():
        elapsed = statistics.median(sample.elapsed for sample in collected)
        size, wire = collected[0].decoded_bytes, collected[0].wire_bytes
        print(
            f"  {encoding:8}: {elapsed:6.3f}s ({size / _MIB / elapsed:6.0f} MB/s of content), "
            f"{wire / _MIB:6.1f} MB on the wire ({size / wire:.2f}x smaller)"
        )


def _report(title: str, per_request: list[float], reused: list[float]) -> None:
    print(f"\n{title}")
    for label, latencies in (("connection per request", per_request), ("keep-alive", reused)):
        p90 = statistics.quantiles(latencies, n=10)[-1]
        print(
            f"  {label:22}: median {statistics.median(latencies) * 1000:6.3f} ms, "
            f"p90 {p90 * 1000:6.3f} ms"
        )
    speedup = statistics.median(per_request) / statistics.median(reused)
    print(f"  speedup (median): {speedup:.1f}x")


def _serve(bucket: str, channel: Connection) -> None:
    """Child process: serve *bucket* until the parent closes *channel*."""
    from loguru import logger

    # Per-request DEBUG lines would dominate the timings (and the output).
    logger.remove()
    core.CONFIG = {"LOCAL_BUCKET": bucket, "P2P_KEY": None, "COMPRESSION_ENABLED": True}
    server = P2PServer(port=0)
    server.start()
    try:
        channel.send(server.port)
        channel.poll(None)
    finally:
        server.stop()


@contextmanager
def serving_master(bucket: Path) -> Iterator[int]:
    """Run a master over *bucket* in its own process; yield its port."""
    context = multiprocessing.get_context("spawn")
    channel, child_channel = context.Pipe()
    process = context.Process(target=_serve, args=(str(bucket), child_channel), daemon=True)
    process.start()
    child_channel.close()
    try:
        if not channel.poll(30):
            raise RuntimeError("the master did not start")
        yield channel.recv()
    finally:
        channel.close()
        process.join(timeout=15)
        if process.is_alive():
            process.terminate()


def main() -> None:
    tmp = Path(tempfile.mkdtemp(prefix="hsync-bench-"))
    try:
        (tmp / "small.txt").write_bytes(b"0123456789abcdef" * 1024)  # 16 KiB
        big_path = tmp / "big.txt"
        write_text_file(big_path, BIG_FILE_MB * _MIB)
        files = "/api/v1/buckets/test/files"
        status = f"{files}/upload-status?filename=small.txt&sha256sum={'0' * 64}&size=16384"

        with serving_master(tmp) as port:
            print(f"LAN master on 127.0.0.1:{port} (HTTP), bucket={tmp}")
            for title, path, n in (
                # Tiny JSON endpoint: pure per-request overhead.
                ("A) {n} sequential GET /health", "/api/v1/health", N_HEALTH),
                # The per-file round trip every upload pays.
                ("B) {n} sequential GET upload-status", status, N_STATUS),
                (
                    "C) {n} sequential 16 KiB downloads",
                    f"{files}/download?filename=small.txt",
                    N_SMALL_DOWNLOADS,
                ),
            ):
                _report(
                    title.format(n=n),
                    *measure_connections(port, path, n=n, rounds=REQUEST_ROUNDS),
                )

            # Loopback has no bandwidth limit, so this is the CPU cost of
            # compression; the wire size tells what a real link saves.
            print(
                f"\nD) {BIG_FILE_MB} MB text download, median of {BIG_FILE_ROUNDS} "
                "(loopback, decoding included)"
            )
            big_dl = f"{files}/download?filename=big.txt"
            _report_encodings(measure_encodings(port, big_dl, big_path, rounds=BIG_FILE_ROUNDS))
    finally:
        shutil.rmtree(tmp, ignore_errors=True)


if __name__ == "__main__":
    main()
