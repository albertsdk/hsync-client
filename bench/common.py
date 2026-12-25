# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""Helpers shared by the hsync-client L1 micro-benchmarks (stdlib only).

The measurement core is :mod:`measurement`, a mirror of the canonical copy in
``hsync-common/bench``; the ``bench_*.py`` scripts import it through this module.
It never imports ``hsync_client``: the harness must stay usable even if the
client internals are rewritten.
"""

from __future__ import annotations

from measurement import (
    ALPHABET,
    BenchResult,
    add_json_out,
    make_cid,
    make_cids,
    maybe_write_json,
    measure,
    measure_async,
    percentile,
    print_table,
    scaled_warmup,
)

__all__ = [
    "ALPHABET",
    "BenchResult",
    "add_json_out",
    "make_cid",
    "make_cids",
    "maybe_write_json",
    "measure",
    "measure_async",
    "percentile",
    "print_table",
    "scaled_warmup",
]
