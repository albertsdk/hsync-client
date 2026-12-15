# autotune — Adaptive tuning of timeout, retry & concurrency

> Source: `hsync_client/net/autotune.py` · Design: `docs/internal/autotune.md`

## Purpose

Environment-aware adaptive defaults for HTTP timeout, retry backoff, and
transfer concurrency. Every probe is independent, returns a neutral value
(`None` / enum fallback) on failure, and never raises into the caller. The
policy layer is pure (no I/O) and fully unit-testable.

## Architecture (3 layers)

1. **Probes** — detect network class, bandwidth, storage type, queue profile.
2. **Policy** — `derive_profile()` converts `ProbeResults` into a
   `TuningProfile` via the stateless `derive_*` functions.
3. **SAFE** — `TuningProfile` with conservative static defaults for when
   auto-tuning is disabled or probes fail.

## Key types

| Type | Location | Notes |
| --- | --- | --- |
| `NetClass` | `hsync_client/net/autotune.py::NetClass` | `UNKNOWN`, `LAN`, `BROADBAND`, `MOBILE` |
| `BwClass` | `hsync_client/net/autotune.py::BwClass` | `UNKNOWN`, `LOW`, `MID`, `GIGABIT`, `TEN_G` |
| `StorageType` | `hsync_client/net/autotune.py::StorageType` | `UNKNOWN`, `HDD`, `SSD`, `NVME`; consumed by the adaptive poller's per-tick directory budget (`hsync_client/sync/poller.py::poll_budget_for_storage`) |
| `QueueProfile` | `hsync_client/net/autotune.py::QueueProfile` | `MANY_SMALL`, `FEW_LARGE`, `MIXED` |
| `ProbeResults` | `hsync_client/net/autotune.py::ProbeResults` | Aggregated probe results (dataclass) |
| `TuningProfile` | `hsync_client/net/autotune.py::TuningProfile` | Derived config: `http_timeout`, `retry_min_wait`, `retry_max_wait`, `reconnect_delay`, `concurrency`, `storage_type`, `notes` |
| `SAFE` | `hsync_client/net/autotune.py::SAFE` | Fallback profile (all safe defaults, `storage_type=UNKNOWN`) |

## Probes

| Probe | Function | Returns | Failure mode |
| --- | --- | --- | --- |
| RTT | `measure_rtt(host, port)` `hsync_client/net/autotune.py::measure_rtt` | `float \| None` (ms) | `None` + warning |
| Network class | `classify_network(rtt_ms)` `hsync_client/net/autotune.py::classify_network` | `NetClass` | `UNKNOWN` |
| Bandwidth (passive) | `update_bw_ema(bytes, elapsed)` `hsync_client/net/autotune.py::update_bw_ema` | updates `_bw_ema` | ignored on `elapsed<=0` |
| Bandwidth (seed) | `seed_bw_ema(mbps)` `hsync_client/net/autotune.py::seed_bw_ema` | sets `_bw_ema` (if unset) | ignored on `mbps<=0` or already set |
| Bandwidth (active) | `measure_bandwidth_active(server_url, size_bytes)` `hsync_client/net/autotune.py::measure_bandwidth_active` | `float \| None` (Mbps) | `None` + warning. Never called from the startup pass: it runs in the post-connect refresh, after the server trust (pin/CA/`--insecure`) is resolved |
| Bandwidth class | `classify_bandwidth(mbps, active)` `hsync_client/net/autotune.py::classify_bandwidth` | `BwClass` | `UNKNOWN` |
| Storage type | `detect_storage_type(path)` `hsync_client/net/autotune.py::detect_storage_type` | `StorageType` | `UNKNOWN` (HDD tier), logged at **debug** (a pseudo-filesystem is a normal condition). Platform probes: Linux `_detect_storage_linux` (`hsync_client/net/autotune.py::_linux_base_device`) resolves `/sys/dev/block/<maj>:<min>` and walks up through pseudo-filesystem mounts (ecryptfs/overlay) to the disk behind them, falling back to the mountinfo **source** for btrfs (`hsync_client/net/autotune.py::_mountinfo_source`, whose parser is shared from `hsync_common/fs_profile.py::mountinfo_source_from_text`); Windows `_detect_storage_windows` asks the storage stack (volume→physical disk, bus type + seek penalty); macOS `_detect_storage_macos` parses `diskutil info -plist`. Unknown platforms return `UNKNOWN` without probing |
| Queue profile | `profile_transfer_queue(files)` `hsync_client/net/autotune.py::profile_transfer_queue` | `QueueProfile` | `MIXED` |

### Module-level state

`_bw_ema` (`hsync_client/net/autotune.py::_bw_ema`) is a module-level float updated by
`update_bw_ema()` after each transfer and seeded by `seed_bw_ema()` from an
active probe when no passive sample exists yet. Callers must read it via the
module attribute (`autotune_mod._bw_ema`), not via a value import, to avoid
stale snapshots.

## Policy (pure functions)

| Function | Location | Returns |
| --- | --- | --- |
| `derive_profile(results)` | `hsync_client/net/autotune.py::derive_profile` | `TuningProfile` |
| `derive_timeout(rtt, net, min, max)` | `hsync_client/net/autotune.py::derive_timeout` | `int` |
| `derive_retry(rtt, net, rmin, rmax)` | `hsync_client/net/autotune.py::derive_retry` | `(min, max, reconnect)` |
| `derive_concurrency(storage, bw, queue, cmin, cmax)` | `hsync_client/net/autotune.py::derive_concurrency` | `int` |

## Integration points

### Startup (`main_logic.run_sync`)

`hsync_client/main_logic.py::run_sync` — when autotune is enabled, probes run and
`derive_profile()` produces a `TuningProfile`. Each field is passed as the
`autotune` parameter to the `_get_*_value` resolvers.

**LAN placeholder**: in p2p mode without a configured server URL the startup
RTT probe is skipped (`rtt_ms=None`, `hsync_client/main_logic.py::run_sync`) — there is no server
to measure yet, and probing the placeholder URL would always fail with a
spurious warning. The placeholder URL is also not emitted as a `server` UI
event (`hsync_client/main_logic.py::run_sync`).

### LAN post-rendezvous refresh (`p2p_handler._refresh_p2p_network_tuning`)

`hsync_client/p2p/serving.py::_refresh_p2p_network_tuning`, called from `_run_as_slave` (`hsync_client/p2p/handler.py::_run_as_slave`) after
the master is pinned and `set_config(config)` has run. Measures the real RTT
toward the elected master and re-derives `HTTP_TIMEOUT`,
`TRANSFER_RETRY_MIN_WAIT`, `TRANSFER_RETRY_MAX_WAIT` and `RECONNECT_DELAY` via
`derive_timeout`/`derive_retry` (it does not touch `MAX_CONCURRENT_TRANSFERS`).
Only keys listed in `CONFIG["AUTOTUNE_MANAGED_KEYS"]` are touched — keys set
via CLI/env keep their values (provenance tagged by the `_get_*_value`
resolvers themselves, `main_logic.py`; the managed check short-circuits before
any probing).
Updates are written to both the global `CONFIG` and the local config dict
(`set_config` copies values, so the two are distinct objects). No-op when
`AUTOTUNE_ENABLED` is false or the RTT is not measurable.

### Remote per-connection refresh (`remote_websocket._refresh_network_tuning`)

`hsync_client/remote/websocket.py::_refresh_network_tuning`, called from `remote_connect` (`hsync_client/remote/websocket.py::remote_connect`) at the top of
its reconnect loop, **before every `sync()`** — including the first. Re-derives
`HTTP_TIMEOUT`, `TRANSFER_RETRY_MIN_WAIT`, `TRANSFER_RETRY_MAX_WAIT` and
`RECONNECT_DELAY` from a fresh `measure_rtt`, so a cold start (the startup
pass measures only RTT/storage, never bandwidth) still re-tunes once the server
is up, instead of keeping the startup safe defaults for the whole session. Like
the LAN refresh it only rewrites keys in `CONFIG["AUTOTUNE_MANAGED_KEYS"]`
(CLI/env overrides survive), and a failed/unmeasurable probe keeps the current
values rather than resetting to SAFE. When `MAX_CONCURRENT_TRANSFERS` is
managed and `_bw_ema` is still empty, it also seeds the EMA from
`measure_bandwidth_active` (offloaded to a worker thread via
`asyncio.to_thread`), so the per-cycle concurrency refresh has a bandwidth class
before the first transfer completes. This is the **first** active probe in
remote mode: it runs after `_run_remote_mode` resolved the server trust
(ADR-0036), which the startup pass cannot do (it runs before the pin exists —
probing there verified a self-signed certificate against the system CA store and
failed). No-op when `AUTOTUNE_ENABLED` is false.

### Per sync cycle (`sync._refresh_concurrency_from_queue`)

`sync.py` — re-derives concurrency from the live transfer queue profile
(zero I/O). Reads `CONFIG["AUTOTUNE_STORAGE_TYPE"]` (set at startup from
`tuning.storage_type.value`) and `autotune_mod._bw_ema`. No-op unless
`AUTOTUNE_ENABLED` and `MAX_CONCURRENT_TRANSFERS ∈ AUTOTUNE_MANAGED_KEYS`:
an explicit `--max-concurrent-transfers` / `HSYNC_MAX_CONCURRENT_TRANSFERS`
survives the per-cycle refresh, preserving CLI > env > autotune > default.

### WS reconnect (`remote_websocket.py`)

`hsync_client/remote/websocket.py::_refresh_network_tuning` — re-evaluates RTT on reconnect to catch
network changes; the reconnect wait itself is the full-jitter exponential
backoff `_reconnect_delay` (`hsync_client/remote/websocket.py::_reconnect_delay`).

## Resolver chain

```
CLI flag  >  HSYNC_* env var  >  autotuned value  >  static default constant
```

Resolvers in `main_logic.py` (all five return `(value, provenance)`; provenance
∈ `cli`/`env`/`autotune`/`default` feeds `AUTOTUNE_MANAGED_KEYS`):

| Resolver | Location | Returns |
| --- | --- | --- |
| `_get_http_timeout_value` | `hsync_client/config/build.py::_get_http_timeout_value` | `(int, TuningSource)` |
| `_get_reconnect_delay_value` | `hsync_client/config/build.py::_get_reconnect_delay_value` | `(int, TuningSource)` |
| `_get_max_concurrent_transfers_value` | `hsync_client/config/build.py::_get_max_concurrent_transfers_value` | `(int, TuningSource)` |
| `_get_transfer_retry_min_wait_value` | `hsync_client/config/build.py::_get_transfer_retry_min_wait_value` | `(float, TuningSource)` |
| `_get_transfer_retry_max_wait_value` | `hsync_client/config/build.py::_get_transfer_retry_max_wait_value` | `(float, TuningSource)` |

## Kill switch

`--no-autotune` (CLI) / `HSYNC_AUTOTUNE=false` (env) disables auto-tuning
entirely and restores static defaults.

## Tests

`tests/test_autotune.py` — policy unit tests, probe tests with fakes,
precedence tests (CLI > env > autotune > default), integration tests, and
thread-safety tests.

`tests/test_p2p_network_tuning.py` — LAN refresh (`_refresh_p2p_network_tuning`
derivation, managed-keys precedence, dual-write, no-op paths), slave call
ordering (pin → refresh), and `run_sync` LAN-placeholder behaviour (probe
skipped, no placeholder `server` event, managed-keys provenance).
