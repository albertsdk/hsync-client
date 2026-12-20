# HSYNC Client — autotune (adaptive timeout, retry, concurrency)

Environment-aware defaults for HTTP timeout, retry backoff and transfer concurrency. Design guide: [docs/internal/autotune.md](../../docs/internal/autotune.md) (probes, classes, derivation rules live there and in `hsync_client/net/autotune.py`).

## Map

| Component | Entry points | Role |
| --- | --- | --- |
| Probes | `hsync_client/net/autotune.py::measure_rtt`, `hsync_client/net/autotune.py::measure_bandwidth_active`, `hsync_client/net/autotune.py::detect_storage_type` | each independent; failure → neutral value, never raises |
| Passive bandwidth | `hsync_client/net/autotune.py::update_bw_ema`, `hsync_client/net/autotune.py::seed_bw_ema` | module-level EMA `_bw_ema` |
| Policy | `hsync_client/net/autotune.py::derive_profile`, `hsync_client/net/autotune.py::TuningProfile`, `hsync_client/net/autotune.py::SAFE` | pure functions (no I/O); `SAFE` when disabled/failed |
| Startup | `hsync_client/config/runtime_resolvers.py::_resolve_autotune` | RTT + storage only; no bandwidth |
| Resolvers | `hsync_client/config/build.py::_get_http_timeout_value`, `hsync_client/config/build.py::_get_max_concurrent_transfers_value` | return `(value, provenance)`; provenance feeds `AUTOTUNE_MANAGED_KEYS` |
| Remote refresh | `hsync_client/remote/websocket.py::_refresh_network_tuning` | before every `sync()` in `remote_connect` |
| LAN refresh | `hsync_client/p2p/serving.py::_refresh_p2p_network_tuning` | after the master is pinned, in `hsync_client/p2p/handler.py::_run_as_slave` |
| Per-cycle | `hsync_client/sync/poller.py::poll_budget_for_storage` | storage class also sets the adaptive poller's per-tick budget |

## Invariants & gotchas

- Precedence is CLI > `HSYNC_*` env > autotuned > static default. Only keys in `CONFIG["AUTOTUNE_MANAGED_KEYS"]` are ever rewritten by a refresh; explicit values survive, including the per-cycle concurrency refresh.
- `--no-autotune` / `HSYNC_AUTOTUNE=false` disables everything and restores static defaults; refreshes are no-ops then.
- Active bandwidth probing must not run in the startup pass: it runs in the post-connect refresh, after server trust (pin/CA/`--insecure`) is resolved — earlier it verified a self-signed cert against the system CA store and failed (ADR-0036).
- Refresh failure (unmeasurable RTT) keeps current values; it never resets to `SAFE`. Refreshes don't touch `MAX_CONCURRENT_TRANSFERS` in LAN mode.
- Remote refresh runs before the first `sync()` too, so a cold start with a down server re-tunes once it is up; it seeds the EMA from an active probe (worker thread) when concurrency is managed and `_bw_ema` is empty.
- p2p with no server URL (LAN placeholder): the startup RTT probe is skipped and the placeholder URL is not emitted as a `server` event; real RTT is measured toward the elected master after pinning.
- LAN refresh writes both the global `CONFIG` and the local config dict (`set_config` copies values, so they are distinct objects).
- Read `_bw_ema` through the module attribute, not a value import, to avoid stale snapshots.
- Storage detection failure is `UNKNOWN` (HDD tier) logged at debug — pseudo-filesystems are normal.
- Cross-repo: the WD OS5 launcher maps its autotune UI fields to `--no-autotune`/`--http-timeout`/`--retry-delay` and exports `HSYNC_TRANSFER_RETRY_MIN_WAIT`/`_MAX_WAIT`; changes here follow the CLI-change duty in [cli-config.md](cli-config.md).

## See also

[remote-mode.md](remote-mode.md) · [cli-config.md](cli-config.md) · tests: `tests/test_autotune.py`, `tests/test_p2p_network_tuning.py`
