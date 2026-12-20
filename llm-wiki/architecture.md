# HSYNC Client — Architecture (agent view)

One process, two run modes (server, p2p) over a shared watcher + transfer core:
asyncio loop + watchdog observer + thread pool for transfers. Human diagrams:
`../docs/internal/architecture.md`, `../docs/internal/p2p-internals.md`.

## Map

| Area | Entry points | Role |
| --- | --- | --- |
| CLI | `hsync_client/main.py::main`, `hsync_client/cli/app.py::main` / `hsync_client/cli/app.py::p2p` / `hsync_client/cli/app.py::server`, `hsync_client/cli/app.py::run` | Typer app: global callback + two mutually exclusive subcommands; `run` is the console script |
| Orchestration | `hsync_client/main_logic.py::run_sync` | validate → pre-sync guards → branch by mode → watcher loop |
| Config | `hsync_client/config/model.py::EnvSettings`, `hsync_client/config/model.py::set_config`, `hsync_client/config/model.py::HsyncConfig` | CLI flags + `HSYNC_*` merge into the global `CONFIG`; bounds in `hsync_client/config/constants.py` |
| Remote mode | `hsync_client/remote/websocket.py::remote_events` | client ↔ `hsync-server` (REST + WS) |
| p2p mode | `hsync_client/p2p/handler.py::run_p2p_mode`, `_run_as_master`, `_run_as_slave` | master serves, slave syncs to it; election in [p2p-mode.md](modules/p2p-mode.md) |
| p2p server | `hsync_client/p2p/server.py::P2PServer`, `hsync_client/p2p/ws/server.py::P2PWebSocketServer` | one TLS listener: REST data plane + WSS control plane |
| Watcher | `hsync_client/sync/watcher.py::WatcherManager`, `hsync_client/sync/file_event_handler.py::BaseFileEventHandler` | fs events → uploads / metadata propagation |
| Upload | `hsync_client/transfer/upload.py::upload_file`, `hsync_client/transfer/upload_scheduler.py::PerPathUploadScheduler` | stability check, then one in-flight upload per path |
| Inbound events | `hsync_client/sync/inbound_queue.py::InboundEventQueue`, `hsync_client/sync/event_dispatch.py::apply_inbound_event` | remote frames applied locally |
| Reconcile | `hsync_client/sync/cycle.py::sync`, `hsync_client/sync/reconcile.py::get_sync_actions`, `hsync_client/sync/transfers.py::_execute_parallel_transfers` | list, diff, execute |
| Guards | `hsync_client/cli/startup_checks.py::_check_deletion_risk`, `hsync_client/cli/startup_checks.py::_check_p2p_write_policy`, `hsync_client/sync/deletions.py::_mass_deletion_blocked` | startup and runtime deletion safety |
| State | `hsync_client/state/backend.py::resolve_bucket_folder`, `hsync_client/state/sync_state.py`, `hsync_client/state/tombstones.py` | external SQLite per folder (ADR-0025); see [data-models.md](data-models.md) |
| Trust | `hsync_client/trust/pinning.py::PinStore`, `hsync_client/trust/rendezvous.py::RendezvousTrustStore`, `hsync_client/net/tls.py::load_or_create_master_cert` | TOFU pins (0o600) and a persistent master cert, so the fingerprint survives restarts |
| Logging | `hsync_client/telemetry/logger.py::setup_logging` / `flush_logs` / `shutdown_logging` | see gotchas below |

Mode-specific handlers subclass `BaseFileEventHandler`:
`hsync_client/remote/websocket.py::RemoteFileEventHandler`,
`hsync_client/p2p/ws/handlers.py::P2PMasterFileEventHandler`. The slave has its own
`hsync_client/p2p/ws/handlers.py::P2PSlaveFileEventHandler` (a plain watchdog handler).

Layering (imports go down only): constants/exceptions/logger → utils/retry/ssl/pools →
config/events → sync/transfer/dispatch (core) → remote | p2p (modes) → `main_logic` ← cli ← main.

## Invariants & gotchas

- **`[READY]` is emitted exactly once per run, only when the watcher is active *and* the event
  channel is up** (remote: after WS auth + `observer.start()` in `hsync_client/remote/websocket.py::remote_events`;
  master: `hsync_client/p2p/handler.py::_run_as_master` after servers, mDNS `server_ready` and watcher; slave:
  `hsync_client/p2p/ws/client.py::p2p_websocket_client` after watcher *and* completed handshake). A failed
  auth exits before it. Label SSOT: `hsync-common/hsync_common/labels.py::ActionLabel`; Android mirrors it
  (`LogActionTest` parity).
- **Single p2p listener**: REST and WSS share one port, so a master never advertises readiness without a
  live event channel.
- **A `keep` master refuses a peer's `DELETE` with 409**
  (`hsync_client/p2p/endpoints/endpoints.py::P2PEndpointMixin.do_DELETE`): the deletion policy governs this
  device's content, not who asked.
- **One in-flight upload per path, bursts coalesced to the newest request**
  (`hsync_client/transfer/upload_scheduler.py::PerPathUploadScheduler`): a slow delta scan must never race a
  full upload of the same file. `upload_file` self-records the local edit before advertising.
- **Inbound frames are scheduled, never awaited by the receive loop** (`InboundEventQueue`): per-path order
  (a rename occupies source and destination), bounded concurrency and backlog, drained before a reconnect's
  full sync. Awaiting a transfer would make one big file the latency of every event behind it.
- **Logger sinks are asynchronous (`enqueue=True`)** and the stdout sink is always installed (the desktop
  parent reads it; `-q` is the only suppressor). Consequences:
  - Every fatal exit must `flush_logs()` first, or the reason is lost (`CliRunner` closes the stream before
    the writer thread flushes). Covered exits: `hsync_client/main_logic.py::_acquire_instance_lock`,
    `_check_deletion_risk` (aborts happen before the run's own `finally`), the one-shot `finally`, and
    `hsync_client/cli/app.py::run` as the process-level net (lazy `loguru` import, only if the logger module
    is already in `sys.modules`).
  - `shutdown_logging` closes the sinks on exit; otherwise the resource tracker warns about leaked
    semaphores at every stop.
  - The stdlib root level is the resolved level, not NOTSET: a NOTSET root builds a `LogRecord` for every
    library DEBUG line before loguru drops it.
- **A stop is `SIGTERM` and unwinds like Ctrl+C**
  (`hsync_client/cli/app.py::_install_sigterm_handler` raises `KeyboardInterrupt`), so `systemctl stop`,
  `docker stop` and the desktop Stop run the teardown and flush the sinks. A stop is not a failure:
  `run` also maps Typer's own `SystemExit(130)` to success; any other exit code is re-raised.
- **Display-only flags are answered before the CLI framework is imported**
  (`hsync_client/main.py::_answer_display_flag`): the desktop polls them at startup. Import surface pinned by
  `tests/test_startup_imports.py`.
- **`resolve_bucket_folder` is memoized per raw `bucket_dir`**
  (`hsync_client/state/backend.py::resolve_bucket_folder`): sync_state/tombstones call it on every per-file
  operation. Tests reset it through the `reset_sync_state_stores` fixture.

## Cross-repo contracts

- Wire models, protocol constants, labels, exit codes: `hsync-common` (never redefine locally).
- Server mode talks to `hsync-server`; `hsync-desktop` drives the client as a subprocess (events,
  `--capabilities-json`, `--json` reports) and never imports client internals (ADR-0004).
- Any CLI flag / `HSYNC_*` / default change also updates `hsync-wd-os5` and the man page (see `AGENTS.md`).

## See also

[decisions.md](decisions.md) · [data-models.md](data-models.md) · [modules/p2p-mode.md](modules/p2p-mode.md) ·
[modules/sync-core.md](modules/sync-core.md) · [modules/cli-config.md](modules/cli-config.md)
