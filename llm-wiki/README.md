# HSYNC Client — LLM Wiki (Index)

Agent-optimized knowledge base for `hsync-client`, the sync daemon/CLI. It runs in
two mutually exclusive modes — **remote** (talks to an `hsync-server` over
REST+WS) and **p2p** (peer-to-peer master/slave; mDNS or rdv rendezvous over
HTTPS/WSS) — sharing
one watcher + transfer core. Built on `hsync-common` (models, protocol, utils).

> End-user / human docs live in [`../docs/`](../docs/README.md)
> (`getting-started`, `getting-started-server`, `getting-started-p2p`,
> `usage`, `configuration`, `configuration-server`, `configuration-p2p`,
> `sync-modes-server`, `sync-modes-p2p`, `server-mode`, `p2p-mode`,
> `sync-flow-server`, `sync-flow-p2p`, `examples-server`, `examples-p2p`,
> `faq-server`, `faq-p2p`, `internal/testing`,
> `internal/stress-test-plan`). This wiki is the
> **first search surface**:
> start here, follow the `path::symbol` references to reach code directly.

**Source references.** Local paths are relative to this repository root and use
`path/to/file.ext::Symbol`. Cross-repo references are relative to the `hsync/`
workspace root and start with the sibling repo directory (`hsync-common/…`,
`hsync-client/…`, `hsync-server/…`, `hsync-rendezvous/…`, `hsync-desktop/…`);
they are code spans, not hyperlinks.

## Map

| Doc | Scope |
| --- | ----- |
| [architecture.md](architecture.md) | Entry points, the two run modes, config flow, layering, watcher/transfer core |
| [modules/sync-core.md](modules/sync-core.md) | `watcher.py`, `sync.py`, `transfer.py`, `event_dispatch.py`, `inbound_queue.py`, `file_event_handler.py`, `event_queue.py` |
| [modules/net-watch.md](modules/net-watch.md) | `net_watch.py` — network-change detection shared by the mDNS/rdv rendezvous plans and the remote reconnect loop |
| [modules/remote-mode.md](modules/remote-mode.md) | server mode: `remote_websocket.py`, REST via `utils` session, `server_trust.py` server TLS trust, reconnect |
| [modules/p2p-mode.md](modules/p2p-mode.md) | `p2p_peers.py` + `p2p_rendezvous.py` interface + `p2p_rendezvous_mdns.py` / `p2p_rendezvous_hybrid.py` (mDNS + rendezvous over one shared manager) / `rdv_client.py` + `rdv_frames.py` + `stun.py` (rendezvous plan) / `p2p_rendezvous_rdv.py` (the `rdv/1` lease loop) rendezvous/election, `p2p_server.py`, `p2p_websocket.py`, `p2p_handler.py`, `master_maintenance.py` (serving role's local repair pass), `peer_roles.py` (the three peer-mesh capabilities and their presets), the data plane: `p2p_master_connect.py` (the TCP → direct → relay order), `p2p_udp.py` (one process data socket), `p2p_direct.py` (punched QUIC tier), `p2p_tunnel.py` (`TunnelSession` / `LoopbackTunnel`, shared by both tunnels), `rdv_relay.py` + `rdv_relay_transport.py` (relayed tier), `pinning.py`, `known_hosts.py` + `rendezvous_trust.py` + `server_trust.py` (trust stores), `trust_messages.py` (shared SSH-style trust prose), `ssl_utils.py`, `identity.py` (device identity + instance lock) |
| [modules/cli-config.md](modules/cli-config.md) | `cli.py`, `main_logic.py`, `config.py`, `constants.py` |
| [modules/autotune.md](modules/autotune.md) | `autotune.py` — adaptive tuning of timeout, retry & concurrency |
| [modules/benchmarks.md](modules/benchmarks.md) | L1 micro-benchmark suite + L2 loopback p2p peer-download bench (`bench/`): tiers, scenario→code anchors, methodology, findings |
| [data-models.md](data-models.md) | reused common models + client-local state stores (sync_state, tombstones, pins) |
| [decisions.md](decisions.md) | pointer to ecosystem ADRs + client-local choices |

## Quick facts

- Package root: `hsync_client/` (`hsync_client/__init__.py`).
- Entry points: `main.main` (`hsync_client/main.py::main`) → Typer command `cli.main`
  (`hsync_client/cli/app.py::main`); console script `cli.run` (`hsync_client/cli/app.py::run`). `main` calls
  `multiprocessing.freeze_support()` first, then imports the CLI lazily (see
  `decisions.md`: PyInstaller × loguru `enqueue=True` helper re-exec).
- Orchestrator: `run_sync` (`hsync_client/main_logic.py::run_sync`) — validates, branches to remote or
  p2p, starts the watcher. Logs `hsync_common.runtime.runtime_summary()`
  (container/TTY/cgroup limits) at startup.
- Mode branch: remote → `remote_websocket.remote_events` (`hsync_client/remote/websocket.py::remote_events`);
  p2p → `p2p_handler.run_p2p_mode` (`hsync_client/p2p/handler.py::run_p2p_mode`).
- Version SSOT: `HSYNC_VERSION` re-exported from `hsync_common.constants`
  (`hsync-common/hsync_common/constants.py::HSYNC_VERSION`); `CLIENT_NAME = "hsync-client"` (`hsync_client/config/constants.py::CLIENT_NAME`) feeds the
  `X-Client-Name` REST header build in `main_logic.py`.
- Config: env + CLI merged into the global `CONFIG: HsyncConfig` (`hsync_client/config/model.py::CONFIG`),
  set via `set_config` (`hsync_client/config/model.py::set_config`); modules read `CONFIG` directly.
- Reuses `hsync_common.models` directly — there is **no** `hsync_client/models/`.

## Conventions used in this wiki

- Every claim is anchored to code via `path::symbol`.
- No large code blocks are duplicated; intent is described and the code referenced.
- Kept in sync with `../docs/` per the Dual-Docs rule in `AGENTS.md`.
