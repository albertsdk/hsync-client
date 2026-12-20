# HSYNC Client — LLM Wiki (Index)

A map of `hsync-client`, the sync daemon/CLI, for agents. It runs in two mutually
exclusive modes, **server** (talks to an `hsync-server` over REST + WebSocket) and
**p2p** (peer-to-peer master/slave; mDNS and optional rendezvous), sharing one
watcher + transfer core. It builds on `hsync-common` (models, protocol, utilities).

**What this wiki is for.** Where things live, how the pieces interact, the
invariants the code relies on, and *why*. It does not restate what the code
says: defaults, flags, env vars and step-by-step flow are read from the
referenced symbols. When the wiki and the code disagree, the code wins: fix the
page.

**References.** A file path, `::` and the symbol, for example
`hsync_client/main.py::main` (a method is written `Class.method`), relative to
this repository root; cross-repo references start with the sibling
repository (`hsync-common/hsync_common/…`).
`python ../hsync-common/scripts/dev/check_doc_links.py .` fails on any reference or relative link
that no longer resolves.

## Map

| Page | Read it when working on | Code |
| --- | --- | --- |
| [architecture.md](architecture.md) | anything: entry points, the two modes, layering, config flow | `hsync_client/main.py`, `hsync_client/main_logic.py` |
| [modules/cli-config.md](modules/cli-config.md) | CLI commands and options, startup checks, configuration | `hsync_client/cli/`, `hsync_client/config/` |
| [modules/sync-core.md](modules/sync-core.md) | watcher, sync cycle, reconcile, transfers, deletions, trash, renames | `hsync_client/sync/`, `hsync_client/transfer/`, `hsync_client/state/` |
| [modules/remote-mode.md](modules/remote-mode.md) | server mode: WebSocket, REST, server TLS trust, reconnect | `hsync_client/remote/`, `hsync_client/trust/server*.py` |
| [modules/p2p-mode.md](modules/p2p-mode.md) | p2p: rendezvous, election, master/slave, data plane, pinning | `hsync_client/p2p/`, `hsync_client/trust/` |
| [modules/net-watch.md](modules/net-watch.md) | network-change detection | `hsync_client/net/watch.py` |
| [modules/autotune.md](modules/autotune.md) | adaptive timeout, retry and concurrency | `hsync_client/net/autotune.py` |
| [data-models.md](data-models.md) | shared models and client-local state stores | `hsync_client/state/`, `hsync-common/hsync_common/models/` |
| [decisions.md](decisions.md) | before changing a behaviour that looks odd: ADR → code map and client-only rules | — |
| [modules/benchmarks.md](modules/benchmarks.md) | only when measuring performance (bench suite and findings) | `bench/` |

Human developer guides (diagrams, test suite, workflows) live in
[`../docs/internal/`](../docs/internal/); the wiki links to them instead of
repeating them. The p2p wire protocol and master election are specified in
`hsync-common/docs/p2p-protocol.md`.

## Quick facts

- Entry point: `hsync_client/main.py::main` → Typer app `hsync_client/cli/app.py::app`;
  orchestration in `hsync_client/main_logic.py::run_sync`.
- Mode branch: server → `hsync_client/remote/websocket.py::remote_events`;
  p2p → `hsync_client/p2p/handler.py::run_p2p_mode`.
- Configuration: CLI options merged with `HSYNC_*` variables
  (`hsync_client/config/model.py::EnvSettings`) into the global
  `hsync_client/config/model.py::CONFIG`.
- Version SSOT: `hsync-common/hsync_common/constants.py::HSYNC_VERSION`.
- There is no `hsync_client/models/`: the client reuses `hsync-common` models.
