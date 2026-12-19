# HSYNC Client — CLI, config & orchestration

How flags/env become the running `CONFIG` and how `run_sync` drives a session.

The `p2p`/`server` commands build a typed `RunOptions`
(`hsync_client/cli/run_options.py::RunOptions`, seven grouped option
sub-dataclasses) via `hsync_client/cli/options.py::_build_run_options`; `hsync_client/main_logic.py::run_sync`
consumes it as its single argument (`run_sync(options)`), so the 57-parameter
funnel signature is gone.

## CLI (`cli.py`)

| Symbol | Location | Role |
| ------ | -------- | ---- |
| `main` (parent callback) | `hsync_client/cli/app.py::main` | global options `--version` / `--capabilities-json` / `--help-symbols` (typed before the subcommand); no implicit mode |
| `p2p` | `hsync_client/cli/app.py::p2p` | p2p subcommand: shared + p2p-only flags, including the `--peer-role` preset, the three final `--no-*` capability opt-outs and dangerous `--allow-unauthenticated-writes`; validates and calls `run_sync` |
| `server` | `hsync_client/cli/app.py::server` | central-server subcommand: `--server-url URL` (a full `https://…[/path]` URL or a bare `HOST[:PORT]`) + shared flags, resolves the server URL eagerly (else `HSYNC_SERVER_URL` from shell or `--env-file`) and fails fast with `typer.BadParameter` when no server can be resolved, then calls `run_sync` |
| `run` | `hsync_client/cli/app.py::run` | console-script entry: installs the `SIGTERM`→`KeyboardInterrupt` handler (`hsync_client/cli/app.py::_install_sigterm_handler`, so a service/desktop stop unwinds like Ctrl+C), maps an operator stop to a clean exit (plain `KeyboardInterrupt`, plus Typer's own `Exit(130)` kept in `hsync_client/cli/app.py::_INTERRUPTED_EXIT_CODE)`), and in its `finally` drains and closes the log sinks (`hsync_client/telemetry/logger.py::shutdown_logging`) — the close is what releases the semaphores `resource_tracker` would otherwise report as leaked |
| `collect_subcommand_options` | `hsync_client/cli/app.py::collect_subcommand_options` | introspects each subcommand's long flags for the capabilities document |
| `capabilities_json_callback` | `hsync_client/cli/app.py::capabilities_json_callback` | `--capabilities-json` (per-subcommand introspection via `collect_subcommand_options`) |
| `_validate_bucket` | `hsync_client/cli/options.py::_validate_bucket` | bucket flag validation |
| `_build_server_url` | `hsync_client/cli/options.py::_build_server_url` | `--server-url` → the canonical `https://` URL: a full `https://…[/path]` value is validated by the shared `parse_https_url`, a bare `HOST[:PORT]` becomes `https://host:port` (`SERVER_DEFAULT_PORT` when it carries no port, IPv6 auto-bracketed). A non-HTTPS scheme is a usage error; the port always belongs to the endpoint (no `--port`). `None` → the `server` subcommand resolves the `HSYNC_SERVER_URL` fallback (shell env or `--env-file`) and raises `typer.BadParameter` if still unset |
| `_validate_shared_options` | `hsync_client/cli/options.py::_validate_shared_options` | numeric-range / bandwidth / direction / concurrency / mass-delete / delta / trash checks shared by both subcommands (the trash ones also refuse a store inside the synced folder, judged on the **effective** root — `--trash-dir`, `HSYNC_TRASH_DIR` or a state dir relocated into the folder — through `hsync_common.models.trash::trash_root_inside_folder`). Accepted names are declared once in `_SharedValidationValues` (`hsync_client/cli/options.py::_SharedValidationValues`), whose field names drive the frame extraction and type every read (a typo is a mypy error); a command frame missing one fails fast naming the option. Shared/mode-specific classification pinned by `tests/test_cli_option_parity.py` |
| `state` namespace + `state_reset` | `hsync_client/cli/app.py::state_reset` | `hsync state reset --folder DIR [--json] [--quarantine]`: forgets one folder's versions + tombstones; the CLI is a thin shell and the logic lives in [state_reset.py](../data-models.md#state_resetpy-sync-state-reset) |
| `trash` namespace (`trash_list` / `trash_add` / `trash_restore` / `trash_empty` / `trash_prune` / `trash_stats`) | `hsync_client/cli/app.py::trash_list` / `hsync_client/cli/app.py::trash_add` / `hsync_client/cli/app.py::trash_restore` / `hsync_client/cli/app.py::trash_empty` / `hsync_client/cli/app.py::trash_prune` / `hsync_client/cli/app.py::trash_stats` | `hsync trash list\|add\|restore\|empty --folder DIR [--trash-dir DIR]`, `hsync trash empty --all`, `hsync trash stats` and `hsync trash prune [--trash-dir DIR]`: lists, parks, restores, empties, summarizes and sweeps the device-local store. `empty`/`prune` take `--dry-run` (same counts, nothing deleted, no prompt). Every verb has `--json`: `list` (the front-ends' contract, with `payload_present`), `add` (`added` plus the per-path refusals), `restore` (`RestoreReport` for a path, `RestoreAllReport` for `--all`, exit code kept, `--force` swaps through the trash instead of refusing an existing path), `empty` (`EmptyReport`, exactly one of `--folder`/`--all`), `prune` (`PruneReport`, no folder needed — the sweep covers the whole root and its shared budget). `add` moves one or more files/folders in with origin `user` (a front-end's delete, so it stays restorable; a folder is parked file by file and then removed, a symlink only removed; several `PATH` arguments travel in one invocation and each is attempted on its own, with `--json` reporting `added` plus one `{path, message}` per refusal and a non-zero exit when any failed), `restore` takes exactly one of a `RELPATH` argument, `--all` or `--prefix DIR` (the batch is what a bulk deletion needs; `--prefix` narrows it to one deleted folder's subtree, and a duplicated path resolves to its newest entry), accepts `--dry-run` only with `--all`/`--prefix`, and takes the folder's `--direction` (a `download-only` folder refuses, the mirror rule would delete the file again); `empty` adds `--older-than DAYS` and `--yes`. All six are thin shells over `hsync_client/sync/trash.py` and take no state-DB lock, so they run during a sync ([data-models.md](../data-models.md#trashpy-sync-trash)) |

Startup note: the console entry (`hsync_client/main.py::main`) answers the
display-only flags ``-V``/``--version`` and ``--help-symbols`` itself, before it
imports `hsync_client.cli.app`, so those probes never load Typer or any option
module (the Desktop polls ``--version`` at startup). `_answer_display_flag`
(`hsync_client/main.py::_answer_display_flag`) only intercepts a *leading* flag,
so every other argument combination reaches Typer unchanged. Inside the CLI,
`build_capabilities` (`hsync_common.protocol.capabilities`) and
`legend_lines` (`hsync_client.telemetry.log_labels`) are imported **inside** their eager
callbacks (`capabilities_json_callback` / `legend_callback`), not at module
level, so a fast path pays only the chain it actually needs (`--help` neither,
`--help-symbols` only the legend, `--capabilities-json` only the document).
Pinned by `tests/test_startup_imports.py`.

Secrets are **not** CLI flags: `HSYNC_API_KEY` / `HSYNC_P2P_PASSPHRASE` /
`HSYNC_P2P_KEY`, or hidden `--api-key-fd` (server subcommand) /
`--p2p-passphrase-fd` / `--p2p-key-fd` (p2p subcommand) for a parent process. A
passphrase (at least 12 chars) is derived to the group key by
`derive_group_key`; never set both p2p forms. `--env-file` is the only dotenv
path (`main_logic.py` →
`load_env_file`); `./.env` is not auto-loaded. `--env-file` only fills
`EnvSettings` fields; bucket/path/direction/the `p2p`/`server` subcommand
selection/`--prefer-master`/`--server-url` stay CLI-only
(the `HSYNC_SERVER_URL` env var accepts a bare `HOST[:PORT]`/`[IPv6]` or a full
`https://…[/path]` URL; the CLI host wins when both are set). A server-mode run
with neither a `--server-url` nor a resolvable
`HSYNC_SERVER_URL` (shell env or `--env-file`) is rejected at parse time with a
`typer.BadParameter` usage error, before the banner/logging or `run_sync`
starts — so the missing server never reaches the deep, late validation inside
`run_sync`.

`--deletion-policy {propagate,keep}` (`HSYNC_DELETION_POLICY`) is the only deletion control: it names the outcome instead of negating one, and both subcommands validate it before `run_sync` (see [sync-core.md](sync-core.md)).

Flags map to env keys where `EnvSettings` has a field; capabilities JSON is
built from `hsync_common.protocol.capabilities.build_capabilities` (schema v2:
`subcommands` + per-subcommand `cli_options`) so the desktop can gate UI (§8).

`--once` is the single one-shot selector: it maps to `continuous=False`,
which also feeds the p2p `ONE_SHOT` config key, so the semantics are uniform
across topologies. Continuous is the default and `--once` is the only run-mode knob.

## Orchestration (`main_logic.py`)

| Symbol | Location | Role |
| ------ | -------- | ---- |
| `run_sync` | `hsync_client/main_logic.py::run_sync` | validate → safety checks → branch mode → watcher loop; logs `hsync_common.runtime.runtime_summary()` (container, mem/cpu cgroup limits, TTY) at startup. A 58-line orchestrator over the phase helpers `hsync_client/main_logic.py::_init_runtime` (env/secrets/logging/paths), `hsync_client/config/runtime_resolvers.py::_resolve_endpoints` (URL + WS), `hsync_client/config/runtime_resolvers.py::_resolve_identity` (device/session CID), `hsync_client/config/runtime_resolvers.py::_resolve_secrets` + `_ResolvedSecrets` (keys + gates), `hsync_client/config/runtime_resolvers.py::_resolve_autotune` + `_ResolvedTuning`, `hsync_client/config/build.py::_build_config` (pins + CONFIG payload), `hsync_client/main_logic.py::_finish_startup` (matcher/observer, run lock, ready) and `hsync_client/main_logic.py::_run_remote_mode` (trust + connectivity + cycle loop). Identity: p2p mode resolves the persistent device identity (`identity.load_or_create_device_identity`) and uses its device ID as `CID` (logged as `Device ID`); remote mode keeps a per-session random `hsync-common/hsync_common/ids.py::mint_cid`. Before the mode branch it acquires the per-directory `InstanceLock` for `local_path` (released in `finally`); a refusal is logged, reported as `error(reason="startup")` and exits `1`, and the `ready` event is emitted only *after* the lock — the Desktop treats an exit before `ready` as a startup failure |
| `_check_deletion_risk` | `hsync_client/cli/startup_checks.py::_check_deletion_risk` | warn/prompt on risky delete settings (`--allow-deletions` bypass; fails fast with exit 1 when no interactive TTY) |
| `_check_p2p_write_policy` | `main_logic.py` | default-deny every write-capable no-key p2p run, independent of TTY; only `--allow-unauthenticated-writes` or `HSYNC_P2P_ALLOW_UNAUTHENTICATED_WRITES=true` opts in |
| `_check_p2p_keyless_policy` | `main_logic.py` | confirm keyless p2p (no shared secret); `--allow-unauthenticated-p2p` or the writes opt-in acknowledges; fails closed without a TTY |
| `_warn_if_p2p_in_container` | `hsync_client/cli/startup_checks.py::_warn_if_p2p_in_container` | warn that mDNS rendezvous cannot cross container bridge/NAT networking (suggests `--network host`) |
| `_check_disk_space` | `hsync_client/main_logic.py::_check_disk_space` | min-free-disk guard |
| `_check_server_connectivity` | `hsync_client/main_logic.py::_check_server_connectivity` | startup health gate; one-shot mode fails fast on an unreachable server, continuous mode (default) logs a warning and lets `remote_connect` retry forever (p2p parity) |
| `_get_stability_delay_value` / `_get_peer_rendezvous_timeout_value` / `_get_resync_value` | `hsync_client/config/build.py::_get_stability_delay_value` / `hsync_client/config/build.py::_get_peer_rendezvous_timeout_value` / `hsync_client/config/build.py::_get_resync_value` | resolve CLI > env > default |
| `_start_hsyncignore_watcher` | `hsync_client/main_logic.py::_start_hsyncignore_watcher` | hot-reload `.hsyncignore` matcher |
| `_safe_config_for_log` | `hsync_client/main_logic.py::_safe_config_for_log` | builds the redacted verbose `Local configuration` dump: masks `API_KEY`/`P2P_KEY`/`Authorization` and appends a `PATHS` section (`ENV_FILE`, `DEVICE_DIR`, `STATE_DIR`, `STATE_DB`, `LOCKS_DIR`) resolved from `identity.default_device_dir`/`default_locks_dir` + `folder.default_state_dir`/`default_syncstate_db_path` |
| `_run_preview` | `hsync_client/sync/preview.py::_run_preview` | dry-run action preview |
| stdin runtime control | `hsync_client/main_logic.py::_run_with_stdin_commands` / `hsync_client/cli/stdin.py::StdinCommandHandler` | live commands (e.g. change direction) via `stdin_commands.StdinCommandHandler` (`hsync_client/cli/stdin.py::StdinCommandHandler`); the built-in `STOP` (`hsync_client/cli/stdin.py::STOP_COMMAND`) interrupts the main thread like `SIGTERM` — the desktop's graceful stop on Windows. The desktop also confirms an emptied-folder deletion with `ALLOW_EMPTY_FOLDER_DELETION` (`hsync_client/sync/preview.py::_with_stdin_commands` → `hsync_client/sync/deletions.py::allow_empty_folder_deletion_once`) |

## Config (`config.py`)

| Symbol | Location | Role |
| ------ | -------- | ---- |
| `EnvSettings` | `hsync_client/config/model.py::EnvSettings` | pydantic-settings model for all `HSYNC_*` vars |
| `HsyncConfig` / `ApiEndpoints` | `hsync_client/config/model.py::HsyncConfig` / `hsync_client/config/model.py::ApiEndpoints` | the merged runtime config TypedDicts |
| `CONFIG` (global) | `hsync_client/config/model.py::CONFIG` | the live config SSOT |
| `set_config` | `hsync_client/config/model.py::set_config` | write the global in-place; modules read `CONFIG` directly — **no** `get_config` |
| `set_debug` / `is_debug` | `hsync_client/config/model.py::set_debug` / `hsync_client/config/model.py::is_debug` | debug flag |
| `load_env_file` | `hsync_client/config/model.py::load_env_file` | dotenv loader |
| typed getters | `hsync_client/config/model.py::get_server_url`–`hsync_client/config/model.py::get_connectivity_retry_max_wait` | `get_server_url`, `get_api_key`, p2p getters (`get_p2p_key`/`get_p2p_group`/`get_p2p_listen_port`), the rendezvous-server getters (`get_rendezvous_server_endpoints`/`_extra_ports`/`_fingerprints`/`_tofu`/`_trust`/`_refresh_interval`), `get_map_data_port`, `get_peer_rendezvous_timeout`, guard getters, delta getters, etc. |
| group-name rule | `hsync_client/config/model.py::EnvSettings._validate_p2p_group` | `HSYNC_P2P_GROUP` (and `--group` in `cli.py`) are validated with the shared `hsync_common/path_validation.py::is_valid_group_name`, the same rule the desktop settings field applies — an invalid value fails at startup instead of selecting the wrong peer group. |

The CLI reports a front-end consumes (`--json`) are built from the shared
`hsync_common/protocol/cli_report.py` models: `ResetReport`
(`hsync-common/hsync_common/protocol/cli_report.py::ResetReport`, imported by
`hsync_client/state/reset.py`), the trash list row and add report
(`hsync_client/cli/app.py::trash_list`), and `RestoreReport`/`RestoreAllReport`/
`EmptyReport` (`hsync-common/hsync_common/protocol/cli_report.py::RestoreReport`,
imported by `hsync_client/sync/trash.py`), so the desktop parses the same classes
instead of re-declaring them.

The `p2p` subcommand takes a repeatable `--rendezvous-server ENDPOINT`
(`HOST[:PORT]`, QUIC/UDP, no scheme; each value may itself carry a comma list)
plus `--map-data-port` (opt-in UPnP for the data-plane port, off by default).
`_build_rendezvous_servers` (`hsync_client/cli/options.py::_build_rendezvous_servers`) parses the values
with the shared `hsync_common.endpoint.parse_endpoint_list` in strict mode
(an invalid or duplicated entry is a usage error, never a silently ignored
flag), applies the channel default port, and falls back to
`HSYNC_RENDEZVOUS_SERVER_ENDPOINTS` when the option is omitted. The sources are
selected in `p2p_rendezvous.build_rendezvous_plan`: no endpoints → mDNS only;
one or more → `HybridRendezvous` running mDNS **and** one
`RdvRendezvous` per endpoint (wrapped in
`MultiRdvRendezvous` when there is more than one) over one shared
`PeerManager`, so `p2p_handler.run_p2p_mode` only sees the `RendezvousPlan`
surface and the election stays single.

Multi-port dial fallback: `HSYNC_RENDEZVOUS_SERVER_EXTRA_PORTS`
(`hsync_client/config/model.py::get_rendezvous_server_extra_ports`, a thin lenient wrapper over the shared
`hsync_common.endpoint.parse_port_list` SSOT) adds extra UDP ports to try for the
SAME rendezvous; `RendezvousClient._with_connection` (`rdv_client.py`) selects the
transport, and the port order (`_candidate_ports` with the memo, applied by
`_dial_transport_ports`/`_dial_auto`) dials the last working port first (then the
primary and extras) and falls back only on a **handshake** failure — the
blocked-port signal — so a client whose egress firewall blocks UDP 443 reaches the
node on another port (e.g. 53) and every later exchange skips the blocked one. Once the handshake succeeds the port is
reachable, so a reply timeout or a trust/protocol error propagates without
re-dialling. The transport is selected by `--rendezvous-transport`
(`HSYNC_RENDEZVOUS_TRANSPORT`, `hsync_client/config/model.py::get_rendezvous_transport`).
`auto` (default) races QUIC/UDP (preferred) and TLS/TCP per endpoint
(`hsync_client/p2p/rendezvous/rdv_client.py::_race`, RFC 8305 stagger, first handshake with the right ALPN
wins, loser closed before any frame) and remembers the winner; `quic`/`tcp` use
one transport only. A memoized TLS/TCP winner expires after
`hsync_common.constants.RDV_TCP_FALLBACK_TTL_S` so a network whose UDP recovered
moves back to QUIC, and a network change clears the memo
(`hsync_client/p2p/rendezvous/rdv_client.py::RendezvousClient.reset_transport_memo`, called by
`hsync_client/p2p/rendezvous/rdv.py::RdvRendezvous._on_network_change`). The wire is unchanged
and trust stays a single pin per `(host, port)` shared by both transports, so the
fallback never re-prompts.

The rendezvous-server endpoints are `HSYNC_RENDEZVOUS_SERVER_ENDPOINTS`
(`_validate_rendezvous_server_endpoints` normalizes the list through the shared
`hsync_common.endpoint.normalize_endpoint_list` in strict mode — the same
rule the desktop GUI applies to its field; `host`, `host:port`, `[IPv6]`,
`[IPv6]:port`, comma-separated, no scheme or path), and UPnP is
`HSYNC_MAP_DATA_PORT` (default `false`; opt-in). The p2p command resolves CLI >
env (`_build_rendezvous_servers`, `use_env=True`: a CLI value replaces the whole
env list), and `get_rendezvous_server_endpoints()` applies the channel default
port so `a` and `a:443` are one destination.
`HSYNC_P2P_LISTEN_PORT` sets the master TCP listen port (env for the
`p2p_listen_port` field; `RENDEZVOUS_DEFAULT_PORT = 443` in `constants.py`).

The peer-mesh capabilities are three independent keys
(`hsync_client/p2p/peer_roles.py`): `HSYNC_P2P_SERVE_BLOCKS` (egress),
`HSYNC_P2P_FETCH_FROM_PEERS` (ingress) and `HSYNC_P2P_PUBLISH_INVENTORY`
(metadata egress), all `true` by default; `HSYNC_P2P_PEER_READ_CAP=2` bounds the
serving side. Each is built as `role AND CLI AND environment`, where the role
comes from `--peer-role` (`full`/`leech`/`seed`/`off`, default `full`), so a
`--no-*` flag is always final and never un-does another capability. `index` is
advertised unconditionally (it is the inventory *protocol*); `publishes_index`
follows `P2P_PUBLISH_INVENTORY` and `peer_download` follows `P2P_SERVE_BLOCKS`.
The no-key write opt-in is `CLI-opt-in OR environment-opt-in` and defaults
false.

## Constants & validators

- `constants.py` — application info: re-exports `HSYNC_VERSION` +
  `HEADER_CLIENT_NAME`/`HEADER_CLIENT_VERSION` from `hsync-common`, and
  defines `CLIENT_NAME = "hsync-client"` (the `X-Client-Name` REST header
  value built in `main_logic.py`); re-exports the wire content types
  `CONTENT_TYPE_OCTET_STREAM`/`CONTENT_TYPE_JSON` used by
  `p2p_server.py`/`transfer.py`/`delta_transfer.py`/`p2p_delta.py`.
  Bounds + defaults (`constants.py`): stability, reschedule, concurrency, retry,
  mass-delete, bandwidth, resync, and max inbound file size
  (`MAX_INBOUND_SIZE_MB_*`, default 10 GB — absolute anti-bomb cap applied as
  `min(declared, cap)` to downloads and received p2p uploads, wired into
  `CONFIG["MAX_INBOUND_SIZE"]` in bytes), inotify. The free-space reserve is
  the same shape: `MIN_FREE_DISK_SPACE_DEFAULT/_MIN/_MAX` are **bytes**
  (500 MiB / 0 / 100 GiB) and feed `CONFIG["MIN_FREE_DISK_SPACE"]`; the
  `--min-free-disk-space` option takes a size string (`500MB`, `2GB`) that
  `hsync_client/cli/options.py::_parse_size_option` converts with `hsync_common.format.parse_size`
  (`require_unit=True`, so a bare number is rejected; `0` = disabled). The visual
   `ActionLabel` enum comes from `hsync_common.labels`; delta transfer (`constants.py`): `DELTA_ENABLED`,
   `DELTA_MIN_FILE_SIZE` 256 KB, `DELTA_MIN_FILE_SIZE_P2P` 1 MB, `DELTA_TOCTOU_REHASH_THRESHOLD` 10 MB.
   `WORKER_MEMORY_BUDGET_BYTES` (`hsync_client/config/constants.py::WORKER_MEMORY_BUDGET_BYTES`, 8 MiB) — per-worker memory budget for the
   parallel local-file scan/hash pool (`_get_optimal_workers`), combined with the
   cgroup memory limit to cap parallelism inside containers (no effect on bare
   metal, where the memory probe returns `None`).
- `hsync_client/config/constants.py::SERVER_DEFAULT_PORT` — a re-export of
  `hsync-common/hsync_common/constants.py::SERVER_DEFAULT_PORT`: the port `hsync server
  HOSTNAME` uses when the endpoint carries no port (the same default the server binds),
  so the omitted-port form targets a default server install directly. A reverse-proxy
  deployment needs no explicit port either: at startup
  (`hsync_client/config/runtime_resolvers.py::_resolve_server_port`) an address left on the default
  port probes it first and then `SERVER_FALLBACK_PORT` (443,
  `hsync_common/endpoint.py::server_fallback_url`), keeping the first that answers; an
  explicit non-default port is never second-guessed.
- Shared CLI/GUI defaults and their accepted bounds (HTTP timeout, retry/stability
  delays, sync direction, bandwidth bounds, mass-delete guard, free-space/inbound
  limits, max-wait timeout, peer-download caps) live in `hsync-common/hsync_common/defaults.py`;
  `hsync_client.config.constants` re-exports them under its own names, and the desktop
  reads the same values and bounds, so the GUI cannot drift from the engine.
- Range and bucket validation raises `typer.BadParameter` — e.g.
  `resync`/`reconnect_delay` bounds from
  `_validate_shared_options` (`hsync_client/cli/options.py::_validate_shared_options`); bucket naming
  via `_validate_bucket` (`hsync_client/cli/options.py::_validate_bucket`). The p2p-only checks are
  pure functions in `hsync_client/cli/p2p_validation.py`, called in order by the `p2p` subcommand:
  role/election flags (`hsync_client/cli/p2p_validation.py::validate_role_flags`, which returns the
  effective `never_master` — forced for a temporary-share participant), `--no-mdns`
  (`hsync_client/cli/p2p_validation.py::validate_mdns_request`), temporary-share constraints
  (`hsync_client/cli/p2p_validation.py::validate_temporary_share`), rendezvous-server trust and
  transport (`hsync_client/cli/p2p_validation.py::validate_rendezvous_trust`, which returns the
  per-endpoint pin map), `--p2p-trust` (`hsync_client/cli/p2p_validation.py::validate_p2p_trust`)
  and `--group` (`hsync_client/cli/p2p_validation.py::normalize_group`).
- Docs drift guard: `tests/test_docs_option_parity.py` walks every command
  (including the `trust`/`state` groups) and fails when a visible option is
  missing from the man page or from `docs/*.md`, and when a man-page option
  entry names a flag the CLI does not accept.

## UI events (`events.py`)

`EventEmitter` (`hsync_client/telemetry/events.py::EventEmitter`) writes structured `UiEventName` events (from
`hsync_common.protocol.events`) to a desktop-provided fd. `init_emitter` (`hsync_client/telemetry/events.py::init_emitter`),
`get_emitter` (`hsync_client/telemetry/events.py::get_emitter`), `emit_event` (`hsync_client/telemetry/events.py::emit_event`). Consumed by `hsync-desktop`.

Two axes have exactly **one** publisher each, because both keep module state
that a bypassing publisher would desynchronize (the front-end then keeps a state
the engine already left):

| Axis | Publisher | Values |
| ---- | --------- | ------ |
| link state | `set_link_status` (`hsync_client/telemetry/events.py::set_link_status`) | `disconnected`, `connecting`, `connected`, `waiting`, `error` |
| data movement | `begin_activity` / `end_activity` (`hsync_client/telemetry/events.py::begin_activity` / `hsync_client/telemetry/events.py::end_activity`) | `syncing`, `idle` |

`sync()` brackets every cycle with the activity phase (counter-based, so
overlapping cycles — a master serving several devices, a resync joining a running
cycle — publish `syncing` once and `idle` only when the last one ends), and the
link state is published by whoever establishes the link: the remote handshake,
the REST round that proves the data plane, or the p2p master/slave transitions.
`tests/test_events.py` pins the invariant (`status`/`activity` are referenced only
in `events.py`).

> **Domain-critical**: any change to `HSYNC_*` flags / defaults requires a
> synchronized update of the WD OS5 package (`hsync-wd-os5`,
> `packaging/Apkg/start.sh`) — see `AGENTS.md`.
> That launcher maps the web UI autotune fields to the
> binary: `--no-autotune` / `--http-timeout` / `--retry-delay`, and exports
> `HSYNC_TRANSFER_RETRY_MIN_WAIT` / `HSYNC_TRANSFER_RETRY_MAX_WAIT` (no CLI).
> Empty UI values are omitted so autotune/defaults apply. Secrets stay env-only.
> Human guides: `../../docs/configuration.md`, `../../docs/configuration-server.md`, `../../docs/configuration-p2p.md`, `../../docs/usage.md`.
