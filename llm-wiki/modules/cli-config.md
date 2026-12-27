# HSYNC Client — CLI, config & orchestration

How flags/env become the running `CONFIG`, and how `run_sync` drives a session.
`p2p`/`server` build one typed `RunOptions` and pass it as the single argument of `run_sync`.

## Map

| Component | Entry points | Role |
| --- | --- | --- |
| Typer app, subcommands | `hsync_client/cli/app.py::main`, `hsync_client/cli/app.py::p2p`, `hsync_client/cli/app.py::server`, `hsync_client/cli/app.py::run` | no implicit mode; `run` is the console-script entry (SIGTERM → `KeyboardInterrupt`, clean exit on operator stop, closes log sinks in `finally`) |
| Fast display flags | `hsync_client/main.py::main`, `hsync_client/main.py::_answer_display_flag` | answers a *leading* `--version`/`--help-symbols` before importing Typer |
| Options → `RunOptions` | `hsync_client/cli/options.py::_build_run_options`, `hsync_client/cli/run_options.py::RunOptions` | grouped option sub-dataclasses |
| Shared validation | `hsync_client/cli/options.py::_validate_shared_options`, `hsync_client/cli/options.py::_SharedValidationValues` | range/direction/trash checks for both subcommands; field names drive frame extraction |
| p2p-only validation | `hsync_client/cli/p2p_validation.py::validate_role_flags`, `hsync_client/cli/p2p_validation.py::validate_rendezvous_trust` | pure functions, called in order by `p2p` |
| Server URL | `hsync_client/cli/options.py::_build_server_url` | `--server-url` → canonical `https://` URL |
| `state` / `trash` groups | `hsync_client/cli/app.py::state_reset`, `hsync_client/cli/app.py::trash_list` | thin shells over `hsync_client/state/reset.py::reset_folder_state` and `hsync_client/sync/trash.py`; `trash` verbs take no lock and work during a sync, `state reset` takes the folder's `InstanceLock` and refuses while one runs |
| `device` group | `hsync_client/cli/app.py::device_show`, `hsync_client/cli/app.py::device_rename` | the desktop reads and sets the device name through it; `show` never creates the identity |
| Capabilities doc | `hsync_client/cli/app.py::capabilities_json_callback`, `hsync_client/cli/app.py::collect_subcommand_options` | `--capabilities-json` lets the desktop gate UI |
| Startup checks | `hsync_client/cli/startup_checks.py::_check_deletion_risk`, `hsync_client/cli/startup_checks.py::_check_p2p_write_policy`, `hsync_client/cli/startup_checks.py::_check_p2p_keyless_policy` | safety gates before the mode branch |
| Orchestrator | `hsync_client/main_logic.py::run_sync` | thin; phases below |
| Phase helpers | `hsync_client/main_logic.py::_init_runtime`, `hsync_client/config/runtime_resolvers.py::_resolve_endpoints`, `hsync_client/config/runtime_resolvers.py::_resolve_identity`, `hsync_client/config/runtime_resolvers.py::_resolve_secrets`, `hsync_client/config/runtime_resolvers.py::_resolve_autotune`, `hsync_client/config/build.py::_build_config`, `hsync_client/main_logic.py::_finish_startup`, `hsync_client/main_logic.py::_run_remote_mode` | env/secrets/logging → endpoints → identity → secrets → autotune → CONFIG payload → matcher/lock/ready → remote loop |
| Config model | `hsync_client/config/model.py::EnvSettings`, `hsync_client/config/model.py::CONFIG`, `hsync_client/config/model.py::set_config`, `hsync_client/config/model.py::load_env_file` | `EnvSettings` owns every `HSYNC_*` var; modules read `CONFIG` directly (no `get_config`) |
| Constants | `hsync_client/config/constants.py::SERVER_DEFAULT_PORT` | re-exports shared defaults/bounds from `hsync-common/hsync_common/defaults.py` |
| Stdin control | `hsync_client/cli/stdin.py::StdinCommandHandler`, `hsync_client/cli/stdin.py::STOP_COMMAND` | live commands; `STOP` is the desktop's graceful stop on Windows |
| UI events | `hsync_client/telemetry/events.py::EventEmitter`, `hsync_client/telemetry/events.py::set_link_status`, `hsync_client/telemetry/events.py::begin_activity` | structured events to a desktop-provided fd |

## Invariants & gotchas

**Precedence and sources**
- Precedence is CLI > env > (autotune) > default; the `_get_*_value` resolvers in `hsync_client/config/build.py` implement it and tag provenance. `--env-file` is the only dotenv path (`./.env` is never auto-loaded), is loaded before any other validation (a check may read the environment, as the trash-root one does), and only fills `EnvSettings` fields; bucket, path, direction, subcommand, `--prefer-master`, `--server-url` stay CLI-only.
- An invalid `HSYNC_*` value ends every command with one `Error: invalid configuration: …` line and `ExitCode.FATAL`: `hsync_client/cli/app.py::run` formats it with `hsync_client/config/model.py::describe_settings_error`. `EnvSettings` sets `hide_input_in_errors`, because the input of a model-level error is the raw environment with the secrets in plain text.
- Secrets are never plain CLI flags: env (`HSYNC_API_KEY`, `HSYNC_P2P_PASSPHRASE`, `HSYNC_P2P_KEY`) or hidden `--*-fd` options for a parent process. Setting both p2p forms is an error; a passphrase is derived to the group key.
- `--server-url` accepts a full `https://…` URL or bare `HOST[:PORT]`; non-HTTPS is a usage error; there is no `--port`. `server` with no URL from flag, shell env or `--env-file` fails at parse time (`typer.BadParameter`), before banner/logging/`run_sync`.
- Server port: an address left on the default port is probed on it, then on `SERVER_FALLBACK_PORT` (reverse-proxy case); an explicit non-default port is never second-guessed (`hsync_client/config/runtime_resolvers.py::_resolve_server_port`). The probe verifies the certificate (`--ca-cert` or the system CAs) only under the `chain` policy: the others evaluate the pin later, on the chosen port. An unreadable `--ca-cert` ends the run at startup.
- `--once` is the only run-mode knob (`continuous=False`, also feeds p2p `ONE_SHOT`). `--deletion-policy` is the only deletion control (names the outcome; validated before `run_sync`).
- Group names (`--group`, `HSYNC_P2P_GROUP`) use the shared `hsync-common/hsync_common/path_validation.py::is_valid_group_name`, the same rule as the desktop, so an invalid value fails at startup instead of selecting the wrong group.
- Rendezvous endpoints are normalized/parsed in strict mode by the shared `hsync-common/hsync_common/endpoint.py::parse_endpoint_list`; a CLI value replaces the whole env list; channel default port is applied so `a` and `a:443` are one destination (`hsync_client/cli/options.py::_build_rendezvous_servers`). No endpoints → mDNS only; otherwise mDNS **and** one rendezvous per endpoint over one shared `PeerManager`, so the election stays single.
- Free-space/size options take unit strings (`--min-free-disk-space` uses `hsync_client/cli/options.py::_parse_size_option`, bare numbers rejected). Shared defaults and bounds live in `hsync-common`, so desktop and engine cannot drift.

**Startup order and fail-closed rules**
- Trash store inside the synced folder is refused, judged on the *effective* root (`--trash-dir`, env, or a relocated state dir).
- `_check_deletion_risk` only concerns `download-only` into a non-empty folder (bidirectional uploads local-only files; `keep` never deletes); there it prompts, and without a TTY fails fast (exit 1) unless `--allow-deletions` is set.
- `_check_p2p_write_policy`: every write-capable keyless p2p run is denied by default, TTY or not; only `--allow-unauthenticated-writes` / its env twin opts in. `_check_p2p_keyless_policy` fails closed without a TTY.
- Peer capabilities (serve blocks / fetch from peers / publish inventory) are each `role AND CLI AND env`, so a `--no-*` flag is always final (`hsync_client/p2p/peer_roles.py`).
- `run_sync` takes the per-directory `InstanceLock` before the mode branch (refusal → `error(reason="startup")`, exit 1) and emits `ready` only *after* the lock — the desktop treats an exit before `ready` as startup failure.
- Identity: p2p uses the persistent device identity as `CID`; remote mode mints a per-session random one (`hsync-common/hsync_common/ids.py::mint_cid`).
- Device name (`CONFIG["DEVICE_NAME"]`): `hsync_client/runtime/identity.py::resolve_device_name` picks flag/env > `<device dir>/device_name` > host name. Grammar: `hsync-common/hsync_common/device_name.py`. It is sent as `label` and is never an identity or a trust input.
- `_check_server_connectivity` applies the TLS policy of the REST requests (`hsync_client/utils/http.py::get_ssl_verify`): one-shot fails fast on an unreachable server; continuous (default) warns and lets `remote_connect` retry forever (p2p parity).
- The verbose config dump is redacted (`hsync_client/main_logic.py::_safe_config_for_log`): keep secrets masked when adding keys.

**Import/IO hygiene**
- Heavy imports (`build_capabilities`, `legend_lines`) stay *inside* their eager callbacks so `--help`/`--version` pay nothing; pinned by `tests/test_startup_imports.py`.
- `run` closing log sinks releases semaphores `resource_tracker` would report as leaked.

**Events**
- Link state has exactly one publisher (`set_link_status`) and data movement exactly one (`begin_activity`/`end_activity`, counter-based so overlapping cycles publish `syncing` once). Both keep module state; a bypassing publisher desyncs the front-end. Pinned by `tests/test_events.py`.

**Rendezvous dialing** (`hsync_client/p2p/rendezvous/rdv_client.py::RendezvousClient`)
- Extra UDP ports are tried only on a **handshake** failure (blocked-port signal); after a successful handshake a timeout/trust error propagates without re-dial. `auto` transport races QUIC and TLS/TCP; the TCP winner expires after a TTL and a network change clears the memo. Trust is one pin per `(host, port)` shared by both transports, so fallback never re-prompts.

## Cross-repo contracts

- A change to CLI flags, `HSYNC_*` variables or user-facing defaults also updates `hsync-wd-os5` (launcher `packaging/Apkg/start.sh`, web UI, i18n, docs) and the man page `packaging/deb/usr/share/man/man1/hsync.1`. `tests/test_docs_option_parity.py` fails when a visible option is missing from the man page or `docs/*.md`, or the man page names a flag the CLI lacks; `tests/test_cli_option_parity.py` pins the shared/mode-specific split.
- `--json` reports use the shared `hsync-common/hsync_common/protocol/cli_report.py::ResetReport` (and the Restore/Empty reports) so the desktop parses the same classes.
- Capabilities JSON comes from `hsync-common/hsync_common/protocol/capabilities.py::build_capabilities`.

## See also

[sync-core.md](sync-core.md) · [p2p-mode.md](p2p-mode.md) · [remote-mode.md](remote-mode.md) · [autotune.md](autotune.md) · `../../docs/configuration.md` · `../../docs/usage.md`
