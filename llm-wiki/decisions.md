# HSYNC Client — Decisions

Ecosystem ADRs are SSOT in `hsync-common`
([decisions index](https://github.com/albertsdk/hsync-common/blob/main/llm-wiki/decisions.md) →
`hsync-common/docs/internal/adr/`). This page maps each ADR to the **client code** that
implements it, plus client-only operational rules.

## ADR → client code

| ADR | Client implementation |
| --- | --------------------- |
| [0001 server-vs-p2p-modes](https://github.com/albertsdk/hsync-common/blob/main/docs/internal/adr/0001-server-vs-p2p-modes.md) | `run_sync` branch (`hsync_client/main_logic.py::run_sync`); remote stack ([remote-mode.md](modules/remote-mode.md)) vs P2P stack ([p2p-mode.md](modules/p2p-mode.md)) |
| [0002 p2p-master-election](https://github.com/albertsdk/hsync-common/blob/main/docs/internal/adr/0002-p2p-master-election.md) | `PeerManager._elect_master` (`hsync_client/p2p/peers.py::PeerManager._elect_master`) → calls common `elect_master` |
| [0003 tombstone-gossip](https://github.com/albertsdk/hsync-common/blob/main/docs/internal/adr/0003-tombstone-gossip.md) | `tombstones.py` per-peer store + `merge_payload`; exchange in `hsync_client/sync/cycle.py::sync` |
| [0004 desktop-subprocess-contract](https://github.com/albertsdk/hsync-common/blob/main/docs/internal/adr/0004-desktop-subprocess-contract.md) | `events.py` (`EventEmitter`), `--capabilities-json` (`hsync_client/cli/app.py::capabilities_json_callback`) |
| [0005 protocol-versioning](https://github.com/albertsdk/hsync-common/blob/main/docs/internal/adr/0005-protocol-versioning.md) | WS handshake (`hsync_client/remote/websocket.py::remote_connect`); REST `X-Protocol-Version` (`utils/http.py`) — hard-fail on mismatch |
| [0017 p2p-slave-outbound-event-reliability](https://github.com/albertsdk/hsync-common/blob/main/docs/internal/adr/0017-p2p-slave-outbound-event-reliability.md) | `P2PSlaveFileEventHandler` defer-to-close uploads (`_schedule_create_upload`/`_cancel_create_upload`) + `record_inbound_rename`/`is_inbound_rename_echo` 404 echo cache ([p2p-mode.md](modules/p2p-mode.md)) |
| [0022 causal-vector-clock-conflict-model](https://github.com/albertsdk/hsync-common/blob/main/docs/internal/adr/0022-causal-vector-clock-conflict-model.md) | `_compare_files` (`hsync_client/sync/reconcile.py::_compare_files`) resolves via `resolve_three_way` with vclocks; `_save_conflict_copy` (`hsync_client/sync/update.py::_save_conflict_copy`) on `conflict_download`; upload arbitration mirrored in `arbitration.py` (client) / `hsync_server.arbitration` (server). |
| [0023 corrected-mtime-tie-break](https://github.com/albertsdk/hsync-common/blob/main/docs/internal/adr/0023-corrected-mtime-tie-break.md) | `timesync.py` (server RTT probe in `main_logic.py`, master local basis via `maybe_refresh_clock_offset`, slave authority probe per cycle, background NTP multi-host probe via `start_ntp_clock_offset_probe`; `HSYNC_NTP_HOSTS` CSV with `host[:port]` entries); `sync_state._corrected_mtime_of`/`upload_version_fields` 3-tuple (`hsync_client/state/sync_state.py::_corrected_mtime_of`/`hsync_client/state/sync_state.py::upload_version_fields`) feeds `corrected_mtime` to upload + delta-apply (`hsync_client/state/sync_state.py::resolve_upload_version_fields`) and to the mirror master arbitration (`hsync_client/sync/arbitration.py::arbitrate_upload`, `hsync_client/p2p/server.py::P2PServer`); `_compare_files` passes corrected mtimes to `resolve_three_way` (`hsync_client/sync/reconcile.py::_compare_files`). |
| [0025 sqlite-external-state-store](https://github.com/albertsdk/hsync-common/blob/main/docs/internal/adr/0025-sqlite-external-state-store.md) | `state_backend.resolve_bucket_folder`; `sync_state.py` / `tombstones.py` (folder UUID + per-folder DB under the device dir); `HSYNC_STATE_DIR` / `HSYNC_STATE_DB` |
| [0030 p2p-seeder-capacity-advertisement](https://github.com/albertsdk/hsync-common/blob/main/docs/internal/adr/0030-p2p-seeder-capacity-advertisement.md) | Seeder advertisement (`p2p_websocket.py` `p2p_websocket_client` handshake), master session storage (`p2p_inventory.py` `begin_session(serve_slots=…)`/`session_serve_slots`), candidate echo (`p2p_sources.py` `P2PSourceService`), requester admission + busy-as-scheduling (`p2p_sources.py` `acquire_slot`/`release_slot`, `transfer.py` `_parse_retry_after`), seeder `Retry-After` (`p2p_server.py`) |
| [0041 serving-side-status-pass-events](https://github.com/albertsdk/hsync-common/blob/main/docs/internal/adr/0041-serving-side-status-pass-events.md) | `MasterSyncStatus.run_now` brackets every classification pass with `comparison_start`/`comparison_end`; `_MasterChannel` dispatches the front-end's `PREVIEW`/`SYNC` to it ([p2p-mode.md](modules/p2p-mode.md)) |
| [0044 rename-propagates-as-a-move](https://github.com/albertsdk/hsync-common/blob/main/docs/internal/adr/0044-rename-propagates-as-a-move.md) | `split_rename_pairs` + `_apply_local_rename` / `_apply_remote_rename` (`sync.py`), `rename_file_remote`/`wire_relpath` (`transfer.py`), p2p master `_handle_rename` (`p2p_server.py`), `move_base`/`version_info_for_path` (`sync_state.py`), preview pairing (`preview.py`) ([sync-core.md](modules/sync-core.md)) |
| [0056 sync-trash-causal-restore](https://github.com/albertsdk/hsync-common/blob/main/docs/internal/adr/0056-sync-trash-causal-restore.md) | `hsync_client/sync/trash.py` (`TrashStore.move`/`restore`/`prune`, called from `hsync_client/sync/deletions.py::_apply_deletions`), `hsync trash list\|restore\|empty`, `TrashEntry` in `hsync_common/models/trash.py` ([data-models.md](data-models.md#trashpy-sync-trash), [sync-core.md](modules/sync-core.md)) |
| [0061 applied-sync-plan-events](https://github.com/albertsdk/hsync-common/blob/main/docs/internal/adr/0061-applied-sync-plan-events.md) | `hsync_client/telemetry/plan_events.py::emit_sync_plan` called by `hsync_client/sync/cycle.py::sync` after offline renames and before deletes/transfers; `::emit_file_verdict` is the shared row payload ([sync-core.md](modules/sync-core.md)) |
| [0062 role-transition-drain](https://github.com/albertsdk/hsync-common/blob/main/docs/internal/adr/0062-role-transition-drain.md) | `MasterSyncStatus.stop(timeout)` reports the drain; `_MasterChannel.retire` and `p2p_handler._retire_master_channel` gate the requester role; `MASTER_STATUS_STOP_TIMEOUT_S` fails closed ([p2p-mode.md](modules/p2p-mode.md)) |

p2p transport/security rationale (TOFU pinning, p2p-key policy, threat model) is
in [`p2p-protocol.md`](https://github.com/albertsdk/hsync-common/blob/main/docs/p2p-protocol.md) and maps to
`pinning.py` + `ssl_utils.py` ([p2p-mode.md](modules/p2p-mode.md)).

## Client-only operational rules
- **Sync-state reset lives in the client, never in a front-end**: the per-folder
  DB is client-owned and guarded by the per-directory `InstanceLock`
  (`hsync_client/runtime/identity.py::InstanceLock`), so `hsync state reset`
  (`hsync_client/state/reset.py::reset_folder_state`) acquires the lock and refuses while any
  hsync process syncs the same folder. A GUI cannot see a concurrent CLI/service
  sync (ADR 0004 forbids importing client internals) and would reset state a live
  process keeps writing. The reset deletes **rows** (`StateDb.reset_folder` in
  `hsync-common`, one transaction) rather than the file, keeps the
  `folders`/`buckets` rows, and never writes a `.hsyncfolder` marker.
  `--quarantine` renames a corrupt DB aside. Wire/capabilities: the `state`
  subcommand appears automatically in `--capabilities-json` (introspected), so
  the desktop gates its button on `supports_subcommand(doc, "state")`.
- **Rendezvous multi-port dial fallback**: `HSYNC_RENDEZVOUS_SERVER_EXTRA_PORTS`
  (`hsync_client/config/model.py::get_rendezvous_server_extra_ports`) adds extra ports for the **same** rendezvous;
  `RendezvousClient._with_connection` (`rdv_client.py`) is the selector; the port
  order lives in `_candidate_ports` and the memo/race in `_dial_transport_ports`
  (fixed transport) / `_dial_auto` (`auto`), which dial the last working port
  first (then the primary and extras) and fall back **only on a connection-phase
  failure** — the blocked-port signal: the "port problem" is the **client's egress
  firewall**, not the node (decision 57 in `hsync-rendezvous`), so a blocked primary
  is paid once, not on every exchange. A reply timeout or a trust/protocol error is
  a real exchange failure and never re-dials (no duplicate frame is sent).
  With `--rendezvous-transport auto` (the default), the client races QUIC/UDP
  (preferred) and TLS/TCP per endpoint with the RFC 8305 stagger
  (`hsync_client/p2p/rendezvous/rdv_client.py::_race`), the first handshake with the right ALPN wins and the
  loser is closed before any frame; `quic`/`tcp` use one transport only. The
  winner is memoized per endpoint (`RDV_TCP_FALLBACK_TTL_S` expires a TLS/TCP
  winner so QUIC regains priority on a recovered UDP path) and a network change
  clears it (`reset_transport_memo`). Trust stays a single pin per `(host, port)`
  — one identity shared by both transports — so the fallback never re-prompts;
  the `rdv/1` wire is unchanged.
- **Continuous/daemon mode is the default in both topologies**: the client
  runs indefinitely, retries an unreachable server forever (`run_sync`
  connectivity gate is non-fatal in continuous mode; `remote_connect`
  (`remote_websocket.py`) loops forever with full-jitter exponential
  backoff), and p2p rendezvous waits indefinitely by default
  (`RENDEZVOUS_TIMEOUT_DEFAULT = 0`).
  Continuous is the default and `--once` is the single
  one-shot selector in both topologies (in p2p mode it runs one slave sync
  cycle and exits; the master role stays continuous **while it has live
  peers**). The finite rendezvous window ends a one-shot run even when the
  local role was resolved as MASTER at rendezvous start: with no live peer the
  rendezvous loop exits with `ExitCode.P2P_NO_PEER` (5)
  (`hsync-common/hsync_common/exit_codes.py::ExitCode`, re-exported by
  `hsync_client/cli/exitcodes.py`) instead of serving as a peer-less master, so a
  scheduled `--once` run always terminates unless `--rendezvous-timeout 0`
  explicitly waits forever. Rationale: sync
  daemons (Syncthing, Nextcloud/Dropbox clients) never exit on a transient
  connectivity loss; schedulers want the explicit one-shot + exit-code
  contract.

- **A retired server role never answers a pooled connection (role handover)**:
  the slave seeder and the master share the client's single listener, so on a
  role change `stop_serving()` retires the role — the listener refuses any
  request (503) while no role is served and the publish gate closes — while
  `P2PWebSocketServer.stop()` closes the live control-plane clients. Rationale: a
  keep-alive connection established while the process was a seeder survives the
  handover and would otherwise be served by the retired seeder handler — a
  master download (`filename`+`cid`, no `sha256`) was rejected as an "Invalid
  seeder query" (400) and failover never resumed sync.
  Regression: `tests/test_p2p_server_keepalive.py::TestRoleHandover` (unit) and
  `tests/test_bb_p2p_advanced.py::TestMasterFailover::test_master_death_reelects_successor` (black-box).

- **A node that lost the election while starting up yields instead of claiming
  readiness**: `_run_as_master` advertises `server_ready` only after
  re-checking `peer_manager.is_master()`; if a peer won during the startup
  window (typically a `--prefer-master` peer that joined after this node
  self-elected but before its watcher/WebSocket server were up) it returns
  early and the outer loop's yield path retires the role and revokes the
  incumbency. Rationale: `server_ready` out-ranks `prefer_master` in the shared
  election, so an unconditional advertisement made the loser the incumbent
  again — two nodes served the same bucket, and a later crash-failover could
  never converge on a single successor because the survivor had never stopped
  serving (and the double server broke the "exactly one successor" invariant).
  A node that is *already* serving never re-enters that block, so the
  "incumbent keeps the role" rule is unchanged.
  Regression:
  `tests/test_p2p_handler_advanced.py::TestRunAsMaster::test_master_lost_while_starting_up_does_not_advertise_readiness` (unit) and
  `tests/test_bb_p2p_advanced.py::TestMasterFailover::test_quiescent_slaves_failover_to_one_successor` (black-box).

- **The P2P transport is a single TLS port (HTTPS REST + WSS)**: the master runs
  one `aiohttp` listener (`P2PServer`) with a bounded executor for the blocking
  data plane, and the WSS control plane is the canonical
  `/api/v1/buckets/{bucket}/events/{cid}` route on the same port. The realtime
  channel is therefore bound atomically with the data plane, so a master never
  advertises readiness without a live event channel. Regression:
  `tests/test_p2p_single_port.py`.

- **A slow lease round is not a dead node, and the lease is not kept on a
  persistent connection**: the reply budget
  (`hsync_client/config/constants.py::RDV_REPLY_TIMEOUT_S`) outlasts the transport's own
  loss recovery (the QUIC PTO ladder; the node's 30 s idle reaper is the cap), the
  first failures only log, and a run of them backs off with jitter
  (`hsync_client/p2p/rendezvous/rdv.py::RdvRendezvous._record_lease_failure`).
  Reusing one connection for the lease was rejected: the node drops idle
  connections after `RDV_IDLE_TIMEOUT` and `rdv/1` has no keep-alive frame for
  lease sessions (only the relay control stream does), so a persistent session
  would need a protocol addition — and it would not fix the observed failure,
  which is the *reply* queueing behind a saturating upload, not the handshake.
  Regression: `tests/test_p2p_rendezvous_rdv.py::TestLeaseFailurePolicy` and
  `tests/test_rdv_client.py::TestReplyBudget`.

- **Guard abort diagnostics are synchronous**: the loguru sinks are
  `enqueue=True`, so a message written immediately before `raise SystemExit`
  can be lost (the queue drains after the process/stream teardown marks the
  sink closed). The deletion-risk guard therefore drains the queue first
  (`hsync_client/telemetry/logger.py::flush_logs`, as it aborts before the run's own
  `finally`) *and* echoes its full diagnostic through the synchronous stderr
  channel, the same channel the CLI uses for other fatal errors. Regression:
  `tests/test_main_logic_deletion_risk.py::TestCheckDeletionRisk` (both abort
  paths drain) and
  `tests/test_bb_p2p_security.py::TestP2PDeletionRiskGuard::test_download_only_without_yes_aborts_in_noninteractive`.

- **One device identity per installation (Syncthing model)**: p2p mode identifies
  with the persistent device ID from `identity.py` (anchored in
  `HSYNC_DEVICE_DIR`), never a per-session random CID; remote mode keeps random
  session CIDs (echo suppression only — the API key is the identity there).
  Consequence: two instances on one host syncing the same bucket are the *same
  device* and cannot discover each other — distinct devices need distinct
  `HSYNC_DEVICE_DIR`s.
- **One process per synced directory**: `InstanceLock` (`identity.py`) refuses a
  second process on the same local path (store races otherwise); the advisory
  lock (`_filelock.py`: `flock` on POSIX, `msvcrt` byte range on Windows) lives
  outside the bucket and can never go stale.
- **No protocol forking**: never redefine versions/constants/models locally;
  import from `hsync_common.*`. New wire fields land in common first.
- **No wall-clock trust for direction**: reconciliation uses the causal
  vector-clock matrix (`resolve_three_way`, `sync_state.py`), not mtimes, to
  pick direction / detect conflict. Deletion resurrection is causal too: a
  tombstone whose clock **dominates** the local clock is proof the local copy
  is a stale ancestor (ADR-0003); a concurrent local edit is an intentional
  re-creation and is kept. The wall clock is never consulted.
- **Chronological tie-break on true divergence (ADR-0023)**: a concurrent
  conflict is decided by the offset-corrected `corrected_mtime` advertised
  with the version metadata, with the deterministic SHA-256 fallback when a
  side lacks the field. Offline (no NTP answer) ⇒ offset 0 ⇒ hash fallback;
  sync never blocks.
- **Mandatory TLS in p2p mode**: HTTPS/WSS only; no plaintext fallback
  (`ssl_utils.py`). Master identity is a persistent pinned cert.
- **Write-policy gate**: non-interactive write-capable p2p sync requires a p2p key
  (`_check_p2p_write_policy`, `hsync_client/cli/startup_checks.py::_check_p2p_write_policy`).
- **Mass-deletion guard (§12)**: bulk deletes pause the cycle
  (`_mass_deletion_blocked`, `hsync_client/sync/deletions.py::_mass_deletion_blocked`) unless explicitly allowed.
- **Per-path serialization (§14)**: all transfers take `utils.path_lock`
  (`hsync_client/utils/paths.py::path_lock`) to avoid concurrent writes to the same file.
- **Failover via periodic staleness sweep**: a hard-crashed master sends no
  mDNS goodbye and no further announce, so election is also re-run on every
  rendezvous wake and on a slave WebSocket drop
  (`PeerManager.reconcile_stale_peers`, `hsync_client/p2p/peers.py::PeerManager.reconcile_stale_peers`), which demotes a
  peer no source holds any more. Liveness is the union of independent sources,
  each in its own unit (`hsync_client/p2p/peer_models.py::LivenessSource`): a heartbeat announce
  within `HSYNC_PEER_TIMEOUT` (≥ 2× `HSYNC_HEARTBEAT_INTERVAL`, enforced in
  `config.EnvSettings`, so a single missed announce never flaps a live peer), a
  discovery server's **answered samples** within `RENDEZVOUS_MISSED_SAMPLES`, or a
  live data-plane channel (WebSocket, relay tunnel). A source with no information
  about a peer never counts against it, so a refused or unanswered query cannot
  expire one; the survivor only demotes a master whose record is already stale,
  so a local-link blip never splits the group. The deterministic election alone
  decides the role.
- **Packaging lock-step**: any `HSYNC_*` flag/default change requires the
  synchronized update of the WD OS5 package, which lives in the
  `hsync-wd-os5` repository (`packaging/Apkg`; see `AGENTS.md`).
- **Host-uid container builds**: containerized build steps drop to the host
  `uid:gid` so artifacts under `build/`/`dist/` stay caller-owned — otherwise
  root-owned output breaks the `rm -rf build` cleanup of a later native build
  (`cleanup_temp_files`). Covers `deb-all`'s in-container
  PyInstaller (`compile.sh::build_deb_all`, with `HOME=/tmp` for the poetry/PyInstaller
  caches). The `deb-all` `dpkg-deb` step stays **root** (so the `.deb`'s
  internal `/usr`,`/etc` are owned `root:root`) and instead `chown`s the
  host-mounted stage + produced `.deb` back to the caller afterwards
  (`compile.sh::build_deb_all`); the archive's captured ownership is unaffected.
- **Container builds install the `build` group by exclusion**: `deb-all`/`rpi`
  use `poetry install --no-root --without dev`, which keeps the `build` group
  (PyInstaller) — correct as written, and now protected by
  `tests/test_compile_script.py`. Switching to an `--only` list is a silent trap
  under Poetry 2.x (2.3.2, pinned in the builder image): `--only` is exhaustive
  and a co-present `--with` is ignored, so `--only main --with build` exits 0
  while installing no PyInstaller. That form silently broke `rpi`/`deb-all` in
  hsync-rendezvous, hsync-server and hsync-desktop.
- **Tag-driven release** (`.github/workflows/release.yml`): pushing a `vX.Y.Z`
  tag gates on lint+test, then builds native binaries on per-OS matrix runners
  (`linux-amd64`, `linux-arm64`, `darwin-amd64`, `darwin-arm64`, `windows-amd64`
  — PyInstaller cannot cross-compile) plus the Linux-only
  `deb-all`/`rpm-all` packages, and publishes them with
  `SHA256SUMS` to the GitHub Release. macOS
  binaries are unsigned (documented `xattr` workaround in `docs/getting-started-binary.md`).
- **PyPI package** (`.github/workflows/publish-pypi.yml`): a workflow separate
  from the binary pipeline runs `poetry build`, verifies in a clean virtualenv
  that the wheel installs from PyPI and answers `hsync --version` (the published
  metadata pins the released `hsync-common==X`; the
  `[tool.poetry.dependencies]` path override never reaches it), then publishes
  with Trusted Publishing (OIDC, `environment: pypi`, no stored token).
  `workflow_dispatch` offers a `testpypi` dry run, and a tag/version mismatch
  aborts before building. Keeping the two pipelines separate means a PyPI
  problem cannot block the binary release, and vice versa.
- **Fixed-name `latest` aliases**: the `release` job copies each versioned asset
  to a stable name (`hsync-client-linux-amd64.tar.gz`, `hsync-client-amd64.deb`,
  `hsync-client-x86_64.rpm`, `hsync-client-windows-amd64-setup.exe`, …) so the
  docs link `releases/latest/download/<name>` without a version (`RELEASES.md`
  §5.8); pinned URLs keep the version. Guarded by
  `tests/test_compile_script.py` (docs ↔ workflow consistency).
- **`install.sh --version latest`**: the installer resolves the latest stable
  release by following the `github.com/<repo>/releases/latest` redirect with
  `curl -fsSIL -w %{url_effective}` (no GitHub API, no rate limit; drafts and
  pre-releases are excluded by GitHub), validates the `vX.Y.Z` tag, then proceeds
  exactly as for a pinned version (`install.sh`, `resolve_latest_version`).
  User docs point at `releases/latest/download/install.sh` so the rendezvous
  needs no version either.
- **RPM packaging (`rpm`/`rpm-all`)**: `compile.sh --target rpm` (host, needs
  `rpmbuild`) and `rpm-all` (Docker: x86_64 + aarch64,
  `packaging/rpm/Dockerfile.builder` on Rocky Linux 9) build a `.rpm` from the
  same onedir payload as the `.deb`, reusing `packaging/deb/` (man page, unit,
  conffile) via `packaging/rpm/` (`.spec`). `_semver_to_rpm` shares the Debian
  `-`→`~` mapping (RPM ≥ 4.10 also sorts `~` before everything), and `rpmbuild`
  runs with an absolute `_topdir` plus a writable `_dbpath`. An RPM erase keeps
  the data and the `_hsync` user (there is no `purge` equivalent).
- **Windows installer (Inno Setup)**: `packaging/windows/hsync-client.iss`, built
  in CI on `windows-latest` (`choco install innosetup imagemagick`;
  `packaging/windows/hsync.png` — the shared HSYNC app icon, 256x256, downscaled
  from `branding/hsync-app-icon.png` — is converted to a multi-size `.ico`).
  Per-user install (no admin) under
  `%LOCALAPPDATA%\Programs\HSYNC`; appends `{app}` to the user `PATH` and removes
  it on uninstall. The portable `.zip` remains the no-install alternative.
- **Windows-portable `compile.sh`**: PyInstaller path is OS-aware
  (`.venv/Scripts` vs `.venv/bin`, `compile.sh`) and `--strip` is omitted on
  Windows (`STRIP_FLAG`, `compile.sh::STRIP_FLAG`) since binutils is unavailable there.
- **Raspberry Pi target (`rpi`)**: `compile.sh --target rpi` cross-builds the
  onefile executable for Raspberry Pi OS 32-bit (armhf/armv7) and 64-bit
  (arm64/aarch64) via Docker + qemu, reusing `packaging/deb/Dockerfile.builder`
  as the cross-build image (Python 3.12 + Poetry + the armhf Rust/OpenSSL
  toolchain), and writing `dist/rpi/<arch>/hsync`. The onefile PyInstaller flags
  are shared between the host build and the container build through
  `_onefile_pyi_flags` (`compile.sh::_onefile_pyi_flags`) so the two cannot drift. The
  cross-build images pin their build inputs: the `qemu-user-static` binfmt image
  is referenced by digest (it runs `--privileged`) and the Rust toolchain is
  installed from a SHA256-verified, version-pinned `rustup-init` instead of
  piping the remote `https://sh.rustup.rs` script to a shell. The builder base
  is the official multi-arch `python:3.12-bookworm` image (prebuilt CPython
  built `--enable-shared`) rather than a CPython build from source: this keeps
  the CPython build out of qemu-user emulation, where the host's
  `qemu-aarch64` 7.2.0 crashed (`cc1` SIGSEGV) compiling `Modules/readline`.
- **PyInstaller × multiprocessing (`freeze_support`)**: `main.main`
  (`hsync_client/main.py::main`) calls `multiprocessing.freeze_support()` before importing the
  CLI. The loguru sinks use `enqueue=True` (`hsync_client/telemetry/logger.py::setup_logging`), which makes
  the stdlib start a `multiprocessing` helper (the resource tracker) by
  re-executing `sys.executable` — the frozen `hsync` — with the interpreter flags
  plus `-c 'from multiprocessing.resource_tracker import main; …'`. Without the
  `freeze_support()` call that child booted the Typer app and died with
  `No such option: -B` on stderr (confusing, and the tracker never ran);
  PyInstaller's `pyi_rth_multiprocessing` runtime hook needs this call to divert
  the helper. Outside a frozen build it is a no-op, so dev/`python -m` runs are
  unaffected.

> New decisions affecting multiple repos: add the ADR in `hsync-common` first,
> then map it here.

- **Rendezvous TLS trust (ADR-0034, `hsync-common`)**: the `rdv/1` node is
  authenticated pre-write. `RendezvousClient` gained `fingerprints`/`tofu`
  (replacing the unusable `ca_cert`); the pin/TOFU decision is the shared
  `hsync_common.protocol.pairing` SSOT (`parse_fingerprint`/`fingerprint_matches`/
  `FingerprintMismatch`). `rendezvous_trust.py` is a `{host:port} → current` TOFU
  store (keys are the bracketed `[IPv6]:port` composite from
  `hsync_common.endpoint.format_authority`) sharing the `_trust_store.JsonStore` lock/atomicity base with
  `pinning.PinStore` (extracted on its second use — Rule of Three). A mismatch
  stops the rendezvous source (`RendezvousFingerprintMismatch`, lease loop stops and
  the source is disabled while mDNS keeps running, ADR-0045); `--ca-cert` is
  refused in `hsync p2p`.

- **rdv/1 lease cadence has its own budget**: the `rdv/1` plan uses
  `RENDEZVOUS_REFRESH_INTERVAL` (`hsync_client.config.constants`, default `30`, spec
  `rdv-1.md`: "client refresh every 30 s"; env `HSYNC_RENDEZVOUS_SERVER_REFRESH_INTERVAL`,
  range 1–300) to drive the lease loop's register/refresh/query, distinct from the
  mDNS `HEARTBEAT_INTERVAL` (5 s). `RdvRendezvous.wait_for_rendezvous` is
  event-based (`PeerManager.wait_for_change`, like mDNS) and never polls `query`
  itself; a refused `query` arms a `retry_after` backoff. Rationale: the node's
  per-source budgets (§Auth of `protocol-spec/rdv-1.md`, stated with the sizing
  rules they derive from) admit every cadence in this range, so the cadence is a
  freshness choice rather than a rate-limit constraint; the value stays at the
  spec's 30 s refresh, and a refusal still arms a `retry_after` backoff instead of
  spending the burst. The start-up burst is jittered by
  `RENDEZVOUS_QUERY_BURST_JITTER_S` so the clients behind one public address do
  not sample in lockstep.
  `HSYNC_RENDEZVOUS_SERVER_REFRESH_INTERVAL` is documented in
  `docs/configuration-p2p.md` and the man page; it is **not** part of the WD OS5
  web config surface in `hsync-wd-os5` (which never exposed the heartbeat).

- **A rendezvous source failure degrades rendezvous, it never fails the run**: with
  a rendezvous configured, mDNS and the rendezvous channel run side by side
  (ADR-0039). A rendezvous that cannot confirm the node's identity disables **that
  source** (`hsync_client/p2p/rendezvous/rdv.py::RdvRendezvous._disable_source`,
  `source_disabled()`): the lease loop stops, the node is never contacted again
  (not even for the departure frame) and a structured warning
  (`source=WarningSource.rendezvous`, `reason=WarningReason.rendezvous_untrusted`) is
  published; the mDNS source keeps the group discoverable, so the run continues —
  there is no fatal rendezvous error and no `ExitCode.FATAL` path for it
  (ADR-0045). An *unreachable* node is retried at the `rdv/1` cadence with a
  warning (`reason=WarningReason.rendezvous_unreachable`). Readiness
  (`hsync_client/p2p/rendezvous/hybrid.py::HybridRendezvous.endpoint_published`)
  follows the sources that can still carry traffic, so a disabled source never
  delays mastership. The desktop pre-flight mirrors the rule: an unreachable
  discovery servers produces a warning and the run proceeds on the local network,
  while an unreachable/refused sync server still cancels the start (server mode
  has no alternative). See `hsync-rendezvous/docs/faq.md` and `docs/faq-p2p.md` for
  the operator/client recovery steps (stable `--identity`,
  `--rendezvous-server-fingerprint`, clearing the pin).

- **One log line per rdv/1 lease cycle**: aioquic's per-frame QUIC/TLS INFO
  records (`Retrying with token`, `Negotiated protocol version`, `ALPN
  negotiated protocol`, `Connection close sent`) are pinned to WARNING in
  `logger.setup_logging` (DEBUG with `--debug`), and
  `hsync_client/telemetry/logger.py::InterceptHandler.emit` demotes them to **DEBUG** at the
  bridge so that, under `--debug`, they never read as client `INFO` (only
  `WARNING`/`ERROR` keep their level); `_lease_loop` emits a single INFO summary
  per successful cycle (`Rendezvous <host>:<port>: <action> ok (N peer(s))`).
  Rationale: four library lines per exchange, repeated every cycle, drowned the
  client's own output without adding actionable information; the library detail
  stays available with `--debug`, presented as DEBUG.

- **SSH-like rendezvous trust (ADR-0035)**: the default policy is `ask` — on a
  terminal the client prints the unknown rendezvous fingerprint and confirms it
  once (like `ssh`), remembering it in `rendezvous_server_known_hosts.json`; without a
  terminal it fails closed. The policy is the shared SSOT
  `hsync_common.protocol.tls_trust` (`TrustPolicy` + `evaluate_tls_trust`),
  consumed by `RendezvousClient` (`policy`/`prompt` fields; `RendezvousNotTrusted`
  disables the rendezvous source in the lease loop, like a pin mismatch, while the
  run continues on the remaining sources) and mirrored by the Android client
  via the `p2p-rendezvous-trust-scenarios` fixture. `--rendezvous-server-trust
  {ask,accept-new,strict}` and `HSYNC_RENDEZVOUS_SERVER_TRUST` select the policy;
  `--rendezvous-server-tofu` maps to `accept-new`, `--rendezvous-server-fingerprint` to `strict` and
  `--insecure` to `none`. The store (`rendezvous_server_known_hosts.json`) keeps
  `{current, updated_at, first_seen, source}` and is managed with
  `hsync trust rendezvous-server {list,show,add,remove,fingerprint}` (`fingerprint` reads a
  node's certificate without trusting it). The prompt is built by
  `hsync_client/trust/prompt.py` and only prompts on a terminal under policy
  `ask`; non-interactive acceptance is expressed with `accept-new` (TOFU).

- **Rendezvous elects the local role at start**: each plan calls
  `PeerManager.elect()` (`p2p_peers.py`) once when rendezvous starts. The election
  previously ran only on peer add/remove, a local readiness change and the stale
  sweep, so a node with **no peers yet** never resolved its role: a lone
  `--prefer-master` node (the documented single-device master,
  `docs/getting-started-p2p.md`) never advertised `server_ready`, and a joining
  slave looped on "Waiting for master … to start server" forever. Evaluating the
  local candidate up front makes a lone eligible node claim mastership
  immediately, so the slave discovers the ready master and connects.

- **The master watcher propagates a plain ``touch`` (inotify)**: on Linux a
  ``utime`` fires only ``IN_ATTRIB`` (no close), so the base
  ``_process_permission_only`` (used by the P2P master and the server-mode client,
  while the P2P slave has its own handler) now tracks the mtime alongside the mode
  and dispatches ``_on_metadata_changed`` when the content hash is unchanged,
  guarded so a mid-write ``IN_MODIFY`` burst is not mistaken for a touch. Without
  it the master never detected an mtime-only edit and never broadcast it, so a
  ``touch`` propagated only client→master (the slave's
  ``_propagate_metadata_change``): the two directions are now symmetric
  (``touch`` on either side converges the other's mtime without transferring
  bytes).

- **A metadata-only ``touch`` mints a causal version, even with no measured
  clock**: an untrusted clock (ADR-0054) makes every replica advertise
  ``corrected_mtime = 0``, so ``mtime_diverges`` cannot see a content-identical
  change and the corrected-time pass cannot order it. The touching side therefore
  self-records with ``touch=True`` (``sync_state.note_local_edit``; caller
  ``p2p_websocket._publish_modified`` for a ``metadata edit``), advancing its
  vector clock so a peer adopts
  the touch by dominance in ``sync.update_file`` / ``sync._actions_from_remote``.
  Both call sites share one comparator, ``sync._metadata_only_decision``
  (divergence test, direction override, corrected tie, raw fallback); with a
  trusted clock and a non-comparable version the tie follows ``adopt_on_tie``
  (the realtime event adopts the peer, the reconcile keeps and pushes local).
  When two content-identical claims are not causally comparable the advertised
  *raw* mtime is the deterministic last resort (``sync._remote_metadata_wins``:
  the greater value wins, so both replicas agree without ping-pong), clamped via
  ``hsync_common.clock::clamp_incoming_raw_mtime``. The local
  claim compared is the live on-disk corrected mtime
  (``sync_state._corrected_mtime_of``), never the stored snapshot, which can be
  stale (using it dropped server-mode touches into the degraded raw path).

- **One naming rule for destinations, ports and bind addresses**: the sync-server
  endpoint is `--server-url`/`HSYNC_SERVER_URL` (a URL: it may carry a
  reverse-proxy path), the discovery servers are the repeatable
  `--rendezvous-server`/`HSYNC_RENDEZVOUS_SERVER_ENDPOINTS` (scheme-less
  `HOST[:PORT]` endpoints, because the `rdv/1` endpoint grammar is scheme-less on
  both transports), extra
  dial ports of those same endpoints are `HSYNC_RENDEZVOUS_SERVER_EXTRA_PORTS`,
  and bind addresses are `--listen-*`. No flag is a bare `--port` any more: a
  port always travels inside the endpoint it belongs to, so the same word can no
  longer mean "port I dial" and "port I bind". Renaming the client's
  rendezvous-server surface also freed the `HSYNC_RENDEZVOUS_*` prefix: the
  peer-rendezvous wait is `HSYNC_PEER_RENDEZVOUS_TIMEOUT`, so `HSYNC_RENDEZVOUS_*`
  never describes two different objects.
- **Several discovery servers are leased and merged client-side, not replicated**:
  every configured endpoint gets its own lease (register/refresh/query) and its
  own trust state, and the samples merge in the shared `PeerManager` by CID. A
  node stays a single RAM-only routing table (the `rdv/1` spec forbids state
  sharding), so redundancy is a client property and no peer data crosses nodes.
  A plain failover would have re-created the partition it tries to hide: with
  two live nodes, a client pinned to one would never see the other's devices.
  The residual limit is stated instead of hidden: clients whose reachable sets
  are disjoint (asymmetric egress filtering) still cannot meet, and closing that
  needs node-to-node federation, which the wire protocol does not have.
- **Inbound mutations are scheduled, never awaited by the receive loop**: every
  accepted remote frame goes to the connection's `InboundEventQueue`
  (`hsync_client/sync/inbound_queue.py::InboundEventQueue`), which keeps the per-path
  order (`event_path_keys`, `hsync_client/sync/event_dispatch.py::event_path_keys`, a
  rename occupying both its source and destination), runs the mutations under
  `MAX_CONCURRENT_TRANSFERS`, bounds the outstanding backlog
  (`INBOUND_MAX_PENDING_EVENTS_DEFAULT`) and drains before the reconnect's full
  sync. Awaiting a transfer inside the loop would make one large file the latency
  of every event behind it — an instant delete included — and the retry ladder of
  a failed download would hold the whole stream. Ordering is per path on purpose:
  distinct paths are independent, so the causal matrix and `periodic_resync` own
  what a burst can still lose.
- **Metadata-only events are routed by event class, not by assumption**: watchdog
  7 reports `IN_ATTRIB` (chmod/touch) as `FileAttribEvent`/`DirAttribEvent`
  instead of a `modified` event. The client keeps those classes in
  `_INOTIFY_EVENT_FILTER` and every file handler routes `on_attrib` to its
  existing `on_modified` logic, so the metadata classification has a single
  implementation on every platform and a library upgrade cannot silently drop
  chmod/touch again (it used to converge only at the periodic RESYNC).
- **HTTP 429 is transient, never a permanent skip**: the server's rate limit and
  the peer's admission bucket both answer 429, and a bare 4xx policy dropped the
  file until the next cycle. The master download and the upload now raise
  `RateLimitedError` (a `ServerError`), retried with the server's `Retry-After`
  honoured inside the per-file `max_wait` bound (`retry._RetryAfterWait`); a peer
  429 defers the source like a 503.
- **A refusal naming a `Retry-After` is a deferral, not a failed attempt**: the
  master's admission refusals (per-host in-flight share 503, rate 429) carry
  `Retry-After`, and the transfer retry policy (`retry._StopAfterFailures`) waits
  without spending an attempt, within `TRANSFER_BUSY_BUDGET_S`. Counting them let
  a 3-writer burst exhaust a file's 3 attempts in seconds, and the file then
  waited for the next cycle (minutes). Slave structural requests (dir create,
  delete, rename) share the same policy.
- **Display-only flags are answered before the CLI framework is imported**: the
  Desktop polls ``--version`` and ``--capabilities-json`` at startup, so `main`
  (`hsync_client/main.py::_answer_display_flag`) prints the version or the
  symbol legend and exits before importing `hsync_client.cli.app`. Only a leading
  flag is intercepted, so Typer keeps owning every other invocation; the import
  surface is pinned by `tests/test_startup_imports.py`.
- **A version minted for a path is seeded from that path's deletion marker**:
  a path re-created after a deletion keeps the marker but loses its stored
  version, so minting from an empty clock made the fresh version a causal
  ancestor of the marker and every peer holding the marker deleted the new file
  on both sides. `sync_state._mint_clock` now merges the marker clock before
  ticking, and the p2p master clears its own marker only after the broadcast
  resolved the version — the ADR-0003 delete-vs-recreate rule.
- **Shared-library imports stay function-local where only a function needs
  them**: `hsync_common/protocol/__init__.py` and
  (`hsync_common/protocol/pairing.py::parse_fingerprint` /
  `hsync_common/protocol/pairing.py::endpoint_pin_key` /
  `hsync_common/protocol/pairing.py::parse_pin_map`) no longer pull
  `json`/`endpoint`/`hashing` at import time, so importing the pairing policy
  does not drag the endpoint parser into every client process.
- **Windows is a first-class target, not a degraded one**: the local filesystem
  layer maps the two things POSIX and NTFS disagree on instead of failing —
  permission-only comparisons project onto the owner-write bit
  (`readonly_permissions`, advertised by the lossy host and consumed as
  `CONFIG["REMOTE_READONLY_PERMISSIONS"]`), and a path the Windows API refuses
  (over `MAX_PATH`) or a name that collides when case is folded is skipped with a
  warning rather than aborting the cycle. Local state keys are separator- and
  normalization-independent (`hsync_common/models/_util.py::_strip_prefix_components`),
  so an install that recorded Windows paths keys the same state as one that
  recorded POSIX paths.
- **IPv6 on the LAN**: `get_local_addresses`
  (`hsync_client/net/utils.py::get_local_addresses`, backed by `ifaddr`, now a
  direct dependency already transitively locked via `zeroconf`) enumerates IPv4
  and IPv6; the data-plane listener binds dual-stack (`hsync_client/p2p/endpoints/transport.py::_create_listener_socket`,
  `::` with `dualstack_ipv6=True`, IPv4 fallback) and advertises A+AAAA only for
  the families it actually bound (`_bound_families`, reported through
  `update_server_ready`/`update_endpoint_ready`; the rendezvous re-`register`s when
  the set changes). IPv6 link-local is never advertised (no portable scope);
  ULA/global are. IPv4-mapped sources (`::ffff:a.b.c.d`) are normalized at the
  request ingress (`hsync-common/hsync_common/net.py::normalize_peer_ip`) so the peer records and the
  leave/ownership checks see one form. The relay attach tries the resolved
  candidates in order and pins the first that completes TLS+ALPN
  (`rdv_client.py::RendezvousClient.resolved_relay_ips`), deliberately without
  `AI_ADDRCONFIG` (it would reject loopback-only hosts/tests; candidate iteration
  is the fallback). Console output is forced to UTF-8
  (`main.py::_force_utf8_streams`) for redirected Windows jobs. The wire contract
  is unchanged: the endpoint grammar already accepts IPv6 and the Android/desktop
  mirrors already parse it.
- **A frozen bundle is verified at build time, not trusted.** A module whose
  import is lazy or platform-selected cannot be proven by a `--version` run
  (`hsync --version` never reaches the p2p path), so `compile.sh::verify_frozen_bundle`
  inspects the artifact with `pyi-archive_viewer` against
  `compile.sh::BUNDLE_REQUIRED_MODULES` after every PyInstaller build — the
  host-native onefile (which is also executed once) and the two onedir builds
  used by `deb`/`rpm` (module check only: their arch may be foreign). The
  motivating case is `ifaddr`, which picks `_posix`/`_win32` from `os.name` at
  import. The list is guarded by `tests/test_compile_script.py`, which also
  asserts every declared module still resolves in the build environment.
- **The serving node is the group clock basis, and NTP is opt-in.** The offset
  used by the chronological tie-break (ADR-0023/0055) is measured against the
  current authority's `/api/v1/time`: the sync server in server mode, the
  elected **master** in p2p. Both answer one shared body
  (`hsync_common/models/time.py::TimeSyncReply`) naming what anchors *their own*
  clock: the server says `server`, a master says `local` (its own clock is the
  basis) or `ntp`/`rendezvous` (with that measurement's root distance and age),
  or `null` when it has no basis (`hsync_client/p2p/endpoints/auxiliary.py::_AuxEndpointsMixin._handle_time` →
  `timesync.py::serving_time_reply`). A slave measures the round trip and adopts
  the reply with source `MASTER`; a `local` basis is adopted only when the two
  clocks agree within `CORRECTED_MTIME_TIE_BREAK_BOUND_SECONDS`, otherwise the
  slave records no trust and reports `clock_mismatch` instead of mixing a second
  clock into the group. The store's rank rule
  (`hsync_common/clock.py::ClockOffsetStore.record_measured`:
  `local` < `rendezvous` < `ntp` < `master` < `server`) keeps the whole group on
  one clock basis — a late SNTP result can never demote the master, and a master
  that stops vouching revokes only its own grant (`ClockOffsetStore.revoke`).
  The probe carries the client's `REQUEST_HEADERS` (the p2p key in Direct mode,
  the API key in server mode): the central server's endpoint is public, but a
  p2p master authenticates **every** GET (`hsync_client/p2p/endpoints/endpoints.py::P2PEndpointMixin.do_GET` →
  `_check_auth`), so an unauthenticated probe is answered 401 and the coarse
  rendezvous anchor is never refined. An operator who needs a specific source
  configures it on the serving node/anchor. `HSYNC_NTP_HOSTS` is an **opt-in**
  deployment override (`timesync.py::ntp_configured`), not a silent public-pool
  default; the rendezvous `ack.server_time` is the coarse fallback. A master with
  no external anchor installs `ClockSource.LOCAL` through
  `timesync.py::maybe_refresh_clock_offset`, from every master activation and
  maintenance tick; a clock step re-establishes it. An expired measured offset is
  re-probed for every role (`sync()` for the server and a slave, the maintenance
  tick for the serving master), and a p2p slave re-verifies the master at every
  cycle, so a long-lived process never silently degrades to the SHA-256
  fallback. Losing the basis raises a standing structured warning
  (`events.emit_warning`, `WarningSource.clock`, `WarningReason.clock_unanchored`)
  and a local mismatch raises `WarningReason.clock_mismatch`; both are retracted
  by `emit_warning_cleared("clock")` on recovery. The retry floor
  (`timesync.py::_PROBE_RETRY_SECONDS`) only spaces server/NTP retries after a
  real attempt — it is measured on `time.monotonic()`, i.e. the host uptime, so
  the "never probed" sentinel (`timesync.py::_NEVER_PROBED`) keeps the first
  cycle of a freshly booted host due immediately.
- **UPnP port mapping is best-effort, observable, and periodically re-checked.**
  The mapping is opt-in (`--map-data-port` / `HSYNC_MAP_DATA_PORT`) and a router
  without UPnP/IGD, a CGNAT, or a refusal must never end the run: the node keeps
  its LAN candidate and stays slave-only. A failed mapping publishes a structured
  warning (`source=WarningSource.upnp`, `RdvRendezvous._warn_upnp_unavailable`)
  whose `reason` separates `upnp_no_gateway` (the network has no IGD, so there is
  nothing to forward: a fact published as `transient`, which the front-end renders
  as a quiet notice) from `upnp_refused` (the IGD declined the mapping, and the
  message names the port to forward); the refusal is logged at WARNING as well,
  because a run without a front-end has no event channel and the port is what the
  operator must forward, while the no-gateway fact stays at debug level
  (`hsync_client/net/upnp.py::UpnpMapper.map_port`); a confirmed mapping clears it
  (`emit_warning_cleared`). While a master advertises
  an external endpoint the lease loop re-checks the mapping every
  `UPNP_VERIFY_INTERVAL_S`
  (`RdvRendezvous._verify_upnp_mapping`): `AddPortMapping` is idempotent, so
  `UpnpMapper.verify` both detects a router reboot (which drops every mapping) and
  repairs it, rediscovering the gateway when the cached IGD no longer answers. A
  lost mapping withdraws the dead external candidate and warns again. The re-check
  is armed from the publication, never from process start, so a failed mapping is
  not re-probed on every lease tick (each probe is a blocking SSDP exchange).
- **A peer's advertised candidates are typed `CandidateEndpoint` records, not
  bare `(host, port)` pairs.** `Peer.endpoints`, `PeerSnapshot.endpoints` and
  `Peer.endpoints_by_source` hold `tuple[CandidateEndpoint, ...]`, the same
  dataclass the register frame's `endpoints[]` is built from
  (`hsync_client/net/nat.py::CandidateEndpoint`, `proto`/`host`/`port`).
  The per-source union de-duplicates on `(proto, host, port)`
  (`hsync_client/p2p/peer_models.py::_endpoints_union`), so the same address over
  two protocols is two dial paths instead of one collision, and
  `hsync_client/p2p/peers.py::dial_candidates` orders typed candidates and
  synthesizes a `tcp` candidate for the primary pair when a source knows only
  one address. A `proto`-blind pair model cannot express the direct data plane
  (TCP dial path + UDP/QUIC punch candidate at the same host:port) without
  silently dropping one of them, and every consumer — the mDNS listener, the
  rendezvous `RdvPeer` mapping, the endpoint guard signature, the source-address
  match — would have to re-derive the protocol it is looking at.

- **A candidate is a dial path, and the direct tier publishes its own `udp`
  candidate.** The client holds one process-wide UDP socket
  (`hsync_client/p2p/transport/udp.py::P2pUdpSocket`, port `P_udp`) whose public endpoint it
  learns from the node with a STUN binding exchange
  (`hsync_client/net/stun.py::binding_request` /
  `hsync-common/hsync_common/stun.py::parse_binding_response`,
  transaction id verified), and publishes it first in the register list, followed
  by the `tcp` observed and UPnP endpoints and the LAN candidates of both
  protocols. The probe is bounded (`STUN_TIMEOUT_S` × `STUN_RETRIES`) and a silent
  node simply leaves the `udp` tier unpublished: the candidate list is an
  advertisement, so a probe must never delay or fail the publication. The port is
  bound once and kept, because the punch will dial from the same socket — a port
  learned through one socket and advertised from another would be a mapping
  nobody can reach — and a network change clears the observation so the next
  publication measures the new router.
- **The tunnel is a transport-agnostic core, and a transport is only an
  `open_stream`.** `hsync_client/p2p/transport/tunnel.py` owns everything the data plane
  needs from a tunnel — the loopback listener (`LoopbackTunnel`), the substream
  framing (`encode_substream`/`read_substream`, kind + stream id + length the
  transport never inspects), the in-band keepalive, the serving-side bridge
  (`bridge_stream_to_local`, lazy local dial, CLOSE back on refusal, a closed id
  never re-opened) — and `TunnelSession` is the whole contract a transport must
  satisfy: `open_stream()` returns one paired duplex stream, `close()` releases
  it. The rendezvous relay keeps only what is genuinely its own
- **The direct tier is a QUIC tunnel on the peer's own punched socket, and the
  STUN wire codec is shared.** The data socket (`P2pUdpSocket`, dual-stack, one
  per process) is bound and STUNed once, published as the `udp` candidate, and
  then *adopted* by whichever role needs it: the master serves `hsync-p2p/1` QUIC
  on it, the slave handshakes from it — the published mapping names that port, so
  no other socket can stand in. The master's listener answers STUN on the same
  socket (a peer must learn its own mapping before it can punch) and bursts
  state-free probes at a peer's candidate to open its NAT; the dialer spends one
  handshake attempt inside `P2P_QUIC_PUNCH_WINDOW_S`, relying on aioquic's own
  Initial retransmissions as the spray, so a path that opens late still
  completes. Authentication is unchanged: the master presents the device
  certificate and the slave refuses a fingerprint that does not match its pin
  **after the handshake, before any application byte** (`DirectPinMismatch`), and
  the HTTPS/WSS layer inside the tunnel remains the data plane's security
  boundary. The RFC 5389 encoder moved to `hsync_common/stun.py` because both
  repositories need it (node responder, client probe, master answer) — one wire
  rule, two implementations of *policy* only (the node's request-size bound and
  per-source budget, the client's probe budget).

  (`hsync_client/p2p/transport/relay_transport.py`: QUIC/TLS-TCP session, `relay_connect`
  probe, refusal codes; `hsync_client/p2p/transport/relay.py`: pairing policy, the
  `relay_ping` control stream, trust). A direct data plane over its own punched
  socket therefore plugs into the same loopback endpoint, the same framing and
  the same repair loop instead of duplicating a second multiplexer, and the
  relay's behaviour is unchanged by construction: the moved code is the same
  code, covered by the same tests plus the new core tests.
- **The data plane tries three tiers, and the data socket has exactly one owner.**
  `_connect_to_master` probes the peer's `tcp` candidates, then punches the `udp`
  one through the process data socket (`_direct_master_endpoint`), then asks the
  node to relay. A tunneled path (direct or relay) is dialed as a loopback
  endpoint, keeps the master's address on screen, and holds the peer as
  data-plane liveness (`PeerManager.mark_direct_tunnel`). The socket rule is what
  keeps the punched path truthful: `P2pUdpSocket` publishes a port, the endpoint
  that serves or dials it adopts that very socket (`take_socket`), the manager
  refuses to bind another while it is owned, and the owner reports back
  (`released`) only when the socket closes — at which point the lease loop
  publishes the next role's socket. Without that handshake a role change or a
  network change would advertise a port nothing answers on. The tier is
  switchable (`--p2p-quic/--no-p2p-quic`, `HSYNC_P2P_QUIC`): off publishes no udp
  candidate, runs no probe and attempts no direct path, leaving TCP and relay
  untouched.

- **The tiers are tried sequentially, and only a tcp candidate is probed.** A
  parallel TCP-probe/direct-punch race would spend the punch window even when the
  TCP path wins, on every reconnect, against a peer that is usually on a LAN in
  this deployment; the sequential order (cheapest and most likely first) keeps
  the steady state quiet and is revisited only with measurements. The proto split
  is symmetric on the receiving side: `_peer_from_wire` feeds **every** candidate
  (a udp-only peer is a valid direct-tier target), `_select_master_endpoint`
  probes only `tcp` ones and `_direct_master_endpoint` dials only `udp` ones, so
  no probe or dial is ever spent on a port that cannot answer it.

- **A condition is demoted only on positive evidence, and acted on immediately.**
  Expiry (previous section) answers "no source holds it any more". This rule adds
  the other side: a peer that announces but answers no transport is gone, so
  `MASTER_UNREACHABLE_ROUNDS` consecutive rounds in which every tier failed
  remove its record and let the election pick a live device, instead of waiting
  out a discovery TTL measured in minutes. Symmetrically a session that dies on
  a healthy link wakes the rendezvous loop instead of waiting a heartbeat, while
  a session that dies immediately keeps the cadence: that wait is the throttle
  against a re-sync loop, not politeness. Both act on what is known, never on
  the clock alone.

- **The client reports the case class; the front-end decides how loud it is.** A
  fact about the path a session took (the devices are reached through the data
  relay) is not a problem: it is permanent for a group behind carrier-grade NAT
  and needs no action, so the client emits the structured case
  (`p2p_quic`/`direct_unavailable`) and the desktop renders it as an auto-hiding
  *notice*. The same layering gives "this host has no network" its own source
  (`network`/`offline`) instead of reusing "no primary device found": two causes
  with two remedies must never share one sentence.
