# HSYNC Client — Decisions

Ecosystem ADRs are SSOT in `hsync-common` (`hsync-common/docs/internal/adr/`; index in its
`llm-wiki/decisions.md`). This page maps each ADR to the **client code** and records client-only rules.
New cross-repo decisions: add the ADR in `hsync-common` first, then map it here.

## ADR → client code

| ADR | Client implementation |
| --- | --------------------- |
| 0001 server-vs-p2p-modes | `hsync_client/main_logic.py::run_sync` branch; [remote-mode.md](modules/remote-mode.md) vs [p2p-mode.md](modules/p2p-mode.md) |
| 0002 p2p-master-election | `hsync_client/p2p/peers.py::PeerManager._elect_master` → common `elect_master` |
| 0003 tombstone-gossip | `hsync_client/state/tombstones.py::merge_payload`; exchange in `hsync_client/sync/cycle.py::sync` |
| 0004 desktop-subprocess-contract | `hsync_client/telemetry/events.py` emitter; `hsync_client/cli/app.py::capabilities_json_callback` |
| 0005 protocol-versioning | `hsync_client/remote/websocket.py::remote_connect` handshake; REST `X-Protocol-Version` in `hsync_client/utils/http.py`; hard-fail on mismatch |
| 0017 p2p-slave-outbound-event-reliability | `hsync_client/p2p/ws/handlers.py::P2PSlaveFileEventHandler` defer-to-close uploads (`_schedule_create_upload`/`_cancel_create_upload`) + inbound-rename 404 echo cache |
| 0022 causal-vector-clock-conflict-model | `hsync_client/sync/reconcile.py::_compare_files` → `resolve_three_way`; `hsync_client/sync/update.py::_save_conflict_copy`; `hsync_client/sync/arbitration.py::arbitrate_upload` (server mirror: `hsync-server`) |
| 0023 corrected-mtime-tie-break | `hsync_client/net/timesync.py` (probes, `maybe_refresh_clock_offset`); `hsync_client/state/sync_state.py::upload_version_fields` → upload + delta-apply + master arbitration; `_compare_files` |
| 0025 sqlite-external-state-store | `hsync_client/state/backend.py::resolve_bucket_folder`; `HSYNC_STATE_DIR` / `HSYNC_STATE_DB` |
| 0030 p2p-seeder-capacity-advertisement | `hsync_client/p2p/ws/client.py::p2p_websocket_client` handshake; `hsync_client/p2p/inventory.py` `begin_session(serve_slots=…)`; `hsync_client/p2p/sources.py::P2PSourceService` (`acquire_slot`); `hsync_client/utils/http.py::parse_retry_after` |
| 0034 / 0036 rendezvous trust | `hsync_client/trust/rendezvous.py::RendezvousTrustStore`, `hsync_client/trust/prompt.py`, `hsync_client/p2p/rendezvous/rdv_client.py::RendezvousClient` |
| 0039 / 0045 rendezvous side by side, degrade not fail | `hsync_client/p2p/rendezvous/rdv.py::RdvRendezvous._disable_source`, `hsync_client/p2p/rendezvous/hybrid.py::HybridRendezvous.endpoint_published` |
| 0041 serving-side-status-pass-events | `hsync_client/p2p/master_status.py::MasterSyncStatus.run_now`; `hsync_client/p2p/master_channel.py::_MasterChannel` |
| 0044 rename-propagates-as-a-move | `hsync_client/sync/tombstones.py::split_rename_pairs`, `_apply_local_rename`; p2p `hsync_client/p2p/endpoints/mutation.py::_handle_rename`; `sync_state` `move_base`; [sync-core.md](modules/sync-core.md) |
| 0056 sync-trash-causal-restore | `hsync_client/sync/trash.py::TrashStore`, called from `hsync_client/sync/deletions.py::_apply_deletions`; `hsync trash` subcommands; [data-models.md](data-models.md) |
| 0041 applied-sync plan events | `hsync_client/telemetry/plan_events.py::emit_sync_plan` (from `sync` after offline renames, before deletes/transfers) |
| 0062 role-transition-drain | `hsync_client/p2p/master_status.py::MasterSyncStatus.stop`; `hsync_client/p2p/handler.py::_retire_master_channel`; `MASTER_STATUS_STOP_TIMEOUT_S` fails closed |

p2p transport/security rationale (TOFU pinning, p2p-key policy, threat model): `hsync-common/docs/p2p-protocol.md`;
code in `hsync_client/trust/pinning.py` and `hsync_client/net/ssl_utils.py`.

## Client-only rules — identity, state, safety

- **One device identity per installation (Syncthing model)**: p2p mode uses the persistent device ID
  (`hsync_client/runtime/identity.py`, anchored in `HSYNC_DEVICE_DIR`), never a per-session CID; remote mode
  keeps random session CIDs (echo suppression only; the API key is the identity). Two instances on one host
  syncing the same bucket are the *same device* and cannot discover each other — use distinct device dirs.
- **One process per synced directory**: `hsync_client/runtime/identity.py::InstanceLock` refuses a second
  process on the same path (store races). The advisory lock lives outside the bucket, under the
  state dir: `default_locks_dir` must not depend on the session (`$XDG_RUNTIME_DIR` is unset under cron).
- **Sync-state reset lives in the client, never in a front-end**: the DB is client-owned and guarded by
  `InstanceLock`; a GUI cannot see a concurrent CLI/service sync (ADR-0004 forbids importing client
  internals). `hsync_client/state/reset.py::reset_folder_state` deletes rows, not the file. The desktop gates
  its button on `supports_subcommand(doc, "state")` from `--capabilities-json`.
- **No protocol forking**: import versions/constants/models from `hsync_common`; new wire fields land in
  common first.
- **No wall-clock trust for direction** (causal matrix; tombstone dominance proves a stale ancestor, a
  concurrent edit is kept) — details in [data-models.md](data-models.md).
- **Chronological tie-break (ADR-0023)**: concurrent conflicts use the offset-corrected `corrected_mtime`,
  falling back to the deterministic SHA-256 compare when a side lacks it. Offline ⇒ offset 0 ⇒ hash
  fallback; sync never blocks.
- **Mandatory TLS in p2p mode**: HTTPS/WSS only, no plaintext fallback; master identity is a persistent
  pinned cert.
- **Write-policy gate**: non-interactive write-capable p2p sync requires a p2p key
  (`hsync_client/cli/startup_checks.py::_check_p2p_write_policy`).
- **Mass-deletion guard (§12)**: large batches of deletions, incoming and
  outgoing, are held until confirmed (`hsync_client/sync/deletion_guard.py::limit_reason`).
- **Guard abort diagnostics are synchronous**: sinks are `enqueue=True`, so a message logged right before
  `raise SystemExit` can be lost. The deletion-risk guard drains the queue and also echoes through stderr.
  Proof: `tests/test_main_logic_deletion_risk.py::TestCheckDeletionRisk`.
- **Per-path serialization (§14)**: all transfers take `hsync_client/utils/paths.py::path_lock`.
- **A version minted for a path is seeded from its deletion marker** (ADR-0003 delete-vs-recreate; see
  [data-models.md](data-models.md)).
- **Windows is first-class**: permission-only comparisons project onto the owner-write bit
  (`readonly_permissions` → `CONFIG["REMOTE_READONLY_PERMISSIONS"]`); a path over `MAX_PATH` or a
  case-folding collision is skipped with a warning, never aborting the cycle. Console output is forced to
  UTF-8 (`hsync_client/main.py::_force_utf8_streams`).
- **Shared-library imports stay function-local where only a function needs them** (pairing policy in
  `hsync-common/hsync_common/protocol/pairing.py`), so a client process does not import the endpoint parser
  eagerly.
- **PyInstaller × multiprocessing**: `hsync_client/main.py::main` calls `multiprocessing.freeze_support()`
  before importing the CLI. `enqueue=True` makes the stdlib re-exec the frozen binary for the resource
  tracker; without it that child booted the Typer app and died with `No such option: -B`.

## Client-only rules — run modes and failover

- **Continuous is the default in both topologies; `--once` is the single one-shot selector.** The client
  retries an unreachable server forever (`run_sync`'s connectivity gate is non-fatal; `remote_connect` uses
  full-jitter backoff) and p2p rendezvous waits indefinitely by default. In p2p `--once` runs one slave cycle
  and exits; the master stays continuous only while it has live peers. A finite rendezvous window ends a
  one-shot run even if the role resolved to MASTER: with no live peer it exits `ExitCode.P2P_NO_PEER`
  (`hsync-common/hsync_common/exit_codes.py::ExitCode`) instead of serving peer-less. Why: daemons never exit
  on transient loss; schedulers want the one-shot + exit-code contract.
- **Single TLS port for p2p (HTTPS REST + WSS)**: the realtime route is bound atomically with the data plane,
  so readiness implies a live event channel. Proof: `tests/test_p2p_single_port.py`.
- **A retired server role never answers a pooled connection**: seeder and master share the listener; on a
  role change `stop_serving()` makes it refuse (503) while no role is served, and
  `P2PWebSocketServer.stop()` closes control clients. Why: a keep-alive connection from the seeder era was
  served by the retired seeder handler (400 "Invalid seeder query") and failover never resumed. Proof:
  `tests/test_p2p_server_keepalive.py::TestRoleHandover`.
- **A node that lost the election while starting up yields instead of claiming readiness**:
  `_run_as_master` re-checks `peer_manager.is_master()` before advertising `server_ready`. Why:
  `server_ready` out-ranks `prefer_master`, so an unconditional advertisement made the loser the incumbent —
  two servers, no single successor. An already-serving node never re-enters that block. Proof:
  `tests/test_p2p_handler_advanced.py::TestRunAsMaster::test_master_lost_while_starting_up_does_not_advertise_readiness`.
- **Rendezvous elects the local role at start** (`PeerManager.elect()` once per plan): election otherwise ran
  only on peer changes, so a lone `--prefer-master` node never advertised `server_ready` and a joining slave
  waited forever.
- **Failover via periodic staleness sweep**: a crashed master sends no goodbye, so election re-runs on every
  rendezvous wake and slave WS drop (`hsync_client/p2p/peers.py::PeerManager.reconcile_stale_peers`).
  Liveness is the union of independent sources (`hsync_client/p2p/peer_models.py::LivenessSource`:
  heartbeat within `HSYNC_PEER_TIMEOUT` ≥ 2× heartbeat, answered discovery samples, live data-plane channel);
  a source with no information never counts against a peer, and the survivor demotes only an already-stale
  master. The deterministic election alone decides the role.
- **A condition is demoted only on positive evidence, and acted on immediately**: `MASTER_UNREACHABLE_ROUNDS`
  rounds with every tier failing remove the peer's record (no waiting out a minutes-long TTL); a session that
  dies on a healthy link wakes the loop, one that dies immediately keeps the cadence (the wait is the
  re-sync throttle).
- **The client reports the case class; the front-end decides how loud it is**: a path fact (reached through
  the relay) is emitted as a structured case (`p2p_quic`/`direct_unavailable`) rendered as a notice; "no
  network" has its own source (`network`/`offline`) — two causes, two remedies, never one sentence.

## Client-only rules — rendezvous and discovery

- **Rendezvous trust**: the `rdv/1` node is authenticated pre-write; the policy is the shared SSOT
  (`hsync-common/hsync_common/protocol/tls_trust.py`, `hsync-common/hsync_common/protocol/pairing.py`),
  mirrored by Android through the `p2p-rendezvous-trust-scenarios` fixture. Default `ask`: prompt once on a
  terminal (like `ssh`), fail closed without one; non-interactive acceptance is `accept-new`. Pins are one per
  `(host, port)` (bracketed `[IPv6]:port` keys), shared by both transports; `--ca-cert` is refused in
  `hsync p2p`. Store: `hsync_client/trust/rendezvous.py::RendezvousTrustStore`, built on the same
  `JsonStore` base as `PinStore` (extracted on second use).
- **A rendezvous source failure degrades rendezvous, never fails the run** (ADR-0039/0045): an untrusted node
  disables that source (`RdvRendezvous._disable_source`: lease loop stops, node never contacted again,
  structured warning `rendezvous_untrusted`); mDNS keeps the group discoverable. No fatal rendezvous error
  or `ExitCode.FATAL` path. An unreachable node is retried at the `rdv/1` cadence with a warning. Readiness
  follows sources that can still carry traffic, so a disabled source never delays mastership. The desktop
  pre-flight mirrors it: unreachable discovery ⇒ warning; unreachable sync server ⇒ cancel (server mode has
  no alternative).
- **Lease cadence has its own budget** (`RENDEZVOUS_REFRESH_INTERVAL`, distinct from the mDNS heartbeat):
  the node's per-source budgets admit every cadence in range, so it is a freshness choice. A refused `query`
  arms a `retry_after` backoff instead of spending the burst; the start-up burst is jittered so clients
  behind one public address do not sample in lockstep. `wait_for_rendezvous` is event-based and never polls.
  The variable is **not** in the WD OS5 web config surface.
- **A slow lease round is not a dead node, and the lease stays off a persistent connection**: the reply
  budget (`hsync_client/config/constants.py::RDV_REPLY_TIMEOUT_S`) outlasts QUIC loss recovery; early
  failures only log, runs of them back off with jitter
  (`hsync_client/p2p/rendezvous/rdv.py::RdvRendezvous._record_lease_failure`). A persistent session was
  rejected: the node drops idle connections and `rdv/1` has no lease keep-alive, and it would not fix the
  real failure (reply queued behind a saturating upload). Proof:
  `tests/test_p2p_rendezvous_rdv.py::TestLeaseFailurePolicy`.
- **Multi-port dial fallback**: extra ports of the *same* rendezvous
  (`hsync_client/p2p/rendezvous/rdv_client.py::RendezvousClient._with_connection`, `_candidate_ports`) are
  tried last-working-first and **only on a connection-phase failure** (the blocked-port signal is the
  client's egress firewall, not the node). A reply timeout or trust/protocol error never re-dials (no
  duplicate frame). With `auto` transport the client races QUIC/UDP and TLS/TCP with the RFC 8305 stagger
  (`_race`); the winner is memoized per endpoint (TLS/TCP winner expires so QUIC regains priority; a network
  change calls `reset_transport_memo`). Trust is one pin per `(host, port)`, so fallback never re-prompts.
- **Several discovery servers are leased and merged client-side, not replicated**: each endpoint has its own
  lease and trust state; samples merge in `PeerManager` by CID. The node is a RAM-only routing table (the spec
  forbids sharding); plain failover would re-create the partition it hides. Residual limit, stated: clients
  with disjoint reachable sets cannot meet without node federation.
- **One naming rule for destinations, ports and bind addresses**: `--server-url` is a URL (may carry a proxy
  path); `--rendezvous-server` endpoints are scheme-less `HOST[:PORT]`; extra dial ports are
  `HSYNC_RENDEZVOUS_SERVER_EXTRA_PORTS`; bind addresses are `--listen-*`. A port travels inside the endpoint it
  belongs to (no bare `--port`), and `HSYNC_RENDEZVOUS_*` never names two objects (peer wait is
  `HSYNC_PEER_RENDEZVOUS_TIMEOUT`).
- **One log line per lease cycle**: aioquic's per-frame INFO lines are pinned to WARNING in `setup_logging`
  and demoted to DEBUG at `hsync_client/telemetry/logger.py::InterceptHandler.emit`; `_lease_loop` emits one
  INFO summary per successful cycle.

## Client-only rules — candidates, transports, NAT

- **Candidates are typed `CandidateEndpoint` records, not `(host, port)` pairs**
  (`hsync_client/net/nat.py::CandidateEndpoint`): dedup is on `(proto, host, port)`
  (`hsync_client/p2p/peer_models.py::_endpoints_union`), so one address over two protocols is two dial paths;
  `hsync_client/p2p/peers.py::dial_candidates` orders them and synthesizes a `tcp` candidate for a
  single-address source. Why: a proto-blind pair cannot express TCP dial + UDP/QUIC punch at one host:port.
- **The direct tier publishes its own `udp` candidate from one process-wide socket**
  (`hsync_client/p2p/transport/udp.py::P2pUdpSocket`): its public endpoint is learned by a bounded STUN probe
  (`hsync_client/net/stun.py::binding_request`; codec shared in `hsync-common/hsync_common/stun.py`,
  transaction id verified). A silent node just leaves the tier unpublished — a probe never delays or fails
  publication. The socket is bound once and kept because the punch dials from the same socket; a network
  change clears the observation.
- **The tunnel is a transport-agnostic core; a transport is only an `open_stream`**
  (`hsync_client/p2p/transport/tunnel.py::TunnelSession`, `LoopbackTunnel`): loopback listener, substream
  framing, keepalive and the serving-side bridge live there; the rendezvous relay
  (`hsync_client/p2p/transport/relay_transport.py`, `hsync_client/p2p/transport/relay.py`) keeps only its own
  parts. A direct path plugs into the same endpoint/framing/repair loop instead of a second multiplexer.
- **Direct tier = QUIC on the peer's punched socket**: the master serves `hsync-p2p/1` on the data socket
  (which also answers STUN and bursts punch probes); the slave handshakes from it within
  `P2P_QUIC_PUNCH_WINDOW_S`. The slave refuses a non-matching fingerprint **after the handshake, before any
  application byte** (`hsync_client/p2p/transport/direct.py::DirectPinMismatch`); HTTPS/WSS inside the tunnel
  stays the security boundary.
- **Three tiers, tried sequentially; the data socket has exactly one owner**
  (`hsync_client/p2p/handler.py::_connect_to_master`: tcp probe → udp punch → relay). Sequential because a
  parallel race would spend the punch window on every reconnect even when TCP wins. Only `tcp` candidates are
  probed (`hsync_client/p2p/transport/master_connect.py::_select_master_endpoint`) and only `udp` ones dialed
  (`_direct_master_endpoint`); `_peer_from_wire` keeps every candidate. Socket rule: the endpoint serving or
  dialing the published port adopts it (`take_socket`), no other binds while owned, and `released` fires only
  when it closes — else a role/network change advertises a port nothing answers on. `--no-p2p-quic` publishes
  no udp candidate and leaves TCP/relay untouched. Tunneled paths hold the peer as liveness
  (`PeerManager.mark_direct_tunnel`).
- **UPnP mapping is opt-in, best-effort, observable, periodically re-checked**: no IGD / CGNAT / refusal never
  ends the run (the node stays slave-only on its LAN candidate). Failures publish structured warnings
  (`upnp_no_gateway` = quiet transient fact; `upnp_refused` = logged at WARNING too, naming the port);
  success clears them. While an external endpoint is advertised
  `hsync_client/p2p/rendezvous/rdv.py::RdvRendezvous._verify_upnp_mapping` re-checks every
  `UPNP_VERIFY_INTERVAL_S` (`AddPortMapping` is idempotent, so verify also repairs a router reboot; a lost
  mapping withdraws the dead candidate). The timer is armed from publication, never process start, because
  each probe is a blocking SSDP exchange.
- **IPv6 on the LAN**: the listener binds dual-stack and advertises A+AAAA only for families actually bound
  (`hsync_client/p2p/endpoints/transport.py::_create_listener_socket`; the rendezvous re-registers when the set
  changes). IPv6 link-local is never advertised (no portable scope). IPv4-mapped sources are normalized at
  request ingress (`hsync-common/hsync_common/net.py::normalize_peer_ip`). The relay attach pins the first
  resolved candidate that completes TLS+ALPN, deliberately without `AI_ADDRCONFIG` (it rejects loopback-only
  hosts). The wire contract is unchanged.

## Client-only rules — events, sync semantics, clock

- **Metadata-only events are routed by event class**: watchdog 7 reports chmod/touch as
  `FileAttribEvent`/`DirAttribEvent`; `hsync_client/sync/watcher.py::_INOTIFY_EVENT_FILTER` keeps them and
  every file handler routes `on_attrib` to `on_modified`, so a library upgrade cannot silently drop them.
- **The master watcher propagates a plain `touch`**: Linux `utime` fires only `IN_ATTRIB`, so
  `hsync_client/sync/file_event_handler.py::BaseFileEventHandler._process_permission_only` tracks mtime with
  mode and dispatches when the hash is unchanged (guarded against a mid-write `IN_MODIFY` burst). Without it
  touch converged only client→master.
- **A metadata-only touch mints a causal version, even with no measured clock**: an untrusted clock makes
  `corrected_mtime = 0` everywhere, so the touching side self-records with `touch=True`
  (`note_local_edit`; caller `hsync_client/p2p/ws/handlers.py::P2PMasterFileEventHandler._publish_modified`) and a
  peer adopts by dominance. Both call sites share `hsync_client/sync/reconcile.py::_metadata_only_decision`;
  with a trusted clock and incomparable versions the tie follows `adopt_on_tie` (realtime adopts the peer,
  reconcile keeps and pushes local). Last resort is the advertised raw mtime
  (`hsync_client/sync/paths.py::_remote_metadata_wins`, greater wins, no ping-pong; clamped by
  `hsync-common/hsync_common/clock.py::clamp_incoming_raw_mtime`). The local claim is the live on-disk corrected
  mtime, never the stored snapshot (it can be stale).
- **HTTP 429 is transient, never a permanent skip**: master download and upload raise
  `hsync_client/runtime/errors.py::RateLimitedError`, retried honouring `Retry-After` within the per-file
  `max_wait` (`hsync_client/runtime/retry.py::_RetryAfterWait`); a peer 429 defers the source like a 503.
- **A refusal naming `Retry-After` is a deferral, not a failed attempt**
  (`hsync_client/runtime/retry.py::_StopAfterFailures`, within `TRANSFER_BUSY_BUDGET_S`): counting them let a
  3-writer burst exhaust a file's attempts in seconds. Slave structural requests (dir create, delete, rename)
  share the policy.
- **The serving node is the group clock basis, and NTP is opt-in.** The tie-break offset is measured against
  the authority's `/api/v1/time`: the sync server in server mode, the elected master in p2p. Both answer
  `hsync-common/hsync_common/models/time.py::TimeSyncReply` naming what anchors their own clock
  (`hsync_client/net/timesync.py::serving_time_reply`). A slave adopts a master's `local` basis only when
  the clocks agree within `CORRECTED_MTIME_TIE_BREAK_BOUND_SECONDS`, else it records no trust and warns
  `clock_mismatch`. The store's rank rule (`hsync-common/hsync_common/clock.py::ClockOffsetStore.record_measured`)
  keeps the group on one basis: a late SNTP result never demotes the master; a master that stops vouching
  revokes only its own grant. The probe carries `REQUEST_HEADERS` because a p2p master authenticates **every**
  GET (unauthenticated probe ⇒ 401, coarse anchor never refined). `HSYNC_NTP_HOSTS` is an opt-in override
  (`hsync_client/net/timesync.py::ntp_configured`), not a public-pool default. A master with no anchor installs
  `ClockSource.LOCAL` (`maybe_refresh_clock_offset`, every activation and maintenance tick); expired offsets
  are re-probed for every role so a long-lived process never silently degrades to the hash fallback.
  `_PROBE_RETRY_SECONDS` is measured on `time.monotonic()` (host uptime), so the `_NEVER_PROBED` sentinel keeps
  a freshly booted host's first cycle due immediately.

## Client-only rules — build, packaging, release

- **Packaging lock-step**: any `HSYNC_*` flag/default change updates `hsync-wd-os5` (`packaging/Apkg`) and the
  man page (see `AGENTS.md`).
- **Host-uid container builds**: containerized steps drop to the host `uid:gid` so `build/`/`dist/` stay
  caller-owned (root-owned output breaks the next native build's cleanup). The `deb-all` `dpkg-deb` step stays
  **root** (so the `.deb`'s `/usr`, `/etc` are `root:root`) and `chown`s the stage and `.deb` back afterwards
  (`compile.sh`, `build_deb_all`).
- **Container builds install the `build` group by exclusion** (`poetry install --no-root --without dev`):
  under Poetry 2.x `--only` is exhaustive and ignores a co-present `--with`, so `--only main --with build`
  exits 0 with no PyInstaller. Guarded by `tests/test_compile_script.py`.
- **Tag-driven release** (`.github/workflows/release.yml`): a `vX.Y.Z` tag gates on lint+test, builds native
  binaries on per-OS runners (PyInstaller cannot cross-compile) plus Linux `deb-all`/`rpm-all`, and publishes
  with `SHA256SUMS`. macOS binaries are unsigned (`xattr` workaround in `docs/getting-started-binary.md`).
- **PyPI is a separate workflow** (`.github/workflows/publish-pypi.yml`): verifies in a clean venv that the
  wheel installs from PyPI (published metadata pins `hsync-common==X`; the path override never reaches it),
  publishes via Trusted Publishing (no stored token), aborts on tag/version mismatch. Separate so neither
  pipeline can block the other.
- **Fixed-name `latest` aliases**: the release job copies each asset to a version-less name so docs link
  `releases/latest/download/<name>`; guarded by `tests/test_compile_script.py` (docs ↔ workflow).
- **`install.sh --version latest`** follows the `releases/latest` redirect (no GitHub API, no rate limit;
  drafts/pre-releases excluded), validates the `vX.Y.Z` tag, then proceeds as for a pinned version.
- **RPM**: `rpm`/`rpm-all` build from the same onedir payload and `packaging/deb/` assets as the `.deb`
  (`packaging/rpm/`); `_semver_to_rpm` shares the Debian `-`→`~` mapping; an RPM erase keeps data and the
  `_hsync` user.
- **Windows**: Inno Setup installer (`packaging/windows/hsync-client.iss`), per-user (no admin), edits the
  user `PATH`; the portable `.zip` is the no-install alternative. `compile.sh` is OS-aware (`.venv/Scripts`,
  no `--strip`).
- **Raspberry Pi (`rpi`)** cross-builds via Docker + qemu with the shared onefile flags
  (`_onefile_pyi_flags`, so host and container builds cannot drift). Build inputs are pinned: the
  `qemu-user-static` binfmt image by digest (it runs `--privileged`), a SHA256-verified `rustup-init` (never
  piping `sh.rustup.rs`), and the official multi-arch `python:3.14.11-bookworm` base (keeps CPython compilation
  out of qemu emulation, where qemu-aarch64 7.2.0 segfaulted).
- **A frozen bundle is verified at build time, not trusted**: lazy/platform-selected imports (e.g. `ifaddr`
  picks `_posix`/`_win32` at import) are invisible to `hsync --version`, so `compile.sh` `verify_frozen_bundle`
  inspects the artifact with `pyi-archive_viewer` against `BUNDLE_REQUIRED_MODULES`; the list is guarded by
  `tests/test_compile_script.py`.
