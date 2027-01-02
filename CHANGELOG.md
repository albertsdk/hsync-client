# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added

- UI event `sync_failed` when a sync cycle cannot finish; `sync_complete` reports `guard_tripped` when the mass-deletion guard held part of it.

### Changed

- A P2P master compresses a download only for a device that asks for zstd.

### Fixed

- A deletion never removes a version of the file that the deleting device had not seen.
- The mass-deletion guard counts files deleted one by one on another device, not only whole batches.
- A P2P master bounds the local connections opened through the tunnel by devices that have not authenticated.
- A delta transfer that fails on the other side falls back to the full transfer.
- A download resumed after the remote file changed starts again from the new version.
- A file edited after an interrupted upload to a P2P master restarts at once instead of failing at the end.
- A local edit no other device has confirmed is not reported as synced.
- setuid, setgid and sticky bits no longer make a file or folder differ at every sync.
- Sockets of the P2P bridge are released when the client stops or changes role.
- Every handover of the master role is logged with `[MASTER YIELD]`, and a conflict between two preferred masters names what decided it.
- A received file survives a power loss right after it is saved.
- A P2P master answers an invalid `Range` with a well-formed `Content-Range`.
- A folder created while a sync is running is no longer deleted as an empty leftover.

## [1.2.8] - 2027-01-01

First release published after 1.2.6: it includes everything listed under 1.2.7.

### Fixed

- A P2P master on Windows lists nested directories with forward slashes, as the other devices expect.

## [1.2.7] - 2027-01-01

Tagged but not published: these changes are available from 1.2.8.

### Added

- Device names: every device shows a readable name next to its device ID, by default the host name. Set it with `hsync device rename`, `--device-name` or `HSYNC_DEVICE_NAME`; `hsync device show [--json]` prints the name and the device ID. The device ID stays the only identity.
- Peer names appear in the group roster, the connection log lines, `hsync trust peer list` and the UI events, and are remembered for offline devices.
- Early transfer of large files (`--early-transfer`, `HSYNC_EARLY_TRANSFER`, off by default): when possible, a large new file is transferred while it is still being written, and appears on the other devices only when complete. Enable it on every device that should send or receive files early; the others still receive them once writing has finished. `--early-transfer-min-size` (`HSYNC_EARLY_TRANSFER_MIN_SIZE`, default `64MB`) sets the smallest file sent early. On a P2P master whose watcher does not report when a file is closed (macOS, Windows, polling), a new file is announced to the other devices once it has stopped changing.

### Changed

- **Breaking:** devices on this version do not connect to older ones in P2P mode (`p2p/3`): update every device of a group together.
- **Breaking:** the group key derived from a shared password depends on the bucket name. If a discovery server stores the key, replace it with the output of `hsync derive-group-key --bucket NAME`.
- The mass-deletion guard judges every batch of deletions, sent or received, including live ones, and holds it until you confirm it or restore the files, while uploads and downloads go on. The percentage counts from 10 deletions up.
- With `--rendezvous-server`, a run without a group key requires `--allow-unauthenticated-p2p`.
- `--subdir` implies `--never-master` in P2P mode and cannot be combined with `--prefer-master`: the master serves its whole folder.
- Option values that cannot be used, such as an unknown trust policy or a `--subdir` outside the folder, are refused at startup.
- The lock that stops two clients from syncing the same folder lives in the state directory, so a scheduled run and a desktop session see each other. `HSYNC_LOCKS_DIR` still overrides it.
- The P2P and server handshakes require a device name: update the server and every device of a group together.
- `--insecure` (trust policy `none`) logs a warning about its consequences at startup.
- The rendezvous trust store records the `--rendezvous-server-fingerprint` value that matched.
- Dependencies: cryptography 51 (OpenSSL 4.1 in the prebuilt wheels) and zstandard 0.26 (zstd 1.6); the compressed format stays compatible.
- Building cryptography from source needs Rust 1.85, which the package builder installs.

### Fixed

- Deleting a directory removes on the other devices only the files the sender knew; unlisted or newer files stay.
- A file edited while a remote version, rename or deletion is being applied is no longer overwritten or removed.
- A folder that cannot be listed is treated as unknown, never as deleted, and a sync stops when the deletion markers cannot be fetched.
- Undoing a rename while another device was offline no longer deletes the file when that device comes back.
- A change made within 10 seconds of another device's rename or deletion on the same path reaches that device at once.
- A P2P master applies deltas with the same conflict rules as full uploads, and keeps its own version when the conflicted copy cannot be stored.
- When a network partition heals, only one P2P master keeps the role.
- An upload to a P2P master whose connection dropped, and an interrupted compressed download, resume instead of starting over.
- `--subdir` also limits what a device sends, lists and deletes.
- The bandwidth limits apply to deltas and to the uploads a P2P master receives.
- `HSYNC_IGNORE_PATTERNS`, `HSYNC_MASS_DELETE_GUARD` and `HSYNC_RENDEZVOUS_SERVER_FINGERPRINTS` are honoured when the matching option is not given.
- `--ca-cert` applies to the startup checks too.
- In server mode, the client waits longer between attempts when the event channel keeps failing, instead of reconnecting at once.
- A metadata-only change the P2P master could not take is sent again.
- Local discovery recovers after a network change, and closing one share no longer hides the device from its other shares.
- A P2P device waiting for a master that is not ready no longer uses a full CPU core; a `--once` run ends with exit code 5.
- Refused or incomplete transfers count as failed (exit code 2).
- An edit whose upload failed or was interrupted is uploaded again, instead of being overwritten by the older remote version at the next sync.
- An upload refused with an unrecognised `409`, such as a duplicate device identity after a network change, is reported and retried instead of being recorded as synced.
- A P2P master names the conflicted copy that keeps a refused upload (`conflicted_copy`) and answers `500` when it cannot store one.
- Two processes that start together for the first time share one device identity instead of creating two.
- A device ID file that cannot be read stops the startup with an error instead of being replaced by a new identity; one that is not text no longer crashes it.
- A P2P device that switches between the relay and a direct connection is no longer reported as a duplicate identity, and the log no longer says that a suspected duplicate was refused when it was admitted.
- A P2P master removes the temporary file of a refused upload or delta before answering the peer, not after.
- A P2P master no longer leaves the decompressed payload of an invalid delta in the system temporary directory.
- A P2P `download-only` device removes the empty folders the master no longer has, instead of keeping them and leaving them "To sync" on the master.
- A P2P master accepts an uppercase `expected_sha256` on metadata changes and renames, instead of answering `409`.
- On a filesystem that does not support file locks, the startup error says so instead of naming another hsync process.
- The periodic state database cleanup reclaims up to 1000 free pages per pass instead of one.
- In server mode, a change made between the initial sync and the start of the real-time watch is synchronized at once instead of at the next full sync.
- A symbolic link deleted on one device is no longer brought back by another one that reconnects or compares at that moment.
- A P2P master no longer serves its deletion markers while recent deletions are still waiting to be recorded.
- A file edited while a P2P master is sending it is no longer reported as a failed transfer: the other device fetches the new version.
- A P2P master no longer waits for a send-only (`upload-only`) device to fetch files, so a file every other device holds is reported as synced.
- `compile.sh`: with a prerelease version, the `deb-all` summary lists the packages it built, and the `deb-all` and `rpm-all` install commands name the right files.

### Security

- P2P devices authenticate each other: a master, an election candidate or a download source proves it holds the group key before it is used, and the key never leaves the device.
- P2P connections require TLS 1.3.
- A P2P master bounds unauthenticated requests, connections and failed authentications.
- Invalid-settings errors no longer show the API key or the P2P passphrase.
- A P2P client refuses a keyless master that announces a different protocol version.
- A directory renamed by a P2P peer keeps owner access on the master, whatever mode the peer sends.

## [1.2.6] - 2026-12-20

### Changed

- An upload refused with `403` reports the server's reason (e.g. storage quota) instead of "access denied".

### Security

- Inbound renames and P2P master renames are refused when they would rebase a symlink outside the bucket.

## [1.2.0] - 2026-12-05

### Added

- A bounded adaptive poller supplements the watcher on mounts whose native
  watcher sees only this host's writes (NFS/SMB/FUSE): a per-directory activity
  score ranks the poll frontier, so hot directories are polled often and cold
  ones back off up to the resync interval.
- A sync trash: a deletion applied by the cycle moves the file into a
  device-local store (`<state dir>/trash`, `--trash-dir`) instead of unlinking
  it, kept for `--trash-retention` days (30 by default) under a
  `--trash-max-size` budget. `hsync trash list|add|restore|empty` lists, parks a
  file chosen by the user, restores and empties it, `--no-trash` turns it off,
  and a store pointed inside the synced folder is refused.
- `hsync trash empty --dry-run` / `prune --dry-run`: the same counts as a real run,
  without deleting anything (and without the confirmation prompt), so an operator
  checks what a destructive command would do first.
- `hsync trash restore --all`: restore every entry of a folder in one call (newest
  first), reporting the entries that stay in the trash and why; `--dry-run`
  answers first, `--force` applies to the whole batch.
- `hsync trash stats [--json]`: how many entries the store holds, how many bytes
  they take and the budget they count against, so a front-end shows "X of Y"
  without listing every entry.
- `hsync trash prune [--json]`: applies the retention window and the size budget
  on demand, so a `--once` run or a stopped client does not keep the bytes past
  the window. `restore` and `empty` answer in JSON too, and the `list` entries
  carry `payload_present`.
- `hsync trash restore --force` replaces an existing file through the trash
  instead of refusing the path, and `hsync trash empty --all` empties every
  share of the device in one call.
- `--peer-role full|leech|seed|off` plus `--no-serve-peer-blocks`,
  `--no-fetch-from-peers` and `--no-publish-inventory`: the three peer-mesh capabilities
  as independent keys.
- A degraded host recovers a coarse clock offset from the rendezvous `ack` echo
  (TLS-pinned, crosses the NAT), and the log reports `[CLOCK SYNC]` / `[CLOCK
  DEGRADED]`.
- Cross-platform synchronisation parity on Windows and macOS: a lossy host
  advertises `readonly_permissions`, so permission-only changes are compared on
  the owner-write bit instead of re-applying POSIX modes, and filesystem
  operations a platform refuses are skipped with a warning — names that collide
  when case is folded, paths over the Windows `MAX_PATH` limit, and symlinks
  created without the required privilege.
- `--server-trust`/`--rendezvous-server-trust`/`--p2p-trust` (and the matching
  `HSYNC_*_TRUST` variables) accept `auto`: a stored pin wins, else standard CA
  validation for the sync server, else pin the first sighting. A first-use pin
  is logged and surfaced as a non-blocking notice.
- IPv6 on the local network: the data-plane listener binds dual-stack, mDNS
  advertises ULA/global IPv6 addresses alongside IPv4, and the record only
  carries the families the listener actually bound (an IPv4-only host or network
  keeps working unchanged).

### Changed

- Peer download serving and its served-checksum cache derive the file identity
  from the shared `hsync_common.fs_identity.open_file_identity`, and `autotune`
  reuses the shared mountinfo parser instead of a private copy.
- The file watcher skips directories the ignore rules exclude: an excluded
  subtree costs no inotify watch and no polling scan, and the watch-limit budget
  counts only watched directories. A mount whose native watcher cannot observe
  every change (e.g. NFS/SMB) is logged as relying on periodic resync.
- The offline-deletion mint records its markers in one batch: one store
  resolution and one installation counter write for the whole wave instead of
  one per marker, so a bulk deletion converges several times faster.

- A removed **directory** keeps the bytes of the files it held: the tree is parked
  in the trash (up to 1000 files / 1 GiB per removal, with the remainder logged)
  before it is deleted, so a folder a peer removed is as recoverable as a single
  file.
- A deletion applied from a real-time event, or by the p2p master on a peer's
  request, parks its bytes in the same trash as a cycle deletion; the sweep also
  drops a record whose payload is gone.
- The serving role runs its own maintenance pass (partial files, minted deletions, merge
  bases, `.hsynckeep`) at role start and on every resync.
- A compressed download is streamed instead of staged, so the 256 MB cap and the
  temporary full copy are gone.
- Election: no clock; the leadership term decides between two serving masters, so a
  partition heal has a deterministic winner.
- A host that cannot vouch for its clock publishes no modification time until it can,
  and a conflict whose timestamps differ by less than the measurement error is resolved
  by content.

### Fixed

- A finished write drops the cached digest for that file, so a same-size rewrite
  in the same timestamp tick is re-hashed instead of serving a pre-write digest.
- A filename at the 255-byte component limit syncs end to end: the download
  `.part`, the delta `.delta.part`/`.part.lit` artifacts and the P2P master's
  received upload plus `upload-status` use the shared bounded artifact name
  (`hsync_common.transfer_paths`), instead of appending a suffix the filesystem
  refuses (`ENAMETOOLONG`). The download gate measures the bounded names too, so
  a legal filename is no longer skipped for an artifact it no longer carries.
- The clock-authority probe now sends the credential it already holds
  (`REQUEST_HEADERS`), so a p2p master's authenticated `/api/v1/time` answers
  200 instead of 401: the coarse rendezvous offset is refined by the master's
  exact measurement rather than logging `[CLOCK DEGRADED] … (HTTP 401)`.
- A read-only file is made writable before it is moved into the trash and back,
  so Windows (which refuses to rename such a file) can restore it too.
- A folder emptied by a peer's deletion no longer comes back: the emptied
  directory is pruned instead of being kept as an intentional empty folder.
- A file deleted while the peer was unreachable is now deleted on the peer
  instead of being downloaded again: the offline-deletion marker inherits the
  peer's clock when the remote copy is byte-identical to the deleted version,
  and the P2P master's `201` carries `version` like the server does, so the
  uploader records the accepted clock as its merge base.
- A slave whose master restarted on a new port reconnects instead of spinning
  the rendezvous loop: a failed endpoint selection now pulls a fresh rendezvous
  sample and waits `RECONNECT_DELAY` (clamped to 1–30 s) before retrying.
- The p2p link status follows the data plane: a slave reports `connected` while
  it syncs (before its control WebSocket opens, and after every reconnect), and
  a serving master reports it while a peer uses its data plane, so a long first
  sync or resync no longer shows "Connecting…" (a lost link, in the desktop)
  with no master/slave role.
- The sending peer always reports transfer progress now: the delta upload
  streams its literal payload with its own samples, and a p2p upload no longer
  depends on the receiver's delivery echo (the control WebSocket opens only after
  the initial sync), so a first-cycle or delta transfer leaves its planned status
  and shows a bar instead of staying at "To sync".
- An in-flight transfer row is closed by a `401`/`403` upload answer, an
  arbitration rejection (`superseded`, `conflict_lost`, `destination_changed`),
  and a rejected received body (checksum, duplicate identity, exception), so no
  row stays in flight until the panel's stale-row re-check.
- An inbound rename that changes only the case of a path now applies reliably on
  case-insensitive filesystems, and an inbound rename whose destination already
  holds local content is left to the causal reconcile instead of overwriting it.
- Overwriting or deleting a Windows Read-only file no longer fails: the
  attribute is cleared before the operation. The delta rebuild and the inbound
  P2P upload commit take the same path.
- A name collision (case- or normal-form-fold) no longer makes a `download-only`
  mirror delete the local file that won it: the remote entry is re-pointed at
  the winner's spelling instead of being dropped.
- A crash between the two steps of a case-only rename no longer loses the file:
  the startup sweep restores the stranded marker instead of deleting it.
- The long-path guard also covers every transient name a transfer writes before
  the atomic commit (`.part`, `.delta.part`, `.delta.part.lit`), and a POSIX
  `EACCES`/`EPERM` is no longer mistaken for a host that cannot create symlinks.
- A persistent name collision is reported once instead of once per sync cycle.
- The P2P slave no longer takes `REMOTE_READONLY_PERMISSIONS` from the
  unauthenticated mDNS TXT record (advisory hint only): the permission
  projection switches on the capability proved in the WSS handshake.
- A `chmod` or a `touch` was silently lost on Linux with watchdog 7 (the
  metadata change arrived as a dedicated `attrib` event the client never read),
  so permissions and mtime converged only at the periodic resync.
- A server or peer `429` no longer drops the file: the transfer is retried,
  honouring the server's `Retry-After` within the per-file retry bound.
- A file re-created at a path that had been deleted is no longer deleted again
  on both peers: its version clock is now seeded from the deletion marker it
  supersedes instead of starting from scratch.
- The file watcher no longer fails to start on Windows and macOS: the
  inotify-only `generate_full_events` argument is no longer passed to the
  platform-native observer, which rejects it.
- Storage detection now works on every platform instead of being skipped off
  Linux: Linux resolves the block device through `/sys/dev/block` (partitions,
  dm/LVM) and walks up through ecryptfs/overlay mounts, Windows asks the storage
  stack for the disk bus type and seek penalty, and macOS reads `diskutil`. A
  synthetic or unreadable device logs at debug and keeps the conservative HDD
  tier, so an SSD/NVMe no longer runs at the HDD concurrency default.
- The startup autotune pass no longer probes `/health` before the server trust
  is resolved, so a self-signed server (the normal deployment) no longer fails
  certificate verification with two warnings at every start; the post-connect
  refresh probes after the pin/CA/`--insecure` policy is applied.
- A `token_required` rendezvous refusal now names the gated bucket and states the
  fix (the node's `bucket=<key>` line must hold the group key derived from the
  shared password, `hsync derive-group-key`) instead of only the raw error code.
- A Windows host with several adapters (Wi-Fi, Ethernet, VPN) now advertises
  every interface instead of only the address the hostname resolves to.
- A relay connection on a dual-stack host no longer stalls on an unreachable
  IPv6 address: the resolved candidates are tried in order and the first that
  completes the TLS handshake is pinned for every later connection.
- Console output stays UTF-8 even when redirected on Windows (Task Scheduler,
  `cmd`), so the log glyphs are no longer lost.
- The stdin command channel works on Windows: a blocking reader thread replaces
  the Proactor pipe read (which fails on a synchronous parent pipe with
  `ERROR_INVALID_PARAMETER`), so `SYNC`/`PREVIEW`/direction/bandwidth commands
  from the desktop are no longer dropped.
- Uploads, deletes and renames send a bucket-relative path with POSIX separators
  on Windows, so the server no longer rejects them with `HSYNC-1002 Invalid path`.
- A certificate-fingerprint probe that fails (server unreachable or no
  certificate) is reported as "could not read the fingerprint" instead of a pin
  mismatch with an empty `sha256:` and a re-pin command for an empty value.
- A transfer that failed after its retries is counted as failed, so the cycle
  reports "completed with N failed transfer(s)" instead of "completed
  successfully".
- With mDNS and several discovery servers configured, the client failed to start
  (`HybridRendezvous` passed a shared `PeerManager` to a fan-out start that
  rejected it); it now starts.
- The hybrid plan (mDNS + a discovery server) logs a single "P2P rendezvous
  started" line instead of two: only the top-level plan announces the start.
- Empty folders no longer read "To sync" on the device that sends them: the
  empty-directory verdict is emitted only for a directory that is empty on both
  sides (`hsync_client/sync/empty_dirs.py::empty_dir_states`), a stale `.hsynckeep` is
  dropped once the directory holds content (`hsync_client/sync/sentinels.py::prune_sentinel`),
  and the bucket root no longer yields a phantom `.hsynckeep` row.

## [1.1.2] - 2026-11-12

### Added

- A bucket that does not exist is reported as its own error: the message names
  the bucket and the remedy instead of a bare `404`, the sync never retries it,
  and the failure carries `reason="share_missing"` so a front-end can localize
  the remedy.

### Fixed

- A failed preview keeps the missing-bucket reason (`reason="share_missing"`)
  instead of degrading to a generic error.

## [1.1.0] - 2026-11-11

### Added

- The discovery server can be reached over **TLS/TCP** as well as QUIC/UDP:
  `--rendezvous-transport auto|quic|tcp` (`HSYNC_RENDEZVOUS_TRANSPORT`) uses one
  transport when fixed and, on `auto` (the default), races both per endpoint with
  the RFC 8305 stagger (QUIC/UDP preferred); the winning transport is memoized per
  endpoint and a TLS/TCP winner expires so QUIC regains priority on a recovered
  UDP path. The data relay works over TLS/TCP too.
- The p2p master election prefers a node that confirms an externally dialable
  endpoint (`inbound`), and a node defers advertising itself as the serving
  master until the rendezvous answered once, so a relay-only peer no longer
  wins the role and forces the group onto the relay.
- Every P2P data-plane request carries the requester CID in an `X-Client-Id`
  header, so the master keeps per-peer admission buckets separate for relayed
  peers (which all arrive from the loopback address) even on requests whose URL
  has no `cid` query parameter.
- `--no-mdns` (and `HSYNC_MDNS=false`) excludes the local network: peers are
  discovered only through the configured discovery server(s). The desktop
  exposes it as "Exclude the local network".

### Changed

- Dependency refresh: `typer` 0.29, `watchdog` 7.1, `zeroconf` 0.154.
- The p2p slave reconnects at once on a local network change: the WebSocket is
  closed the moment the interface changes and re-opened on the new one, instead
  of blackholing until the keepalive ping times out (tens of seconds).
- The p2p slave WebSocket liveness timeouts (open, ping) follow the autotune
  network class, so a high-RTT mobile path gets a longer, more tolerant set.
- The p2p slave re-selects the master endpoint when the master's advertised
  endpoint changes mid-session (address, port, or candidate list): the WSS is
  closed at once so the loop reconnects to the new endpoint (or the relay)
  instead of dialing the stale address until the keepalive fires.
- The p2p data-relay tunnel multiplexes every loopback connection over one relay
  session (one `relay_connect` per tunnel, private stream framing), so the sync
  cycle no longer spends a pairing token per REST/WebSocket connection.
- A relayed slave caps its concurrent transfers so the multiplexed session's
  flow-control window is not swamped.
- Relayed peers are rate- and in-flight-bucketed by their CID instead of the
  shared loopback address, so one relayed peer cannot starve the others.
- The relay keepalive runs at a third of the node's QUIC idle, so one lost ping
  no longer tears down the tunnel and every transfer with it.
- A multi-homed node advertises one dial candidate per active interface (the
  default-route address first, LAN addresses before globally routable ones,
  container/bridge interfaces skipped) capped at the node's four-endpoint relay
  bound, so a peer on any of its real networks connects directly instead of
  falling back to the relay.
- An mDNS node advertises one A record per active interface, and a discovered
  peer's same-subnet address is promoted to its primary one (with the other
  interfaces kept as dial candidates so the probe falls back to the reachable
  one), so a multi-homed peer sharing a LAN is dialed directly instead of over
  an unreachable interface.
- The relay's transfer-concurrency cap is lifted when a direct path is used
  again, so a CLI/env override or `--no-autotune` no longer keeps the fast path
  throttled to the relay value.
- A newly joined P2P peer appears in the other devices' peer lists within a
  second instead of up to the 30 s rendezvous refresh: a serving peer samples
  the discovery server as soon as it admits the new WebSocket, and the client
  keeps sampling at the sustainable floor while the group is not provably
  complete (a peer that joined after the last sample, or one still unpublished).

### Fixed

- The status channel no longer reports the sync phase as a link state: a cycle
  on a live link publishes `activity=syncing`/`idle` and leaves the link
  `connected`, so the desktop no longer keeps showing "Syncing…" with every
  synced row unverified once a run ends.
- A newly created empty folder keeps its final state on both devices: the p2p
  master now creates the empty-directory sentinel (it runs no sync cycle, so
  nothing else did) and both creation paths report the folder's verdict, so it no
  longer stays "to sync" on the device that created it or "local" on the replica.
- A rendezvous `retry_after` (rate limit or node capacity) is now honoured as a
  wake-up time: the lease loop slept the full refresh interval, so the announced
  retry never happened and a peer stayed undiscovered for up to 30 s longer than
  the node allowed.
- A rendezvous exchange over QUIC no longer waits for the peer's connection drain
  when the per-exchange connection is closed (~95 ms per request on loopback);
  a TLS/TCP connection releases its socket immediately instead of at garbage
  collection.
- The p2p rendezvous republishes its endpoint candidates when the local
  candidate list changes (a new/removed interface), not only when the
  default-route address changes, so the node stops relaying stale candidates.
- A multi-homed node no longer reports its own mDNS record as a cloned device
  identity when the record lists a secondary interface first: the self-record
  check accepts any address the node announces, not only the primary one.
- The relay acceptor drops a frame for a stream it already closed instead of
  re-opening the master's loopback connection mid-stream, which spliced a fresh
  TLS handshake into the old stream (a plausible cause of the master's
  `WRONG_VERSION_NUMBER` TLS errors); a stream whose local connection cannot be
  opened is now closed back to the peer at once.
- An upload that finds the content already on the peer (preflight `complete` or
  a legacy `409`) now emits its terminal transfer event, so the desktop row
  closes instead of staying at the last progress sample.
- The relay acceptor opens the master's local connection only on the first data
  frame, so a connection that carries no bytes no longer reaches its TLS
  listener (no empty-handshake `SSLEOFError`).
- The relay closes its QUIC streams before the connection ends, so the aioquic
  "Cannot send data on a finished stream" teardown noise no longer appears.
- The inventory publisher retries a fresh snapshot after an ACK timeout instead
  of disabling itself, so the master is no longer left awaiting the inventory.
- The election log names the sort-key component that decided it, not the
  winner's highest flag.
- A `startup_time` election tie is broken on the SNTP-corrected clock, so a host
  whose clock runs behind no longer wins it by accident.
- A resumable upload whose preflight offset no longer matches the peer's
  `.part` (a duplicate writer appended bytes, or the partial was already
  renamed) answers `202` with the true offset and keeps the partial — the peer
  re-probes and resumes instead of failing permanently.
- Uploads to the same p2p destination are serialized per path, so a duplicate
  trigger (watcher + full sync) can no longer corrupt the `.part` with two
  concurrent writers.
- A `202` partial on a standard upload is now retried (re-probing the resume
  offset) and ends with a terminal `transfer_failed` when the retries are
  exhausted, instead of leaving the row open.
- A resumed upload anchors its first progress sample at the resuming offset, so
  the desktop no longer reports an impossible burst speed for the bytes already
  on the peer.
- A TLS/TCP rendezvous dial is bounded (10 s connect + handshake), so a node
  that only answers on QUIC/UDP fails fast with a logged `unreachable` instead
  of stalling the lease loop for minutes on the kernel's connect timeout.
- The `<fp>` placeholder in the rendezvous-server trust refusals
  (`--rendezvous-server-fingerprint <fp>`) no longer crashes the colored log
  formatter and silently drops the error: the placeholder reads `FINGERPRINT`
  and the colorizer escapes `<` in every message, so an unpinned server now
  surfaces "Rendezvous … not trusted" loudly instead of failing silently.
