# HSYNC Client — Troubleshooting

Task-focused fixes for problems you can observe in the client's logs or
behaviour. Symptom → cause → remedy, with copy-paste commands.

> The log labels referenced here (e.g. `[WATCHER ERROR]`) are catalogued in
> [Log Labels](log-labels.md).

## No peers are discovered

**Symptom.** The client starts, logs `Discovery: mDNS on the local network` (or
a rendezvous banner), but the peer list stays empty and no sync happens.

**Cause & remedy.**

- Devices on **different networks** cannot see each other over mDNS → configure
  a rendezvous node on every device: [Sync across networks](p2p-rendezvous.md).
- Same network but still nothing: mDNS is blocked (guest Wi-Fi, a phone
  hotspot with client isolation, some container or VPN interfaces) or devices
  sit on different VLANs. Run the mDNS plan checklist in
  [Sync on the local network](p2p-lan.md).
- Peers listed but no sync → different `HSYNC_P2P_PASSPHRASE`/`HSYNC_P2P_KEY`, bucket or `--group`.
- The log shows `Discovery: mDNS on the local network  + discovery server …` although only
  mDNS was intended → a rendezvous is configured; unset `HSYNC_RENDEZVOUS_SERVER_ENDPOINTS` (or drop
  the positional).
- Transport `--rendezvous-transport tcp` (or the desktop's **TLS/TCP only**)
  with a peer list that stays empty: the rendezvous node must itself serve
  TLS/TCP on the same port (`--tcp`, on by default in current nodes; older
  nodes accept QUIC/UDP only). With a current client this fails **loudly**
  within seconds — `Rendezvous … unreachable` (the node does not answer on
  TCP) or `Rendezvous … not trusted` (an unpinned node under the default
  `ask` policy) — never silently. Use `--rendezvous-transport auto` (default)
  when the node is reachable over QUIC, or have it listen on TCP too.
- A device that **just joined** shows up in the others' peer lists within a
  couple of seconds: the serving peer samples the rendezvous the moment it
  accepts the connection. Two devices behind the **same public IP** (one
  household) share the node's query budget — five queries per minute per
  address and bucket — so the second one can take ~15 s. That is the node's
  anti-abuse limit, not a failed discovery; a node started with
  `--no-rate-limit` (loopback and tests only) has no such delay.
- The log repeats `Rendezvous … unreachable: timed out waiting for an ack` while
  a **large upload** runs: the upload fills the uplink, so the discovery reply
  queues behind it and misses the client's first budget. It is transient — the
  client retries with a growing backoff (with jitter) and only reports a warning
  after three consecutive failures, so a banner means the node or the UDP path is
  really in trouble. Nothing to fix on the device; if it persists with no
  upload running, check that the discovery server answers with
  `hsync trust rendezvous-server fingerprint HOST:PORT` and whether the network
  blocks UDP (see [Sync across networks](p2p-rendezvous.md)).

## The router refused the automatic port mapping (`upnp_refused`)

**Symptom.** With `--map-data-port` (or `HSYNC_MAP_DATA_PORT=true`) and a
rendezvous configured, the log shows:

```console
UPnP port mapping unavailable: the router did not accept the mapping of TCP PORT; the p2p endpoint is not reachable from outside (forward that port manually)
```

**What happens.** The network's internet gateway answered the UPnP discovery and
then declined `AddPortMapping` — or it dropped the mapping of an earlier run (a
router reboot drops every one) and would not take it back; that second case also
logs `UPnP mapping lost; withdrawing the advertised external endpoint`. The run
continues: the node publishes its LAN candidates and, when nothing else is
dialable, the rendezvous data relay carries the sync. Only peers on *another*
network lose the direct path. While the device serves as master the client
re-checks the mapping every few minutes, so a mapping the gateway starts
accepting again is restored and the warning goes with it.

A network with **no** gateway at all (a phone hotspot, a guest network, UPnP
switched off) is a different cause: no router would forward the port, so the
attempt is logged at debug level only and nothing else changes — see
[Sync across networks](p2p-rendezvous.md).

**Which side refuses.** The gateway is the one that answered, but the request can
also die on this host. The router's admin page decides: look at its port-mapping
table (port forwarding / virtual server / NAT, and its UPnP section) for an
entry with this host's LAN address and `PORT`.

- **No entry, or the router reports the request as rejected → the block is on
  the router.** Enable **UPnP / IGD** (some firmwares call it *Universal Plug and
  Play*, *NAT-PMP* or *UPnP IGD*) and turn off its *secure mode* / ACL, which
  restricts who may create a mapping. If the firmware keeps refusing, the manual
  forward below is the way.
- **The entry is there and peers still cannot connect → the block is on this
  host.** The port is mapped, so the inbound traffic dies locally: a firewall
  drops it, or the client was never allowed to reach the gateway. A VPN client or
  a virtual adapter (Docker, VirtualBox) can also make a multi-homed host
  discover the gateway on an interface the router does not know.

**Remedy — forward the port on the router.** Use a port that does not move:

1. Pin the listening port with `--listen-port` (`HSYNC_P2P_LISTEN_PORT`). The
   default `0` picks a free port at every start, so a forward would stop
   matching it.
2. Create the forward `TCP PORT → this host's LAN IP`, and reserve that address
   on the DHCP server so the forward keeps pointing here.
3. Drop `--map-data-port` (or set `HSYNC_MAP_DATA_PORT=false`): the manual
   forward carries the traffic, and the client stops reporting a mapping the
   router will not create.

**Remedy — unblock this host.** Check the listener and the firewall:

```bash
ss -ltnp | grep PORT    # → one listener on PORT
sudo ufw status         # → the rule for PORT is listed
```

Allow the client and `PORT` for inbound traffic (and keep its outbound traffic
allowed) in whatever enforces the policy: `ufw`, `firewalld`
(`sudo firewall-cmd --add-port PORT/tcp`), a cloud security group, the Defender
Firewall prompt on Windows (grant it for the **private** network) plus an
inbound rule for the binary, or the application firewall on macOS
(*System Settings → Network → Firewall → Options*). With a VPN up, disconnect it
(or keep the LAN interface as the default route) while you test: the UPnP
external port is only ever paired with the default-route interface.

**Verification.** From a device on another network (or from outside your LAN),
dial the forwarded port:

```bash
nc -vz YOUR_PUBLIC_IP PORT    # → succeeded!
```

**If the router is behind another NAT (CGNAT).** A private WAN address (`10.…`,
`172.16.…`–`172.31.…`, `192.168.…`, `100.64.…`–`100.127.…`) means the public
address belongs to the carrier, which forwards nothing: neither a mapping nor a
forward on this router is reachable from the Internet. The sync still works
through the rendezvous data relay, which the node must keep enabled (the default;
`--no-relay` turns it off).

## A file or folder deleted while the link was down came back

**Symptom.** A file, or the folder that held it, was deleted while the other
device was unreachable (the log later shows `was deleted locally while offline`)
and it reappeared on the next sync — often the files inside stayed deleted while
the empty folder itself came back.

**Cause.** A deletion propagates as a *causal* statement: its marker must prove
it descends from the version the peer still holds. When the peer still
advertises exactly the content that was deleted (the same checksum as the last
version this device synced), the marker inherits the peer's clock, so the
deletion supersedes the remote copy and is applied on both sides. Folders are
not versioned like files: a folder follows its content, so when its last file is
deleted on a peer it is removed there too — keeping it around as an "empty
folder" is what brings it back. A remote copy that changed in the
meantime is kept (the newer content wins), and a deletion covering a large share
of the share (for example every file in it) is stopped by the mass-deletion guard
until you confirm it — see the remedy below.

**Remedy.** Nothing to do: a pending deletion is applied as soon as the peer is
reachable again, and it survives a restart of either device. An empty folder you
*create on purpose* is kept on every device (it carries an internal `.hsynckeep`
marker), so only folders emptied by a deletion disappear.

If the log says **deletion protection stopped the cycle** and nothing changes at
all, the folder lost *every* file it tracks: that is either an unmounted drive or
a wipe, and no threshold tells them apart. Reconnect the drive — or, if you did
remove everything, confirm the deletion from the ⚠ problems badge in
hsync-desktop (a CLI run reruns with `--no-mass-delete-guard`); each device then
moves the files into its own trash. If content still comes back *after* that,
raise `--mass-delete-threshold` and attach both logs to a report —
`tests/test_bb_p2p_tombstone_restart.py` covers this sequence for every supported
case.

## After a network change a device shows "Waiting…"

**Symptom.** The host lost its connection (Wi-Fi reconnect, cable unplugged,
another network) and regained it, and hsync-desktop shows **Waiting…**.

**Cause.** Rendezvous advertises the host's local address and holds sockets bound
to the live interface, so a network change must be reconciled before peers can
reach the node again.

**Remedy.**

- The client recovers on its own and says so in the log:
  `Network link restored: local address …`, then
  `mDNS discovery rebuilt after a network change: OLD -> NEW` and/or
  `Local address changed from OLD to NEW; republishing the rendezvous endpoint`.
  The change is noticed within a second or two: the client samples the
  default-route address every second and walks the interfaces every few seconds,
  so even a short flap is caught.
- A serving node with no connected device is legitimately **Waiting…** (the label
  is localized): check the role shown in the window. A **Primary node** waits for
  a device by design — the other side is the one that must find and connect to it.

## Server mode reconnects slowly

**Symptom.** In server mode the link drops and the status reads **Waiting…** and
then **Syncing…** (both labels are localized).

**Cause.** The reconnect loop backs off exponentially with full jitter, capped at
the retry delay (`--retry-delay`, up to 60 s), and every attempt runs a full
sync whose requests are bounded by the HTTP timeout.

**Remedy.**

- Recovery is prompt once the host regains connectivity: the client ends the
  backoff on the network change and drops the accumulated retry delay once a sync
  completes.
- If it still fails after the link is back, the problem is the server (see
  [Server mode](server-mode.md)): check the connection settings, the API key and
  the server certificate pin/trust errors reported in the log.

## The file watcher degrades to polling (inotify limits)

**Symptom.** The client log shows a parsable warning and the watcher switches
from the kernel inotify backend to a polling backend:

```console
[WATCHER FALLBACK] inotify watch limit reached (fs.inotify.max_user_watches): ...
Switching to PollingObserver for '/path/to/bucket' (higher CPU usage, up to
~1 s event latency).
```

**What happens.** On Linux the file watcher is built on the kernel's inotify API,
which has two per-user limits:

- `fs.inotify.max_user_instances` — how many independent watchers exist.
  Every hsync run holds one instance, and so does every other
  watcher-based application: editors (VS Code), browsers, desktop services
  (GNOME, gvfs, audio daemons)… The kernel default (often `128`) fills up
  easily on a desktop with several such applications, and the failure hits
  whichever watcher starts *after* the pool is exhausted.
- `fs.inotify.max_user_watches` — one watch per watched sub-directory.
  A very deep synced tree can exhaust it (the client also warns proactively
  when the tree approaches this limit).

When either limit is hit — at startup, or later when a new sub-directory is
created — `inotify_init`/`inotify_add_watch` fails with `EMFILE` (Errno 24,
instances) or `ENOSPC` (Errno 28, watches). Instead of blocking real-time sync,
the client **automatically degrades to a polling watcher** (`PollingObserver`),
which needs no inotify resources. The cost is higher CPU usage and up to ~1 s of
event latency; periodic resync (`RESYNC`) still covers any event the polling
watcher might miss.

**Diagnosed before degrading.** At startup the client counts the directories
under the shared folder and compares the total with
`fs.inotify.max_user_watches` (one watch per directory when the watch is
recursive). When the tree alone needs more watches than the per-user maximum, no
released watch can ever make it fit: the client logs the remedy — including the
persistent `/etc/sysctl.d/` command — emits the warning with both numbers
(*needs N watches, limit M*) and starts directly in polling mode instead of
half-watching the tree. Well before the limit it warns while staying on inotify.
Raising the limit is enough: the supervisor's next probe restores inotify without
a restart.

**Automatic recovery.** While degraded, the client periodically probes whether
inotify is available again. As soon as the limits free up it restores the inotify
backend and logs:

```console
[WATCHER RESTORE] file watcher restored to inotify for '/path/to/bucket'.
```

**Diagnosis.** Check the current limits and how many instances are already
held by your user's processes:

```bash
cat /proc/sys/fs/inotify/max_user_instances
cat /proc/sys/fs/inotify/max_user_watches
find /proc/[0-9]*/fd -lname 'anon_inode:*inotify*' 2>/dev/null | wc -l
```

If the instance count is close to `max_user_instances`, the per-user pool is
saturated — this is a machine-level condition, not an hsync bug.

**Remedy — raise the limits (recommended).** Give your user enough headroom so
the watcher can stay on inotify:

```bash
sudo sysctl fs.inotify.max_user_instances=512
```

To make the change persistent across reboots:

```bash
echo fs.inotify.max_user_instances=512 \
  | sudo tee /etc/sysctl.d/99-hsync-inotify.conf
sudo sysctl --system
```

`max_user_watches` is raised the same way (e.g. `1048576` for very large
trees): replace the name in both commands.

**Remedy — free instances instead.** If you would rather not change kernel
settings, close other watcher-heavy applications (secondary editor windows,
idle browsers, unused desktop services); the client restores inotify by itself
on its next probe.

**Notes.**

- Inside containers the inotify limits are the **host kernel's**: raising
  them inside the container sysfs is not effective — tune the host (or run
  the client with host networking where the sync tree lives on the host).
- One hsync process holds one instance regardless of how many
  sub-directories it watches — running several hsync folders on the same
  machine costs one instance each.

## Too many open files (descriptor limit)

**Symptom.** The client log shows a descriptor-exhaustion warning:

```console
[FD EXHAUSTED] file-descriptor limit reached (RLIMIT_NOFILE / fs.file-max): ...
```

**Cause.** The process exhausted its open-file descriptors. `RLIMIT_NOFILE` is
the per-process limit and the one hsync checks proactively at startup; the
system-wide kernel pool `fs.file-max` is the harder outer bound. Usually
caused by many concurrent connections or transfers, not by the watcher itself.

**What happens.** The watcher still tries the polling fallback (it holds fewer
descriptors); if the descriptors are truly exhausted, the client logs
`[WATCHER ERROR]` and keeps retrying with a growing backoff while periodic
resync (`RESYNC`) keeps your data reconciled.

**Diagnosis.** Check the per-process limit and the client's current
open-descriptor count (the newest `hsync` process):

```bash
ulimit -n
ls /proc/$(pgrep -n hsync)/fd | wc -l
```

**Remedy.** Raise the soft limit for the client's shell (up to its hard limit
`ulimit -Hn`) or its service unit's `LimitNOFILE=`, e.g.:

```bash
ulimit -n 4096
```

If the command fails, the hard limit is lower — raise the hard limit (or use
`LimitNOFILE=` in the unit) instead. Alternatively, reduce concurrent
connections/transfers (see the bandwidth and connection
settings in [Configuration](configuration.md)).

## An inbound transfer reports "received more bytes than the size declared by the remote (N bytes)"

**Symptom.** A download is aborted with `… received more bytes than the size
declared by the remote (N bytes)` even though `--max-inbound-size` is set much
higher than `N`.

**Cause.** `N` is **not** the configured cap: it is the size the remote party
declared for that file in its listing. The transfer aborts because the bytes
actually received exceed that declared size — the remote copy changed while it
was being transferred (or a peer served a copy inconsistent with the listing).
The absolute `--max-inbound-size` cap is a *different* check and reports
`exceeds the maximum download size (N bytes)`, with a number equal to your
configured MB value × 1 MiB.

**Remedy.** Nothing is wrong with the limit configuration. The transfer is a
*deferral*: once the source copy is stable — a file still being written, e.g.
by an acquisition or export job, cannot be transferred consistently — the peer
emits a `modified` event and the client re-queues the download immediately,
without waiting for the next resync cycle. If the source never stops changing,
the transfer keeps deferring; re-run the sync after the writing process
finishes.

## Conflicts are resolved by content, not by time

**Symptom.** Two devices edit the same file while apart; after they reconnect the
version that keeps the original name is not the one edited later, and the log
contains `[CLOCK MISMATCH]` or `[CLOCK DEGRADED]`.

**Cause.** The chronological tie-break runs only when the host can trust its
clock. In p2p mode the elected **master** declares its own clock the group basis
(`reference: local`) when it has no external anchor; a slave measures the round
trip and adopts that basis only when the two clocks agree within
`CORRECTED_MTIME_TIE_BREAK_BOUND_SECONDS`. A wider gap is a real mismatch, so the
slave publishes no correction and logs `[CLOCK MISMATCH]`; with no reachable
authority at all it logs `[CLOCK DEGRADED]`. When either side carries an unknown
timestamp, or the two edits are closer together than the measurement error (half
the probe round-trip, doubled for the peer), the deterministic content tie-break
decides instead. The losing version is still preserved as a `_conflicted_copy_`,
so nothing is lost.

**Remedy.**

- If the devices' clocks agree, no time source is required: the serving device's
  local basis is enough and the slave adopts it. Verify the clocks on both devices
  are set automatically; a slave outside the tie-break resolution reports the
  problem instead of mixing a second clock into the group.
- For an externally measured basis, configure `HSYNC_NTP_HOSTS` on the device
  that serves the group (or on every device that may be elected, or pin the
  serving one with `--prefer-master`). In server mode the server answers
  `/api/v1/time` and names itself the reference. A device that can reach a
  rendezvous node also recovers a coarse reference from it: the node echoes its
  own clock in every registration answer.
- A measurement expires after an hour and is re-taken at the start of each sync
  cycle (server mode and a p2p slave) or by the serving node's maintenance tick.
  A p2p slave re-verifies the master's basis at every cycle; `[CLOCK SYNC]`
  reports the anchor, the offset and the error right after a successful probe.
- A clock step (a manual change, a suspended VM, a late time-daemon correction)
  revokes trust immediately; the next `[CLOCK SYNC]` re-establishes it. On the
  serving device it re-establishes the local basis; every slave re-verifies it.
- A `clock` warning in the UI means exactly the same as the log line: no usable
  basis (`clock_unanchored`) or a measured mismatch (`clock_mismatch`). It
  disappears by itself when the basis is adopted again.
- While the clock is untrusted the device publishes no modification time at all
  (peers record it as unknown), so a wrong clock cannot leave a lasting bias in
  the shared history once it recovers.


## The master changed after a network partition

**Symptom.** A network split leaves both sides serving; when they reconnect one
device logs `[MASTER YIELD]` and becomes a client.

**Cause.** This is the designed convergence. No quorum is used — a lone survivor
must keep serving — so a split can briefly yield two masters. On the heal the
higher leadership term keeps the role (the side that took over most recently)
and the other yields.

**Remedy.** None needed. To pin which device should serve, set
`--prefer-master` on it; the preference applies whenever neither side is
currently serving.

## The primary device is not replaced when it disappears

**Symptom.** A device is switched off or loses its network, and the others keep
waiting instead of electing a new primary — for a couple of minutes when only a
discovery server is configured.

**Cause.** A peer record is expired only on evidence: mDNS counts the heartbeat
window, a discovery server its own answered-sample window and lease. Until that
expires, the group still believes the old primary is there.

**Remedy.** Nothing to change, but know what to look for in the log:

- `[MASTER UNREACHABLE] master … answered no transport in 3 consecutive
  attempts; removing it so the election can pick a live device` — the client acted
  on *positive* unreachability: every transport (direct connection, punched path,
  relay) failed in three consecutive rounds, so the record was dropped and the
  election ran immediately. A device that answers only intermittently never
  reaches that point: one round that reaches it resets the count.
- `[NO MASTER] No master elected after 60s: no other device was found.` — there is
  no second device running: start the client on it with the same shared password.
- `[NO MASTER] No master elected after 60s. All discovered peers may be
  configured with --never-master …` — the devices are there but none may serve:
  drop `--never-master` (or enable the primary role) on one of them.
- `Network connection lost: no local address` followed by
  `Network link restored: local address …` — the host itself had no network, so no
  device could be reached. The client recovers on its own.

## A folder keeps re-syncing or reports phantom conflicts

**Symptom.** The same files keep flipping between devices, deletions come back,
or the client reports conflicts on files nobody edited. The log may show a
SQLite error (`database disk image is malformed`, `file is not a database`) or a
cycle that never converges.

**Cause.** The per-folder state database (merge bases + deletion markers) is
stale, inconsistent or unreadable. It lives under the device directory, never
inside the synced folder:

```text
$XDG_STATE_HOME/hsync/device/syncstate/<uuid>.db
```

**Remedy.** Make the folder forget its sync history so the next cycle reconciles
it from scratch:

```bash
hsync state reset --folder ~/Photos
```

The command deletes only the merge bases and the deletion markers of that
folder. Synced files, `.hsyncignore`, the `.hsyncfolder` marker, the device
identity and the trusted fingerprints are never touched, and nothing is
transferred by the command itself. It refuses while another `hsync` process is
syncing the same folder — stop that process first.

It is also how a folder that lost its `.hsyncfolder` marker is recovered. A
folder that still tracks files but has no marker is treated as an unavailable
mount point, so the client stops it whole instead of writing a marker into an
empty directory (which would read as "every file was deleted"). Reconnect the
drive if it is simply not mounted; if the marker was deleted and the files are
there, run `hsync state reset` for that folder: with no state left, the next
cycle records the marker again.

What to expect on the next sync:

- every file is scanned and hashed again, so the first cycle is slower;
- files that are identical on both sides are not transferred;
- differences are resolved with the normal causal rules, and a conflict copy is
  preserved when both sides changed;
- deletions performed shortly before the reset can be undone (a file may come
  back) because the deletion markers were forgotten.

Then check what the next sync would transfer, without moving anything:

```bash
hsync state reset --folder ~/Photos --json
hsync server --server-url server.example.com -b photos -p ~/Photos --dry-run
```

If the state database is unreadable, move it aside instead of failing (the file
is kept for inspection):

```bash
hsync state reset --folder ~/Photos --quarantine
```

`--json` prints `folder`, `folder_id`, `db`, `found`, `versions_deleted`,
`tombstones_deleted` and `quarantined` for scripts and support tickets.
