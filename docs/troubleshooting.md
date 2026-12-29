# HSYNC Client — Troubleshooting

Fixes for problems you can see in the client's logs or behaviour: symptom →
cause → remedy. The log labels used here (e.g. `[WATCHER ERROR]`) are listed in
[Log Labels](log-labels.md).

## No peers are discovered

**Symptom.** The client starts, logs `Discovery: mDNS on the local network` (or
a rendezvous banner), but the peer list stays empty and no sync happens.

**Cause & remedy.**

- Devices on **different networks** cannot see each other over mDNS → configure
  a discovery server on every device: [Sync across networks](p2p-rendezvous.md).
- Same network but still nothing: mDNS is blocked (guest Wi-Fi, a phone hotspot
  with client isolation, some container or VPN interfaces) or the devices are on
  different VLANs. See the table in [Sync on the local network](p2p-lan.md).
- Peers listed but no sync → different `HSYNC_P2P_PASSPHRASE`/`HSYNC_P2P_KEY`,
  bucket or `--group`.
- The log shows `Discovery: mDNS on the local network  + discovery server …`
  although you wanted mDNS only → a rendezvous is configured; remove
  `--rendezvous-server` and unset `HSYNC_RENDEZVOUS_SERVER_ENDPOINTS`.
- With `--rendezvous-transport tcp` (or the desktop's **TLS/TCP only**) the
  discovery server must also serve TLS/TCP on the same port (`--tcp`, on by
  default; older nodes accept QUIC/UDP only). Otherwise the client fails within
  seconds with `Rendezvous … unreachable` (no answer on TCP) or
  `Rendezvous … not trusted` (unpinned node under the default `ask` policy).
  Use `--rendezvous-transport auto` (default) or have the node listen on TCP too.
- A device that **just joined** finds the others within a couple of seconds.
  The devices already running notice it at their next periodic query, which can
  take about 15 s. That delay is normal, not a failed discovery.
- The log repeats `Rendezvous … unreachable: timed out waiting for an ack` during
  a **large upload**: the upload fills the uplink and the discovery reply queues
  behind it. It is transient — the client retries with a growing backoff and only
  warns after three consecutive failures. If it persists with no upload running,
  check the node with `hsync trust rendezvous-server fingerprint HOST:PORT` and
  whether the network blocks UDP (see [Sync across networks](p2p-rendezvous.md)).

## The router refused the automatic port mapping (`upnp_refused`)

**Symptom.** With `--map-data-port` (or `HSYNC_MAP_DATA_PORT=true`) and a
rendezvous configured, the log shows:

```console
UPnP port mapping unavailable: the router did not accept the mapping of TCP PORT; the p2p endpoint is not reachable from outside (forward that port manually)
```

**Cause.** The router answered the UPnP discovery and then declined the mapping,
or it dropped the mapping of an earlier run (a router reboot drops every one);
that second case also logs
`UPnP mapping lost; withdrawing the advertised external endpoint`. The run
continues: the node publishes its LAN addresses and, when nothing else is
reachable, the rendezvous data relay carries the sync. Only peers on *another*
network lose the direct path. While the device serves as master the client
re-checks the mapping every few minutes, so a mapping the router accepts again is
restored.

A network with **no** gateway (phone hotspot, guest network, UPnP switched off)
is a different case: nothing is logged above debug level and nothing changes —
see [Sync across networks](p2p-rendezvous.md).

**Which side refuses.** Open the router's port-mapping table (port forwarding /
virtual server / NAT, and its UPnP section) and look for an entry with this
host's LAN address and `PORT`.

- **No entry, or the request is reported as rejected → the router blocks it.**
  Enable **UPnP / IGD** (also called *Universal Plug and Play*, *NAT-PMP*) and
  turn off its *secure mode* / ACL. If the firmware keeps refusing, forward the
  port manually (below).
- **The entry is there and peers still cannot connect → this host blocks it.** A
  firewall drops the inbound traffic. A VPN client or virtual adapter (Docker,
  VirtualBox) can also make the host talk to a gateway on the wrong interface.

**Remedy — forward the port on the router.**

1. Pin the listening port with `--listen-port` (`HSYNC_P2P_LISTEN_PORT`). The
   default `0` picks a new free port at every start.
2. Create the forward `TCP PORT → this host's LAN IP`, and reserve that address
   on the DHCP server.
3. Drop `--map-data-port` (or set `HSYNC_MAP_DATA_PORT=false`) so the client
   stops reporting a mapping the router will not create.

**Remedy — unblock this host.** Check the listener and the firewall:

```bash
ss -ltnp | grep PORT    # → one listener on PORT
sudo ufw status         # → the rule for PORT is listed
```

Allow the client and `PORT` inbound in whatever enforces the policy: `ufw`,
`firewalld` (`sudo firewall-cmd --add-port PORT/tcp`), a cloud security group,
the Defender Firewall prompt on Windows (grant it for the **private** network)
plus an inbound rule for the binary, or the macOS application firewall
(*System Settings → Network → Firewall → Options*). With a VPN up, disconnect it
while you test.

**Verification.** From another network, dial the forwarded port:

```bash
nc -vz YOUR_PUBLIC_IP PORT    # → succeeded!
```

**Behind another NAT (CGNAT).** A private WAN address on the router (`10.…`,
`172.16.…`–`172.31.…`, `192.168.…`, `100.64.…`–`100.127.…`) means the carrier owns
the public address and forwards nothing: neither a mapping nor a forward helps.
The sync still works through the rendezvous data relay, which the node offers
for buckets protected with group keys (or for any bucket with
`--relay-open-buckets`), unless it runs with `--no-relay`.

## A file or folder deleted while the link was down came back

**Symptom.** A file, or the folder that held it, was deleted while the other
device was unreachable (the log later shows `was deleted locally while offline`)
and it reappeared on the next sync — often the files stayed deleted while the
empty folder came back.

**Cause.** A deletion only wins over the other device's copy if that copy is
unchanged since the last sync. A remote copy that changed in the meantime is
kept (the newer content wins). Folders follow their content: when the last file
in one is deleted on a peer, the folder is removed there too. A large batch of
deletions is held by the
[mass-deletion guard](configuration.md#mass-deletion-guard) until you confirm it.

**Remedy.** Nothing to do: a pending deletion is applied as soon as the peer is
reachable again and survives a restart of either device. An empty folder you
*create on purpose* is kept on every device (it carries a `.hsynckeep` marker);
only folders emptied by a deletion disappear. The exception is a p2p device that
only receives (`--sync-direction download-only`): it mirrors the primary device,
so an empty folder the primary does not have is removed.

If the log says **`Mass-deletion guard tripped`**, the batch is waiting for
you. Confirm it from the ⚠ problems badge in hsync-desktop (on the CLI, rerun
once with `--no-mass-delete-guard`), or restore the files.

If the log says **`Sync stopped: the outgoing deletion guard tripped`** and
nothing changes, the folder lost *every* file it tracks: either a drive is
unmounted or everything was wiped, and the client cannot tell which. Reconnect
the drive — or, if you did remove everything, confirm the deletion from the ⚠
problems badge in hsync-desktop (on the CLI, rerun once with
`--no-mass-delete-guard`, which turns the guard off for that run). Each device
then moves the files into its own trash. If content still comes back *after*
that, attach both logs to a report.

## After a network change a device shows "Waiting…"

**Symptom.** The host lost its connection (Wi-Fi reconnect, cable unplugged,
another network) and regained it, and hsync-desktop shows **Waiting…**.

**Cause.** The node advertises the host's local address, so a network change must
be reconciled before peers can reach it again.

**Remedy.**

- The client recovers on its own within a second or two and says so in the log:
  `Network link restored: local address …`, then
  `mDNS discovery rebuilt after a network change: OLD -> NEW` and/or
  `Local address changed from OLD to NEW; republishing the rendezvous endpoint`.
- A serving node with no connected device is legitimately **Waiting…**. A
  **Primary node** waits for a device by design: the other side must find and
  connect to it.

## Server mode reconnects slowly

**Symptom.** In server mode the link drops and the status reads **Waiting…** and
then **Syncing…**.

**Cause.** Reconnects back off exponentially, capped at `--retry-delay` (up to
60 s).

**Remedy.**

- Recovery is prompt once the host regains connectivity: the client ends the
  backoff on the network change and resets the delay after a successful sync.
- If it still fails after the link is back, the problem is the server (see
  [Server mode](server-mode.md)): check the connection settings, the API key and
  the certificate pin/trust errors in the log.

## The file watcher degrades to polling (inotify limits)

**Symptom.** On Linux the client log shows a warning and the watcher switches
from the kernel inotify backend to polling:

```console
[WATCHER FALLBACK] inotify watch limit reached (fs.inotify.max_user_watches): ...
Switching to PollingObserver for '/path/to/bucket' (higher CPU usage, up to
~1 s event latency).
```

**Cause.** inotify has two per-user limits:

- `fs.inotify.max_user_instances` — how many watchers exist. Every hsync run
  holds one, and so do editors (VS Code), browsers and desktop services. The
  kernel default (often `128`) fills up easily on a desktop.
- `fs.inotify.max_user_watches` — one watch per watched sub-directory. A very
  deep synced tree can exhaust it. The client warns *needs N watches, limit M*
  and starts directly in polling mode when the tree alone exceeds the limit, and
  warns earlier while still on inotify.

Rather than block real-time sync, the client falls back to polling: higher CPU
usage and up to ~1 s of event latency, with periodic resync still covering any
missed event.

**Automatic recovery.** While degraded, the client periodically probes inotify.
Once the limits free up (or you raise them) it switches back without a restart
and logs:

```console
[WATCHER RESTORE] file watcher restored to inotify for '/path/to/bucket'.
```

**Diagnosis.** Check the limits and how many instances your user already holds:

```bash
cat /proc/sys/fs/inotify/max_user_instances
cat /proc/sys/fs/inotify/max_user_watches
find /proc/[0-9]*/fd -lname 'anon_inode:*inotify*' 2>/dev/null | wc -l
```

If the count is close to `max_user_instances`, the pool is saturated — a
machine-level condition, not an hsync bug.

**Remedy — raise the limits (recommended).**

```bash
sudo sysctl fs.inotify.max_user_instances=512
```

To keep the change across reboots:

```bash
echo fs.inotify.max_user_instances=512 \
  | sudo tee /etc/sysctl.d/99-hsync-inotify.conf
sudo sysctl --system
```

`max_user_watches` is raised the same way (e.g. `1048576` for very large
trees): replace the name in both commands.

**Remedy — free instances instead.** Close other watcher-heavy applications
(extra editor windows, idle browsers); the client restores inotify on its next
probe.

**Notes.**

- Inside containers the limits are the **host kernel's**: tune the host.
- Each hsync folder you run on a machine costs one instance.

## Too many open files (descriptor limit)

**Symptom.** The client log shows:

```console
[FD EXHAUSTED] file-descriptor limit reached (RLIMIT_NOFILE / fs.file-max): ...
```

**Cause.** The process ran out of open-file descriptors, usually from many
concurrent connections or transfers. `RLIMIT_NOFILE` is the per-process limit;
`fs.file-max` is the system-wide one.

**What happens.** The watcher tries the polling fallback; if descriptors are
truly exhausted the client logs `[WATCHER ERROR]` and keeps retrying with a
growing backoff, while periodic resync keeps your data reconciled.

**Diagnosis.**

```bash
ulimit -n
ls /proc/$(pgrep -n hsync)/fd | wc -l
```

**Remedy.** Raise the soft limit for the client's shell (up to `ulimit -Hn`) or
set `LimitNOFILE=` in its service unit:

```bash
ulimit -n 4096
```

If that fails, the hard limit is lower: raise it (or use `LimitNOFILE=`).
Alternatively reduce concurrent connections/transfers (see
[Configuration](configuration.md)).

## An inbound transfer reports "received more bytes than the size declared by the remote (N bytes)"

**Symptom.** A download is aborted with `… received more bytes than the size
declared by the remote (N bytes)` even though `--max-inbound-size` is set much
higher than `N`.

**Cause.** `N` is **not** your cap: it is the size the remote declared for that
file. The remote copy changed while it was being transferred. The
`--max-inbound-size` cap is a different check and reports
`exceeds the maximum download size (N bytes)`, with `N` equal to your MB value ×
1 MiB.

**Remedy.** Nothing is wrong with the limit. The transfer is deferred and
re-queued as soon as the source copy is stable. A file that is still being
written (e.g. by an acquisition or export job) cannot be transferred
consistently; if it never stops changing, re-run the sync after the writing
process finishes.

## Conflicts are resolved by content, not by time

**Symptom.** Two devices edit the same file while apart; after they reconnect the
version that keeps the original name is not the one edited later, and the log
contains `[CLOCK MISMATCH]` or `[CLOCK DEGRADED]`.

**Cause.** The newest-edit tie-break runs only when the device can trust its
clock. In p2p mode the elected **master** declares its own clock the group basis
and a slave adopts it only when the two clocks agree. A wider gap logs
`[CLOCK MISMATCH]`; with no reachable authority at all it logs
`[CLOCK DEGRADED]`. In both cases — and when the two edits are too close to
order reliably — a deterministic content rule decides. The losing version is
still preserved as a `_conflicted_copy_`, so nothing is lost. How it works
inside: [Conflict resolution](internal/conflict-resolution.md).

**Remedy.**

- Make sure the clocks of all devices are set automatically; if they agree, no
  time source is needed.
- For an externally measured basis, set `HSYNC_NTP_HOSTS` on the device that
  serves the group (or on every device that may be elected, or pin the serving
  one with `--prefer-master`). In server mode the server provides the time
  reference itself. A device that can reach a discovery server also gets a
  coarse reference from it.
- The measurement is re-taken regularly; `[CLOCK SYNC]` in the log reports the
  anchor, offset and error after a successful probe. A clock step (manual
  change, suspended VM, late time-daemon correction) revokes trust until the
  next `[CLOCK SYNC]`.
- A `clock` warning in the UI means the same as the log line (`clock_unanchored`:
  no usable basis; `clock_mismatch`: a measured mismatch) and disappears by
  itself when the basis is adopted again.
- While the clock is untrusted the device publishes no modification time, so a
  wrong clock cannot leave a lasting bias in the shared history.

## The master changed after a network partition

**Symptom.** A network split leaves both sides serving; when they reconnect one
device logs `[MASTER YIELD]` and becomes a client.

**Cause.** This is the designed convergence: a lone survivor must keep serving,
so a split can briefly yield two masters. When they reconnect, the side that took
over most recently keeps the role and the other yields.

**Remedy.** None needed. To pin which device should serve, set `--prefer-master`
on it; it applies whenever neither side is currently serving.

## The primary device is not replaced when it disappears

**Symptom.** A device is switched off or loses its network, and the others keep
waiting instead of electing a new primary — for a couple of minutes when only a
discovery server is configured.

**Cause.** A peer is dropped only on evidence (a missed heartbeat window, or an
expired lease on the discovery server). Until then the group still believes the
old primary is there.

**Remedy.** Nothing to change. Look for these log lines:

- `[MASTER UNREACHABLE] master … answered no transport in 3 consecutive
  attempts; removing it so the election can pick a live device` — every route to
  the master failed three rounds in a row, so it was dropped and the election ran
  immediately.
- `[NO MASTER] No master elected after 60s: no other device was found.` — no
  second device is running: start the client on it with the same shared password.
- `[NO MASTER] No master elected after 60s. All discovered peers may be
  configured with --never-master or --subdir …` — the devices are there but none
  may serve: drop those options (or enable the primary role) on one of them.
- `Network connection lost: no local address` followed by
  `Network link restored: local address …` — the host itself had no network. The
  client recovers on its own.

## A folder keeps re-syncing or reports phantom conflicts

**Symptom.** The same files keep flipping between devices, deletions come back,
or the client reports conflicts on files nobody edited. The log may show a
SQLite error (`database disk image is malformed`, `file is not a database`) or a
cycle that never converges.

**Cause.** The folder's state database (the sync history and deletion markers) is
stale, inconsistent or unreadable. It lives outside the synced folder:

```text
$XDG_STATE_HOME/hsync/device/syncstate/<uuid>.db
```

**Remedy.** Make the folder forget its sync history so the next cycle reconciles
it from scratch:

```bash
hsync state reset --folder ~/Photos
```

Only that folder's history and deletion markers are deleted. Your files,
`.hsyncignore`, the `.hsyncfolder` marker, the device identity and the trusted
fingerprints are untouched, and nothing is transferred by the command itself. It
refuses while another `hsync` process is syncing the same folder — stop that
process first.

It is also how you recover a folder that lost its `.hsyncfolder` marker. A
folder that still tracks files but has no marker is treated as an unmounted
drive, and the client stops it instead of writing a marker into an empty
directory (which would read as "every file was deleted"). Reconnect the drive if
it is simply not mounted; if the marker was deleted and the files are there, run
`hsync state reset` and the next cycle records the marker again.

What to expect on the next sync:

- every file is scanned and hashed again, so the first cycle is slower;
- files identical on both sides are not transferred;
- differences are resolved with the normal rules, and a conflict copy is kept
  when both sides changed;
- deletions made shortly before the reset can be undone (a file may come back).

To see what the next sync would transfer without moving anything:

```bash
hsync server --server-url server.example.com -b photos -p ~/Photos --dry-run
```

If the state database is unreadable, move it aside instead (the file is kept for
inspection):

```bash
hsync state reset --folder ~/Photos --quarantine
```

`hsync state reset --json` prints `folder`, `folder_id`, `db`, `found`,
`versions_deleted`, `tombstones_deleted` and `quarantined` for scripts and
support tickets.
