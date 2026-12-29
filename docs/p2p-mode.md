# HSYNC p2p Mode (P2P Synchronization)

p2p mode lets devices synchronize files directly with each other, without an
HSYNC server. Peers find each other with **mDNS on the local network**, and
optionally through a discovery server when they are on different networks. With
no discovery server only mDNS runs; with one, both run together, so a device
next to you is still found locally.

> **Quick links**
> - First sync, step by step → [Getting Started — p2p Mode](getting-started-p2p.md)
> - Options and environment variables → [Configuration — p2p Mode](configuration-p2p.md#p2p-mode-options)
> - Recipes → [Examples](examples.md)
> - Same network (mDNS) → [p2p on the local network](p2p-lan.md)
> - Different networks → [p2p across networks](p2p-rendezvous.md)
> - Server vs p2p → [Sync Modes](sync-modes.md)
> - How it works inside: [p2p Internals](internal/p2p-internals.md)

## Overview

```mermaid
flowchart TB
    subgraph "② p2p Mode (P2P)"
        C2A[Client A<br/>Master] <-->|"sync"| C2B[Client B]
        C2A <-->|"sync"| C2C[Client C]
    end

    subgraph "① Client-Server Mode"
        C1A[Client A] -->|"sync"| S[Server]
        C1B[Client B] -->|"sync"| S
        C1C[Client C] -->|"sync"| S
    end
```

- **No server, no setup**: peers are found automatically and every connection
  is encrypted.
- **Automatic master**: the peers elect one coordinator (see
  [Master Election](#master-election)); `--never-master` keeps a device out of
  the election.
- **Real-time and bidirectional**: any peer can create, modify or delete files;
  continuous mode is the default.
- **Directional**: slaves can be `upload-only` or `download-only`
  (`--sync-direction`).
- **Peer-assisted downloads**: a file can be fetched from other peers that
  already have it, with the master as fallback.
- **Early transfer**: with `--early-transfer`, large new files are copied while
  they are still being written (see
  [Configuration](configuration.md#early-transfer-of-large-files)).
- **Authentication**: a shared secret authenticates all traffic; without one,
  p2p is read-only.

## How It Works

1. **Discovery**: every device announces itself on the local network (mDNS),
   so there are no IP addresses to configure.
2. **Election**: the peers agree on a single **master** that coordinates sync.
3. **Sync**: peers connect to the master over an encrypted channel. Afterwards
   every change (create, modify, delete, rename) is propagated in real time, in
   both directions. Deletions follow `--deletion-policy` (see
   [Configuration](configuration.md#deletions)). No peer is authoritative:
   concurrent edits are resolved causally (see
   [Conflict Resolution](internal/conflict-resolution.md)).

<p align="center">
  <img src="assets/p2p-master-election.gif" alt="P2P master election and peer-assisted sync — A is elected master and coordinates sync; B downloads a file directly from C after A resolves the source; when A goes offline, B takes over as master; when A returns it rejoins and peers keep syncing peer-to-peer with the master as fallback">
</p>

> **Important — local-only files.** In the default **bidirectional** direction,
> files that exist only on this peer are **uploaded** to the master, not
> deleted. A local-only file is removed only when:
> - `--sync-direction download-only` (the slave mirrors the master), or
> - a deletion recorded while this peer was offline reaches it.
>
> See [Sync Modes — p2p](sync-modes-p2p.md).

## Continuous Mode (Default)

The client stays active indefinitely, even when no peers are found, and
propagates file changes in real time. It waits for peers without a time limit
(`--peer-rendezvous-timeout 0`). This suits always-on services, NAS
deployments and peers that come and go. Pass `--once` to sync once and exit.

| Situation | Log message | What happens |
|-----------|-------------|--------------|
| No peers yet | "Waiting for peers to join..." | Keeps looking |
| All peers gone | "All peers disconnected, waiting for new peers..." | Keeps looking |
| Master role changes | "No longer master, switching to client mode..." | Restarts as client |
| Network address changes | `Network link restored: local address …` | Re-announces itself; no restart |

```console
HSYNC_P2P_PASSPHRASE="a-long-shared-password" hsync p2p -b photos -p ~/Pictures

[INFO] p2p mode enabled
[INFO] Continuous mode enabled - will wait indefinitely for peers
[INFO] Waiting for peers to join...
[INFO] Peer discovered: laptop-001 at 192.168.1.100:54321
[INFO] This client is the MASTER - acting as sync coordinator
[INFO] Press Ctrl+C to stop...
```

### Peer-Assisted Downloads

When a file is on the master and on other peers that run in continuous mode, a
peer can download it from them instead of from the master. The downloaded
file is always verified against the master's hash, and the master remains the
fallback. A busy peer is skipped, never treated as broken.

`--peer-role leech` downloads from peers without serving others;
`--no-fetch-from-peers` turns the feature off. Settings are in
[Configuration — p2p Mode](configuration-p2p.md).

## Options & Environment Variables

All p2p options and `HSYNC_*` variables are in
[Configuration — p2p Mode](configuration-p2p.md).

> **The client refuses to start if:**
> - `--prefer-master` is combined with `--sync-direction upload-only` or
>   `download-only` (the master must stay bidirectional).
> - `--prefer-master` and `--never-master` are used together.
> - `--prefer-master` is combined with `--subdir` (the master serves its whole
>   folder).

## Security & Pairing

p2p mode is **HTTPS/WSS only** (TLS 1.3): every connection is encrypted, and you don't
manage certificates. Trust is established the first time you connect
(trust-on-first-use): the elected master presents a persistent self-signed
certificate and peers pin its SHA-256 fingerprint.

- **Shared secret** — set the same secret on every peer. It is given only
  through the environment, never as a flag: `HSYNC_P2P_PASSPHRASE` (at least 12
  characters, the usual choice) or `HSYNC_P2P_KEY` (a raw group key of at least
  32 characters). The key never leaves the device: each request carries a token
  derived from it and bound to the certificate of the peer it is sent to, so a
  device that impersonates a peer learns nothing it can reuse. Use a secret
  unique to this group:

  ```bash
  # All peers must use the same password
  export HSYNC_P2P_PASSPHRASE="a-long-shared-password"
  hsync p2p -b photos -p ~/Pictures
  ```

- **No secret = read-only** — peers can still discover each other and
  download, but a write-capable run is refused with `[AUTH REQUIRED]` and
  mutating requests get `403`. Only `--sync-direction download-only` can run
  without a secret, and you must still confirm it (a terminal prompt, or
  `--allow-unauthenticated-p2p` / `HSYNC_P2P_ALLOW_UNAUTHENTICATED=true`). With
  a discovery server only the flag or variable counts, and anyone who knows the
  bucket name can read it.
- **Dangerous opt-in** — `--allow-unauthenticated-writes` or
  `HSYNC_P2P_ALLOW_UNAUTHENTICATED_WRITES=true` permits writes without a secret.
  Use it only on a fully trusted network. A terminal prompt or
  `--allow-deletions` never enables it.
- **Master trust policy (`--p2p-trust`)** — decides what happens the first time
  the elected master is seen: `ask` (default) confirms its fingerprint on a
  terminal and refuses it when there is none, `accept-new` pins it silently,
  `auto` enforces a stored pin and otherwise pins the first sighting, and
  `strict` refuses it until it is pinned. A refused first-seen certificate is
  logged as `[PAIRING NEEDED]`: confirm its fingerprint through a channel you
  control, then pin it. The steps are in
  [FAQ — p2p Mode → Security & Safety](faq-p2p.md#security--safety).
  Peers that serve downloads follow the same policy and never become trusted
  masters: under `ask` and `strict` only devices you already trust are used;
  under `accept-new` and `auto` they are pinned on first use in a store of their
  own (`<pin file>_sources.json`).
- **Managing pins** — verify a fingerprint out of band before pinning it:

  ```bash
  hsync trust peer list    # device-id|bucket fingerprint (name)
  hsync trust peer list --json   # machine-readable
  hsync trust peer add DEVICE_ID sha256:FINGERPRINT --bucket BUCKET_NAME
  hsync trust peer remove DEVICE_ID --bucket BUCKET_NAME   # like ssh-keygen -R
  ```

  `remove` forgets the pin, so the peer is prompted again at the next
  connection. Discovery servers have their own pins:
  `hsync trust rendezvous-server …`, see [Sync across networks](p2p-rendezvous.md).

> How it works inside:
> [p2p Internals → Transport Security](internal/p2p-internals.md#transport-security-internals).

## Device Identity

Every hsync installation has **one persistent device identity**: a stable
21-character **device ID** plus the TLS keypair used for p2p. They live in the
device directory (`HSYNC_DEVICE_DIR`, default `$XDG_STATE_HOME/hsync/device/`
or `~/.local/state/hsync/device/`), together with the sync-state databases.
See also [FAQ — p2p Mode → Device Identity](faq-p2p.md#device-identity).

| File | Content | Permissions |
|------|---------|-------------|
| `device_id` | The device ID | `0600` |
| `device_name` | The name saved with `hsync device rename`, if any | `0600` |
| `p2p_master_cert.pem` / `p2p_master_key.pem` | The p2p keypair | `0600` |

- **The name is a label**: peers show the [device name](configuration.md#device-name)
  next to the device ID and remember the last one, so an offline device stays
  recognisable. Check the fingerprint, not the name, before trusting a device.
- **Pins survive restarts**: a restarted master is recognised by its peers.
- **Key rotation is detectable**: if you delete only the `*.pem` files, peers
  see a changed fingerprint for a known device and refuse the connection
  (`[FINGERPRINT CHANGED]`). Re-pin with `hsync trust peer add`, or forget the
  pin with `hsync trust peer remove` to be prompted again.
- **An unreadable `device_id` stops hsync**: replacing it would turn this
  device into another one for its peers. Fix the file permissions or the disk.
- **Copying the device directory clones the device**: keep it private. If a
  clone appears on the network, hsync refuses to sync with it
  (`[SECURITY] Duplicate device identity`).

### Multiple instances on one host

- **Different buckets** work out of the box.
- **Same bucket** needs a separate identity for the second instance:

  ```bash
  HSYNC_P2P_PASSPHRASE="a-long-shared-password" \
  HSYNC_DEVICE_DIR=~/.local/state/hsync/device-alt \
    hsync p2p -b photos -p ~/Other
  ```

### One process per directory

Two hsync processes can never sync the **same local directory** at the same
time, whatever the buckets. The second one refuses to start with an error naming
the directory and the PID of the first. The lock is released automatically,
even if the process is killed.

## Group Filtering

`--group` separates hsync instances on the same network. Two peers see each
other **only** when their groups are exactly equal; "no group" counts as a
group of its own, so a groupless peer never bridges two named groups.

```bash
export HSYNC_P2P_PASSPHRASE="a-long-shared-password"

# Team A and team B ignore each other
hsync p2p -b project -p ~/Projects --group "team-a"
hsync p2p -b project -p ~/Projects --group "team-b"

# No group: sees only other peers without a group
hsync p2p -b project -p ~/Projects
```

Typical uses: separate teams, dev vs prod, or several projects that share a
bucket name.

## Master Election

Each peer runs the same algorithm, so all peers agree on the same master.
Criteria, highest priority first:

| Priority | Criterion | Meaning |
|----------|-----------|---------|
| 1 | Already serving | A serving master keeps the role, so a newcomer never disrupts it |
| 2 | Leadership term | If two masters meet after a network split heals, the most recent one stays |
| 3 | `--prefer-master` | An operator-preferred peer wins over ordinary peers (not over a serving master) |
| 4 | Bidirectional | `bidirectional` peers beat `upload-only` / `download-only` |
| 5 | Lowest CID | Final tiebreaker: the lowest Client ID wins |

Peers started with `--never-master` or `--subdir` are removed from the candidate pool first,
so they are never elected.

- The election works the same on a local network and across networks.
- With a shared secret, a device ignores the role flags of a peer unless their
  signature verifies, so a stranger on an open discovery server can be listed
  but never becomes master. Without a secret the flags are trusted as received:
  set `HSYNC_P2P_KEY` (or `HSYNC_P2P_PASSPHRASE`) on every device that uses a
  public discovery server.
- If the master goes offline, a new election takes place among the others.
- If a non-bidirectional peer is elected (no bidirectional peers available), a
  **WARNING** is logged.
- If **all** peers are `--never-master` or `--subdir`, no master is elected; after 60 s a
  `[NO MASTER]` warning is logged.

Examples:

```text
A: CID=abc123, bidirectional      B: CID=def456, bidirectional
→ A wins (lowest CID)

A: CID=abc123, upload-only        B: CID=xyz789, bidirectional
→ B wins (bidirectional preferred, despite the higher CID)

A: CID=abc123, never_master       B: CID=def456, bidirectional
→ B wins (A is excluded)
```

How it works inside:
[p2p Internals → Master Election Algorithm](internal/p2p-internals.md#master-election-algorithm).

## Use Cases & Recipes

Copy-paste recipes (home sync, office sharing, NAS backup, one-shot sync,
read-only slaves, isolated groups, fixed ports) are in
[Examples → p2p Examples](examples.md).

### Deletion Risk Warning

A **download-only** peer mirrors the other devices: at the first sync it
**removes** local files that the others do not have. When you start
`--sync-direction download-only` on a non-empty folder, the client warns and
asks for confirmation. A bidirectional peer is never asked: it uploads its
local-only files instead.

```bash
export HSYNC_P2P_PASSPHRASE="a-long-shared-password"

# Asks for confirmation (download-only into a non-empty folder)
hsync p2p -b photos -p ~/Pictures --sync-direction download-only

# Accept it in advance (scripts, services: no terminal to answer)
hsync p2p -b photos -p ~/Pictures --sync-direction download-only --allow-deletions
```

No warning is shown when the folder is empty or with `--deletion-policy keep`.

## Troubleshooting

### Peers Not Discovering Each Other

1. **Open the firewall**: peers discover each other over mDNS on **UDP 5353**
   and then connect to the master's **TCP** port (`--listen-port`, chosen by
   the OS by default). Allow both on the host:
   - **macOS 15+**: the first local-network access raises the **Local Network**
     permission (System Settings → Privacy & Security → Local Network). If it
     was denied, mDNS stays blocked: allow the terminal (or the client binary)
     there. The master also needs the firewall prompt to accept incoming
     connections.
   - **Windows**: allow the client on the **Private** network profile when the
     Windows Defender Firewall prompt appears, or add an inbound rule for its
     port.
2. **Check the network**: all devices must be on the same subnet, or use a
   discovery server ([p2p across networks](p2p-rendezvous.md)).
3. **Wait longer**: `--peer-rendezvous-timeout 15` for slower networks,
   `--peer-rendezvous-timeout 0` to wait indefinitely for the first peer.
4. **Container?** mDNS cannot cross the default container bridge network, so
   peers are never found. Use host networking (e.g.
   `docker run --network host ...`); the client logs a warning when it detects
   a container.

### Authentication Failures

Make sure all peers use the exact same `HSYNC_P2P_PASSPHRASE` (or
`HSYNC_P2P_KEY`), and look for "401 Unauthorized" in the logs.

### Port Conflicts

The default `--listen-port 0` avoids conflicts; use `--listen-port 9000` only if
you need a fixed port.

See [Sync Modes](sync-modes.md) for the Server vs p2p comparison.
