# Examples — p2p Mode

> Back to [Examples](examples.md)

Recipes for **p2p** deployments. No server or API key is needed: peers find
each other over mDNS on a local network, or through a discovery server across
networks (see [Sync across networks](p2p-rendezvous.md)).

## Conventions

A keyless p2p group is **read-only**, so write-capable runs (the default, and
`upload-only`) need a shared secret, set to the same value on every device:

```bash
export HSYNC_P2P_PASSPHRASE="a-long-shared-password"
```

`--sync-direction download-only` can run without it if you add
`--allow-unauthenticated-p2p`. See
[p2p Mode → Security & Pairing](p2p-mode.md#security--pairing).

To try two peers on **one** machine, give each its own device directory,
otherwise they share one identity and ignore each other:

```bash
HSYNC_P2P_PASSPHRASE="a-long-shared-password" \
HSYNC_DEVICE_DIR=~/.local/state/hsync/device-alt \
  hsync p2p -b shared -p ~/Other
```

## 2.1 Sync a folder between two devices on the same Wi-Fi

On device A (the master):
```bash
HSYNC_P2P_PASSPHRASE="a-long-shared-password" hsync p2p -b shared -p ~/Shared
```

On device B (the slave):
```bash
HSYNC_P2P_PASSPHRASE="a-long-shared-password" hsync p2p -b shared -p ~/Shared
```

Changes appear in real time.

## 2.2 Sync photo library across devices without internet

```bash
HSYNC_P2P_PASSPHRASE="a-long-shared-password" hsync p2p -b photos -p ~/Pictures
```

Every device on the LAN with the same bucket name syncs directly.

## 2.3 Backup laptop to a local NAS / always-on PC

On the NAS (prefer it as master):
```bash
HSYNC_P2P_PASSPHRASE="a-long-shared-password" hsync p2p -b backup -p /mnt/data/backup --prefer-master
```

On the laptop (slave):
```bash
HSYNC_P2P_PASSPHRASE="a-long-shared-password" hsync p2p -b backup -p ~/Backup \
  --sync-direction upload-only --deletion-policy keep
```

`upload-only` pushes only; `--deletion-policy keep` keeps files removed on the
laptop on the NAS.

## 2.4 Keep a peer in sync but never let it become master

```bash
HSYNC_P2P_PASSPHRASE="a-long-shared-password" hsync p2p -b shared -p ~/Shared --never-master
```

For intermittently connected or low-resource devices.

## 2.5 One-shot p2p sync (no continuous listening)

```bash
HSYNC_P2P_PASSPHRASE="a-long-shared-password" hsync p2p -b shared -p ~/Shared --once
```

`--once` runs one slave cycle and exits.

## 2.6 Read-only p2p slave (download-only)

```bash
hsync p2p -b shared -p ~/Shared --sync-direction download-only
```

Receives changes, never uploads. Without a shared secret add
`--allow-unauthenticated-p2p`. On a non-empty folder it asks to confirm the
deletion risk (`--allow-deletions` answers in advance).

## 2.7 Multiple isolated groups on the same LAN

Group A:
```bash
HSYNC_P2P_PASSPHRASE="a-long-shared-password" hsync p2p -b shared -p ~/Shared --group team-a
```

Group B:
```bash
HSYNC_P2P_PASSPHRASE="a-long-shared-password" hsync p2p -b shared -p ~/Shared --group team-b
```

Different groups never see each other.

## 2.8 p2p with a fixed port (firewalled environments)

```bash
HSYNC_P2P_PASSPHRASE="a-long-shared-password" hsync p2p -b shared -p ~/Shared --listen-port 8080
```

Everything is served on that single port; open it in the firewall.

## 2.9 Cross-network group with a rendezvous

Devices on different networks meet through a discovery server instead of mDNS.
Point every device at the same one and opt in to UPnP so a device can publish
its master port:

```bash
# Same command on every device of the group.
HSYNC_P2P_PASSPHRASE="a-long-shared-password" hsync p2p -b mybucket -p ~/Sync \
  --rendezvous-server rdv.example.net --map-data-port
```

On a terminal the first contact prints the server's SHA-256 fingerprint and
asks you to confirm it once (answer `yes`); it is then remembered. To read the
fingerprint without trusting it:
`hsync trust rendezvous-server fingerprint rdv.example.net`.

Without a terminal (cron, systemd, CI) state the trust decision explicitly.
Accept the first sighting:

```bash
HSYNC_P2P_PASSPHRASE="a-long-shared-password" hsync p2p -b mybucket -p ~/Sync \
  --rendezvous-server rdv.example.net --rendezvous-server-tofu
```

Or, hardened, pin the fingerprint the operator published
(`hsync-rendezvous identity show`):

```bash
HSYNC_P2P_PASSPHRASE="a-long-shared-password" hsync p2p -b mybucket -p ~/Sync \
  --rendezvous-server rdv.example.net --rendezvous-server-fingerprint YOUR_RENDEZVOUS_FINGERPRINT
```

`--rendezvous-server-trust accept-new` also works unattended. `--insecure`
skips verification: loopback tests only.

A device that cannot map its port stays **slave-only** (it syncs but never
serves). Check the log: `Discovery: mDNS on the local network
 + discovery server(s) rdv.example.net:443 (cross-network; UPnP on)`. More in
[Sync across networks](p2p-rendezvous.md).

## Authentication (shared key)

A shared secret (`HSYNC_P2P_PASSPHRASE` or `HSYNC_P2P_KEY`) authorizes writes.
Without it the group is read-only: write-capable runs are refused with
`[AUTH REQUIRED]` unless they are `download-only` or use
`--allow-unauthenticated-writes` (fully trusted LAN only).

```bash
HSYNC_P2P_PASSPHRASE="a-long-shared-password" hsync p2p -b shared -p ~/Shared
```

See [Authentication — Client-Side](authentication.md) and
[p2p Mode → Security & Pairing](p2p-mode.md#security--pairing).

## See also

- [p2p Mode Guide](p2p-mode.md) — detailed walkthrough
- [Configuration — p2p Mode](configuration-p2p.md) — all p2p-mode options
- [Authentication — Client-Side](authentication.md) — hello handshake + auth diagrams
