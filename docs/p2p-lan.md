# Sync on the local network (mDNS)

How to run `hsync p2p` with **mDNS only**: peers find each other on the same
local network, with no server and no discovery server.

> First sync with two devices? Start from
> [Getting Started — p2p Mode](getting-started-p2p.md). For devices on
> different networks see [p2p-rendezvous.md](p2p-rendezvous.md).

## Before you start

- Both devices are on the **same local network** (mDNS does not cross routers).
- For a write-capable run, both sides share the same secret:
  `HSYNC_P2P_PASSPHRASE="a-long-shared-password"`.
- A read-only peer (`--sync-direction download-only`) can run without a secret,
  but you must acknowledge it (a terminal prompt, or
  `--allow-unauthenticated-p2p`).

mDNS works over IPv4 and IPv6. IPv6 link-local addresses are not published, so
an IPv6-only LAN syncs through its ULA or global addresses.

## Run it

```bash
HSYNC_P2P_PASSPHRASE="a-long-shared-password" hsync p2p -b mybucket -p /srv/hsync
```

Nothing else is required: without `--rendezvous-server` or
`HSYNC_RENDEZVOUS_SERVER_ENDPOINTS`, `hsync p2p` never contacts a discovery
server. At startup the client logs:

```text
Discovery: mDNS on the local network (no discovery server configured)
```

If the line contains `+ discovery server(s) HOST:PORT`, a discovery server is
configured: remove `--rendezvous-server` and unset
`HSYNC_RENDEZVOUS_SERVER_ENDPOINTS` to go back to mDNS only.

## Keep groups apart

The bucket isolates the sync set; `--group` adds a label peers must share:

```bash
HSYNC_P2P_PASSPHRASE="a-long-shared-password" hsync p2p -b mybucket -p /srv/hsync --group home
```

All options: [Configuration — p2p Mode](configuration-p2p.md#p2p-mode-options).

## Control the election (optional)

```bash
# Always/never become the sync coordinator for this bucket.
HSYNC_P2P_PASSPHRASE="a-long-shared-password" hsync p2p -b mybucket -p /srv/hsync --prefer-master
HSYNC_P2P_PASSPHRASE="a-long-shared-password" hsync p2p -b mybucket -p /srv/hsync --never-master
```

For one-shot runs, `--peer-rendezvous-timeout SECONDS` (default `0` = wait
indefinitely) limits the wait for peers.

## Verify it works

- The peer list grows in the logs as peers appear.
- With `--prefer-master` on one side and `--never-master` on the other, the
  coordinator is predictable; the slave logs the master it elected.
- A file created on the coordinator appears on the other device.

## Troubleshoot

| Symptom | Likely cause |
|---|---|
| No peers discovered | Different networks/VLANs, or mDNS/firewall blocked (guest Wi-Fi, container networks, a denied macOS Local Network or Windows firewall prompt — see [p2p troubleshooting](p2p-mode.md#peers-not-discovering-each-other)) → use [p2p across networks](p2p-rendezvous.md). |
| Peers seen, no sync | Different `HSYNC_P2P_PASSPHRASE`/`HSYNC_P2P_KEY`, bucket or `--group`. |
| Writes refused | No shared secret on one side: set the same one, or use `--sync-direction download-only`. |

More: [Troubleshooting](troubleshooting.md) and [FAQ — p2p Mode](faq-p2p.md).
How it works inside: [p2p Internals](internal/p2p-internals.md).
