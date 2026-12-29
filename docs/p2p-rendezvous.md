# Sync across networks (rendezvous)

How to run `hsync p2p` when the devices are **not** on the same local network:
they find each other through a discovery server (an `hsync-rendezvous` node,
"the node" below). mDNS stays active on the same client, so a device next to
you is still found directly.

> Same local network? Use [p2p on the local network](p2p-lan.md). Options and
> variables: [Configuration — p2p Mode](configuration-p2p.md#p2p-mode-options).

## Before you start

- A reachable discovery server: its host or IP and its port (default `443`,
  used for both QUIC/UDP and TLS/TCP).
- The **same discovery server** configured on every device of the group.
- **Trust in the node.** On a terminal the client shows the node's SHA-256
  fingerprint on first contact and asks you to confirm it once (like `ssh`).
  Without a terminal there is no prompt, so decide explicitly: pin
  `--rendezvous-server-fingerprint sha256:<hex>`, or accept the first sighting
  with `--rendezvous-server-tofu`. Read a fingerprint without trusting it with
  `hsync trust rendezvous-server fingerprint <host>`. `--insecure` disables
  verification and is meant for loopback/tests only. The operator prints the
  fingerprint with `hsync-rendezvous identity show`; pin it for unattended or
  security-sensitive setups.
- A **group key** if the node is private (`--private`) or the bucket is
  protected. Supply it as `HSYNC_P2P_PASSPHRASE` (at least 12 characters) or
  `HSYNC_P2P_KEY` (at least 32 characters). The node holds the **raw derived
  key** in its `bucket=<key>` line: for a passphrase group, get it once with
  `hsync derive-group-key --bucket NAME` (the key is specific to the bucket)
  and give the 64-hex output to the operator. An open
  node with no protected buckets needs no key.
  Node setup: [rendezvous usage → Group keys](https://github.com/albertsdk/hsync-rendezvous/blob/main/docs/usage.md#group-keys---keys-fd----keys-file).
  HSYNC Desktop does this for you: set the same shared password on every device
  (see the [desktop guide](https://github.com/albertsdk/hsync-desktop/blob/main/docs/secrets.md#the-search-server-uses-the-same-password)).

## Run it

First contact on a terminal: the client prints the fingerprint and asks you to
confirm it. Answer `yes` once; the pin is remembered.

```bash
HSYNC_P2P_PASSPHRASE="a-long-shared-password" hsync p2p --rendezvous-server rdv.example.net \
  -b mybucket -p /srv/hsync
```

Without a terminal, accept the first sighting explicitly:

```bash
HSYNC_P2P_PASSPHRASE="a-long-shared-password" hsync p2p --rendezvous-server rdv.example.net \
  -b mybucket -p /srv/hsync --rendezvous-server-tofu
```

Pinned (the hardened form). Replace `YOUR_RENDEZVOUS_FINGERPRINT` with the
operator's `sha256:<hex>` value:

```bash
HSYNC_P2P_PASSPHRASE="a-long-shared-password" hsync p2p --rendezvous-server rdv.example.net \
  -b mybucket -p /srv/hsync \
  --rendezvous-server-fingerprint YOUR_RENDEZVOUS_FINGERPRINT
```

## More than one discovery server

Repeat `--rendezvous-server` to use several servers. The client talks to each
one it can reach, pins each separately, and merges the peers it learns into one
list. If one server stops answering, discovery continues through the others.

```text
hsync p2p -b shared \
  --rendezvous-server rdv-a.example.net \
  --rendezvous-server rdv-b.example.net:8443 \
  --rendezvous-server-fingerprint rdv-a.example.net:443=sha256:aaaa... \
  --rendezvous-server-fingerprint rdv-b.example.net:8443=sha256:bbbb...
```

The servers do not share their lists: a peer registered only on server A is
invisible to a client that can reach only server B.

`HSYNC_RENDEZVOUS_SERVER_ENDPOINTS=rdv-a.example.net,rdv-b.example.net:8443`
sets the same list. Each entry is `HOST[:PORT]`: `rdv.example.net`,
`rdv.example.net:8443`, `[2001:db8::1]` or `[2001:db8::1]:8443` (no scheme, no
path). The port is used for both QUIC/UDP and TLS/TCP; the default is `443`.

## Manage the known hosts

Accepted fingerprints are stored in
`$XDG_STATE_HOME/hsync/rendezvous_server_known_hosts.json` (or
`~/.local/state/hsync/rendezvous_server_known_hosts.json`;
`HSYNC_RENDEZVOUS_SERVER_TRUST_FILE` overrides the path) and managed like SSH's
known hosts:

```bash
hsync trust rendezvous-server fingerprint rdv.example.net   # read the node's fingerprint (no trust)
hsync trust rendezvous-server add rdv.example.net sha256:FINGERPRINT
hsync trust rendezvous-server list        # show pinned nodes
hsync trust rendezvous-server list --json # machine-readable
hsync trust rendezvous-server show rdv.example.net
hsync trust rendezvous-server remove rdv.example.net   # like ssh-keygen -R
```

Every new pin is announced with the file that stores it:

```text
Permanently added 'rdv.example.net:443' (SHA256) to the list of known hosts (~/.local/state/hsync/rendezvous_server_known_hosts.json).
```

`--rendezvous-server-trust` selects the policy explicitly (`ask`, `accept-new`,
`strict`, `none`); `--rendezvous-server-fingerprint` implies `strict` and
`--rendezvous-server-tofu` implies `accept-new`. Without a terminal, the `ask`
default refuses the node (local-network sync keeps working), so automation must
opt in explicitly.

Service units can pass the same inputs as environment variables
(`HSYNC_RENDEZVOUS_SERVER_ENDPOINTS`, `HSYNC_RENDEZVOUS_SERVER_FINGERPRINTS`,
`HSYNC_RENDEZVOUS_SERVER_TOFU`, `HSYNC_RENDEZVOUS_SERVER_TRUST`).

## Transport

The node accepts **QUIC/UDP** and **TLS/TCP** on the same ports. Choose with
`--rendezvous-transport` (env `HSYNC_RENDEZVOUS_TRANSPORT`):

- `auto` (default): tries both and uses the first that connects, preferring
  QUIC. It remembers the winner per node and re-checks QUIC after a few minutes
  or a network change. A trust or protocol error never triggers a fallback; only
  a failed connection does.
- `quic` / `tcp`: use one transport only.

Use `tcp` when UDP is filtered entirely (guest network, corporate firewall).
Everything works the same, with the same certificate fingerprint.

## Let the node be reachable

To be reachable from outside, the elected master must publish a TCP endpoint.
With a discovery server, the client can map its port with **UPnP** (opt-in:
`--map-data-port` or `HSYNC_MAP_DATA_PORT=true`). Without a mapping it publishes
the public address the node sees plus its LAN address, which is enough with a
forwarded port or a public IPv4.

The client publishes several addresses and peers try them LAN-first. Two
devices behind the same NAT therefore connect locally even when the router has
no NAT loopback. If no address is reachable, the client retries instead of
failing.

UPnP is best-effort and never fatal. A network without UPnP (phone hotspot,
guest network, UPnP switched off) reports that no gateway was found and keeps
the LAN address. If the router refuses the mapping, the client warns and names
the port to forward. Mappings are re-checked periodically, so a router reboot
is repaired automatically. Persistent refusals:
[Troubleshooting → The router refused the automatic port mapping](troubleshooting.md#the-router-refused-the-automatic-port-mapping-upnp_refused).

## Behind carrier-grade NAT (mobile, hotspot, guest network)

When no address is reachable at all (a phone hotspot, or a router with a data
SIM, where the carrier owns the only public address), the node relays the data.
By default the node relays only buckets protected with group keys (every bucket
of a private node), so give the node the bucket's group key and set the same
`HSYNC_P2P_KEY` or `HSYNC_P2P_PASSPHRASE` on the devices. Then look for these
lines:

```text
[RELAY] listening on the rendezvous — peers without a reachable inbound port can sync through it
[RELAY] master <cid> has no reachable inbound port; relaying the data plane through the rendezvous
```

The node forwards the encrypted traffic without decrypting it: it sees neither
file names nor content, only which devices are paired and how much they
exchange. The operator can also relay open buckets with `--relay-open-buckets`,
or disable relaying with `--no-relay` (`HSYNC_RENDEZVOUS_RELAY=0`). If the node
does not relay the bucket and no direct route exists, the client logs a warning
naming the fix, and keeps retrying; HSYNC Desktop shows it as a notification.

- A relayed sync is slower: every byte takes two legs and shares the node's
  uplink.
- Only the **master** is reached through the relay; a peer that cannot be
  reached directly is skipped for peer-assisted downloads.
- The master re-offers the relay whenever the node drops it, so the group
  recovers on its own.
- The node ends each relay session at a volume or time limit (4 GiB and one hour
  by default). The client pairs a new session and transfers resume.

## Confirm which plan is active

```text
Discovery: mDNS on the local network + discovery server(s) rdv.example.net:443 (cross-network; UPnP off)
```

`UPnP on` appears only with `--map-data-port`. The master logs `[READY]` only
once its endpoint is published to the node, so it means "reachable", not just
"started".

The master election is the same as on a local network: see
[p2p mode → Master Election](p2p-mode.md#master-election).

## Verify registration

```bash
# The other device should list this peer after a short while.
HSYNC_P2P_PASSPHRASE="a-long-shared-password" hsync p2p --rendezvous-server rdv.example.net \
  -b mybucket -p /srv/hsync
```

Each block is self-contained, so paste the whole thing. Add
`--rendezvous-server-tofu` (or a pin) only for a run without a terminal. Look
for the discovery banner, then a peer with `reachable=true`.

## Troubleshoot

| Symptom | Likely cause |
|---|---|
| `Discovery: mDNS …` although a discovery server was intended | Neither `--rendezvous-server` nor `HSYNC_RENDEZVOUS_SERVER_ENDPOINTS` is set, or the value is empty. |
| Client exits with `invalid discovery server` | An endpoint is not a `HOST[:PORT]` pair: fix it in `--rendezvous-server` or `HSYNC_RENDEZVOUS_SERVER_ENDPOINTS`. |
| `Rendezvous … unreachable` warning, devices still sync locally | The node cannot be reached. The client retries every 30 s and syncs over mDNS meanwhile. |
| The node's identity cannot be confirmed and cross-network peers stop appearing | The node is not trusted yet (`ask` with no terminal, `strict` without a pin, or a changed fingerprint). The client logs the recovery steps, **keeps syncing on the local network** and stops using the node. Confirm the fingerprint out of band and pin it (`--rendezvous-server-fingerprint`, `hsync trust rendezvous-server add …`, or `--rendezvous-server-tofu`; `--insecure` for loopback only), then restart the run. |
| `ERROR: Rendezvous '…' trust failed: the certificate fingerprint does not match the accepted pin` | The node's certificate differs from the pin: possible man-in-the-middle, or the operator rotated the identity. The client prints the presented fingerprint, the known-hosts file and the commands to fix it, and keeps syncing locally. Verify the new fingerprint out of band, then re-pin it (`hsync trust rendezvous-server add …`) or forget the pin (`hsync trust rendezvous-server remove …`) to be prompted again. For a planned rotation, pass both fingerprints (old and new) once. See [FAQ — p2p Mode](faq-p2p.md) and the node's [FAQ](https://github.com/albertsdk/hsync-rendezvous/blob/main/docs/faq.md). |
| Peer listed but connection fails | The advertised TCP endpoint is not reachable (UPnP off or failed, no public port). The client retries the other addresses, then the node: see "Let the node be reachable". |
| The master was restarted and the other device stays on "Waiting…" | A restarted master comes back on a new port. The client re-dials within a few seconds, logging `No reachable endpoint for master …; retrying rendezvous` per attempt. If it persists, check that the node answers (`hsync trust rendezvous-server fingerprint HOST:PORT`). |
| Two peers behind the same NAT never connect | Some routers block NAT loopback, so the public address is unreachable from inside. The client prefers the LAN address and falls back to the public one. |
| Two peers on different networks never connect, and no `[RELAY]` line appears | The node does not relay the bucket: it is open (not protected with group keys) or the relay is disabled. The slave logs a `[RELAY] …` warning: protect the bucket on the node, or run it with `--relay-open-buckets` (and without `--no-relay`), or give the elected master a routable public endpoint (UPnP/public port). |
| Cross-network sync not needed | Unset `HSYNC_RENDEZVOUS_SERVER_ENDPOINTS` to return to [mDNS only](p2p-lan.md). |

More: [Troubleshooting](troubleshooting.md) and [FAQ — p2p Mode](faq-p2p.md).
For operators: the [private node](https://github.com/albertsdk/hsync-rendezvous/blob/main/docs/usage.md#private-node-authenticated-rendezvous)
and the [privacy and anonymity model](https://github.com/albertsdk/hsync-rendezvous/blob/main/docs/usage.md#privacy-and-anonymity-model).
The wire contract is the [rdv/1 rendezvous protocol](https://github.com/albertsdk/hsync-common/blob/main/docs/rdv-protocol.md).
