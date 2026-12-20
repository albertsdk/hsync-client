# Sync across networks (rendezvous)

How to run `hsync p2p` when the devices are **not** on the same local network:
they discover each other through a `rdv/1` rendezvous node. mDNS stays active on
the same client, so a device next to you is still found directly on the local
network without a round trip through the node.

> Local network, no rendezvous? Use the [mDNS plan](p2p-lan.md).
> The server-side reference (flags, environment variables, defaults):
> [Configuration — p2p Mode](configuration-p2p.md#p2p-mode-options).

## Before you start

- A reachable rendezvous (its host or IP, and its port — default `443`, shared by QUIC/UDP and TLS/TCP).
- On a terminal, no further preparation: the client shows the node's SHA-256
  fingerprint on first contact and asks you to confirm it once (the default
  `ask` policy, like `ssh`). A run without a terminal has no prompt, so it must
  decide the trust explicitly: pin `--rendezvous-server-fingerprint sha256:<hex>`, or
  accept the first sighting with `--rendezvous-server-tofu`. Read a fingerprint without
  trusting it with `hsync trust rendezvous-server fingerprint <host>`. `--insecure`
  disables verification and is meant for loopback/tests only.
- The **same rendezvous** configured on every device of the group.
- A **group key** if the rendezvous is private (`--private`) or the bucket is
  protected: the client derives from it a token bound to that rendezvous and
  sends it only when the rendezvous asks for it. Supply the secret as
  `HSYNC_P2P_PASSPHRASE` (at least 12 characters; derived with scrypt) or as
  `HSYNC_P2P_KEY` (a full key of at least 32 characters). The rendezvous always
  holds the **raw derived key** in its `bucket=<key>` line: for a passphrase
  group, obtain it once with `hsync derive-group-key` and paste the 64-hex
  output. An open node with no protected buckets needs no key to discover peers.
  Using the desktop GUI? Set the same shared password on every device in
  *Settings → p2p Mode → Shared password* — the app sends the group key for you
  (see the [desktop guide](https://github.com/albertsdk/hsync-desktop/blob/main/docs/secrets.md#the-search-server-uses-the-same-password)).
  Node side: the operator stores one `bucket=<key>` line per bucket in the
  rendezvous's group-keys file and repeats `--protected-bucket` once per bucket —
  see the [rendezvous usage → Group keys](https://github.com/albertsdk/hsync-rendezvous/blob/main/docs/usage.md#group-keys---keys-fd----keys-file).

The rendezvous operator prints the fingerprint with `hsync-rendezvous identity show`
and distributes it out of band (it is never sent on the wire), for the devices
that pin it; on a terminal the `ask` prompt confirms the node instead. Either
way the fingerprint is what authenticates the self-signed node, so pin it for an
unattended or security-sensitive setup.

## Run the plan

First contact on a terminal — the client prints the certificate fingerprint and
asks you to confirm it (like `ssh`); answer `yes` once and it is remembered (the
client reports where the pin was saved):

```bash
HSYNC_P2P_PASSPHRASE="a-long-shared-password" hsync p2p --rendezvous-server rdv.example.net \
  -b mybucket -p /srv/hsync
```

> For a protected bucket, the rendezvous's `bucket=` line must contain the same
> **derived** key: run `hsync derive-group-key` once, store its 64-hex output
> where only the service can read it, and use it on the node.

Non-interactive first contact — accept the first sighting explicitly (the
operator prints the fingerprint with `hsync-rendezvous identity show`):

```bash
HSYNC_P2P_PASSPHRASE="a-long-shared-password" hsync p2p --rendezvous-server rdv.example.net \
  -b mybucket -p /srv/hsync --rendezvous-server-tofu
```

Pinned — the hardened form, once the fingerprint is known. Replace
`YOUR_RENDEZVOUS_FINGERPRINT` with the operator's `sha256:<hex>` value:

```bash
HSYNC_P2P_PASSPHRASE="a-long-shared-password" hsync p2p --rendezvous-server rdv.example.net \
  -b mybucket -p /srv/hsync \
  --rendezvous-server-fingerprint YOUR_RENDEZVOUS_FINGERPRINT
```

## More than one discovery server

A single discovery server is a single point of failure, and its routing table
belongs to it alone. The client therefore accepts **a list** of servers and, for
every entry it can reach:

1. keeps its own lease (`register` → `refresh` → `query`, every 30 s),
2. trusts it on its own terms (one certificate pin per server), and
3. asks it for a peer sample.

The samples are merged into one peer list: a device seen through server A is a
candidate even when you also reach server B, and each device appears once. The
master election therefore still sees one candidate set.

```text
hsync p2p -b shared \
  --rendezvous-server rdv-a.example.net \
  --rendezvous-server rdv-b.example.net:8443 \
  --rendezvous-server-fingerprint rdv-a.example.net:443=sha256:aaaa... \
  --rendezvous-server-fingerprint rdv-b.example.net:8443=sha256:bbbb...
```

The same list can be given at once through
`HSYNC_RENDEZVOUS_SERVER_ENDPOINTS=rdv-a.example.net,rdv-b.example.net:8443`
(desktop and NAS UIs use this form).

What this **does** give you: if one server stops answering, discovery continues
through the others, and a device registered on any server you reach is visible to
you. What it does **not** give you: the servers do not share their tables. A peer
registered only on server A is invisible to a client that can reach only server
B — the union is built by *your* client, not by the nodes. Closing that last gap
would need node-to-node federation, which `rdv/1` deliberately does not have
(see `protocol-spec/rdv-1.md`, §Transport).

## Manage the known hosts

The accepted fingerprints live in `$XDG_STATE_HOME/hsync/rendezvous_server_known_hosts.json`
(or `~/.local/state/hsync/rendezvous_server_known_hosts.json` when `XDG_STATE_HOME`
is unset) and are managed like SSH's known hosts
(`HSYNC_RENDEZVOUS_SERVER_TRUST_FILE` overrides the path):

```bash
hsync trust rendezvous-server fingerprint rdv.example.net   # read the node's fingerprint (no trust)
hsync trust rendezvous-server add rdv.example.net sha256:FINGERPRINT
hsync trust rendezvous-server list        # show pinned nodes
hsync trust rendezvous-server list --json # machine-readable
hsync trust rendezvous-server show rdv.example.net
hsync trust rendezvous-server remove rdv.example.net   # like ssh-keygen -R
```

Every pinned fingerprint — confirmed at the prompt or accepted on first use — is
announced with the file that stores it, for example:

```text
Permanently added 'rdv.example.net:443' (SHA256) to the list of known hosts (~/.local/state/hsync/rendezvous_server_known_hosts.json).
```

`--rendezvous-server-trust` selects the policy explicitly (`ask`, `accept-new`, `strict`,
`none`); `--rendezvous-server-fingerprint` implies `strict`, `--rendezvous-server-tofu` implies
`accept-new`. Without a terminal the `ask` default fails closed for the rendezvous
source: the node is not used (and local-network rendezvous keeps working), so
automation must opt in explicitly.

Service units pass the same inputs as environment variables
(`HSYNC_RENDEZVOUS_SERVER_ENDPOINTS`, `HSYNC_RENDEZVOUS_SERVER_FINGERPRINTS`, `HSYNC_RENDEZVOUS_SERVER_TOFU`,
`HSYNC_RENDEZVOUS_SERVER_TRUST`); the full reference is
[Configuration — p2p Mode](configuration-p2p.md#p2p-mode-options).

`HSYNC_RENDEZVOUS_SERVER_ENDPOINTS` accepts the same endpoint forms as the
repeatable `--rendezvous-server` option: `rdv.example.net`,
`rdv.example.net:8443`, `[2001:db8::1]` or `[2001:db8::1]:8443` — no scheme,
no path, one destination per comma-separated entry. A port in the value selects
the rendezvous port, used by both QUIC/UDP and TLS/TCP; an entry without one uses `443`. There is no separate port
option: the port belongs to the endpoint.

## Transport

Every rendezvous node speaks `rdv/1` over two interchangeable transports on the
same ports: **QUIC/UDP** (the classic path) and **TLS/TCP** (TLS 1.3, same ALPN
`hsync-rdv/1`, same certificate, same frames). The client picks with
`--rendezvous-transport` (env `HSYNC_RENDEZVOUS_TRANSPORT`):

- `auto` (default) — race both, QUIC preferred (RFC 8305): QUIC starts first,
  TLS/TCP after a 0.25 s stagger, the first handshake to complete wins and the
  loser is closed before any frame is sent. The winning `(transport, port)` is
  remembered per endpoint: a QUIC winner never expires, a TLS/TCP winner keeps
  priority for five minutes so a network whose UDP recovered moves back to
  QUIC. A network change resets the memory. A trust, protocol or refusal error
  is an exchange failure and never falls back (the node answered — duplicating
  a frame would be wrong); only a failed **connection** (blocked port, TLS
  handshake failure, ALPN mismatch, timeout) advances to the next candidate.
- `quic` / `tcp` — use one transport only, candidate ports in order, no race.

Use `tcp` when the client's UDP is filtered entirely (a guest network, a
corporate firewall): discovery and the relay work identically over TLS/TCP, and
the certificate fingerprint you pin is the same one the node presents over
QUIC.

## Let the node be reachable

To be dialable from outside, a device that should act as coordinator must
publish a TCP endpoint. The client can map its master port with **UPnP** when a
rendezvous is in use (opt-in: enable with `--map-data-port` or `HSYNC_MAP_DATA_PORT=true`).
Without a mapping it publishes the address the node observed (the NAT-mapped
public IP) plus its LAN address, which is enough whenever that public address
forwards anything the group can use — a home router with a forwarded port, an
APN that hands out a public IPv4.

The client publishes its **full candidate list** to the node — a `tcp` candidate
for every dial path of the HTTPS/WSS data plane and a `udp` one for the direct
data plane's own socket — and the node relays the first four, which is why both
kinds are ordered most-useful-first. A peer tries them host/LAN-first. Two
devices behind the same NAT therefore connect over the local path even when the
router's public IP has no hairpin (NAT loopback) route — the public endpoint is
simply the last candidate. If no advertised candidate is reachable, the client
retries rendezvous instead of failing the run.

UPnP is best-effort and never fatal. A network with no UPnP/IGD at all — a phone
hotspot, a guest network, a router with UPnP switched off — reports that no
gateway was found and keeps the LAN candidate: there is no router the port could
be forwarded on. When the router answers and refuses the mapping, the client
prints a warning naming the port to forward. While the device
serves as primary the mapping is re-checked periodically, so a router reboot
(which drops every mapping) is repaired automatically; a lost mapping withdraws
the dead public candidate and the warning returns until the router accepts a
mapping again. A gateway that keeps refusing has its own section, with the
host-versus-router diagnosis and the forward-by-hand steps:
[Troubleshooting → The router refused the automatic port mapping](troubleshooting.md#the-router-refused-the-automatic-port-mapping-upnp_refused).

## Behind carrier-grade NAT (mobile, hotspot, guest network)

When no candidate is dialable at all — the usual case for a phone hotspot or a
router with a data SIM, where the carrier's NAT owns the only public address and
forwards nothing — the rendezvous itself carries the data plane. Nothing has to be
configured on the client: after every direct candidate failed, the master opens a
relay listener with the node and a slave asks the node for a tunnel to it. Look
for these two lines:

```text
[RELAY] listening on the rendezvous — peers without a reachable inbound port can sync through it
[RELAY] master <cid> has no reachable inbound port; relaying the data plane through the rendezvous
```

The node forwards the peers' TLS **verbatim**: it never terminates it, so it sees
no file name and no content, and the master's certificate pin is still what
authenticates it. What the node does see is which devices are paired and how much
they exchanged. On the **node** side the relay is **on by default**; disable it
with `--no-relay` (`HSYNC_RENDEZVOUS_RELAY=0` also disables it, `=1` forces it).
With the relay disabled the clients keep the direct-only behaviour and the slave
keeps retrying rendezvous. In that case the client no longer stays silent —
instead of only `No reachable endpoint for master <cid>`, it logs and publishes
an actionable warning that names the fix: enable the relay on the node (it is on
by default; remove `--no-relay` or set `HSYNC_RENDEZVOUS_RELAY=1`). A front-end
such as the desktop app surfaces the warning as a banner/notification.

Two consequences worth knowing:

- A relayed group still syncs correctly, but every byte takes two legs (peer →
  node → peer) and shares the node's uplink, so a large first sync is slower than
  it would be between two directly reachable devices.
- Only the **master** needs to be reachable through the relay. Peer-assisted
  download keeps using direct seeder endpoints; a seeder that cannot be reached
  directly is skipped and the block is served by the master.
- The master keeps its relay listener alive and re-offers it whenever the node
  drops it (a mobile-network blip, a node restart, an idle sweep), so a relayed
  group recovers on its own instead of sitting on `Waiting…` until the master is
  restarted.

## Confirm which plan is active

```text
Discovery: mDNS on the local network + discovery server rdv.example.net:443 (cross-network; UPnP on)
```

The master additionally logs `[READY]` only once its endpoint has been
published to the rendezvous (bounded wait), so the readiness line means
"reachable", not just "started". A rendezvous the client stops using (untrusted
identity) does not gate that line.

The **master election is the same one used on a local network**: each device
publishes its role through the node, so a device that is already serving keeps
the role, `--prefer-master` wins over an ordinary peer, `--never-master` devices
are never elected, and ties fall back to the lowest CID. Nothing extra to
configure; the full priority order is in
[p2p mode → Master Election](p2p-mode.md#master-election).

## Verify registration

```bash
# The other device should list this peer after a query round.
HSYNC_P2P_PASSPHRASE="a-long-shared-password" hsync p2p --rendezvous-server rdv.example.net \
  -b mybucket -p /srv/hsync
```

Each block is self-contained: the rendezvous host and the group key belong to that
command, so paste the whole block. On a terminal the `ask` prompt already
remembers the node; add `--rendezvous-server-tofu` (or a pin) only for a run without one.

Look for the rendezvous banner, then a peer with `reachable=true`; the advisory
`capacity` hint a peer advertises is a pre-sizing hint only — the authoritative
limit is negotiated on the authenticated session.

## Troubleshoot

| Symptom | Likely cause |
|---|---|
| `Discovery: mDNS …` although a discovery server was intended | `HSYNC_RENDEZVOUS_SERVER_ENDPOINTS`/positional not set, or an empty value. |
| Client exits with `invalid discovery server` | An endpoint is not a `HOST[:PORT]` pair: fix it in `--rendezvous-server` or `HSYNC_RENDEZVOUS_SERVER_ENDPOINTS`. |
| `Rendezvous … unreachable` warning, devices still sync locally | The node cannot be reached: the client retries it every 30 s and syncs over mDNS meanwhile. The rendezvous only adds cross-network discovery; local sync is unaffected. |
| The rendezvous identity cannot be confirmed and cross-network peers stop appearing | The node is not trusted yet (policy `ask` with no terminal, `strict` without a pin, or a changed fingerprint). The client logs the recovery block, publishes a `pairing_needed`/`fingerprint_changed` event (`scope: "rendezvous"`) and **keeps syncing on the local network**: it stops using the rendezvous, never contacts it again, and never writes to it. Confirm the fingerprint out of band and pin it — `--rendezvous-server-fingerprint`, `hsync trust rendezvous-server add …` (the desktop pins from its trust dialog), or `--rendezvous-server-tofu`/`--insecure` (loopback only) — then restart the run to regain cross-network rendezvous. |
| `fingerprint_changed` (rendezvous) with `ERROR: Rendezvous '…' trust failed: the certificate fingerprint does not match the accepted pin` | The rendezvous certificate does not match the pin — possible man-in-the-middle, or the operator restarted/rotated the identity. The client prints the presented fingerprint, the known-hosts file and the exact commands that unblock the situation, then drops the rendezvous source (the local network keeps syncing). Re-pin the new fingerprint after verifying it out of band (`hsync trust rendezvous-server add …`) or forget the pin with `hsync trust rendezvous-server remove …` (like `ssh-keygen -R`) to be prompted again; during a planned rotation pass both fingerprints (old + new) once. See [FAQ — p2p Mode](faq-p2p.md) and the node's [FAQ](https://github.com/albertsdk/hsync-rendezvous/blob/main/docs/faq.md). |
| Peer listed but connection fails | The advertised TCP endpoint is not reachable (UPnP disabled/failed and no public port): see "Let the node be reachable". The client retries the other candidates, then rendezvous. A refused UPnP mapping is reported as a warning naming the port to forward; a network without any gateway is reported as such instead. |
| The master was restarted and the other device stays on "Waiting…" | A restarted master comes back on a new data-plane port. The client pulls a fresh rendezvous sample and re-dials it within `RECONNECT_DELAY` (5 s by default), logging one `No reachable endpoint for master …; retrying rendezvous` per attempt. Nothing to do unless it persists: then the port change is not reaching the client, so check that the node answers queries (`hsync trust rendezvous-server fingerprint HOST:PORT`). |
| Two peers on the same network (or same host) never connect | mDNS already runs alongside the rendezvous, so same-network peers are normally found directly; this symptom is for peers behind the **same NAT on different networks**, where some routers block NAT loopback (hairpinning) and the public endpoint is unreachable from inside. The client prefers the host/LAN candidate and falls back to the public one. |
| Two peers on different networks never connect, and no `[RELAY]` line appears | The node's data relay is disabled (`--no-relay`, or `HSYNC_RENDEZVOUS_RELAY=0`), so only directly reachable peers can connect. The slave logs a `[RELAY] …` warning naming this: enable the relay (it is on by default; remove `--no-relay` or set `HSYNC_RENDEZVOUS_RELAY=1`), or give at least the elected master a routable public endpoint (UPnP/public port). |
| Cross-network sync not needed | Go back to the [mDNS plan](p2p-lan.md) by unsetting `HSYNC_RENDEZVOUS_SERVER_ENDPOINTS`. |

More: [Troubleshooting](troubleshooting.md) and [FAQ — p2p Mode](faq-p2p.md).
On the operator side, the [private node](https://github.com/albertsdk/hsync-rendezvous/blob/main/docs/usage.md#private-node-authenticated-rendezvous)
and the [privacy and anonymity model](https://github.com/albertsdk/hsync-rendezvous/blob/main/docs/usage.md#privacy-and-anonymity-model)
explain what a closed, pseudonymous network requires.
The wire contract is the [rdv/1 rendezvous protocol](https://github.com/albertsdk/hsync-common/blob/main/docs/rdv-protocol.md).
