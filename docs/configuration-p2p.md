# Configuration — p2p Mode

Options for peer-to-peer synchronization without a central server.

> Shared options (sync, compression, delta, logging): [Configuration](configuration.md).
> Server connection options: [Configuration — Server Mode](configuration-server.md).

## p2p Mode Options

| Option | Description | Default |
|---|---|---|
| `p2p` subcommand | Enable p2p mode (`hsync p2p`) | — (CLI only) |
| `--rendezvous-server` | Discovery server for cross-network sync: `HOST[:PORT]`, QUIC/UDP or TLS/TCP, no scheme. Repeatable or comma-separated; all listed servers are used. Omit for mDNS only | — |
| `--map-data-port` | Map the p2p TCP port with UPnP when a discovery server is used | `false` |
| `--p2p-quic` / `--no-p2p-quic` | Use the direct UDP/QUIC data plane (needs a discovery server); `--no-p2p-quic` keeps TCP and relay only | `true` |
| `--no-mdns` | Discover peers only through the discovery server(s), not mDNS (requires `--rendezvous-server`) | `false` |
| `--rendezvous-server-fingerprint` | Pin a discovery server's certificate fingerprint (`sha256:<hex>` or bare hex; up to two per server); needs `--rendezvous-server` | — |
| `--rendezvous-server-tofu` | Trust a discovery server's certificate on first use | `false` |
| `--rendezvous-server-trust` | Discovery-server TLS trust policy: `auto`, `ask`, `accept-new`, `strict`, `none` | `ask` |
| `--rendezvous-transport` | `auto` (races QUIC/UDP and TLS/TCP), `quic` or `tcp` | `auto` |
| `--group` | Group name; only peers in the same group see each other | — (all peers) |
| `--listen-port` | Port when acting as master; `0` = pick a free port | `0` (auto) |
| `--prefer-master` | Prefer this device as the master | `false` (CLI only) |
| `--never-master` | This device never becomes master | `false` |
| `--p2p-trust` | Master trust policy: `auto`, `ask`, `accept-new` or `strict` | `ask` |
| `--peer-role` | Peer-mesh preset: `full` (serve, fetch, publish), `leech` (fetch only), `seed` (serve and publish), `off` | `full` |
| `--no-serve-peer-blocks` | Do not serve file blocks to peers this run | `false` |
| `--no-fetch-from-peers` | Do not fetch file blocks from peers this run | `false` |
| `--no-publish-inventory` | Do not publish this device's inventory to the master this run | `false` |
| `--allow-unauthenticated-writes` | **Dangerous:** allow write-capable sync without a shared secret | `false` |
| `--allow-unauthenticated-p2p` | Acknowledge a keyless run: peers are unauthenticated and reads are open. Mandatory with `--rendezvous-server`, where anyone who knows the bucket name can read it | `false` |
| `--peer-rendezvous-timeout` | Seconds to wait for peers (`0` = indefinitely) | `0` |
| `--temporary-host` | Used by HSYNC Desktop for temporary shares: run as the creator of the share | `false` |
| `--temporary-creator-cid` | Used by HSYNC Desktop for temporary shares: join a share as a participant | — |
| `--temporary-rendezvous` | Used by HSYNC Desktop for temporary shares: discover across networks through `--rendezvous-server` instead of mDNS | `false` |

`--p2p-trust` decides how a device seen for the first time is trusted: the
elected master, and peers that serve downloads (under `ask` and `strict` only
devices you already trust are used). `ask` confirms an unknown
master on a terminal and fails closed without one; `accept-new` pins the first
sighting silently; `strict` requires an explicit pin; `auto` enforces a known pin
and otherwise pins the first sighting. Out-of-band steps:
[FAQ — p2p Mode](faq-p2p.md#security--safety).

When no peer is directly reachable (both behind carrier-grade NAT), the data
plane goes through the discovery server's relay automatically, if the node
enables it; see [Sync across networks](p2p-rendezvous.md#behind-carrier-grade-nat-mobile-hotspot-guest-network).

`--no-*` flags override an enabled environment setting. `--peer-role`
only bundles the three peer capabilities.

## Shared secret

The secret comes from `HSYNC_P2P_PASSPHRASE` (at least 12 characters; the usual
choice) or `HSYNC_P2P_KEY` (a full key of at least 32 characters, used as-is,
e.g. `openssl rand -hex 32`). Set only one, and use the same value on every
peer. With no secret, only reads and download-only operation are available:
write-capable sync is refused unless you explicitly pass
`--allow-unauthenticated-writes` (which also acknowledges the keyless run).

With a discovery server, the key also authenticates you to **protected buckets**
and **private nodes**, so it must match the operator's `bucket=<key>` entry. A
node that asks for it can test guesses offline, so with a node run by someone
you do not share the key with, use a random key or a long random password.

## Master Election Controls

| Option | Description |
|---|---|
| `--prefer-master` | Preferred in the election; a primary already serving keeps the role. Ties between several preferring peers are broken deterministically |
| `--never-master` | Always a slave; implied by `--subdir`. If every peer is never-master, no master is elected and syncing stops |

## Temporary sessions

HSYNC Desktop sets the `--temporary-*` flags for you. `--temporary-host` and
`--temporary-creator-cid` are mutually exclusive, and `--once` and
`--no-mdns` are rejected with them. A temporary session never propagates
deletions, renames or permission changes in any direction, and
`--sync-direction` selects only the transfer direction:

| Direction | Participant behavior |
|---|---|
| Send only | Downloads the creator's files |
| Receive only | Uploads new files and folders; conflicts keep the existing file |
| Exchange | Both sides add and modify files |

## Environment Variables — p2p Mode

| Variable | Description | Default |
|---|---|---|
| `HSYNC_P2P_GROUP` | Group name (same as `--group`): letters, digits, `.`, `_`, `-`, starting with a letter or digit | — |
| `HSYNC_P2P_PASSPHRASE` | Shared password (**at least 12 characters**); exclusive with `HSYNC_P2P_KEY` | — |
| `HSYNC_P2P_KEY` | Full group key (**at least 32 characters**), used as-is | — (reads only unless unauthenticated writes are allowed) |
| `HSYNC_P2P_SERVE_BLOCKS` | Serve file blocks to other devices | `true` |
| `HSYNC_P2P_FETCH_FROM_PEERS` | Try other peers before downloading from the master | `true` |
| `HSYNC_P2P_PUBLISH_INVENTORY` | Publish this device's inventory to the master | `true` |
| `HSYNC_P2P_PEER_READ_CAP` | Max concurrent downloads served by each slave | `2` |
| `HSYNC_P2P_PEER_SOURCES_MAX` | Max peers tried per file before falling back to the master | `3` |
| `HSYNC_P2P_ALLOW_UNAUTHENTICATED_WRITES` | **Dangerous:** allow writes with no shared key | `false` |
| `HSYNC_P2P_ALLOW_UNAUTHENTICATED` | Acknowledge running without a shared key | `false` |
| `HSYNC_P2P_LISTEN_PORT` | Master port (`1`–`65535`) | — (auto) |
| `HSYNC_RENDEZVOUS_SERVER_ENDPOINTS` | Comma-separated discovery servers (`host`, `host:port`, `[IPv6]`, `[IPv6]:port`); unset = mDNS only | — |
| `HSYNC_RENDEZVOUS_SERVER_EXTRA_PORTS` | Extra ports tried on each endpoint, in order (e.g. `53` when a firewall blocks 443) | — |
| `HSYNC_RENDEZVOUS_SERVER_FINGERPRINTS` | Pins per endpoint: `ENDPOINT=FINGERPRINT[\|FINGERPRINT]`, comma-separated; a bare fingerprint is accepted only with one endpoint | — |
| `HSYNC_RENDEZVOUS_SERVER_TOFU` | Trust a discovery server's certificate on first use | `false` |
| `HSYNC_RENDEZVOUS_SERVER_TRUST` | Discovery-server trust policy (same values as `--rendezvous-server-trust`) | `ask` |
| `HSYNC_MAP_DATA_PORT` | Map the master TCP port with UPnP | `false` |
| `HSYNC_P2P_QUIC` | Use the direct UDP/QUIC data plane | `true` |
| `HSYNC_MDNS` | Discover peers over mDNS; `false` needs `HSYNC_RENDEZVOUS_SERVER_ENDPOINTS` | `true` |
| `HSYNC_NEVER_MASTER` | Never become master | `false` |
| `HSYNC_LOCKS_DIR` | Instance-lock directory | `<state dir>/locks` |
| `HSYNC_P2P_PIN_FILE` | Pinned fingerprints of known p2p peers | `$HSYNC_STATE_DIR/p2p_known_peers.json` (default state dir if unset) |
| `HSYNC_RENDEZVOUS_SERVER_TRUST_FILE` | Trusted discovery-server fingerprints | `$HSYNC_STATE_DIR/rendezvous_server_known_hosts.json` (default state dir if unset) |
| `HSYNC_P2P_TRUST` | Master trust policy (same values as `--p2p-trust`) | `ask` |
| `HSYNC_PEER_RENDEZVOUS_TIMEOUT` | Seconds to wait for peers (`0` = indefinitely) | `0` |
| `HSYNC_HEARTBEAT_INTERVAL` | mDNS re-announce interval in seconds (`1`–`60`) | `5` |
| `HSYNC_RENDEZVOUS_SERVER_REFRESH_INTERVAL` | Discovery-server refresh interval in seconds (`1`–`300`) | `30` |
| `HSYNC_PEER_TIMEOUT` | Seconds without a heartbeat before an mDNS peer is considered dead (`3`–`600`, at least 2× the heartbeat) | `15` |
| `HSYNC_DELTA_MIN_FILE_SIZE_P2P` | Minimum file size for delta transfer | `1048576` (1 MB) |

The `p2p` subcommand and `--prefer-master` have no environment variables.
`--subdir`, `--http-timeout`, `--min-free-disk-space`, `--stability-delay` and
the state/device directories are documented in
[Configuration](configuration.md).

## Environment files

```bash
# Usual choice: a shared password, identical on every peer (>=12 characters).
export HSYNC_P2P_PASSPHRASE="a-long-shared-password"
# Advanced: a full raw key (>=32 characters).
# export HSYNC_P2P_KEY="$(openssl rand -hex 32)"
hsync p2p --env-file ./hsync.env -b documents -p "$HOME/Documents"
```

`--env-file` loads only `HSYNC_*` variables; the `p2p` subcommand,
`--prefer-master`, bucket and path stay on the command line. See
[Configuration](configuration.md#environment-files).

## See also

- [p2p Mode Guide](p2p-mode.md) — detailed walkthrough
- [Authentication — Client-Side](authentication.md) — handshake and auth
- [p2p protocol spec](https://github.com/albertsdk/hsync-common/blob/main/docs/p2p-protocol.md) — election and security reference
