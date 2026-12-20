# Configuration — p2p Mode

p2p configuration for peer-to-peer synchronization without a central server.

> For shared options (sync, compression, delta, logging), see [Configuration](configuration.md).
> For server connection options, see [Configuration — Server Mode](configuration-server.md).

## p2p Mode Options

| Option | Description | Default |
|---|---|---|
| `p2p` subcommand | Enable p2p mode (selected with `hsync p2p`) | — (CLI only) |
| `--rendezvous-server` | Rendezvous-server endpoint for cross-network rendezvous: `HOST[:PORT]`, QUIC/UDP or TLS/TCP, no scheme (optional; omit for mDNS only). Repeatable, and each value may carry a comma-separated list; the client leases and queries every listed server and merges the peers | — |
| `--map-data-port` | Map the p2p data-plane TCP port with UPnP when a discovery server is used (opt-in) | `false` (UPnP off; enable explicitly) |
| `--p2p-quic` / `--no-p2p-quic` | Use the direct (UDP/QUIC) data plane: publish the udp candidate and try a hole-punched path before the relay; needs a discovery server | `true` (the tier is on; `--no-p2p-quic` keeps TCP and relay only) |
| `--no-mdns` | Exclude the local network: discover peers only through the configured discovery server(s), not mDNS (requires `--rendezvous-server`; without one there would be no discovery channel) | `false` |
| `--rendezvous-server-fingerprint` | Pin a discovery server's certificate fingerprint (`sha256:<hex>` or bare hex); repeatable up to two per server for a rotation window; refused without `--rendezvous-server` | — (`ask`: confirm at the prompt on a terminal, fail closed without one) |
| `--rendezvous-server-tofu` | Trust a discovery server's certificate on first use; a later mismatch is refused | `false` |
| `--rendezvous-server-trust` | Rendezvous-server TLS trust policy: `auto` (stored pin, else pin the first sighting), `ask` (prompt on a terminal and remember, fail closed without one), `accept-new`, `strict`, `none` | `ask` |
| `--rendezvous-transport` | Transport used to reach every rendezvous server: `auto` (default) races QUIC/UDP (preferred) and TLS/TCP on each endpoint's port(s) (RFC 8305), `quic` or `tcp` uses one transport only | `auto` |
| `--group` | p2p group name (only peers in the same group see each other) | — (all peers visible) |
| `--listen-port` | Port when acting as p2p master; `0` = pick a free port | `0` (auto) |
| *(data relay)* | No client option: when no advertised candidate is reachable (both peers behind carrier-grade NAT) the client relays the data plane through the rendezvous automatically, if the node's relay is enabled (the default; `--no-relay` disables it) | — (last resort; see [Sync across networks](p2p-rendezvous.md#behind-carrier-grade-nat-mobile-hotspot-guest-network)) |
| `--prefer-master` | Prefer this device as the master | `false` (CLI only) |
| `--never-master` | Prevent this device from ever becoming master | `false` |
| `--temporary-host` | Run as the creator of a temporary share: one eligible coordinator, no mesh/delta/symlinks, and no delete/rename/permission propagation in any direction (including Exchange); `--sync-direction` selects only the transfer direction; discovery is local mDNS (or the rendezvous servers given with `--temporary-rendezvous`); the Desktop supplies the folder and ephemeral state | `false` |
| `--temporary-creator-cid` | Join a temporary share as a participant: only this creator CID may coordinate the run; implies `--never-master`, waits for the creator, and uses the same no-destructive temporary policy | — |
| `--temporary-rendezvous` | Discovery for a temporary session is local mDNS; with this flag the session instead uses the `--rendezvous-server` endpoints, so the creator and participant reach each other across networks | `false` |
| `--p2p-trust` | P2P master trust policy: `auto` (stored pin, else pin the first sighting), `ask` (confirm an unknown master on a terminal, fail closed without one), `accept-new` (pin the first sighting silently) or `strict` (require an explicit pin) | `ask` |
| `--peer-role` | Peer-mesh role preset: `full` (serve, fetch, publish), `leech` (fetch only), `seed` (serve and publish, never fetch), `off` (none) | `full` |
| `--no-serve-peer-blocks` | Do not serve file blocks to peers for this run; overrides an enabled environment setting | `false` |
| `--no-fetch-from-peers` | Do not fetch file blocks from peers for this run; overrides an enabled environment setting | `false` |
| `--no-publish-inventory` | Do not publish this device's inventory to the master for this run; overrides an enabled environment setting | `false` |
| `--allow-unauthenticated-writes` | Dangerously allow write-capable sync without a shared secret | `false` |
| `--peer-rendezvous-timeout` | Seconds to wait for p2p peer rendezvous (`0` = wait indefinitely) | `0` (indefinite) |

The shared secret comes from `HSYNC_P2P_PASSPHRASE` (at least 12 characters;
the client derives the 64-hex group key with scrypt) or from `HSYNC_P2P_KEY`
(a full key of at least 32 characters, used as-is). Never set both. With no
secret, reads and download-only operation remain available, but write-capable
sync is refused unless the dangerous CLI or environment opt-in is explicit.
Parent processes (desktop GUI) may pass it on a pipe with the hidden
`--p2p-passphrase-fd` (password) or `--p2p-key-fd` (raw key) flag. The fd form
is POSIX-oriented (an inherited descriptor); on Windows pass
`HSYNC_P2P_PASSPHRASE`/`HSYNC_P2P_KEY` or load an `--env-file` instead.

The **raw key** (`HSYNC_P2P_KEY`) must be at least 32 characters: it is the only
entropy behind the `bucket_token`, so the client refuses to start with a shorter
value (the rendezvous enforces the same floor on its own key source). Generate one
with `openssl rand -hex 32` and share that exact value between the peers that must
trust each other. A user-typed `HSYNC_P2P_PASSPHRASE` only needs 12 characters
because the client expands it to that 32-byte key with scrypt.

With a rendezvous (see [Sync across networks](p2p-rendezvous.md)) the same key is also
the rendezvous credential: the client derives from it a `bucket_token` bound to
the node's certificate, which it presents only when a **protected bucket** or a
**private node** asks for it, so the key has to match the operator's
`bucket=<key>` entry. A node that does not gate your bucket never receives the
token. A node that asks for one can, however, test guesses of the key offline
against it: with a node run by someone you do not share the key with, prefer a
random key (`openssl rand -hex 32`) or a long random shared password.

The `p2p` subcommand and `--prefer-master` have no environment-variable equivalents.
The temporary-sharing flags are session-only and also have no environment
variable: they are meant for the Desktop's ephemeral share, the one place that sets the
passphrase and an isolated `HSYNC_STATE_DIR`. `--temporary-host` and
`--temporary-creator-cid` are mutually exclusive.

## Master Election Controls

| Option | Description |
|---|---|
| `--prefer-master` | This device is preferred in the election; a primary that is already serving keeps the role. When several peers prefer the role, the deterministic election algorithm breaks the tie. |
| `--never-master` | This device always stays a slave. If all peers are never-master, no master is elected and syncing stops. |

`--p2p-trust` applies to the elected master only (ADR-0040): `ask` (the
default) confirms a first-seen master certificate on a terminal and fails closed
without one, `accept-new` pins it silently, and `strict` requires an explicit pin
before any connection. `auto` enforces a known pin and otherwise pins the first
sighting (the master is self-signed, so there is no CA chain to prefer). An
unknown master is therefore never trusted implicitly under `ask`; see
[FAQ — p2p Mode](faq-p2p.md#security--safety) for the out-of-band steps.
Peer seeders are selected through that master and receive their own persistent
`(device ID, bucket)` TOFU pin before the requester opens a connection.

## Temporary sessions

The temporary flags are session-only (no environment equivalent);
`--temporary-host` and `--temporary-creator-cid` are mutually exclusive. A
temporary session has a fixed coordinator and is **mDNS-only** unless
`--temporary-rendezvous` is given, in which case the creator and participant meet
through the `--rendezvous-server` endpoints (normal P2P still supports rendezvous
servers and mDNS). Without the opt-in, `--rendezvous-server*` options are
rejected with these flags, and `--no-mdns`, `--once` and `--no-publish-inventory`
are always rejected. `--sync-direction` only selects the transfer direction;
the temporary policy is independent of it.

| Direction | Participant behavior | Temporary serving policy |
| --- | --- | --- |
| Send only | downloads the creator's files | downloads/metadata; no participant mutations |
| Receive only | uploads new files/folders | new entries only; conflicts keep the existing file; no downloads |
| Exchange | both sides add and modify | additions and content modifications only |

Every temporary direction forces `--deletion-policy keep` and disables delete,
trash, rename and permission-only propagation. Exchange is not an exception: it
never propagates deletions or renames in a temporary session.

## File Stability & Upload

| Option | Description | Default |
|---|---|---|
| `--stability-delay` | Seconds a file must stay unchanged before upload. Already-idle files (mtime older than this) skip the wait. After a writer close, a 0.3s re-check is used instead. | `5` |
| `--max-wait-timeout` | Maximum seconds one upload waits for a file to stop being written (the upload is deferred when exceeded) | `120` |

## Advanced p2p Options

| Option | Description | Default |
|---|---|---|
| `--subdir` | Sync only files under this subdirectory | — (sync everything) |
| `--http-timeout` | HTTP request timeout in seconds | auto (or `30` with `--no-autotune`) |
| `--min-free-disk-space` | Minimum free disk space before syncing stops, as a size with an explicit unit (`500MB`, `2GB`) | `500MB` (`0` = disabled) |

## Security opt-ins

| Option | Description | Default |
|---|---|---|
| `--allow-unauthenticated-writes` | Dangerous: allow p2p filesystem mutations with no shared key (`HSYNC_P2P_ALLOW_UNAUTHENTICATED_WRITES`) | `false` |
| `--allow-unauthenticated-p2p` | Acknowledge a keyless p2p run: peers are unauthenticated and reads are open (`HSYNC_P2P_ALLOW_UNAUTHENTICATED`) | `false` |

Both must be explicit: a TTY or `--allow-deletions` never grants them.

## Environment Variables — p2p Mode

| Variable | Description | Default |
|---|---|---|
| `HSYNC_P2P_GROUP` | p2p group name (alternative to `--group`); letters, digits, `.`, `_` and `-`, starting with a letter or digit (same rule as the desktop settings field) | — |
| `HSYNC_P2P_PASSPHRASE` | Shared password (**at least 12 characters**); derived to the 64-hex group key with scrypt. The usual choice for end users. Mutually exclusive with `HSYNC_P2P_KEY` | — |
| `HSYNC_P2P_KEY` | Full raw group key (**at least 32 characters**), used as-is; with a rendezvous, also the key the `bucket_token` is derived from (must match the rendezvous's key for protected/private buckets) | — (reads only unless explicitly opted into unauthenticated writes) |
| `HSYNC_P2P_SERVE_BLOCKS` | Serve file blocks to other devices: the device becomes a source candidates can download from | `true` |
| `HSYNC_P2P_FETCH_FROM_PEERS` | Ask the master for exact-hash sources and try eligible peers before the master full-download fallback | `true` |
| `HSYNC_P2P_PUBLISH_INVENTORY` | Publish this device's read-only inventory so the master can classify the share against it | `true` |
| `HSYNC_P2P_PEER_READ_CAP` | Maximum concurrent response bodies served by each continuous slave seeder (announced on the handshake so requesters stay within it) | `2` |
| `HSYNC_P2P_PEER_SOURCES_MAX` | Maximum unique peer devices attempted per file before master fallback | `3` |
| `HSYNC_P2P_ALLOW_UNAUTHENTICATED_WRITES` | Dangerously allow p2p filesystem mutations with no shared key | `false` |
| `HSYNC_P2P_ALLOW_UNAUTHENTICATED` | Explicitly acknowledge running p2p without a shared key (peers unauthenticated, reads open) | `false` |
| `HSYNC_P2P_LISTEN_PORT` | p2p master port (`1`–`65535`); unset keeps CLI auto (`0`) | — |
| `HSYNC_RENDEZVOUS_SERVER_ENDPOINTS` | Ordered, comma-separated rendezvous-server endpoints for cross-network rendezvous (`host`, `host:port`, `[IPv6]`, `[IPv6]:port`; QUIC/UDP or TLS/TCP, no scheme). The client leases **and queries every reachable entry** and merges the peers. Unset = mDNS-only. A temporary session reads it only with `--temporary-rendezvous` | — |
| `HSYNC_RENDEZVOUS_SERVER_EXTRA_PORTS` | Extra ports tried on **each** endpoint for **both** transports, comma-separated and ordered (dial fallback); e.g. `53` so a client whose **egress firewall** blocks port 443 on one transport can still reach the same node on 53. Tried after the endpoint's own/default port | — |
| `HSYNC_RENDEZVOUS_SERVER_FINGERPRINTS` | Pins **per endpoint**: `ENDPOINT=FINGERPRINT[|FINGERPRINT]`, comma-separated (`sha256:<hex>` or bare hex; `|` separates the rotation window). A pin must name a configured endpoint; a bare fingerprint is accepted only with one endpoint. With several servers each keeps its own identity | — |
| `HSYNC_RENDEZVOUS_SERVER_TOFU` | Trust a discovery server's certificate on first use (`1` = on) | `false` |
| `HSYNC_RENDEZVOUS_SERVER_TRUST` | Rendezvous-server TLS trust policy: `auto` (stored pin, else pin the first sighting), `ask` (prompt on a terminal and remember, fail closed without one), `accept-new`, `strict` (each configured server needs its pin), `none` | `ask` |
| `HSYNC_MAP_DATA_PORT` | Map the master TCP port with UPnP (`true`/`false`); off by default | `false` |
| `HSYNC_P2P_QUIC` | Use the direct (UDP/QUIC) data plane (`true`/`false`); on by default | `true` |
| `HSYNC_MDNS` | Discover peers over mDNS on the local network (`true`/`false`); set to `false` to use only the configured discovery servers (requires `HSYNC_RENDEZVOUS_SERVER_ENDPOINTS`) | `true` |
| `HSYNC_NEVER_MASTER` | Never become master | `false` |
| `HSYNC_DEVICE_DIR` | Device identity dir (device ID + p2p keypair + per-folder sync-state DBs `syncstate/<uuid>.db`, `syncstate/index.db`) | `$XDG_STATE_HOME/hsync/device` or `~/.local/state/hsync/device` |
| `HSYNC_LOCKS_DIR` | Instance-lock dir (`<sha256>.lock` per synced directory) | `$XDG_RUNTIME_DIR/hsync/locks`, else `<device-dir>/locks` |
| `HSYNC_P2P_PIN_FILE` | Pinned fingerprints of known p2p peers (TOFU) | `$HSYNC_STATE_DIR/p2p_known_peers.json`; `$XDG_STATE_HOME/hsync/…` or `~/.local/state/hsync/…` when the state dir is unset |
| `HSYNC_RENDEZVOUS_SERVER_TRUST_FILE` | Trusted rendezvous fingerprints (known-hosts store) | `$HSYNC_STATE_DIR/rendezvous_server_known_hosts.json`; the XDG/local-state path when the state dir is unset |
| `HSYNC_P2P_TRUST` | P2P master trust policy: `auto`, `ask`, `accept-new` or `strict` | `ask` |
| `HSYNC_PEER_RENDEZVOUS_TIMEOUT` | p2p peer rendezvous timeout in seconds (`0` = indefinitely) | `0` |
| `HSYNC_HEARTBEAT_INTERVAL` | LAN mDNS re-announce / liveness-evaluation cadence in seconds (`1`–`60`). A fresh record is announced in a burst first (every second for the first ten cycles, also after a network change), so a peer that is already running sees this node in about a second | `5` |
| `HSYNC_RENDEZVOUS_SERVER_REFRESH_INTERVAL` | `rdv/1` lease cadence in seconds (`1`–`300`): the steady rate at which the client registers, refreshes and queries the rendezvous once the group is complete. While a node is joining — or has no master — it samples faster (a jittered start-up burst, then one query per 12 s), and the node's per-source budgets admit every value in this range | `30` |
| `HSYNC_PEER_TIMEOUT` | Seconds without a peer's heartbeat before it is considered dead and excluded from election (`3`–`600`); must be ≥ 2× the heartbeat. It judges the peers mDNS announces: a peer found through a discovery server is judged by that server's answered samples, not by this window | `15` |
| `HSYNC_STABILITY_DELAY` | Seconds a file must stay unchanged before upload (already-idle files skip the wait) | `5` |
| `HSYNC_DELTA_MIN_FILE_SIZE_P2P` | Min file size for delta transfer in p2p mode | `1048576` (1 MB) |

`HSYNC_P2P_MODE` and `HSYNC_P2P_PREFER_MASTER` are **not** read. Enable p2p mode
with the `p2p` subcommand; prefer a primary with `--prefer-master`.

The three capabilities are independent, and `--peer-role` only bundles them:
`leech` is “fetch, do not serve, do not publish”, `seed` is “serve and publish,
never fetch”, `off` turns all three off. Every `--no-*` flag is a final opt-out:
when present, that capability stays disabled even if its environment variable is
`true`. One-shot slaves may request from peers, but they never advertise or run
a seeder. Continuous non-dry-run slaves serve only exact-hash `GET` downloads;
all mutating routes are disabled.

## Environment files

The client does **not** load `./.env` by itself. Example:

```bash
# Usual choice: a shared password, identical on every peer (>=12 characters).
export HSYNC_P2P_PASSPHRASE="a-long-shared-password"
# Advanced: a full raw key (>=32 characters); rendezvouss also use this form.
# export HSYNC_P2P_KEY="$(openssl rand -hex 32)"
hsync p2p --env-file ./hsync.env -b documents -p "$HOME/Documents"
```

`--env-file` only applies recognised `HSYNC_*` keys (see the table above and
[Configuration](configuration.md)). The `p2p` subcommand, `--prefer-master`,
bucket, and path remain CLI arguments.

## See also

- [p2p Mode Guide](p2p-mode.md) — detailed walkthrough
- [Authentication — Client-Side](authentication.md) — hello handshake + auth diagrams
- [p2p protocol spec](https://github.com/albertsdk/hsync-common/blob/main/docs/p2p-protocol.md) — election + security reference
