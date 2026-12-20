# Sync Modes

HSYNC has two independent choices: **topology** (where files live) and **run
mode** (how long the client runs).

## Topology

| Mode | Description | Guide |
|------|-------------|-------|
| **Server Mode** | A central server relays sync and keeps a copy of the content; all clients sync through it | [Server Mode](sync-modes-server.md) |
| **p2p Mode** | Peer-to-peer, no server. Same local network (mDNS) or across networks through an optional rendezvous | [p2p Mode](sync-modes-p2p.md) |

## Run mode

| Mode | Flag | Behavior |
|------|------|----------|
| **Continuous** | *(default)* | Keeps running, syncs changes in real time and retries an unreachable server forever. Never exits on its own. |
| **One-shot** | `--once` | Runs one full sync cycle and exits (non-zero if the server is unreachable after the startup retries). Ideal for cron, CI/CD or manual "sync now". Exit codes: [Scheduling & Automation](scheduling.md). |

Both topologies run continuously by default; add `--once` to run a single
cycle.

## Examples

| Topology | One-shot | Continuous |
|----------|----------|------------|
| Server Mode | `hsync server --server-url server.example.com -b mybucket -p ~/Sync --once` | `hsync server --server-url server.example.com -b mybucket -p ~/Sync` |
| p2p Mode | `HSYNC_P2P_PASSPHRASE=a-long-shared-password hsync p2p -b mybucket -p ~/Sync --once` | `HSYNC_P2P_PASSPHRASE=a-long-shared-password hsync p2p -b mybucket -p ~/Sync` |

> In p2p Mode the shared secret (`HSYNC_P2P_PASSPHRASE` or `HSYNC_P2P_KEY`)
> authorizes writes: a keyless p2p is read-only, and a write-capable run
> without a key is refused (`[AUTH REQUIRED]`). Only
> `--sync-direction download-only` needs no key. See
> [p2p Mode → Security & Pairing](p2p-mode.md#security--pairing).
