# HSYNC Server Mode (Centralized Synchronization)

Server Mode connects every device to a central **HSYNC server**, which keeps
the canonical copy of the files and relays changes to all connected clients in
real time.

> **Quick links**
> - Options & environment variables → [Configuration — Server Mode](configuration-server.md#server-connection-options)
> - Ready-to-use recipes → [Examples — Server Mode](examples-server.md)
> - Server vs p2p → [Sync Modes](sync-modes.md)
> - First sync? → [Getting Started — Server Mode](getting-started-server.md)
> - How it works inside: [Sync Flow](internal/sync-flow-server.md)

## Overview

Every client connects to the same server over HTTPS. The server stores the
files and broadcasts every change, so all devices stay in sync automatically.

```mermaid
flowchart TB
    subgraph "Server Mode"
        S[HSYNC Server]
        C1[Client A<br/>Desktop] <-->|"sync"| S
        C2[Client B<br/>Laptop] <-->|"sync"| S
        C3[Client C<br/>Phone] <-->|"sync"| S
    end

    style S fill:#fff3e0,stroke:#e65100
    style C1 fill:#e8f5e9,stroke:#2e7d32
    style C2 fill:#e3f2fd,stroke:#1565c0
    style C3 fill:#f3e5f5,stroke:#7b1fa2
```

What you get:

- **Real-time sync** in continuous mode (the default).
- **Bidirectional or one-way sync**: any client can create, modify or delete
  files (deletions follow `--deletion-policy`, see
  [Deletions](configuration.md#deletions)); `--sync-direction` makes a client
  upload-only (backup) or download-only (mirror).
- **Delta transfer, compression and bandwidth limits**, all configurable.
- **Periodic resync** as a safety net, and a **mass-deletion guard** against
  accidental wipes.
- **Auto-tuning** of timeouts, retries and concurrency.

## How It Works

1. **Connect** — the client connects over HTTPS and authenticates with
   `HSYNC_API_KEY`.
2. **Reconcile** — it compares the server's file list with the local folder and
   uploads or downloads every difference.
3. **Watch** — in continuous mode it receives remote changes in real time and
   pushes local ones. If the server is unreachable, the client keeps retrying;
   pass `--once` for a single cycle that exits.

## Continuous Mode & Auto-Sync

Continuous mode keeps a connection open, so remote changes arrive instantly.
A **periodic full resync** runs every `-i` seconds (default 300, `0` disables
it) to catch anything the file watcher missed (for example the inotify limit on
Linux, or sleep/wake cycles).

> The examples below assume `HSYNC_API_KEY` is exported (see
> [Security](#security)).

```bash
# Continuous mode (the default)
hsync server --server-url server.example.com -b mybucket -p /path/to/dir

# Longer stability delay (safe for slow storage)
hsync server --server-url server.example.com -b media -p /srv/media --stability-delay 30

# Reverse proxy on the standard HTTPS port (the default port is 9753)
hsync server --server-url server.example.com:443 -b mybucket -p /path/to/dir
```

For scheduled background sync (cron, systemd timer, launchd, Task Scheduler) use
one-shot mode (`--once`) and keep the API key in an env file:

```cron
# Cron entry: sync every hour (cron entries must stay on one line)
0 * * * * hsync server --server-url server.example.com --env-file /etc/hsync/hsync.env --once -b mybucket -p /path
```

## Delta Transfer, Compression & Bandwidth

All three are enabled by default. See [Configuration](configuration.md) for the
options.

- **Delta transfer** — for large files (≥ 256 KiB) that changed slightly, only
  the changed blocks travel. If it fails, the client falls back to a full
  transfer. Details:
  [Configuration → Delta Transfer](configuration.md#delta-transfer-rsync-style-block-sync).
- **Compression** — automatic, already-compressed files are skipped.
- **Bandwidth limiting** — cap upload and download speed.

**Early transfer** is off by default. With `--early-transfer`, large new files
are copied while they are still being written. See
[Configuration → Early Transfer](configuration.md#early-transfer-of-large-files).

```bash
# Disable delta transfer
hsync server --server-url server.example.com -b media -p ~/Media --no-delta

# Disable compression (fast local networks)
hsync server --server-url server.example.com -b media -p ~/Media --no-compression

# Cap upload to 1 MB/s and download to 500 KB/s
hsync server --server-url server.example.com -b mybucket --limit-upload 1MB --limit-download 500KB
```

## File Filtering & Ignore Rules

A **built-in ignore list** of OS cache and editor temporary files is always
active (`.DS_Store`, `Thumbs.db`, editor swap files, `*.tmp` …; the full list is in
the `hsync-common` ignore-file page). Dotfiles
(`.env`, `.git/`, `.config/`) **are synchronised**: add them to `.hsyncignore`
to exclude them.

Put a `.hsyncignore` file with gitignore-style patterns at the **root of the
synced folder**:

```text
# Exclude build artefacts
/dist/
/build/

# Exclude .git directory
.git/
```

Or pass patterns on the command line:

```bash
hsync server --server-url server.example.com -b mybucket \
  --ignore-pattern ".git/" \
  --ignore-pattern "*.log" \
  --ignore-pattern "/dist/"
```

Full syntax and the default list:
[Configuration → Ignore Files](configuration.md#ignore-files--patterns).

## Security

Server Mode uses **HTTPS only**; the client refuses to send the API key over
plain HTTP. `HSYNC_API_KEY` is **required** and is set as an environment
variable (there is no CLI flag). If it is missing, the client stops before
connecting.

| Need | What to do |
|---|---|
| Self-signed or private-CA certificate | `--ca-cert server.crt` |
| Pin a self-signed server | `--server-fingerprint`, `--server-tofu` or `--server-trust ask` (shared with the `hsync trust server` store and the desktop app) |
| Skip all certificate checks | `--insecure` — **development only** |

Reverse proxies that terminate TLS work as usual. All connection options:
[Configuration — Server Mode](configuration-server.md#server-connection-options).

## Mass-Deletion Guard

If the server briefly exposes an empty bucket (outage, misconfiguration), a sync
cycle could delete every local file; a wiped or unmounted folder could do the
same to the server. The **mass-deletion guard** holds large batches of
deletions in both directions, never deletes unmarked files because of an empty
remote bucket, and stops the cycle when the folder lost every file.

```bash
# Tighter guard: hold batches of 10 deletions
hsync server --server-url server.example.com -b mybucket \
  --mass-delete-threshold 10 --mass-delete-percent 10

# Disable the guard (only if you trust the server's listings)
hsync server --server-url server.example.com -b mybucket --no-mass-delete-guard
```

Thresholds, defaults and interaction with `--deletion-policy`:
[Configuration → Mass-Deletion Guard](configuration.md#mass-deletion-guard).

## Options & Environment Variables

All options and `HSYNC_*` variables are documented in
[Configuration](configuration.md) (shared) and
[Configuration — Server Mode](configuration-server.md) (server-specific). To
avoid typing credentials every time, use an env file:
[Environment Files](configuration.md#environment-files).

## Troubleshooting

### 401 / 403 Authentication Errors

- **Check the token**: `HSYNC_API_KEY` must be a valid, active, non-expired
  account token (`hs_<id>_<secret>`) issued by the server.
- **Check the URL scheme**: use `https://`; the client refuses `http://`.
- **Reverse proxy**: point the client at the proxy's `https://` URL.

### SSL / Certificate Errors

- **Self-signed certificate or custom CA**: pass `--ca-cert server.crt` (or
  your CA bundle).
- `--insecure` skips all verification: development only.

### Server Unreachable / Timeout

- **Check connectivity**: for example `curl -k https://server:9753/health`.
- **Firewall**: the server port (default 9753) must be open.
- **Slow links**: raise the timeout with `--http-timeout 60`.

### Files Not Syncing

- **`.hsyncignore` placement**: it must be at the root of the synced folder.
  See [Ignore Files](configuration.md#ignore-files--patterns).
- **Dotfiles** sync by default; check that `.hsyncignore` or `--ignore-pattern`
  is not excluding them.
- **Preview**: `-n` shows what would happen without changes; `-v` gives
  detailed logs.

## More

- Recipes (personal sync, backup, mirror, scheduling):
  [Examples — Server Mode](examples-server.md).
- Client internals: [Sync Flow](internal/sync-flow-server.md); server side:
  [server Sync Flow](https://github.com/albertsdk/hsync-server/blob/main/docs/sync-flow.md).
