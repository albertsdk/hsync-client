# HSYNC Client — Developer Guide

This page covers internal implementation details useful for contributors and
developers working on the HSYNC Client codebase.

> For the high-level system design, see [Architecture](architecture.md).
> For the sync protocol, see [Sync Flow](sync-flow.md).

## Table of Contents

- [Module Structure](#module-structure)
- [Performance Optimizations](#performance-optimizations)
- [Error Handling & Retries](#error-handling--retries)
- [Compression Internals](#compression-internals)
- [WebSocket Reconnection](#websocket-reconnection)
- [Stdin Command Protocol](#stdin-command-protocol)
- [p2p Peer Pairing Flow](#p2p-peer-pairing-flow)

---

## Module Structure

```mermaid
graph LR
    subgraph "hsync_client"
        main[main.py]
        cli[cli.py]
        config[config.py]
        constants[constants.py]
        sync[sync.py]
        transfer[transfer.py]
        websocket[remote_websocket.py]
        logger[logger.py]
        event_queue[event_queue.py]
        compression[compression.py]
        stdin[stdin_commands.py]

        subgraph "p2p/"
            p2p_server[p2p_server.py]
            multipart[multipart.py]
            p2p_websocket[p2p_websocket.py]
            p2p_handler[p2p_handler.py]
        end

        subgraph "models (from hsync-common)"
            file[file.py]
            dir[dir.py]
            event[event.py]
            symlink[symlink.py]
            sync_action[sync_action.py]
        end
    end

    main --> cli
    main --> config
    main --> sync
    main --> websocket
    sync --> transfer
    sync --> constants
    websocket --> transfer
    cli --> logger
    main --> p2p_handler
    p2p_handler --> p2p_server
    p2p_handler --> p2p_websocket
    p2p_server --> multipart
    transfer --> compression
```

## Performance Optimizations

### SHA-256 Cache with Content-Identity Validation

To avoid redundant SHA-256 computations, the SHA-256 cache (owned by
`hsync-common` and shared by the client) maps a file path to
`(sha256sum, *content_identity)`, where the identity is the filesystem-aware
tuple of the fields that move with the content (`size`, `mtime_ns`, `ctime_ns`
on POSIX; the file ID instead of `ctime_ns` on NTFS). A `File.get()` call reuses
a digest only while the identity still matches, so any rewrite or replace evicts
the entry automatically; a hit costs a single `stat` and no re-hash.

- The digest is only ever stored under the identity it was verified with, and
  `File.get()` never publishes a `size`/`sha256sum` pair taken from two different
  content versions (see `hsync-common/docs/internal/adr/0063-coherent-file-metadata-snapshot.md`)
- Individual entries are invalidated after downloads/uploads and on watcher
  events (`invalidate_sha256_cache`); the preview clears the whole cache
  (`clear_sha256_cache`)
- Continuous mode keeps the cache across sync cycles, so an unchanged bucket is
  not re-hashed on every resync

### Adaptive Chunk Size for SHA-256 Computation and Transfer Reads

Hashing and download reads use different I/O chunk sizes based on file size for
optimal throughput:

| File Size | Chunk Size |
|-----------|------------|
| < 1 MB | 256 KB |
| < 100 MB | 512 KB |
| ≥ 100 MB | 1 MB |

The sub-1MB tier is deliberately large enough to read a typical burst file in a
single iteration: each iteration pays a frame read, the bandwidth-throttle
wrapper, one `hash.update` call and a write. Measured on the HTTPS apply path
with incompressible payloads, an 8 KB tier cost 5.5 ms CPU per 200 KB file
against 4.3 ms at 256 KB. Above ~1 MB the transfer itself dominates and the
tier is neutral, so the upper tiers only bound the buffering
(`CHUNK_SIZE_LARGE × MAX_CONCURRENT_TRANSFERS`).

### Configurable Parallelization for File Scanning

Local file scanning uses `ThreadPoolExecutor` with an adaptive worker count:

| File Count | Workers |
|------------|---------|
| < 10 | min(2, files) |
| < 100 | min(4, files, CPU cores) |
| ≥ 100 | min(8, files, CPU cores) |

Override with `HSYNC_MAX_FILE_WORKERS` environment variable.

### Bandwidth Limiting

Upload and download bandwidth can be limited via `--limit-upload` and `--limit-download` CLI options. Each direction has one timeline shared by all its transfers (`hsync_client/utils/throttle.py::get_throttle_delay`), so idle time earns no burst:

- **Uploads**: `_ThrottledFileReader` wraps file handles and injects delays after each `read()` call
- **Downloads**: Throttle delay is applied after each downloaded chunk in the streaming loop
- **Delta transfers**: The literal payload is paced like a full transfer
- **P2P master**: Responses count as uploads and request bodies as downloads
- Throttle state is reset between sync sessions via `reset_bandwidth_throttle()`

For usage details, see [Configuration > Bandwidth Limiting](../configuration.md#bandwidth-limiting).

### Transfer Throughput Optimizations

Transfers are optimized end-to-end; the effects are measurable with
`scripts/benchmark_p2p_transfers.py` (HTTP-level micro-benchmark against
the p2p master: over loopback and plain HTTP, a reused connection cuts the
median latency of small requests by a factor of 1.2–1.6), and the
peer-download half (exact-hash peer fetch vs master fallback, source lookup,
seeder read cap) with `bench/bench_p2p_peer_transfer.py` /
`bench/bench_p2p_sources.py` — see `bench/README.md`:

- **HTTP/1.1 keep-alive on the p2p master** (`p2p_server.py`): connections
  are reused across requests, so no TCP+TLS handshake is paid per file;
  every response is framed with an exact `Content-Length` and idle
  connections are reaped after 300 s.
- **TCP_NODELAY on every master connection**: without it, Nagle parks the
  small response body behind the peer's delayed ACK — a ~40 ms stall per
  response on persistent connections.
- **Persistent worker pools**: the transfer executor and both realtime
  pools (p2p slave ops, remote uploads) are process-wide singletons
  (`hsync_common.pools`), keeping per-thread keep-alive `requests.Session`s warm
  across sync cycles instead of paying a fresh TLS handshake per worker.
- **Streaming compressed upload**: the zstd frame is built incrementally
  into a temp file (`hsync_common.compress_file_to_file`) and streamed as
  a regular file part — neither the source nor the compressed payload is
  ever fully resident in RAM.
- **Fused/incremental SHA-256**: the client hashes downloads while
  streaming (resumed downloads ingest the `.hsync-part` prefix into the hasher
  first) and the server hashes uploads during the copy loop — no second
  full read of the file after the write in either direction.
- **256 KiB I/O chunks** on the upload/download streaming loops (matching
  the `CHUNK_SIZE_LARGE` download tier), reducing per-chunk syscall
  overhead on fast links.

## Error Handling & Retries

Errors are classified by type and handled independently so a single failing file
never aborts the whole sync:

```mermaid
flowchart TD
    E[① Error Occurs] -->|"②"| T{Error Type}

    T -->|"③a Network"| N[Retry with backoff]
    T -->|"③b Auth"| A[Check API key]
    T -->|"③c Not Found"| NF[Skip file]
    T -->|"③d Permission"| P[Log warning]

    N -->|"④"| R{Retry count}
    R -->|"⑤a < 3"| W[Wait and retry]
    R -->|"⑤b >= 3"| F[Mark as failed]

    W -->|"⑥ Retry"| E
```

- **Network errors** are retried with backoff up to a bounded number of attempts,
  then the item is marked failed and the sync continues with the next file.
- **Authentication errors** abort early with a clear message (see
  [Authentication — Client-Side](../authentication.md)).
- **Not-found** items are skipped; **permission** issues are logged as warnings.

## Compression Internals

HSYNC uses **Zstandard (zstd)** for transfer compression. Compression is enabled
by default and can be disabled with `--no-compression` or
`HSYNC_COMPRESSION_ENABLED=false`.

### Thresholds

Different thresholds balance CPU cost vs. bandwidth savings for each direction:

| Context | Threshold | Rationale |
|---------|-----------|-----------|
| **Download** (Server→Client) | 10 KB | Server CPU is acceptable, clear benefit above this size |
| **Upload** (Client→Server) | 32 KB | Client CPU is more precious, typical production threshold |
| **p2p mode** | 100 KB | Local network is fast (1Gbps+), only compress large files |

### Skipped Files

Compression is automatically skipped for:
- Files below the threshold (depends on context)
- Pre-compressed formats: `.jpg`, `.png`, `.mp4`, `.zip`, `.gz`, `.pdf`, `.docx`, etc.

### Protocol

- Server informs client about compression support during WebSocket handshake
- In p2p mode, peers advertise compression capability via mDNS

For usage and configuration, see [Configuration > Compression](../configuration.md#compression).

## WebSocket Reconnection

When the WebSocket connection drops in continuous mode, `remote_connect`
loops forever: sleep a **full-jitter exponential backoff**, refresh autotune
RTT, then run a full `sync()` and re-enter `remote_events`. There is no
attempt cap and no fatal exit after N failures. The backoff is
`random.uniform(0, min(RECONNECT_DELAY * 2**attempts, RECONNECT_DELAY_MAX))`,
so an immediately available server is not missed while simultaneous daemons
stay spread out (no thundering herd). The REST sync and the event channel count
their attempts separately: a successful `sync()` resets the first, and a channel
session of at least 10 seconds resets the second. A channel that keeps closing
right after authentication therefore waits longer each time.

```
Connected ──(disconnect)──► sleep backoff(attempts++)
                         ──► full sync() ──► Connected (attempts=0 after 10 s)
```

`RECONNECT_DELAY` defaults to 5 seconds (range 1–60) and feeds the backoff
base; `RECONNECT_DELAY_MAX` (60) caps the worst case. Autotune may change
the base from measured RTT. Exponential backoff also covers per-file
transfer retries (`retry.py`) and the outbound `EventQueue`.

### Reconnect vs. periodic resync

Every reconnect already runs a full `sync()` before listening again, and one
catch-up cycle as soon as the watcher and the event channel are live: it covers
the changes made between that `sync()` and the channel.
`HSYNC_RESYNC` (default 300 seconds) is a separate safety net that
re-reconciles while the connection stays up, in case events were missed.

## Stdin Command Protocol

In continuous mode, the client accepts runtime commands via stdin. Each command is a
single JSON line:

```json
{"cmd": "SET_SYNC_DIRECTION", "direction": "upload-only"}
```

### Supported commands

| Command | Payload | Effect |
|---------|---------|--------|
| `SET_SYNC_DIRECTION` | `{"direction": "bidirectional"}` / `{"direction": "upload-only"}` / `{"direction": "download-only"}` | Change sync direction at runtime |
| `SYNC` | (none) | Trigger an immediate full resync |
| `PREVIEW` | (none) | Run a dry-run preview of pending sync actions |
| `SET_BANDWIDTH` | `{"upload": 1048576}` / `{"download": 500000}` | Update upload/download bandwidth limits at runtime |
| `ALLOW_EMPTY_FOLDER_DELETION` | (none) | The operator confirmed the removal of a folder's whole content: lift the emptied-folder rule once and sync now (ADR-0015). Nothing is lifted for the cycles that follow |
| `STOP` | (none) | Shut the client down cleanly, like `SIGTERM` (the graceful stop the desktop uses on Windows); accepted by every command reader |

Commands are processed asynchronously by `stdin_commands.py`. The direction
change is applied inline without restarting the watchdog observer — events
already in the queue are filtered by the new direction immediately.

> The desktop client (`hsync-desktop`) uses this protocol via the subprocess
> stdin pipe to implement GUI controls like the sync direction selector.

## p2p Peer Pairing Flow

When two p2p peers discover each other for the first time, they establish trust
through a **Trust On First Use (TOFU)** model:

```mermaid
sequenceDiagram
    participant A as Peer A (slave)
    participant M as Peer M (master)

    A->>M: ① HTTPS GET /health
    M-->>A: ② 200 OK + TLS certificate

    Note over A: ③ Record fingerprint of M's cert
    Note over A:    in HSYNC_P2P_PIN_FILE (default $XDG_STATE_HOME/hsync/p2p_known_peers.json)

    A->>M: ④ Subsequent connections: verify fingerprint
    alt Fingerprint matches
        M-->>A: ⑤ Trusted, proceed
    else Fingerprint changed
        M-->>A: ⑥ Connection refused (MitM warning)
    end
```

### Fingerprint pinning

The certificate's SHA-256 fingerprint is stored in a local JSON file
(`HSYNC_P2P_PIN_FILE`, default `$XDG_STATE_HOME/hsync/p2p_known_peers.json`,
or `~/.local/state/hsync/p2p_known_peers.json` when `XDG_STATE_HOME` is
unset). On every subsequent connection, the presented certificate's fingerprint is
checked against the pinned value. If it doesn't match, the connection is
refused — this prevents man-in-the-middle attacks on the LAN.

### Master trust policy (`--p2p-trust`)

The elected master follows the `TrustPolicy` of the self-signed transports
(ADR-0040): `ask` (default) prompts on a terminal and fails closed without one,
`accept-new` pins the first sighting silently, and `strict` refuses an unknown
master until its fingerprint is pinned out of band. `chain` and `none` never pin
and are rejected for this transport. When a first sighting is refused, all
connections to that peer are refused until it is confirmed.

### see also

- [Conflict Resolution](conflict-resolution.md) — three-way merge algorithm and conflict handling.
- [Architecture](architecture.md) — high-level system overview and data flows.
- [Sync Flow](sync-flow.md) — client-side sync flow.
- [p2p Internals](p2p-internals.md) — deep dive into the p2p protocol.
- [Contributing](../../CONTRIBUTING.md) — development setup and guidelines.
- [HSYNC Common docs](https://github.com/albertsdk/hsync-common/blob/main/docs/README.md) — shared models and protocol.
