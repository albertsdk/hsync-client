# Sync Modes — Server Mode

> For p2p mode, see [Sync Modes — p2p Mode](sync-modes-p2p.md).

In Server Mode, a central HSYNC server relays sync between devices and keeps a
copy of each bucket on disk. Every client authenticates with an API key and
synchronizes through the server.

```bash
hsync server --server-url server.example.com -b mybucket -p ~/Sync
```

## How it works

1. The client connects over HTTPS and authenticates with `HSYNC_API_KEY`.
2. It performs an initial full sync (bidirectional by default).
3. It then keeps running: local changes are uploaded and remote changes arrive
   in real time. If the server is unreachable at startup, it keeps retrying.

## Sync Directions

| Direction | CLI Flag | Description |
|---|---|---|
| **Bidirectional** (default) | `--sync-direction bidirectional` | Send local changes to the server and receive remote changes. |
| **Upload-only** | `--sync-direction upload-only` | Send local changes (deletions included, unless they are kept); ignore remote ones. |
| **Download-only** | `--sync-direction download-only` | Receive remote changes; ignore local ones. |

## Continuous mode

The default. The client watches the local folder (create, modify, delete,
rename), uploads changes immediately, and receives remote changes in real time.

## Single sync (one-shot)

`--once` runs **one full sync cycle** and exits: it compares local and remote
files, uploads, downloads, and deletes obsolete files (unless
`--deletion-policy keep` is set). If the server is unreachable, it exits
non-zero after the startup retries. Use it for cron jobs, CI/CD pipelines or a
manual "sync now".

```bash
hsync server --server-url server.example.com --once -b mybucket -p ~/Sync
```

## Dry run

Preview what would change without modifying files:

```bash
hsync server --server-url server.example.com -n -b mybucket -p ~/Sync
```

The plan lists one line per pending action and a closing summary; `-v` also
lists the files already in sync.

## Conflict handling

The server only relays: it does not favor any device. When two devices change
the same file at the same time, the most recent change keeps the original name
(if the edit times differ by more than one second; otherwise one version is
picked deterministically). The other version is **never lost**: it is saved as
`filename_conflicted_copy_<timestamp>_<cid>.<ext>`.

An outdated upload (based on an older version of the file) is rejected with
`409` and nothing is created. Details: [Conflict
Resolution](internal/conflict-resolution.md).

## Further reading

- [Server Mode Guide](server-mode.md) — detailed walkthrough
- [Configuration — Server Mode](configuration-server.md) — all options
- [Authentication — Client-Side](authentication.md) — how the client authenticates
