# Configuration

Shared configuration options that apply to both Server Mode and p2p Mode.

> **See also:**
> - [Configuration — Server Mode](configuration-server.md) — server connection, SSL/TLS, API key
> - [Configuration — p2p Mode](configuration-p2p.md) — p2p options, master election, rendezvous

## Sync Options

| Option | Description | Default |
|---|---|---|
| `-b, --bucket` | Bucket name | (required) |
| `-p, --path` | Local directory path | cwd |
| `--once` | Run a single sync cycle and exit. Without it the client runs continuously and retries an unreachable server indefinitely (the default). In p2p mode it runs one slave sync cycle and exits (the master role stays continuous) | `false` |
| `-i, --interval` | Force full sync every N seconds (continuous mode only). `0` disables the periodic check, exactly like `HSYNC_RESYNC=0` | `300` |
| `--sync-direction` | Sync direction: `bidirectional`, `upload-only`, `download-only` | `bidirectional` |
| `--deletion-policy` | What a deletion does: `propagate` (default: local deletions are applied and propagated) or `keep` (this device never deletes: local deletions are ignored and remote deletions are not applied, an additive backup) | `propagate` |
| `--trash` / `--no-trash` | Keep the files this device deletes in a local trash instead of unlinking them, so they can be restored | enabled |
| `--trash-dir` | Trash directory (must stay outside the synced folder) | `<state dir>/trash` |
| `--trash-retention` | Days a trashed file is kept before the sweep removes it (`0` = forever) | `30` |
| `--trash-max-size` | Byte budget for the whole trash store, e.g. `2GB` (`0` = a share of the hosting filesystem) | `0` (auto) |
| `--dry-run` | Dry run: show what would change without applying | `false` |

Environment equivalents: `HSYNC_TRASH_ENABLED` (`true` / `false`),
`HSYNC_TRASH_DIR`, `HSYNC_TRASH_RETENTION_DAYS` (`0` = forever) and
`HSYNC_TRASH_MAX_SIZE` (bytes). The store is device-local and must stay outside
the synced folder: a store pointed inside it — by `--trash-dir`, by
`HSYNC_TRASH_DIR` or by a state dir relocated into the folder — is refused at
startup. `0` days is **not** "off": it keeps entries until the size budget
evicts them, and `--no-trash` (`HSYNC_TRASH_ENABLED=false`) is what disables the
trash (the desktop's *Keep deleted files* switch emits it).
See [Trash](trash.md) for the restore workflow.

## Deletions

Three independent controls decide whether a file that disappeared on one side
disappears on the other:

- **`--deletion-policy`** — whether this device deletes at all (`keep` never
  does, in either direction; `propagate` lets deletions converge). It is also
  settable as `HSYNC_DELETION_POLICY`. Use `keep` for an additive backup target:
  nothing is removed here, nothing local is sent as a deletion, and no deletion
  marker is recorded. A rename still arrives as a move (the content survives
  under the new name); only a true removal is skipped. Nor does it delete on the
  *other* side: a deletion marker recorded before the policy was switched cannot
  remove the copy that still exists there — that file is downloaded here
  instead, so the backup only grows. A `keep` device never needs
  `--allow-deletions`: the deletion-risk confirmation only protects a
  `download-only` mirror, which cannot remove anything here.
- **`--sync-direction`** — which way content flows. `upload-only` sends this
  device's changes, **deletions included** (a proven removal also removes the
  remote copy, unless `--deletion-policy keep`), and never applies a remote
  change or a remote deletion here. `download-only` is the mirror: it sends no
  local change, deletions included, and applies the other side's.
- **Mass-deletion guard** — the *size* of a deletion batch a single cycle may
  apply (see below). It is a safety net against a mass wipe, not a deletion
  switch: it pauses an incoming batch and the next cycle retries it, and it is
  never consulted when the policy keeps deletions. A cycle whose folder lost
  **every** tracked file (a mount point left behind by an unmounted drive) is
  always stopped before anything changes, whatever its limits say — a confirmed
  removal is the only way past it (see [Mass-Deletion Guard](#mass-deletion-guard)).

When deletions do apply, they are decided causally, not by timestamp: a
matching deletion marker proves the local copy is a stale ancestor. A directory
has no marker, so an emptied folder is removed by the sweep after the peer's
directory listing confirms it is gone — see
[Conflict Resolution → Deletions and tombstones](conflict-resolution.md#deletions-and-tombstones-adr-0003).

## Mass-Deletion Guard

There is no time window. The guard trips on a **single reconciliation
cycle** (absolute count or percentage of local files).

| Option | Description | Default |
|---|---|---|
| `--mass-delete-guard` / `--no-mass-delete-guard` | Enable or disable the guard | enabled |
| `--mass-delete-threshold` | Absolute deletions per cycle that trip the guard (`0` = disabled) | `50` |
| `--mass-delete-percent` | Percentage of local files whose deletion trips the guard (`0` = disabled) | `50` |

Environment equivalents: `HSYNC_MASS_DELETE_GUARD`,
`HSYNC_MASS_DELETE_THRESHOLD`, `HSYNC_MASS_DELETE_PERCENT`.

The limits govern an **incoming** batch: a cycle that would delete more than they
allow pauses the deletions (uploads and downloads still run) and retries them
next cycle.

A folder that lost **every** file it tracks is the other case, and no limit
unlocks it: an unmounted drive and an intentional wipe look identical on disk, so
the cycle stops before changing anything and repeats until the condition is gone.
Only you can tell them apart:

- if the content was removed on purpose, **confirm it** — the hsync-desktop
  window offers the confirmation in its ⚠ problems badge, and a CLI run passes
  `--no-mass-delete-guard` (the only way to bypass this rule, and it turns the
  whole guard off for that run);
- if the drive is simply not mounted, reconnect it: the cycle resumes with the
  merges intact and nothing is deleted.

Nothing is unrecoverable either way: every deletion a device applies moves the
file into that device's trash first (see [Trash](trash.md)), and a paused cycle
keeps the sync state, so a restored file is not treated as new.

## File Stability & Safety Limits

| Option | Description | Default |
|---|---|---|
| `--stability-delay` | Seconds a file must stay unchanged before upload. Already-idle files (mtime older than this) skip the wait; after a writer close a 0.3 s re-check is used instead | `5` |
| `--max-wait-timeout` | Maximum seconds one upload waits for a file to stop being written (the upload is deferred when exceeded) | `120` |
| `--subdir` | Sync only files within this subdirectory path | — (sync everything) |
| `--min-free-disk-space` | Minimum free disk space before sync pauses, as a size with an explicit unit (`500MB`, `2GB`; binary multiples, a bare number is rejected, `0` = disabled) | `500MB` |
| `--max-inbound-size` | Maximum size in MB of a single inbound file (download or received p2p upload), enforced as an absolute cap on top of the peer-declared size (`0` = disabled) | `10240` |

Environment equivalent: `HSYNC_STABILITY_DELAY`. `--subdir`,
`--max-wait-timeout`, `--min-free-disk-space` and `--max-inbound-size` are
CLI-only (no environment variables).

## Output & Logging

| Option | Description | Default |
|---|---|---|
| `-o, --log-file` | Mirror the log to this file (rotated, see [Log Rotation](#log-rotation)); stdout keeps receiving it | — (no file) |
| `-q, --quiet` | Suppress non-error output | `false` |
| `-v, --verbose` | Verbose output | `false` |
| `--color` | Colorize log output: `auto` (terminal only, honoring `NO_COLOR`), `always`, `never` | `auto` |
| `--help-symbols` | Show output symbols legend and exit | — |

There is no `--log-level` flag. Verbosity is `-v` / `-q` only.

In verbose mode the startup log includes a `Local configuration` JSON dump of
the effective settings plus a `PATHS` section (env file, device identity dir,
state dir, the `HSYNC_STATE_DB` override if set, instance-lock dir). Secrets
(`API_KEY`, `P2P_KEY`, `Authorization`) are masked.

## General Options

| Option | Description | Default |
|---|---|---|
| `--allow-deletions` | Accept the deletion risk: a download-only sync may delete local-only files to mirror the source | `false` |
| `--env-file` | Load recognised `HSYNC_*` keys from a file (does not load `./.env` by itself) | — |
| `--capabilities-json` | Print the binary's capabilities document as JSON and exit | — |
| `-V, --version` | Show version and exit | — |
| `--help` | Show help and exit | — |

Environment equivalent for `--allow-deletions`: `HSYNC_ALLOW_DELETIONS`.

## Compression

| Variable | Description | Default |
|---|---|---|
| `HSYNC_COMPRESSION_ENABLED` | Enable zstd compression for file transfers | `true` |

## Delta Transfer (rsync-style block sync)

| Variable | Description | Default |
|---|---|---|
| `HSYNC_DELTA_ENABLED` | Enable delta transfer for large files | `true` |

| Option | Description | Default |
|---|---|---|
| `--delta-min-file-size` | Min file size in bytes for delta transfer in Server Mode | `262144` (256 KB) |
| `--delta-min-file-size-p2p` | Min file size in bytes for delta transfer in p2p Mode | `1048576` (1 MB) |

The environment equivalents are documented per mode:
`HSYNC_DELTA_MIN_FILE_SIZE` in [Configuration — Server Mode](configuration-server.md)
and `HSYNC_DELTA_MIN_FILE_SIZE_P2P` in [Configuration — p2p Mode](configuration-p2p.md).

## Bandwidth Limiting

Bandwidth is set on the CLI only (no `HSYNC_UPLOAD_LIMIT` /
`HSYNC_DOWNLOAD_LIMIT` environment variables).

| Option | Description | Default |
|---|---|---|
| `--limit-upload` | Upload cap (e.g. `1MB`, `500KB`); `0` = unlimited | unlimited |
| `--limit-download` | Download cap (e.g. `1MB`, `500KB`); `0` = unlimited | unlimited |

The caps are enforced from the first byte: chunks are paced so the sustained
rate equals the configured one, and an idle period grants no extra burst. The
cap applies to the bytes on the wire (compressed uploads count their
compressed size), and each direction has one budget shared by all transfers
running in that direction. Sizes are binary: `1MB` is 1 MiB/s (1048576 B/s).

## Ignore Files & Patterns

| Variable | Description | Default |
|---|---|---|
| `HSYNC_IGNORE_PATTERNS` | Comma-separated extra gitignore-style patterns | `""` |

Create a `.hsyncignore` file in your bucket directory using standard gitignore syntax.

Ignored files stop propagating from the next sync onward, but existing copies
on other devices are **never deleted** by an ignore rule — excluding protects,
it does not remove (the same contract as rsync ``--exclude`` without
``--delete-excluded`` and Syncthing ``.stignore``). Remove the pattern to start
syncing the file again.

## Periodic Resync

| Variable | Description | Default |
|---|---|---|
| `HSYNC_RESYNC` | Periodic full-resync interval (seconds); on the serving device it drives the local repair pass; `0` disables | `300` |

## Log Rotation

When file logging is enabled with `-o/--log-file`:

| Variable | Default | Description |
|---|---|---|
| `HSYNC_LOG_ROTATION` | `10 MB` | Rotate when log file reaches this size |
| `HSYNC_LOG_RETENTION` | `7 days` | Keep rotated logs for this duration |
| `HSYNC_LOG_COMPRESSION` | `xz` | Compression for rotated logs |

## Auto-Tuning

| Variable | Description | Default |
|---|---|---|
| `HSYNC_AUTOTUNE` | Enable auto-tuning of timeout, retry, and concurrency | `true` |
| `HSYNC_HTTP_TIMEOUT` | HTTP request timeout in seconds (1-300); CLI `--http-timeout` | auto |
| `HSYNC_RECONNECT_DELAY` | Base of the full-jitter exponential reconnect backoff in seconds (1-60); CLI `--retry-delay` | auto (`5`) |
| `HSYNC_MAX_CONCURRENT_TRANSFERS` | Max parallel file transfers, and max inbound events applied at once (1-20) | auto (`5`-`20`) |
| `HSYNC_TRANSFER_RETRY_MIN_WAIT` | Per-file retry min wait in seconds | auto |
| `HSYNC_TRANSFER_RETRY_MAX_WAIT` | Per-file retry max wait in seconds | auto |
| `HSYNC_CONNECTIVITY_RETRY_ATTEMPTS` | Startup connectivity check retry attempts for **one-shot (`--once`) runs** (1–20); continuous mode retries forever instead | `7` |
| `HSYNC_CONNECTIVITY_RETRY_MIN_WAIT` | Connectivity check retry min wait in seconds | `1` |
| `HSYNC_CONNECTIVITY_RETRY_MAX_WAIT` | Connectivity check retry max wait in seconds | `30` |
| `HSYNC_MAX_FILE_WORKERS` | Max parallel workers for local file scanning | auto (CPU-based) |

Use `--no-autotune` or `HSYNC_AUTOTUNE=false` to disable auto-tuning and use
built-in static defaults.

## Clock synchronisation

The offset powers the chronological conflict tie-break (`corrected_mtime`, see
[Conflict Resolution](conflict-resolution.md)): the most recent
offset-corrected edit keeps the original path. The client anchors its clock on
one ranked source and adopts it only while it outranks the one in force:

- **Server mode** — the sync server's `/api/v1/time`; its reply names itself
  (`reference: "server"`).
- **p2p mode** — the elected **master's** `/api/v1/time`. It names the anchor
  behind *its own* clock: `"local"` when its own clock is the group basis, or a
  measured `"ntp"`/`"rendezvous"` anchor with that measurement's error and age. A
  slave adopts a measured anchor, and a `local` basis only when its own round
  trip places the two clocks within `CORRECTED_MTIME_TIE_BREAK_BOUND_SECONDS`. A
  master cannot chain another master's clock, so a node with no basis at all
  answers `reference: null`.
- **Explicit SNTP** — `HSYNC_NTP_HOSTS` is an opt-in external anchor, probed by
  the serving node to upgrade its local basis and used as a fallback when no
  authority answers. Public SNTP is never probed by default and a malformed value
  yields no probe.
- **Rendezvous echo** — a host that reaches a rendezvous node also gets a coarse
  one-second reference from its `ack.server_time`, which only establishes an
  anchor where none exists.

**The serving device is the group clock basis.** In p2p the elected master has
no authority above it, so with no external anchor it declares its own clock the
basis (`reference: local`). A slave measures the master's clock over the same
round trip it uses for `/api/v1/time` and adopts it only when the two clocks
agree within `CORRECTED_MTIME_TIE_BREAK_BOUND_SECONDS`; a wider gap is a real
mismatch, and the slave publishes no corrected mtime instead of mixing a second
clock into the group. Point `HSYNC_NTP_HOSTS` at the device that serves the group
— or at every device that may be elected, or pin the serving one with
`--prefer-master` — to replace the local basis with a measured anchor.

Each sync cycle freezes the offset it already knows; the probe is re-run when the
measurement expires (`CLOCK_OFFSET_MAX_AGE_SECONDS`), when the clock steps, when
the serving device's clock changes (a p2p slave re-verifies the master at every
cycle), and — throttled — when a better-ranked anchor becomes reachable (the
serving master from its maintenance tick). A host that loses its basis records
offset 0, publishes no corrected mtime, logs `[CLOCK DEGRADED]` once per
unanchored episode and raises a `clock` warning the UI retracts as soon as a
reference answers again; a host that cannot align with the serving device's
local basis logs `[CLOCK MISMATCH]` and raises the more specific `clock`
warning. In both cases conflicts resolve by content.

Android p2p follows the same model: as master it declares its local clock the
group basis; as slave it adopts that basis only within the tie-break resolution.
Without an explicit SNTP source (`hsync.ntp.hosts` system property or
`HSYNC_NTP_HOSTS`) the group still orders timestamps as long as the devices'
clocks agree; set the source on the serving device for an externally measured
anchor.

| Variable | Description | Default |
|---|---|---|
| `HSYNC_NTP_HOSTS` | Optional SNTP servers (deployment override), tried in order; entries may carry a port override (`host:port`). Unset = no public time servers. | unset |

## State directory

Causal versions and deletion markers live in one SQLite database **per synced
folder**, outside the synced directory, under the device dir
(`<device_dir>/syncstate/<uuid>.db`, named by the `.hsyncfolder` UUID), plus a
small per-device index. The folder itself only holds a small `.hsyncfolder`
identity marker.

| Variable | Description | Default |
|---|---|---|
| `HSYNC_DEVICE_DIR` | Directory holding the device identity **and** the per-folder sync-state DBs | `$XDG_STATE_HOME/hsync/device` or `~/.local/state/hsync/device` |
| `HSYNC_STATE_DIR` | Installation state directory: the server's per-bucket state and the default parent of the device identity, the trust stores and the p2p pins (each keeps its own override) | `$XDG_STATE_HOME/hsync` or `~/.local/state/hsync` |
| `HSYNC_STATE_DB` | Explicit single sync-state DB for this process (overrides the per-folder layout) | unset |

These paths use `~` and are the **same on every platform**: the client does not
switch to `%APPDATA%` on Windows or `~/Library` on macOS, so on Windows
`~/.local/state/hsync` is `%USERPROFILE%\.local\state\hsync`.
`HSYNC_STATE_DIR` relocates the whole tree (device identity, trust stores, p2p
pins, per-bucket state) in one move. The client has no configuration file:
settings come from flags and `HSYNC_*` variables, optionally loaded with
`--env-file`.

## Tuning for containers and VMs

Storage and network class are **probed at runtime**. There are no
`HSYNC_AUTOTUNE_STORAGE_TYPE` or `HSYNC_AUTOTUNE_NETWORK_TYPE` overrides.
Disable autotune with `--no-autotune` / `HSYNC_AUTOTUNE=false` and set
`--http-timeout`, `--retry-delay`, and `--max-concurrent-transfers` yourself.

## Environment files

The client does **not** load `./.env` automatically. Use `--env-file PATH`,
or `export` / `source` variables in the shell before launching `hsync`.

`--env-file` only applies keys recognised by the settings model (the
`HSYNC_*` variables listed in this page and the server/p2p guides). It does
**not** set CLI-only options such as `-b/--bucket`, `-p/--path`, `--once`,
`--sync-direction`, or `--prefer-master`.

Repo templates `dev.env.example` / `prod.env.example` are meant to be copied to
`dev.env` / `prod.env` (which are git-ignored) and then sourced or passed to
`--env-file`; the templates are not read on their own.

```bash
# Load recognised HSYNC_* keys, then pass CLI-only flags
cp prod.env.example prod.env
hsync server --env-file ./prod.env server.example.com -b documents -p ~/Documents
```

## Periodic resync and the inotify watch limit (Linux)

In continuous mode (the default) the client runs a periodic full sync every
`HSYNC_RESYNC` seconds (default `300`, set `0` to disable). This is a safety
net: it recovers any file-system events the watcher may have missed. The device
that serves the share runs its local repair pass on the same interval, so one
setting covers both roles.

On Linux the recursive watcher uses one inotify watch per sub-directory. Large
trees can exceed `fs.inotify.max_user_watches`: the watcher then degrades to
polling (logged as `[WATCHER FALLBACK]`) and is restored to inotify
automatically once the limit frees up. The client warns at startup when the
watched tree approaches this limit; raise it with:

```bash
current=$(cat /proc/sys/fs/inotify/max_user_watches)
sudo sysctl fs.inotify.max_user_watches=$((current * 4))
```

When the tree needs more watches than the per-user limit allows, the client
detects it at startup and stays in polling mode — the same warning, with both
numbers — until the limit is raised above the requirement; the probe restores
inotify without a restart.
