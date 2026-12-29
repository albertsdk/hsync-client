# Configuration

Options shared by Server Mode and p2p Mode.

> **See also:**
> - [Configuration — Server Mode](configuration-server.md) — server connection, TLS, API key
> - [Configuration — p2p Mode](configuration-p2p.md) — p2p options, master election, rendezvous

The client has no configuration file: settings come from flags and `HSYNC_*`
variables. It does not load `./.env` by itself; pass `--env-file PATH` or
`export` the variables first.

## Sync Options

| Option | Description | Default |
|---|---|---|
| `-b, --bucket` | Bucket name | (required) |
| `-p, --path` | Local directory path | cwd |
| `--once` | Run one sync cycle and exit (in p2p, one slave cycle) | `false` |
| `-i, --interval` | Full sync every N seconds, continuous mode only; `0` disables (same as `HSYNC_RESYNC=0`) | `300` |
| `--sync-direction` | `bidirectional`, `upload-only` or `download-only` | `bidirectional` |
| `--deletion-policy` | `propagate` (deletions are applied and propagated) or `keep` (this device never deletes; an additive backup). Env: `HSYNC_DELETION_POLICY` | `propagate` |
| `--trash` / `--no-trash` | Move files this device deletes to a local trash instead of unlinking them | enabled |
| `--trash-dir` | Trash directory (must be outside the synced folder) | `<state dir>/trash` |
| `--trash-retention` | Days a trashed file is kept (`0` = until the size budget evicts it) | `30` |
| `--trash-max-size` | Size budget for the whole trash, e.g. `2GB` (`0` = a share of the filesystem) | `0` (auto) |
| `--dry-run` | Show what would change without applying it | `false` |

Environment equivalents: `HSYNC_TRASH_ENABLED`, `HSYNC_TRASH_DIR`,
`HSYNC_TRASH_RETENTION_DAYS` and `HSYNC_TRASH_MAX_SIZE` (bytes). A trash
directory inside the synced folder is refused at startup. See [Trash](trash.md)
for restoring files.

## Deletions

Three controls decide whether a file deleted on one side disappears on the
other:

- **`--deletion-policy`** — whether this device deletes at all. With `keep`
  nothing is removed here and no local deletion is sent, so the backup only
  grows. A rename still arrives as a move. A `keep` device never needs
  `--allow-deletions`.
- **`--sync-direction`** — which way content flows. `upload-only` sends this
  device's changes, **deletions included** (unless `--deletion-policy keep`),
  and applies nothing from the remote. `download-only` is the mirror: it sends
  nothing and applies the other side's changes and deletions.
- **Mass-deletion guard** — holds large batches of deletions, incoming and
  outgoing, until you confirm them (see below).

Each deletion leaves a marker so a device that was offline does not bring the
file back. `HSYNC_TOMBSTONE_TTL_DAYS` sets how long markers are kept (default
`90` days, `0` = forever). Markers hold no file content: deleted bytes go to
the [trash](trash.md).

How a deletion is decided: [Conflict Resolution → Deletions and
tombstones](internal/conflict-resolution.md#deletions-and-tombstones-adr-0003).

## Mass-Deletion Guard

The guard is a safety net against a mass wipe. It judges every batch of
deletions, both those this device would apply and those it would send to the
others: a cycle's deletions, those made while HSYNC was not running, and those
happening live (counted over 10 seconds). A renamed or edited file is not a
deletion.

| Option | Description | Default |
|---|---|---|
| `--mass-delete-guard` / `--no-mass-delete-guard` | Enable or disable the guard | enabled |
| `--mass-delete-threshold` | Deletions in one batch that trip the guard (`0` = disabled) | `50` |
| `--mass-delete-percent` | Percentage of the folder's files deleted that trips the guard, counted from 10 deletions up (`0` = disabled) | `50` |

Environment equivalents: `HSYNC_MASS_DELETE_GUARD`,
`HSYNC_MASS_DELETE_THRESHOLD`, `HSYNC_MASS_DELETE_PERCENT`.

A batch over a limit is **held**: its deletions wait, while uploads and
downloads go on. The files are not downloaded back, and the hold lasts until
you confirm it or restore the files. Because live deletions are sent as they
happen, a few (fewer than the limit) may leave before the guard holds the rest.

A folder that lost **every** tracked file (for example a drive that is not
mounted) stops the whole cycle before anything changes, whatever the limits say.

To confirm deletions made on purpose:

- in HSYNC Desktop, use the confirmation in the ⚠ problems badge (it confirms
  one batch);
- on the CLI, with `--once`, cron or a service, run with
  `--no-mass-delete-guard`, which turns the guard off for that run.

If the drive is not mounted, reconnect it: nothing is deleted. Deleted files go
to the device's trash first (see [Trash](trash.md)).

## File Stability & Safety Limits

| Option | Description | Default |
|---|---|---|
| `--stability-delay` | Seconds a file must stay unchanged before upload (`1`–`60`). Env: `HSYNC_STABILITY_DELAY` | `5` |
| `--max-wait-timeout` | Maximum seconds an upload waits for a file to stop changing; it is deferred when exceeded | `120` |
| `--subdir` | Sync only this subdirectory, given relative to the synced folder | — (everything) |
| `--min-free-disk-space` | Free space below which sync pauses, with a unit (`500MB`, `2GB`; `0` = disabled) | `500MB` |
| `--max-inbound-size` | Maximum size in MB of a single inbound file (`0` = disabled) | `10240` |

`--subdir`, `--max-wait-timeout`, `--min-free-disk-space` and
`--max-inbound-size` have no environment variables.

`--subdir` limits both directions: changes and deletions outside the subdirectory
are neither sent nor applied. In `p2p` mode it implies `--never-master`, because
the master serves its whole folder: at least one device of the group must run
without it.

## Output & Logging

| Option | Description | Default |
|---|---|---|
| `--log-file` | Also write the log to this file (rotated, see [Log Rotation](#log-rotation)) | — (no file) |
| `-q, --quiet` | Suppress non-error output | `false` |
| `-v, --verbose` | Verbose output; the startup log then lists the effective settings (secrets masked) and the paths in use | `false` |
| `--color` | `auto` (terminal only, honors `NO_COLOR`), `always` or `never` | `auto` |
| `--help-symbols` | Show the output symbols legend and exit | — |

## General Options

| Option | Description | Default |
|---|---|---|
| `--device-name` | Name shown for this device to its peers and to the server administrator. Env: `HSYNC_DEVICE_NAME` | the saved name, else the host name |
| `--allow-deletions` | Accept the deletion risk: a download-only sync may delete local-only files to mirror the source. Env: `HSYNC_ALLOW_DELETIONS` | `false` |
| `--env-file` | Load `HSYNC_*` variables from a file (see [Environment files](#environment-files)) | — |
| `--capabilities-json` | Print the binary's capabilities as JSON and exit | — |
| `-V, --version` | Show version and exit | — |
| `--help` | Show help and exit | — |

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
| `--delta-min-file-size` | Minimum file size in bytes for delta transfer in Server Mode | `262144` (256 KiB) |
| `--delta-min-file-size-p2p` | Same, in p2p Mode | `1048576` (1 MB) |

Environment equivalents: `HSYNC_DELTA_MIN_FILE_SIZE` in
[Configuration — Server Mode](configuration-server.md) and
`HSYNC_DELTA_MIN_FILE_SIZE_P2P` in
[Configuration — p2p Mode](configuration-p2p.md).

## Early Transfer of Large Files

When possible, large new files start to transfer while they are still being
written, for example a recording or a long export. They appear on other devices
only when complete.

**Enable it on every device that should send or receive files early.** The others
still receive them once writing has finished.

| Option | Variable | Description | Default |
|---|---|---|---|
| `--early-transfer` / `--no-early-transfer` | `HSYNC_EARLY_TRANSFER` | Send and receive large files while they are being written | `false` |
| `--early-transfer-min-size` | `HSYNC_EARLY_TRANSFER_MIN_SIZE` (bytes) | Smallest file sent early, with a unit (at least `8MB`) | `64MB` |

```bash
# On the device that records and on each device that should follow along
hsync server --server-url server.example.com -b media -p ~/Media --early-transfer
```

What is transferred early:

- new files of 64 MB or more that are already complete, such as a film copied into the
  folder: the other devices read them while the master or server is still receiving
  them. Only the devices that receive need the option for this;
- new files that keep growing. A new version of a file that is already synced
  waits for the end of the writing, when delta transfer can reuse the old one;
- not databases or virtual-machine disks, which are rewritten in place, and not
  files whose application reserves the full size at the start.

In p2p mode the group needs a shared password or key. A master that only passes
files on does not need the option; one that writes them does. The master can
change, so enable it on every device of the group.

An early copy uses free space on each receiving device before the file is
complete. If the writer gives up, the copy is deleted.

## Bandwidth Limiting

CLI only (no environment variables). Sizes are binary: `1MB` is 1 MiB/s.

| Option | Description | Default |
|---|---|---|
| `--limit-upload` | Upload cap (e.g. `1MB`, `500KB`); `0` = unlimited | unlimited |
| `--limit-download` | Download cap; `0` = unlimited | unlimited |

Each cap applies to the bytes on the wire and is shared by all transfers in
that direction.

## Ignore Files & Patterns

| Variable | Description | Default |
|---|---|---|
| `HSYNC_IGNORE_PATTERNS` | Comma-separated extra gitignore-style patterns; `--ignore-pattern` replaces them | `""` |

Create a `.hsyncignore` file in your bucket directory using gitignore syntax.
Ignored files stop syncing from the next cycle, but copies already on other
devices are **never deleted** by an ignore rule. Remove the pattern to start
syncing the file again.

## Periodic Resync

| Variable | Description | Default |
|---|---|---|
| `HSYNC_RESYNC` | Full-resync interval in seconds (`20`–`3600`); `0` disables | `300` |

In continuous mode this periodic full sync is a safety net that recovers any
file-system event the watcher missed. The device that serves the share runs its
local repair pass on the same interval.

On Linux the watcher uses one inotify watch per sub-directory. If a large tree
exceeds `fs.inotify.max_user_watches`, the client falls back to polling (logged
as `[WATCHER FALLBACK]`) and returns to inotify once the limit allows it. It
also warns at startup when the tree approaches the limit. Raise the limit with:

```bash
current=$(cat /proc/sys/fs/inotify/max_user_watches)
sudo sysctl fs.inotify.max_user_watches=$((current * 4))
```

## Log Rotation

Applies with `--log-file`:

| Variable | Description | Default |
|---|---|---|
| `HSYNC_LOG_ROTATION` | Rotate when the log reaches this size | `10 MB` |
| `HSYNC_LOG_RETENTION` | Keep rotated logs this long | `7 days` |
| `HSYNC_LOG_COMPRESSION` | Compression for rotated logs | `xz` |

## Auto-Tuning

| Variable | Description | Default |
|---|---|---|
| `HSYNC_AUTOTUNE` | Auto-tune timeouts, retries and concurrency | `true` |
| `HSYNC_HTTP_TIMEOUT` | HTTP request timeout in seconds (1-300); CLI `--http-timeout` | auto |
| `HSYNC_RECONNECT_DELAY` | Base reconnect backoff in seconds (1-60); CLI `--retry-delay` | auto (`5`) |
| `HSYNC_MAX_CONCURRENT_TRANSFERS` | Max parallel transfers (1-20) | auto (`5`-`20`) |
| `HSYNC_TRANSFER_RETRY_MIN_WAIT` | Per-file retry minimum wait in seconds | auto |
| `HSYNC_TRANSFER_RETRY_MAX_WAIT` | Per-file retry maximum wait in seconds | auto |
| `HSYNC_CONNECTIVITY_RETRY_ATTEMPTS` | Startup connectivity retries for `--once` runs (1–20); continuous mode retries forever | `7` |
| `HSYNC_CONNECTIVITY_RETRY_MIN_WAIT` | Connectivity retry minimum wait in seconds | `1` |
| `HSYNC_CONNECTIVITY_RETRY_MAX_WAIT` | Connectivity retry maximum wait in seconds | `30` |
| `HSYNC_MAX_FILE_WORKERS` | Max parallel workers for local file scanning | auto (CPU-based) |

`--no-autotune` or `HSYNC_AUTOTUNE=false` turns auto-tuning off and uses static
defaults; on containers and VMs, then set `--http-timeout`, `--retry-delay`
and `--max-concurrent-transfers` yourself. How it works:
[Autotune](internal/autotune.md).

## Clock synchronisation

When two devices edit the same file, the most recent edit (corrected by the
clock offset) keeps the original path. Each device takes its reference clock
from the first available of these:

- **Server mode** — the sync server's clock.
- **p2p mode** — the elected master's clock. If the master has no external
  reference it uses its own clock, and a slave accepts that only when the two
  clocks agree closely.
- **`HSYNC_NTP_HOSTS`** — optional SNTP servers; public time servers are never
  contacted by default. In p2p, set it on the device that serves the group (or
  on every device that may be elected, or pin the serving one with
  `--prefer-master`).
- **Discovery server** — a coarse one-second reference, used only when nothing
  else answers.

A device that loses its reference logs `[CLOCK DEGRADED]` and raises a `clock`
warning; one whose clock disagrees with the serving device logs
`[CLOCK MISMATCH]`. In both cases conflicts are resolved by content. Android
follows the same model (system property `hsync.ntp.hosts` or
`HSYNC_NTP_HOSTS`).

| Variable | Description | Default |
|---|---|---|
| `HSYNC_NTP_HOSTS` | SNTP servers tried in order; entries may be `host:port` | unset |

## Device name

Every device has a name, so people can recognise it without reading its device
ID. The name comes from the first of these that is set:

1. `--device-name`
2. `HSYNC_DEVICE_NAME`
3. the name saved with `hsync device rename`
4. the host name, without its domain

```bash
hsync device show            # name and device ID
hsync device show --json     # machine-readable
hsync device rename "Office NAS"
```

A name has 1 to 64 characters, without control or invisible characters. A
running sync uses a changed name from its next start.

The name is only a label. The device ID identifies the device, so two devices
may share a name (the apps then add the start of the ID) and renaming a device
changes neither its ID nor any pin. Names are visible to the devices of the
group and, in Server Mode, to the server administrator. Local discovery and
discovery servers never receive them.

## State directory

Per-folder sync state lives outside the synced directory, under the device
directory (`<device_dir>/syncstate/<uuid>.db`); the folder itself only holds a
small `.hsyncfolder` marker.

| Variable | Description | Default |
|---|---|---|
| `HSYNC_DEVICE_DIR` | Device identity, saved device name and per-folder sync-state databases | `<state dir>/device` |
| `HSYNC_STATE_DIR` | Parent of the device identity, trust stores, p2p pins, known device names and instance locks | `$XDG_STATE_HOME/hsync` or `~/.local/state/hsync` |
| `HSYNC_STATE_DB` | One explicit sync-state database for this process (overrides the per-folder layout) | unset |

These paths are the **same on every platform**: on Windows
`~/.local/state/hsync` is `%USERPROFILE%\.local\state\hsync`. Setting
`HSYNC_STATE_DIR` relocates the whole tree at once.

## Environment files

`--env-file` loads only the `HSYNC_*` variables the client recognises (those in
these configuration pages). CLI-only options such as `-b/--bucket`, `-p/--path`,
`--once`, `--sync-direction` and `--prefer-master` must stay on the command
line.

```bash
# Load HSYNC_* keys from a file, then pass the CLI-only flags
cp prod.env.example prod.env
hsync server --env-file ./prod.env --server-url server.example.com -b documents -p ~/Documents
```

The `dev.env.example` / `prod.env.example` templates are copied to `dev.env` /
`prod.env`; they are not read on their own.
