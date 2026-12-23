# Restore a deleted file

When this device applies a deletion, the file moves into a local trash instead
of being discarded, and you can put it back. The trash is **device-local**. A
restored file returns to every device on the next sync. The commands work while
a sync runs.

`SYNCED_FOLDER` below is the local path of the share (it contains the
`.hsyncfolder` marker); `FILE_PATH` is the bucket-relative path the listing
prints.

## See what can be restored

```bash
hsync trash list --folder SYNCED_FOLDER
```

One line per file, newest first: deletion time, size and path. Add `--json` for
scripts: each entry has `path`, `size`, `deleted_at`, `origin` (`sync` or
`user`), `cid`, `bucket` and `payload_present` (`false` means the stored bytes
are gone and the entry cannot be restored).

## Delete a file or folder into the trash

Use this instead of `rm` so the removal stays recoverable; the deletion still
propagates to every device.

```bash
hsync trash add --folder SYNCED_FOLDER FILE_PATH
```

The path must be inside the shared folder. A folder works too (one entry per
file), but it is removed only when every file reached the trash: files over the
[per-removal limit](#what-is-covered) stay in place and the command fails.
Symlinks are only removed, never followed. Pass several paths to delete a
selection in one call:

```bash
hsync trash add --folder SYNCED_FOLDER ONE_PATH ANOTHER_PATH
```

Each path is attempted on its own; the exit code is non-zero if any failed.
`--json` prints the per-path outcome.

The command refuses when the device keeps deletions (`--deletion-policy keep`,
`HSYNC_DELETION_POLICY=keep`): the file would be downloaded again. Switch to
`propagate` to delete it everywhere. The log line for a deletion the policy
discards is `[LOCAL DEL KEPT]`.

## Restore one file

```bash
hsync trash restore --folder SYNCED_FOLDER FILE_PATH
```

The restore refuses when:

- the path already exists in the folder. Pass `--force` to replace it: the
  current file moves into the trash first;
- the folder runs `download-only` (the mirror would delete it again). Pass
  `--direction download-only` to get this refusal instead of a silent deletion.

`--json` prints a `status` (`restored`, `no-entry`, `destination-exists`,
`download-only`, `payload-missing`, `payload-corrupt` or `failed`); the exit
code is non-zero on a refusal.

## Restore everything at once

```bash
hsync trash restore --folder SYNCED_FOLDER --all
```

Entries are restored newest first. One that cannot come back stays in the trash
and is listed with its reason; the exit code is non-zero only when an entry is
unusable (`payload-missing`/`payload-corrupt`). `--force` and `--json` apply as
above; `--dry-run` reports what would happen:

```bash
hsync trash restore --folder SYNCED_FOLDER --all --dry-run
```

## Restore one folder

Pass its bucket-relative path as a prefix:

```bash
hsync trash restore --folder SYNCED_FOLDER --prefix photos
```

This restores `photos` and everything under `photos/`. It accepts the same
`--direction`, `--force`, `--dry-run` and `--json` as `--all`. If a path was
deleted several times, a restore brings back its **newest** copy.

## Remove trashed files for good

```bash
hsync trash empty --folder SYNCED_FOLDER
```

It asks for confirmation; `--yes` skips it, `--older-than DAYS` keeps recent
entries, `--dry-run` only reports, `--json` reports `removed` and `freed`:

```bash
hsync trash empty --folder SYNCED_FOLDER --older-than 7 --yes
```

`--all` empties every share of this device:

```bash
hsync trash empty --all --yes
```

## How big is the store

```bash
hsync trash stats
```

Shows entries, bytes used and the budget (shared by every share). `--json` adds
`root`, `oldest` and `folders`.

## Apply the retention window now

A running client sweeps at most hourly; a `--once` run or a stopped client
never does. Apply the window and size budget on demand:

```bash
hsync trash prune
```

`--dry-run` reports without deleting; `--json` reports `expired`, `evicted`,
`discarded`, `freed` and `kept`.

## How long files are kept

30 days by default (`--trash-retention`, `0` = until the size budget evicts
them). The size budget is a share of the filesystem, or an explicit
`--trash-max-size 2GB`. HSYNC Desktop exposes these as settings.

## Where the bytes live

`$XDG_STATE_HOME/hsync/trash` (or `~/.local/state/hsync/trash`), one directory
per folder. Move it with `--trash-dir DIR` or `HSYNC_TRASH_DIR`, but keep it
**outside** the synced folder: otherwise the trashed bytes would be uploaded to
every device. The client and every `hsync trash` command refuse that layout.

## What is covered

Every file this device removes keeps its bytes: deletions from a sync cycle,
from a peer's real-time event, or inside a directory a peer removed. Per
removal, at most 1000 files / 1 GiB are kept; beyond that the files are removed
without a copy and the log reports how many.

## Turn the trash off

```bash
hsync server --server-url hsync.example.com -b BUCKET_NAME --no-trash
```

Alternatively set `HSYNC_TRASH_ENABLED=false`. With the trash off a deletion
unlinks the file: the confirmation dialog and the mass-deletion guard are the
only protections.
