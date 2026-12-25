# FAQ — Common

Questions that apply to both modes. Mode-specific questions are in:

- [Server Mode](faq-server.md)
- [p2p Mode](faq-p2p.md)

## Maintenance

**Q: A folder keeps re-syncing or reports phantom conflicts — how do I start from a clean sync state?**

Reset the folder's local sync state so the next cycle reconciles it from
scratch:

- **CLI**: stop the sync, then run `hsync state reset --folder <dir>`. Add
  `--json` for scripts, or `--quarantine` to move an unreadable database aside
  instead of failing.
- **Desktop**: stop the sync, enable **Show advanced options** in General, then
  use **Settings → Sync → Advanced options → Reset sync state…**
  ([Desktop procedure](https://github.com/albertsdk/hsync-desktop/blob/main/docs/reset-sync-state.md)).

The reset never touches your files, `.hsyncignore`, settings, keys or trusted
fingerprints. The next cycle is slower because every file is hashed again, and
deletions made shortly before the reset can come back. Do **not** delete the
files under `syncstate/` by hand.

Full procedure:
[Troubleshooting — A folder keeps re-syncing](troubleshooting.md#a-folder-keeps-re-syncing-or-reports-phantom-conflicts).

**Q: Why does the log say the file watcher degraded to polling (`[WATCHER FALLBACK]`)?**

The machine's inotify limits are exhausted, which is a condition of the host,
not of HSYNC. Real-time sync continues on a polling fallback (more CPU, about 1
second of latency) and inotify is restored automatically
(`[WATCHER RESTORE]`). A `[WATCHER ERROR]` line means even polling could not
start. See
[The file watcher degrades to polling (inotify limits)](troubleshooting.md#the-file-watcher-degrades-to-polling-inotify-limits)
for the commands and remedies.

**Q: What are the `.hsynckeep` files in my synced folder?**

HSYNC creates an empty hidden `.hsynckeep` file in every empty folder, so the
folder exists on your other devices too. These markers are local to each
device and are never synced, and they disappear once the folder gets real
content. You can delete one, but HSYNC recreates it at the next sync.

## Large files

**Q: Can a large file start to transfer before the application has finished writing it?**
Yes, with `--early-transfer` on every device that should send or receive early.
It is off by default and applies to new files of 64 MB or more. The file appears
on the other devices only when it is complete. See
[Early Transfer of Large Files](configuration.md#early-transfer-of-large-files).

## Conflicts

**Q: What happens if two devices modify the same file?**

No device wins by role. The later modification keeps the original path, and the
other version is preserved as a `_conflicted_copy_` file, so nothing is lost.
See [Conflict Resolution](internal/conflict-resolution.md).

## Deletions

**Q: How do I keep a copy that never loses files (a backup target)?**

Run with `--deletion-policy keep` (or `HSYNC_DELETION_POLICY=keep`). The device
then never deletes anything, local or remote, and it refuses a peer's delete
request. No `--allow-deletions` is needed, so a backup unit can run unattended.
Use `--sync-direction upload-only` as well if you also want to stop taking
remote content down. See [Configuration → Deletions](configuration.md#deletions).

**Q: In `upload-only` / `download-only`, why are files the other side has not "synced"?**

A one-way direction applies only one half of the changes. With `upload-only`, a
file that exists only on the other side is never pulled; with `download-only`,
a file that exists only here is never sent. These are reported as **not
applied**, not as pending work, and the files are left untouched.

**Q: A file disappeared from the folder — how can that happen?**

With the default policy, deletions from the other side are applied; that is the
point of bidirectional sync. A file can also be removed locally by the
empty-directory sweep, or by `--sync-direction download-only` mirroring the
source (which refuses to delete local-only files unless you pass
`--allow-deletions`).

If the removal was unintended, set `--deletion-policy keep` before the next run
and restore the file with `hsync trash restore`. See
[Restore a deleted file](trash.md).
