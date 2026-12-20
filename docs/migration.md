# Migrating to HSYNC

How to move from other file synchronization tools to HSYNC.

- [From rsync](#from-rsync)
- [From Syncthing](#from-syncthing)
- [From cloud storage (Dropbox, Google Drive, OneDrive)](#from-cloud-storage-dropbox-google-drive-onedrive)
- [From manual copies (scp, USB drives)](#from-manual-copies-scp-usb-drives)
- [General migration checklist](#general-migration-checklist)

---

## From rsync

HSYNC syncs continuously in both directions over HTTP/HTTPS, handles conflicts
by preserving both versions, and serves many devices through a central server
or p2p.

### Migration steps

1. **Set up the HSYNC Server** following the
   [Deployment Guide](https://github.com/albertsdk/hsync-server/blob/main/docs/deployment.md).

2. **Pick the source of truth**: the device whose files you want to keep.

3. **Create the bucket, then upload from the source device.** The client never
   creates a bucket; create it once on the server host (see the server
   [Getting Started](https://github.com/albertsdk/hsync-server/blob/main/docs/getting-started.md)
   for giving an account access):
   ```bash
   sudo hsync-server admin bucket create --bucket mybucket
   ```
   ```bash
   hsync server --server-url server.example.com -b mybucket -p /path/to/files
   ```

4. **Connect the other devices** with an **empty directory** each, so nothing
   is overwritten:
   ```bash
   hsync server --server-url server.example.com -b mybucket -p /path/to/empty/dir
   ```

5. **Replace your rsync cron job** with the continuous command from step 3.

### Caveats

- rsync's `--delete` is closest to HSYNC's default bidirectional mode;
  deletions also reach devices that were offline.
- `--exclude` patterns become `.hsyncignore` rules (gitignore syntax).
- Use `--limit-upload` and `--limit-download` instead of `--bwlimit`.

---

## From Syncthing

### Migration steps

1. **Pick a topology**:
   - **Server Mode** for a central hub across the internet: set up an HSYNC
     Server and connect all devices to it.
   - **p2p Mode** for the Syncthing-like setup: run `hsync p2p` on each device
     with the same `HSYNC_P2P_PASSPHRASE` (or `HSYNC_P2P_KEY`). Devices on one
     network find each other over mDNS; across networks, use a discovery
     server (see [Sync across networks](p2p-rendezvous.md)).

2. **Convert `.stignore` to `.hsyncignore`** (same syntax as `.gitignore`):
   ```text
   # Syncthing .stignore
   (?d).stfolder
   *.tmp
   /build/

   # HSYNC .hsyncignore
   .stfolder/
   *.tmp
   /build/
   ```

3. **Pick the source of truth** (the device with the most complete data),
   **upload from it** and **download to empty directories** elsewhere, as in
   the rsync steps.

4. **Remove Syncthing**:
   ```bash
   systemctl --user stop syncthing
   rm -rf /path/to/sync/.stfolder
   ```

### Caveats

- Syncthing's trash-can versioning maps to HSYNC's local trash (see
  [Restore a deleted file](trash.md)). Staggered versioning has no equivalent:
  HSYNC keeps only the losing side of a conflict, as a `_conflicted_copy_`
  file. For history, use filesystem snapshots or backups.
- A "Receive Only" folder maps to `--sync-direction download-only`.

---

## From cloud storage (Dropbox, Google Drive, OneDrive)

### Migration steps

1. **Download all files** from the provider to a local directory.
2. **Set up HSYNC** and use that directory as the source of truth.
3. **Uninstall the provider's sync client** so two tools don't watch the same
   directory.
4. **For access from outside your network**, deploy the HSYNC Server behind a
   reverse proxy with a public domain (see the
   [Deployment Guide](https://github.com/albertsdk/hsync-server/blob/main/docs/deployment.md)).

### Caveats

- HSYNC has no web access or file sharing; run a separate file browser (for
  example FileBrowser or Nextcloud) if you need them.
- "Selective sync" maps to `--subdir`:
  ```bash
  hsync server --server-url server.example.com -b mybucket -p /path --subdir Documents/
  ```

---

## From manual copies (scp, USB drives)

1. **Set up the HSYNC Server** on an always-on machine (home server, VPS,
   Raspberry Pi).
2. **Upload your files once** from each device; identical files are not
   re-uploaded.
3. **Run in continuous mode** (the default) on each device.
4. **For serverless sync**, use `hsync p2p`: devices find each other over mDNS,
   or through a discovery server across networks.

---

## General migration checklist

- [ ] The server is reachable (Server Mode) or the devices can reach each
  other (p2p Mode)
- [ ] Source-of-truth device identified and fully uploaded
- [ ] Other devices downloaded into **empty** directories
- [ ] `.hsyncignore` in place (converted from the old tool's excludes)
- [ ] Old sync tool stopped and uninstalled
- [ ] `--sync-direction` set correctly; bandwidth limits set if needed
- [ ] Backup strategy in place (see the
  [Operations Guide](https://github.com/albertsdk/hsync-server/blob/main/docs/operations.md))

## See also

- [Getting Started](getting-started.md) — build and run your first sync.
- [Configuration](configuration.md) — all CLI options and environment variables.
- [Examples](examples.md) — practical usage scenarios.
- [Sync Modes](sync-modes.md) — Server Mode vs p2p Mode comparison.
