# FAQ — Server Mode

> For p2p FAQ, see [FAQ — p2p Mode](faq-p2p.md).
> For common questions (reset, deletions, conflicts, `.hsynckeep`), see
> [FAQ — Common](faq.md).

## General

**Q: What is HSYNC Server Mode?**
A central HSYNC Server relays files between your devices and keeps a copy of
the synced content. It is a transport hub, not an authority: conflicts are
resolved by the clients, and no copy wins by role.

**Q: Is the server required for HSYNC to work?**
No. p2p Mode works without a server. You need the server to sync devices across
different networks (for example home and office) with a central hub.

**Q: Can I use both Server Mode and p2p Mode at the same time?**
No. Each HSYNC instance runs in one mode at a time.

## Security & Safety

**Q: How does HSYNC keep my files safe?**
- All traffic uses HTTPS/WSS (TLS).
- The API key authenticates each client to the server.
- A deletion applied by HSYNC moves the file to the local trash (30 days by
  default), so you can restore it: see [Restore a deleted file](trash.md).
- SHA-256 verification catches corruption in transit.
- The server certificate is validated against the standard CA chain by default.
  For a self-signed server, pin its fingerprint with
  `--server-trust ask|accept-new|strict` or `--server-fingerprint`. See
  [Configuration — Server Mode](configuration-server.md#server-certificate-trust).

**Q: What happens if two clients modify the same file simultaneously?**
The later modification keeps the original path and the other version is kept as
a `_conflicted_copy_`. See [FAQ — Common](faq.md#conflicts).

**Q: Can I recover accidentally deleted files?**
Yes, if HSYNC removed them: list and restore with `hsync trash list` and
`hsync trash restore` (see [Restore a deleted file](trash.md)). A file you
delete yourself outside HSYNC is not in the trash, so keep backups too.

## Sync Behavior

**Q: How often does HSYNC sync?**
In continuous mode (the default), changes are detected by the file watcher and
pushed immediately. You can add periodic full resyncs with `HSYNC_RESYNC`.

**Q: What happens if the server goes offline?**
The client keeps retrying the connection, waiting longer after each failure up
to 60 seconds (base delay `--retry-delay` / `HSYNC_RECONNECT_DELAY`, default 5
seconds). It never exits because of a lost connection. When the server is back,
a full sync reconciles the changes made during the downtime, including files
deleted while offline.

**Q: What happens if the client process is killed?**
On restart, a full sync reconciles everything that changed while it was not
running: new and modified files are uploaded, and files deleted meanwhile are
removed from the server.

**Q: Can I exclude certain files or directories?**
Yes. Create a `.hsyncignore` file in your bucket directory using gitignore
syntax, or add patterns with `HSYNC_IGNORE_PATTERNS`.

## Files & Performance

**Q: Is there a file size limit?**
The server rejects files above its maximum upload size (`HSYNC_MAX_UPLOAD_SIZE`,
default 10 GiB).

**Q: Does HSYNC use a lot of bandwidth?**
Only changed files are transferred, and large files use delta transfer (only
the changed blocks) and zstd compression. You can also set bandwidth limits.

**Q: Can HSYNC handle many small files?**
Yes. The initial sync of thousands of small files can take a while; ongoing
changes are handled efficiently.

## Debian Package

**Q: How do I configure the systemd service for server mode?**
The packaged unit starts **p2p** mode and reads `/etc/hsync/hsync.conf`. To run
server mode, override `ExecStart` (for example with `systemctl edit hsync`) so
it calls `hsync server` with `-b` / `-p`, and set `HSYNC_API_KEY` in
`hsync.conf`. See [Debian package](debian-package.md).
