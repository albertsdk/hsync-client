# Examples

Short recipes for the `hsync` binary. Options and log labels: [Usage](usage.md)
and [Configuration](configuration.md).

- **[Examples — Server Mode](examples-server.md)** (1.1–1.8)
- **[Examples — p2p Mode](examples-p2p.md)** (2.1–2.9)

## Common Operational Patterns

These apply to both Server Mode and p2p Mode.

### 3.1 Dry run (preview changes)

```bash
# Preview only
hsync server --server-url server.example.com -n -b mybucket -p ~/Sync
```

One line per pending action plus a summary; add `-v` to also list files already in sync.

### 3.2 Verbose output

```bash
hsync server --server-url server.example.com -v -b mybucket -p ~/Sync
```

### 3.3 Log to file

```bash
hsync server --server-url server.example.com --log-file /var/log/hsync.log -b mybucket -p ~/Sync
```

### 3.4 File stability tuning

```bash
# Wait 2 s for files to settle; give up after 60 s
hsync server --server-url server.example.com -b mybucket -p ~/Sync \
  --stability-delay 2 --max-wait-timeout 60
```

### 3.5 CI/CD non-interactive sync

```bash
# One cycle, then exit with a status code
hsync server --server-url server.example.com -b artifacts -p ./build --once
```

### 3.6 Ignore patterns

```bash
hsync server --server-url server.example.com -b mybucket -p ~/Sync \
  --ignore-pattern "*.tmp" \
  --ignore-pattern "*.log" \
  --ignore-pattern "/build/"
```

Or put the rules in a `.hsyncignore` file in the bucket root.

### 3.7 Delta transfer for large files

```bash
# Delta transfer is on by default for files ≥ 256 KiB
hsync server --server-url server.example.com -b large -p ~/Large
```

### 3.8 Backup mode (never delete)

```bash
# Never propagate deletions in either direction
hsync server --server-url server.example.com --deletion-policy keep -b backup -p ~/Backup
```

For a one-way backup add `--sync-direction upload-only` — see
[Examples — Server Mode 1.3](examples-server.md#13-push-only-backup-to-a-remote-server).

### 3.9 Resync interval

```bash
# Full resync every 10 minutes
hsync server --server-url server.example.com -b mybucket -p ~/Sync -i 600
```

The default is every 5 minutes; `-i 0` turns it off.
