# Debian Package Guide

The HSYNC client is available as a `.deb` package for Debian / Ubuntu (amd64,
arm64, armhf). For the basic install and service-enable steps see
[Getting Started — Debian package](getting-started-deb.md); this page covers
customising the service.

## Service architecture

The `.deb` installs a systemd service (`hsync.service`) that:

- runs as the dedicated **`_hsync`** system user;
- reads **`/etc/hsync/hsync.conf`** (an environment file);
- synchronises **`/var/lib/hsync`** by default, in **p2p mode** with continuous
  watch;
- writes logs to **`/var/log/hsync/hsync.log`**.

The unit is sandboxed:

| Directive | Value | Purpose |
|-----------|-------|---------|
| `ProtectHome` | `read-only` | `/home` is readable but not writable |
| `ProtectSystem` | `strict` | Filesystem is read-only |
| `ReadWritePaths` | `/var/lib/hsync`, `/var/log/hsync` | Writable paths |
| `PrivateTmp` | `yes` | Isolated `/tmp` |
| `NoNewPrivileges` | `yes` | Cannot escalate privileges |

## Customising the sync path

To sync a different path (for example `/home/alice/Documents`), do four steps.

### 1. Edit the configuration

```bash
sudo nano /etc/hsync/hsync.conf
```

Change `HSYNC_PATH` to your desired directory:

```ini
HSYNC_PATH="/home/alice/Documents"
```

### 2. Grant filesystem access to `_hsync`

`_hsync` needs `x` (traverse) on **every parent directory** and `rwx` on the
target:

```bash
sudo setfacl -m u:_hsync:x /home/alice
sudo setfacl -m u:_hsync:x /home/alice/Documents
sudo setfacl -m u:_hsync:rwx /home/alice/Documents
```

Verify with `getfacl /home/alice/Documents`.

> Without `x` on the parent directories the service reports
> `Directory '…' does not exist` even though the directory is there.

### 3. Update systemd sandboxing

Allow writes to your path:

```bash
sudo systemctl edit hsync.service
```

Insert:

```ini
[Service]
ReadWritePaths=/home/alice/Documents
```

### 4. Reload and restart

```bash
sudo systemctl daemon-reload
sudo systemctl restart hsync.service
```

Check the logs to confirm it works:

```bash
sudo journalctl -u hsync.service -n 20 --no-pager
```

## ProtectHome and directory visibility

If you see `Directory '…' does not exist` after upgrading, check that the
running unit uses `ProtectHome=read-only` (`yes` hides all of `/home`):

```bash
systemctl cat hsync.service | grep ProtectHome
```

If it shows `ProtectHome=yes`, the unit was overridden or the package was not
reinstalled; run `sudo systemctl daemon-reload` after upgrading.

## Understanding write access

Writing needs **both** of these:

1. **systemd**: the path is listed in `ReadWritePaths` (see
   [customising the sync path](#customising-the-sync-path)).
2. **POSIX permissions**: `_hsync` can write to it, for example
   `sudo setfacl -m u:_hsync:rwx /path/to/directory` (check with `getfacl`).

## Running as a different user

To run the service as your own user instead of using ACLs, override it:

```bash
sudo systemctl edit hsync.service
```

Insert:

```ini
[Service]
User=alice
Group=alice
ProtectHome=read-only
ReadWritePaths=/home/alice/Documents
```

Then reload and restart:

```bash
sudo systemctl daemon-reload
sudo systemctl restart hsync.service
```

> **Security note**: the service then runs with your user's privileges.

## Environment variables

Set these in `/etc/hsync/hsync.conf`. Variables marked † are substituted into
the unit's `ExecStart`; the rest are read by `hsync` itself.

| Variable | Default | Purpose |
|----------|---------|---------|
| `HSYNC_BUCKET` † | `hsync` | Remote bucket name |
| `HSYNC_PATH` † | `/var/lib/hsync` | Local directory to synchronise |
| `HSYNC_P2P_GROUP` | *(empty)* | Restrict discovery to a group |
| `HSYNC_P2P_PASSPHRASE` | *(empty)* | Shared secret for peer authentication (at least 12 characters). Exclusive with `HSYNC_P2P_KEY` |
| `HSYNC_P2P_KEY` | *(empty)* | Raw group key (at least 32 characters); also the group key for protected discovery servers |
| `HSYNC_DEVICE_NAME` | *(empty)* | Name other devices see for this one (empty = the saved name, else the host name) |
| `HSYNC_DEVICE_DIR` | `/var/lib/hsync/device` | Device identity and per-folder sync state |
| `HSYNC_STATE_DIR` | `/var/lib/hsync/state` | Parent of the trust stores and p2p pins (and of the device identity when `HSYNC_DEVICE_DIR` is unset) |
| `HSYNC_LOCKS_DIR` | `/var/lib/hsync/locks` | Per-directory instance locks |
| `HSYNC_P2P_PIN_FILE` | `/var/lib/hsync/p2p_known_peers.json` | Pinned fingerprints of known p2p peers |
| `HSYNC_RENDEZVOUS_SERVER_TRUST_FILE` | `/var/lib/hsync/rendezvous_server_known_hosts.json` | Trusted discovery-server fingerprints |
| `HSYNC_SERVER_TRUST_FILE` | `/var/lib/hsync/server_known_hosts.json` | Trusted server fingerprints |
| `HSYNC_SERVER_TRUST` | `chain` | Server TLS trust policy (`chain`/`ask`/`accept-new`/`strict`/`none`) |
| `HSYNC_PEER_RENDEZVOUS_TIMEOUT` | `0` | Seconds to wait for the first peer (`0` = forever) |
| `HSYNC_NEVER_MASTER` | `false` | Never become master |
| `HSYNC_SERVER_URL` | *(empty)* | Server endpoint: `host[:port]`, `[IPv6][:port]` or `https://` URL (server mode) |
| `HSYNC_API_KEY` | *(empty)* | API key (for server mode) |
| `HSYNC_DELETION_POLICY` | `propagate` | `propagate` or `keep` (never delete on this device) |
| `HSYNC_COMPRESSION_ENABLED` | `true` | zstd compression for transfers |

## See also

- [Getting Started — Debian package](getting-started-deb.md) — basic install and service setup.
- [Configuration](configuration.md) — every CLI option and environment variable.
- [FAQ](faq.md) — frequently asked questions.
