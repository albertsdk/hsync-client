# Examples — Server Mode

> Back to [Examples](examples.md)

Recipes for **server-based** deployments.

## Conventions

The `hsync` executable is on your `$PATH`, and `HSYNC_API_KEY` holds an account
token (`hs_<id>_<secret>`) issued by the server:

```bash
export HSYNC_API_KEY="hs_ACCOUNT_ID_ACCOUNT_SECRET"
hsync server --server-url server.example.com -b documents -p "$HOME/Documents"
```

The port defaults to 9753; behind a reverse proxy on the standard HTTPS port:

```bash
hsync server --server-url server.example.com:443 -b documents -p "$HOME/Documents"
```

> **The bucket must exist before the first sync.** Create it once on the server
> host with `sudo hsync-server admin bucket create --bucket BUCKET` (see the
> server [Getting Started](https://github.com/albertsdk/hsync-server/blob/main/docs/getting-started.md)).
> The examples below assume it exists.

## 1.1 Sync a personal folder (one-time)

```bash
hsync server --server-url server.example.com -b personal -p ~/Documents --once
```

## 1.2 Continuous workstation sync

```bash
hsync server --server-url server.example.com -b work -p ~/Work
```

## 1.3 Push-only backup to a remote server

```bash
# One-way push, never deletes on the destination
hsync server --server-url server.example.com -b backup -p ~/Backup \
  --sync-direction upload-only --deletion-policy keep
```

`upload-only` pushes local changes only; `--deletion-policy keep` leaves files
removed on the source on the server. Drop it for a strict mirror.

## 1.4 Read-only mirror from the server

```bash
hsync server --server-url server.example.com -b shared -p ~/Shared --sync-direction download-only
```

## 1.5 Periodic full re-sync alongside continuous mode

```bash
hsync server --server-url server.example.com -b docs -p ~/Docs -i 3600
```

## 1.6 Multi-device sync via central server

On each device, configure the same bucket with its own local path:

```bash
# Laptop
hsync server --server-url server.example.com -b team -p ~/Team

# Desktop
hsync server --server-url server.example.com -b team -p ~/Team
```

Use the **same bucket name** with an account that is the server `admin` or a
member of the bucket. One account per device keeps revocation per device (see
[Sharing one bucket between devices](https://github.com/albertsdk/hsync-server/blob/main/docs/roles-and-permissions.md#sharing-one-bucket-between-devices)).

## 1.7 Bandwidth-limited sync over a slow connection

```bash
hsync server --server-url server.example.com -b docs -p ~/Docs --limit-upload 1MB
```

## 1.8 Long-running unattended service

```bash
hsync server --server-url server.example.com -b docs -p ~/Docs
```

It reconnects by itself. For production, run it under systemd (see
[Scheduling](scheduling.md#systemd-timer) for a unit example).

## See also

- [Server Mode Guide](server-mode.md) — detailed walkthrough
- [Configuration — Server Mode](configuration-server.md) — all server-mode options
