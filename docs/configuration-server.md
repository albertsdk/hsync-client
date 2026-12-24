# Configuration — Server Mode

Options for connecting to a central HSYNC Server.

> Shared options (sync, compression, delta, logging): [Configuration](configuration.md).
> p2p options: [Configuration — p2p Mode](configuration-p2p.md).

## Server Connection Options

| Option | Description | Default |
|---|---|---|
| `--server-url` | Server URL: `https://…[/path]` or a bare `HOST[:PORT]` (HTTPS implied, port `9753`); required unless `HSYNC_SERVER_URL` is set | `HSYNC_SERVER_URL` |
| `-b, --bucket` | Bucket name | (required; CLI only) |
| `--ca-cert` | CA certificate for a self-signed server; replaces the system CA store. The client stops at startup if the file cannot be loaded | — |
| `--server-trust` | TLS trust policy: `auto`, `chain`, `ask`, `accept-new`, `strict`, `none` | `chain` |
| `--server-fingerprint` | Pin the server certificate fingerprint (`sha256:<hex>` or bare hex; up to two for a rotation) | — |
| `--server-tofu` | Trust the server certificate on first use | `false` |
| `--insecure` | Skip SSL certificate verification (**insecure**) | `false` |

There is no `--api-key` flag: the account token comes from `HSYNC_API_KEY`,
set directly or loaded with `--env-file`.

## Server certificate trust

By default the client validates the certificate with the standard CA chain, so
a reverse proxy with a public certificate needs no extra setup. For a
self-signed server (the built-in TLS of `hsync-server`, common on a LAN) pick
one of these policies:

| Policy | Behaviour |
|---|---|
| `auto` | Stored pin, else standard CA validation when valid, else pin the first sighting (Desktop default) |
| `chain` | Standard CA validation, no pinning (default) |
| `ask` | Show the fingerprint and ask on first contact; fail closed without a terminal |
| `accept-new` | Pin the first sighting silently (trust on first use) |
| `strict` | Require an out-of-band pin; refuse an unknown or changed certificate |
| `none` | No verification (`--insecure`; loopback and tests only) |

A changed fingerprint is always refused as a possible man-in-the-middle. Manage
pins with:

```bash
hsync trust server fingerprint server.example.com
hsync trust server add server.example.com sha256:FINGERPRINT
hsync trust server list
hsync trust server remove server.example.com
```

`sudo hsync-server admin tls fingerprint` on the server host prints its
fingerprint for the out-of-band step.

## Environment Variables — Server Mode

| Variable | Description | Default |
|---|---|---|
| `HSYNC_SERVER_URL` | Server URL, same forms as `--server-url` (also `[IPv6]`, `[IPv6]:port`) | (required, or pass `--server-url`) |
| `HSYNC_API_KEY` | Account token (`hs_<id>_<secret>`) | (required) |
| `HSYNC_SERVER_TRUST` | TLS trust policy (same values as `--server-trust`) | `chain` |
| `HSYNC_SERVER_FINGERPRINTS` | Certificate fingerprint(s) to pin (up to two) | — |
| `HSYNC_SERVER_TOFU` | Trust the certificate on first use | `false` |
| `HSYNC_SERVER_TRUST_FILE` | File storing the trusted server fingerprints | `$HSYNC_STATE_DIR/server_known_hosts.json` (default state dir if unset) |
| `HSYNC_DELTA_MIN_FILE_SIZE` | Minimum file size for delta transfer | `262144` (256 KiB) |

Bucket, local path, `--once` and sync direction are CLI flags only
(`HSYNC_BUCKET` has no effect).

## Environment files

Pass the file explicitly; `./.env` is not loaded:

```bash
export HSYNC_API_KEY="hs_ACCOUNT_ID_ACCOUNT_SECRET"
hsync server --env-file ./hsync.env -b documents -p "$HOME/Documents"
```

Without `--server-url` the client reads `HSYNC_SERVER_URL`; if neither is set
it exits with a usage error. See [Configuration](configuration.md#environment-files)
for what `--env-file` loads.

## See also

- [Configuration](configuration.md) — shared options
- [Server Mode Guide](server-mode.md) — detailed walkthrough
- [Authentication — Client-Side](authentication.md) — auth flow
