# HSYNC Client Usage Guide

How to run the HSYNC client from the command line.

## Quick Start

**Install**, **configure** the connection, then **run** a sync. See
[Getting Started](getting-started.md) and [Installation](installation.md).

## Command Line Interface

### Basic Syntax

HSYNC runs in one of two mutually exclusive operating modes:

```text
# Server Mode — connect to a central HSYNC server
hsync server --server-url URL -b BUCKET_NAME [OPTIONS]

# p2p Mode — peer-to-peer, no server (implicit continuous mode).
# Write-capable runs need a shared secret (password >=12 chars, or a raw key):
# a keyless p2p is read-only.
HSYNC_P2P_PASSPHRASE=a-long-shared-password hsync p2p -b BUCKET_NAME [OPTIONS]

# p2p Mode across networks — discover peers through one or more rdv/1
# discovery servers instead of mDNS (see "Sync across networks").
hsync p2p -b BUCKET_NAME --rendezvous-server ENDPOINT [--rendezvous-server ENDPOINT ...] [OPTIONS]
```

With no `--rendezvous-server` and no `HSYNC_RENDEZVOUS_SERVER_ENDPOINTS`, `hsync p2p`
uses the mDNS plan on the local network; with discovery servers it also
finds peers across networks. See [Sync on the local network](p2p-lan.md) and
[Sync across networks](p2p-rendezvous.md).

See [Sync Modes](sync-modes.md) for when to use each.

### Options

Run `hsync server --help` or `hsync p2p --help` to see the options grouped in
your terminal. The complete reference (descriptions, defaults, accepted values)
is in [Configuration](configuration.md). Shared secrets are set via environment
variable only; without one a p2p group is read-only (see
[Authentication](authentication.md)).

## Usage Scenarios

Sync between two devices, backup, read-only mirror, scripted runs and more:
see [Examples](examples.md) (server-based and p2p).

## Stopping a Run

A continuous run ends gracefully on `Ctrl+C` and on `SIGTERM` (what
`systemctl stop` and `docker stop` send): the client stops cleanly and exits
with code `0`. Avoid `SIGKILL` (`kill -9`), which skips the clean shutdown.

## Log Labels

Every log line carries a bracketed label (e.g. `[DOWNLOAD]`, `[NO MASTER]`).
`--help-symbols` prints the legend; the full list is in
[Log Labels](log-labels.md).

## Error Handling

One failing file never aborts the run: network errors are retried with backoff,
missing files are skipped and permission issues are logged as warnings.
Authentication errors stop the run early. How it works inside:
[Error Handling & Retries](internal/developer.md#error-handling--retries).

## Auto-Tuning

HSYNC tunes HTTP timeout, retry backoff and transfer concurrency to your
environment automatically; no configuration needed. Options:
[Configuration → Auto-Tuning](configuration.md#auto-tuning). How it works
inside: [Auto-Tuning internals](internal/autotune.md).

## Environment Variables

All `HSYNC_*` variables and the `dev.env.example` / `prod.env.example`
templates are in [Configuration](configuration.md#environment-files), with the
per-mode lists in [Server Mode](configuration-server.md#environment-variables--server-mode)
and [p2p Mode](configuration-p2p.md#environment-variables--p2p-mode).

## Symlinks

Symbolic links are replicated as links, in both modes:

- A symlink whose target is inside the synced folder is copied **as a link**
  (the content is not transferred). The target path is stored relative to the
  link, so it works wherever the folder is mounted.
- A symlink whose target is outside the synced folder is **never
  replicated**: it is skipped and a `[SECURITY]` warning is logged.
- Deleting or renaming a synced link affects the **link**, never its target.
- When a peer replaces a file with a link, your copy of that file moves to the
  [trash](trash.md); if you had edited it since the last sync, it is kept beside
  the link as a conflicted copy instead.

## More

- Practical scenarios: [Examples](examples.md).
- p2p master election flags: `--prefer-master` cannot be combined with
  `--sync-direction upload-only` or `download-only` (the client exits with an
  error). `--never-master` keeps a peer out of the election (incompatible with
  `--prefer-master`); if every peer is `--never-master`, a `[NO MASTER]`
  warning is logged after 60 s. See
  [p2p Mode > Master Election](p2p-mode.md#master-election).
