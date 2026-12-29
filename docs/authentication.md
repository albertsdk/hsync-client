# Authentication — Client-Side

How the **HSYNC client** proves who it is to the other side, in **Server Mode**
and **p2p Mode**. Server-side view:
[`hsync-server/docs/authentication.md`](https://github.com/albertsdk/hsync-server/blob/main/docs/authentication.md).
Shared contracts:
[`hsync-common/docs/authentication.md`](https://github.com/albertsdk/hsync-common/blob/main/docs/authentication.md).

## Credentials at a glance

| Variable | Mode | Purpose |
|---|---|---|
| `HSYNC_API_KEY` | Server | Account token (`hs_<id>_<secret>`) issued by the server |
| `HSYNC_P2P_PASSPHRASE` | p2p | Shared password (**at least 12 characters**). Mutually exclusive with `HSYNC_P2P_KEY` |
| `HSYNC_P2P_KEY` | p2p | Raw shared key (**at least 32 characters**), used as-is. With a rendezvous it is also the group key for protected buckets and private nodes |

Credentials are set as environment variables only (never as CLI flags). Each
device also has its own identity (**CID**), generated automatically; you do not
configure it.

---

## 1. Server Mode — Client to Central Server

The client connects to the server over HTTPS/WSS and presents `HSYNC_API_KEY`.
If the key is valid, the server starts sending file change events.

- Set `HSYNC_API_KEY` to the **complete token**, `hs_` prefix and both parts
  included.
- The client and server must speak the same protocol version; otherwise the
  connection is closed.
- If the server operator rotates the account's key, the previous token stops
  authenticating — immediately, or at the end of the `--grace` window if the
  rotation asked for one. Update `HSYNC_API_KEY` on every device using that
  account with the token the rotation prints.

---

## 2. p2p with a shared secret — Authenticated Master/Slave

When a shared secret (`HSYNC_P2P_PASSPHRASE` or `HSYNC_P2P_KEY`) is set, the
master asks every incoming slave to prove it knows the key. A slave with the
wrong key is rejected and disconnected. All peers in a group must use the same
secret. A passphrase is turned into the group key automatically. The key itself
never travels: the slave sends a token derived from it and bound to the
master's certificate, so it is useless against any other device.

```text
Slave                                Master
  │── connect ───────────────────────────▶│
  │◀── "authentication required" ─────────│
  │── token + device ID (CID) + name ────▶│
  │                                       │── check CID, key, then name
  │◀── ok (or failed → disconnect) ───────│
  │◀── file change events ────────────────│
  │── upload/delete/rename ──────────────▶│
```

The master logs the authenticated device as `(CID: <CID>, "<name>")`. The
[device name](configuration.md#device-name) is a label the device chooses: trust
and pins depend only on the device ID and the certificate.

---

## 3. p2p without a shared secret — Unauthenticated

> ⚠️ Without a shared secret, anyone on the network can join the group. The
> device ID a peer declares is **not verified**.

A keyless p2p is **read-only for writes**: discovery, listings and downloads
keep working, but a write-capable sync is refused with `[AUTH REQUIRED]` unless
it runs `--sync-direction download-only` or the dangerous
`--allow-unauthenticated-writes` opt-in is explicit on both sides. A keyless run
also asks for confirmation at start-up (or requires
`--allow-unauthenticated-p2p`) and fails closed without a terminal. With a
discovery server the flag is mandatory: anyone who knows the bucket name can
read it.

The slave only tells the master its device ID and name, for log attribution. The
master marks it in the log as `(CID: <CID>, "<name>", unauthenticated)`. If a
peer does not answer within 5 seconds, the connection proceeds and the master logs `CID: unknown`.

```text
Slave                                Master
  │── connect ───────────────────────────▶│
  │◀── "hello" ───────────────────────────│
  │── "hello" + device ID (CID) + name ──▶│   (not verified)
  │◀── file change events ────────────────│
  │── upload/delete/rename ──────────────▶│
```

To authenticate peers, set `HSYNC_P2P_PASSPHRASE` or `HSYNC_P2P_KEY`; see
[p2p Mode → Security & Pairing](p2p-mode.md#security--pairing).
