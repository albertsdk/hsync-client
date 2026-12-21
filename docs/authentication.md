# Authentication — Client-Side

This document describes how the **HSYNC Client** authenticates to a remote peer
in both **Server Mode** and **p2p Mode**. For the shared contracts (CID format,
message schema, protocol versioning), see
[`hsync-common/docs/authentication.md`](https://github.com/albertsdk/hsync-common/blob/main/docs/authentication.md).
For the server-side perspective in Server Mode, see
[`hsync-server/docs/authentication.md`](https://github.com/albertsdk/hsync-server/blob/main/docs/authentication.md).

---

## 1. Server Mode — Client to Central Server

The client connects to a central HSYNC Server over WSS, presents an API key, and
receives real-time file change events.

### Diagram

```text
HSYNC Client                        HSYNC Server
  │                                       │
  │── WSS connect ───────────────────────▶│
  │     /api/v1/buckets/{bucket}/events/{cid} │
  │                                       │
  │── {"type": "auth",                    │
  │    "token": "<HSYNC_API_KEY>",        │
  │    "app_version": "1.2.3",            │
  │    "protocol_version": "ws/1",        │
  │    "capabilities": ["compression",    │
  │                     "delta"]} ───────▶│
  │                                       │── validate protocol, CID, API key
  │                                       │
  │◀── {"type": "auth",                   │
  │     "status": "ok",                   │
  │     "capabilities": [...]} ───────────│
  │                                       │
  │◀── file change events ────────────────│
  │── upload/delete/rename (HTTP) ───────▶│
```

### Key points

- **Account token via `HSYNC_API_KEY`** environment variable, sent as the `token` field
  (the value is an `hs_<id>_<secret>` account token issued by the server)
- **CID is in the URL path** and in the auth frame — validated by the server
- **Protocol version** (`ws/1`) is mandatory; mismatch closes the connection
- **Capabilities** are negotiated: the server advertises `compression` and `delta`;
  the client adapts accordingly

### Source code

| Component | File |
|---|---|
| WebSocket connect + auth | `hsync_client/remote/websocket.py` |
| Auth frame builder | `hsync_common/protocol/handshake.py` |

---

## 2. p2p with `P2P_KEY` — Authenticated Master/Slave

> `P2P_KEY` below denotes the resolved shared secret: the raw `HSYNC_P2P_KEY`, or
> the 64-hex key the client derives from `HSYNC_P2P_PASSPHRASE`.

When a shared secret (`P2P_KEY`) is configured, the master authenticates every
incoming slave connection. The slave presents its CID and a **peer token**: an
HMAC of `P2P_KEY` over the master's pinned certificate fingerprint. The key
itself never travels, and the token is valid only for that master's
certificate. REST requests to the master carry the same token as
`Authorization: Bearer`.

### Diagram

```text
Slave                                Master
  │                                       │
  │── WSS connect ───────────────────────▶│
  │                                       │
  │◀── {"type": "auth_required"} ─────────│
  │                                       │
  │── {"type": "auth",                    │
  │    "token": "<peer token>",           │
  │    "cid": "<CID>"} ─────────────v────▶│
  │                                       │── is_valid_cid(CID)?
  │                                       │   ├── ❌ → {"status": "failed",
  │                                       │   │          "reason": "invalid_cid"}
  │                                       │   │          → close
  │                                       │   └── ✅ → continue
  │                                       │── token == peer token for my cert?
  │                                       │   ├── ❌ → {"status": "failed"}
  │                                       │   │          → close
  │                                       │   └── ✅ → {"status": "ok"}
  │                                       │
  │◀── {"type": "auth",                   │
  │     "status": "ok"} ──────────────────│
  │                                       │
  │◀── file change events ────────────────│  Log: (CID: <CID>)
  │── upload/delete/rename (HTTPS) ──────▶│  CID used for echo suppression
```

### Key points

- **HMAC comparison** (`hmac.compare_digest`) prevents timing attacks
- **CID is validated first** (before the token check) with `is_valid_cid()`;
  a malformed CID is rejected regardless of the token
- **Echo suppression** uses the authenticated CID: the master substitutes the
  slave's CID into broadcast events so the originator can discard its own echo
- **CID is registered** in `_authenticatedCids` (Python: `_clients` with `authenticated=True`;
  Android: `_authenticatedCids` map)

### Source code (Python)

| Component | File |
|---|---|
| Server-side auth | `hsync_client/p2p_websocket/` → `P2PWebSocketServer._handle_client` |
| Client-side auth | `hsync_client/p2p_websocket/` → `p2p_websocket_client` |
| CID validation | `hsync_common/ids.py` → `is_valid_cid()`, `CID_PATTERN` |

### Source code (Android)

| Component | File |
|---|---|
| Server-side auth + hello | `P2PWebSocketServer.kt` → `performAuth()` |
| Client-side auth + hello | `WebSocketClient.kt` → `handleLanMessage()` |
| CID validation | `P2PWebSocketServer.kt` companion → `CID_PATTERN`, `isValidCid()` |

---

## 3. p2p without `P2P_KEY` — Unauthenticated Hello Handshake

When no shared secret is configured, the master still wants to know the slave's
CID for log attribution. A lightweight **hello handshake** lets the slave declare
its CID. The CID is **not cryptographically authenticated** — the log carries an
explicit `(unauthenticated)` qualifier.

A keyless p2p is **read-only for writes**: rendezvous, listings and downloads
keep working, but a write-capable sync is refused with `[AUTH REQUIRED]` unless
it runs `--sync-direction download-only` or the dangerous
`--allow-unauthenticated-writes` opt-in is explicit on both sides. A keyless run
also asks for confirmation at start-up (or requires
`--allow-unauthenticated-p2p`) and fails closed without a terminal.

### Diagram

```text
Slave                                Master
  │                                       │
  │── WSS connect ───────────────────────▶│
  │                                       │
  │◀── {"type": "hello"} ─────────────────│
  │                                       │
  │── {"type": "hello",                   │
  │    "cid": "<CID>"} ──────────────────▶│
  │                                       │── is_valid_cid(CID)?
  │                                       │   ├── ❌ → log warning, stay "unknown"
  │                                       │   └── ✅ → CID = declared CID
  │                                       │            Log: (CID: <CID>,
  │                                       │                  unauthenticated)
  │                                       │
  │◀── file change events ────────────────│  (echo suppression uses master CID)
  │── upload/delete/rename (HTTPS) ──────▶│
```

### Key points

- **No authentication**: the CID is whatever the slave declares; there is no
  shared secret to verify
- **CID is still validated** with `is_valid_cid()`: a malformed declaration is
  rejected (logged as a warning, CID stays `"unknown"`)
- **`(unauthenticated)` qualifier** in every log line: makes the security posture
  explicit — the operator knows the CID is self-declared
- **Echo suppression is disabled** for this connection: `consume_inbound_origin`
  returns `None` for unauthenticated entries, so the master's own CID is used in
  broadcast events
- **5-second timeout**: if the slave doesn't respond to `"hello"` in time, the
  master falls back to `CID: unknown` and the connection proceeds normally
- **Legacy compatibility**: a client that doesn't recognize `"hello"` (old client)
  will not respond; the master times out gracefully and logs `CID: unknown`

### Source code (Python)

| Component | File |
|---|---|
| Server-side hello | `hsync_client/p2p_websocket/` → `_handle_client` (else branch) |
| Client-side hello response | `hsync_client/p2p_websocket/` → `p2p_websocket_client` |
| Echo suppression gate | `hsync_client/p2p_websocket/` → `consume_inbound_origin` |

### Source code (Android)

| Component | File |
|---|---|
| Server-side hello | `P2PWebSocketServer.kt` → `performAuth()` (lanKey empty branch) |
| Client-side hello response | `WebSocketClient.kt` → `handleLanMessage()` ("hello" branch) |
| CID validation | `P2PWebSocketServer.kt` companion → `CID_PATTERN`, `isValidCid()` |

---

## Configuration reference

| Variable | Mode | Purpose |
|---|---|---|
| `HSYNC_API_KEY` | Server | Account token (`hs_<id>_<secret>`) for central server authentication |
| `HSYNC_P2P_PASSPHRASE` | p2p | Shared password typed by users (**at least 12 characters**); the client derives the 64-hex group key with scrypt. Mutually exclusive with `HSYNC_P2P_KEY` |
| `HSYNC_P2P_KEY` | p2p | Full raw group key (**at least 32 characters**), used as-is. With a rendezvous it is also the group key: the client derives the `bucket_token` from it for protected buckets and private nodes |

`HSYNC_API_KEY` carries the complete token, `hs_` prefix and both parts
included. When the server operator rotates the account's key, the previous token
stops authenticating — immediately, or at the end of the `--grace` window if the
rotation asked for one — so update `HSYNC_API_KEY` on every device using that
account with the token the rotation prints.

The `cid` carried in the p2p auth frames is derived from the local **device
identity** — it is not configurable via environment.

When a shared secret (`HSYNC_P2P_PASSPHRASE` or `HSYNC_P2P_KEY`) is set and
non-empty:
- The **master** sends `{"type": "auth_required"}` to incoming slaves
- The **slave** sends `{"type": "auth", "token": "<peer-token>", "cid": "<CID>"}`,
  where the peer token is derived from the group key (a passphrase is first
  derived to the 64-hex group key) and the master's pinned certificate
  fingerprint

When neither is set:
- The **master** sends `{"type": "hello"}` to incoming slaves
- The **slave** sends `{"type": "hello", "cid": "<CID>"}`
