# HSYNC Client — Remote (server) mode

Default mode: sync a local dir to an `hsync-server` bucket over REST (transfers) and WebSocket (event propagation). Server-side contract: [hsync-server wiki](https://github.com/albertsdk/hsync-server/blob/main/llm-wiki/README.md).

## Map

| Component | Entry points | Role |
| --- | --- | --- |
| Reconnect loop | `hsync_client/remote/websocket.py::remote_connect` | infinite loop: refresh tuning → full `sync()` → `remote_events` → backoff |
| WS session | `hsync_client/remote/websocket.py::remote_events` | connect + auth handshake + watcher; logs `[READY]` once watcher is live and WS authenticated, then runs one `hsync_client/sync/cycle.py::catchup_sync` for the changes made between the preceding `sync()` and that moment |
| Inbound loop | `hsync_client/remote/websocket.py::_process_remote_events`, `hsync_client/remote/websocket.py::_read_remote_events` | validates frames and submits to the `InboundEventQueue` |
| Watcher uploads | `hsync_client/remote/websocket.py::RemoteFileEventHandler`, `hsync_client/transfer/upload_scheduler.py::PerPathUploadScheduler`, `hsync_client/transfer/upload.py::upload_file` | realtime uploads on a bounded pool |
| Backoff waker | `hsync_client/net/watch.py::NetworkWaker` | network-monitor wake-up for the backoff (see [net-watch.md](net-watch.md)) |
| REST session | `hsync_client/utils/http.py::get_http_session`, `hsync_client/utils/http.py::_dispatch`, `hsync_client/utils/http.py::remote_get` | single configured session; defaults applied in one place |
| Server trust | `hsync_client/trust/server_resolution.py::_evaluate_server_trust`, `hsync_client/remote/websocket.py::_server_wss_ssl_context` | resolves pin/CA policy, applied to REST and WSS |
| Startup health | `hsync_client/main_logic.py::_check_server_connectivity` | backoff probe before the loop |

## Invariants & gotchas

**Handshake / protocol**
- WS auth frame is built by `hsync-common/hsync_common/protocol/handshake.py::build_ws_auth_request`; a `protocol_version` mismatch is a hard disconnect. REST carries `X-Protocol-Version`; the server answers 426 on mismatch.
- Bearer API key via `hsync_client/config/model.py::get_api_key`; a missing key in server mode fails fast in `run_sync`.

**Inbound events**
- The loop never waits for the transfer an event triggers (a large download must not block an instant delete). `drain` runs in `finally`, so the reconnect full sync starts on a settled tree.
- Per-message isolation: a malformed frame is dropped and a failing mutation logged; neither kills the loop. Symlink events are broadcast by the server, so clients replicate symlinks in real time (parity with p2p).
- Realtime uploads never run inline on the watchdog thread.

**Trust / TLS (ADR-0036)**
- Default anchor is the standard chain (`chain`); SSH-style pinning (`ask`/`accept-new`/`strict`/`none`) is opt-in; `auto` = stored pin, else `chain` if CA-valid, else `accept-new`. Policy SSOT is `hsync-common/hsync_common/protocol/tls_trust.py::evaluate_tls_trust`; store is `hsync_client/trust/server.py::ServerTrustStore`.
- `fetch_server_fingerprint` returns the presented certificate but never trusts it; only `probe_server_trust` (verified handshake) feeds `auto`.
- Once a pin is set (`CONFIG["SERVER_CERT_FINGERPRINT"]`), `get_ssl_verify` returns `False` and the session mounts `FingerprintHTTPAdapter`; the WSS context follows the same policy: pin, else `--insecure`, else verified with `--ca-cert` as the only anchor.
- `_dispatch` refuses `verify=False` on `https://` unless a fingerprint is pinned or `--insecure`/`NO_VERIFY_SSL` was explicit. Unlike the p2p session (`trust_env = False`), the REST session honours environment proxies.
- A trust refusal logs the SSH-style `trust_messages.server_*` guidance and emits `pairing_needed`/`fingerprint_changed` with `scope="server"`.

**Reconnect**
- Never attempt-capped: the daemon never exits on connectivity. Backoff is full-jitter exponential (`remote_connect` → `_reconnect_delay`, base `RECONNECT_DELAY`, which autotune may rewrite) and **interruptible** by the network monitor, so a restored link retries immediately. The REST sync and the event channel count attempts separately: the first resets as soon as `sync()` succeeds, the second (`_event_channel_cycle`, every way the channel can end) only after a session of `CHANNEL_HEALTHY_MIN_SESSION_S`, because the sync succeeds before each channel attempt and would hide a flapping one.
- Each iteration re-measures RTT/bandwidth before `sync()`, so a cold start with a down server still tunes on real data (see [autotune.md](autotune.md)).
- `WatcherStartError` has its own branch (same backoff, distinct log) so it is not mistaken for a transport failure.
- The event channel owns the link state: `connected` only after auth + protocol check; any end of the channel reports `waiting` and marks it not ready (`hsync_client/telemetry/events.py::set_event_channel_ready`); a refused handshake raises `hsync_client/runtime/errors.py::WebSocketHandshakeError`. While not ready the REST round does not report `connected` (`hsync_client/sync/listings.py::_collect_listings`), avoiding flip-flop every cycle; after a healthy session drops, the reconnect sync may report it again once the backoff is over. `activity` is a separate axis.
- Initial connectivity check: exponential backoff; one-shot exits non-zero on failure, continuous (default) warns and delegates to `remote_connect`.

**Offline changes & crash safety**
- The reconnect `sync()` reconciles changes made while the WS was down: offline deletions become tombstones from the merge base (no resurrection); offline renames are paired by `(sha256, size)` and applied with `PATCH …/files`, so the file is not re-uploaded (ADR-0044; same in p2p and preview).
- Real-time transfers persist the merge base immediately (`_record_synced_base`); otherwise a kill between upload and cycle flush would lose the base and resurrect a file deleted while dead.
- One in-flight upload per path, bursts coalesced to the newest. `upload_file` records the local edit *after* capturing the delta context and *before* advertising, so the causal clock descends from the stored base and the server accepts the delta instead of `superseded`/409.

## See also

[sync-core.md](sync-core.md) · [net-watch.md](net-watch.md) · [autotune.md](autotune.md) · [cli-config.md](cli-config.md) · `../../docs/getting-started-server.md` · `../../docs/configuration-server.md`
