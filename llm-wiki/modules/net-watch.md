# HSYNC Client — network-change recovery

One daemon thread detects that the host lost or regained connectivity and tells
the long-lived roles to recover **without a process restart**: a link blip must
not leave a peer advertising a dead address nor the desktop stuck in its
"waiting" state until the client is restarted.

## Symbols

| Symbol | Location | Role |
| ------ | -------- | ---- |
| `NetworkSignature` | `hsync_client/net_watch.py::NetworkSignature` | frozen posture (`source_ip`, `online`, `addresses`) the monitor compares across polls |
| `network_probe` | `hsync_client/net_watch.py::network_probe` | cheap sample: `net_utils.get_local_ip` (one UDP `connect`, no packet) |
| `network_signature` | `hsync_client/net_watch.py::network_signature` | full sample: `net_utils.get_local_addresses` — the IPv4 default route plus every address it enumerates, so a VPN or a second NIC changes the signature even when the default route does not; the loopback fallback is offline |
| `NetworkChangeMonitor` | `hsync_client/net_watch.py::NetworkChangeMonitor` | the polling thread, `subscribe`/`unsubscribe`, `poll_once` (full sample), `probe_once` (cheap tick), `signature` |
| `NETWORK_PROBE_INTERVAL_S` / `NETWORK_POLL_INTERVAL_S` | `hsync_client/net_watch.py::NETWORK_PROBE_INTERVAL_S` | cheap-probe cadence vs full-sample cadence; `_poll_forever` takes one full sample every `interval / quick_interval` ticks |
| `_report_connectivity` | `hsync_client/net_watch.py::_report_connectivity` | publishes `network`/`offline` (retracted on recovery) on the structured channel, including the standing state at `start()` |
| `get_network_monitor` | `hsync_client/net_watch.py::get_network_monitor` | process-wide singleton, thread started on first use |
| `MdnsRendezvous._on_network_change` / `_rebuild_mdns` / `_recover_mdns` | `hsync_client/p2p_rendezvous_mdns.py::MdnsRendezvous._on_network_change` | rebuild the Zeroconf stack on the fresh address / repair after a failed announcement |
| `RdvRendezvous._on_network_change` / `_republish_stale_endpoint` | `hsync_client/p2p_rendezvous_rdv.py::RdvRendezvous._republish_stale_endpoint` | wake the lease loop / force a full endpoint re-register |
| `PeerManager.set_local_addresses` | `hsync_client/p2p_peers.py::PeerManager.set_local_addresses` | keep the self-rendezvous check on the addresses we currently announce |
| `_ReconnectWaker` | `hsync_client/remote_websocket.py::_ReconnectWaker` | bridges a change into the remote mode's backoff sleep |
| `_NetworkCloseWaker` | `hsync_client/p2p_websocket.py::_NetworkCloseWaker` | closes the slave WSS on a change so the p2p rendezvous loop reconnects on the fresh interface instead of waiting for the keepalive ping to time out |

## Semantics

- **Only transitions are published.** An unchanged poll notifies nobody, so a
  subscriber never sees the same state twice. `NetworkSignature.online` is
  `False` when `get_local_ip` falls back to `127.0.0.1` (`OFFLINE_SOURCE_IP`), the
  "no route" answer.
- **Two cadences.** `probe_once` compares only the default-route address and
  escalates to a full `poll_once` when it moved, so an outage, a replaced link or
  a recovered interface is detected within `NETWORK_PROBE_INTERVAL_S` while the
  interface walk runs every `NETWORK_POLL_INTERVAL_S`. The published signature is
  always the full one; comparing a cheap probe would hand subscribers a partial
  posture.
- **The host-connectivity state is a warning, not only a log line.** Going
  offline publishes `emit_warning(source=WarningSource.network,
  reason=WarningReason.network_offline)` and the return publishes
  `emit_warning_cleared("network")`, so a front-end names the cause instead of
  reporting "no primary device found". `start()` reports the sampled posture too:
  a daemon started offline has no transition to report.
- **Callbacks run on the monitor thread** and are executed in subscription order;
  one raising subscriber is logged (`NetworkChange subscriber failed`) and never
  stops the others or the thread. A callback must be short and must not wait for
  another thread that itself waits for the monitor.
- The monitor is a process-wide singleton: the three consumers share one timer
  instead of each polling.

## Consumers

**mDNS** (`MdnsRendezvous.start` subscribes, `stop` unsubscribes). On
`online == False` nothing can be announced, so the record keeps the last address
and `_network_offline` latches. On the way back — a different address set from
the advertised one (not only a moved default route: a tethering/AP interface,
VPN or second NIC changes the full signature) or a previous offline state —
`_rebuild_mdns` retires the old `Zeroconf` (unregister + close), creates a fresh
instance, re-registers the record on the new address, recreates the
`ServiceBrowser` and updates `PeerManager.set_local_addresses`. A rebuild, not an
in-place
`update_service`, is what restores the per-interface sockets and multicast
memberships an interface bounce destroys, and it replaces the advertised A
record. If a heartbeat re-announce raises, `_recover_mdns` first reconciles the
sockets (`Zeroconf.update_interfaces`, which the client never called before) and
escalates to a rebuild when that fails.

**rendezvous** (`RdvRendezvous.start` subscribes, `stop` unsubscribes). A
`refresh` carries no endpoints — only a full `register` does — so while a lease
survives an outage the node would keep relaying the pre-outage candidates. The
monitor callback only wakes the lease loop (`_wake`); the loop owns every
publication flag and calls `_republish_stale_endpoint` before each action:
when the sampled address differs from `_published_local_ip` (recorded by the
last endpoint register) it clears `_published_endpoints`, drops the UPnP mapping
and external port (`_external_port`, which belonged to the previous network) and
forces a publish, either inside the re-register that follows an unreachable node
or as its own `publish endpoint` step.

**remote mode** (`remote_websocket.remote_connect`). `_ReconnectWaker` subscribes
for the lifetime of the loop and unsubscribes in the `finally`; an online
signature sets an `asyncio.Event` through `call_soon_threadsafe`, and
`_reconnect_backoff` waits on it instead of `sleep`, so a link that is back is
retried immediately instead of after up to `RECONNECT_DELAY_MAX`. The wait clears
a stale signal first, so a change observed while the link was healthy does not
shorten the next backoff for no reason.

## Tests

`tests/test_net_watch.py` drives the probe by hand (no network).
`tests/test_p2p_sync.py::TestNetworkChangeRecovery` covers the mDNS rebuild,
including an address-set change with an unchanged default route,
`tests/test_p2p_rendezvous_rdv.py::TestNetworkChange` the endpoint
republish, `tests/test_p2p_peer_manager.py::TestDuplicateIdentityDetection` the
self-address update and
`tests/test_websocket_events.py::TestReconnectBackoffWaker` the interruptible
backoff.
