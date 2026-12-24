# HSYNC Client — network-change recovery

One daemon thread detects that the host lost or regained connectivity and tells long-lived roles to recover **without a process restart**: a link blip must not leave a peer advertising a dead address, nor the desktop stuck in "waiting".

## Map

| Component | Entry points | Role |
| --- | --- | --- |
| Monitor | `hsync_client/net/watch.py::NetworkChangeMonitor`, `hsync_client/net/watch.py::get_network_monitor` | polling thread, `subscribe`/`unsubscribe`; process-wide singleton so consumers share one timer |
| Signatures | `hsync_client/net/watch.py::NetworkSignature`, `hsync_client/net/watch.py::network_probe`, `hsync_client/net/watch.py::network_signature` | cheap probe (default-route address) vs full sample (all addresses) |
| Warning | `hsync_client/net/watch.py::_report_connectivity` | publishes/clears the `network_offline` warning |
| mDNS | `hsync_client/p2p/rendezvous/mdns.py::MdnsRendezvous._on_network_change` | rebuild Zeroconf on the fresh address |
| Rendezvous | `hsync_client/p2p/rendezvous/rdv.py::RdvRendezvous._republish_stale_endpoint` | force full endpoint re-register |
| Peers | `hsync_client/p2p/peers.py::PeerManager.set_local_addresses` | self-rendezvous check follows announced addresses |
| Remote | `hsync_client/net/watch.py::NetworkWaker` (online changes only) | wakes the remote backoff |
| p2p slave | `hsync_client/net/watch.py::NetworkWaker` (via `hsync_client/p2p/ws/client.py::_close_ws_when`) | closes the slave WSS so the loop reconnects on the new interface instead of waiting for a keepalive timeout |

## Invariants & gotchas

- Only transitions are published; an unchanged poll notifies nobody. `online` is `False` when the local-IP lookup falls back to loopback ("no route").
- Two cadences: the cheap probe escalates to a full poll when the default route moved; the published signature is always the full one (a cheap probe would hand subscribers a partial posture). The full signature includes every address, so a VPN or second NIC is a change even if the default route is unchanged.
- Offline/online is a *warning* (`network_offline`, cleared on return), not just a log, so front-ends name the cause instead of "no primary device found". `start()` reports the standing state too (a daemon started offline has no transition).
- Callbacks run on the monitor thread in subscription order; a raising subscriber is logged and never stops others. Callbacks must be short and must not wait on a thread that waits on the monitor.
- mDNS: a **rebuild**, not in-place `update_service`, is required — an interface bounce destroys per-interface sockets and multicast memberships. Offline keeps the last record (latched); a failed heartbeat re-announce first tries `Zeroconf.update_interfaces`, then rebuilds.
- Rendezvous: a `refresh` carries no endpoints (only `register` does), so a surviving lease would keep relaying pre-outage candidates. The callback only wakes the lease loop; the loop owns the publication flags, and on an address change clears published endpoints, the UPnP mapping and external port, and forces a publish.
- Remote: the waker clears a stale signal before waiting, so a change observed while healthy does not shorten the next backoff.

## See also

[remote-mode.md](remote-mode.md) · [p2p-mode.md](p2p-mode.md) · tests: `tests/test_net_watch.py`, `tests/test_p2p_rendezvous_rdv.py`, `tests/test_websocket_events.py`
