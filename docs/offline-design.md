# Offline clients: held updates, the local log, and reconnection

Phase 2, student 3 (design log D120-D126). Branch `p2-offline`. This is the reference for the team:
what is built, how to use it from the other roles, how to test, measure and demonstrate it. The
report's two sections are in `docs/report/offline.md`.

## 1. What the project text asks, and where it is

| Requirement | Where |
|---|---|
| A peer may keep a best-effort pending update for an offline peer | `src/peer/pending.rs`: `PendingStore` |
| Retention limits, and what happens when an update becomes obsolete | `Retention`; obsolete = superseded or TTL ended (D121) |
| Offline clients log selected updates locally | `src/peer/offline.rs`: `OfflineLog`, written before shown (D122) |
| Reconcile on reconnection under a documented policy | `OfflineClient`, five steps in order (D124) |
| Speculative actions are labelled | `Logged::is_speculative`, `PeerUpdate::is_speculative` (D123) |
| Demo: disconnect a client, create updates elsewhere, reconnect, show the synchronization | `cargo run --release --example offline_peer` |
| Measurement: offline reconciliation delay | `rm-offbench`, `tools/p2_offline_measure.sh` (D126) |

## 2. The pieces

```
  peer that could not deliver ──Hold──▶ holder: PendingStore (bounded, obsolete dropped)
                                              ▲ Collect / Ack
  offline client: OfflineClient ──────────────┘
     │  OfflineLog (offline.log, fsync before anything is shown)
     │  reconnect():  1 register ─▶ 2 collect ─▶ 3 changes_since ─▶ 4 send logged ─▶ 5 claims
     ▼
  IncidentSink (student 6)   Outbox (student 2)   Reconciler (student 4)
```

- **`PendingStore<U: Held>`** (no I/O, time as an argument): `offer`, `collect` (keeps), `ack(epoch,
  upto)` (removes), `expire`, `stats`, and a drop log for tests.
- **`OfflineLog<S: LogStore>`**: the durable state. `FileStore` on disk (`offline.log`,
  `offline.lock`), `MemStore` in tests (can fail syncs and cut tails).
- **`OfflineClient<S>`**: the client. Offline: `go_offline`, `report`, `ack`, `claim`. Online:
  `receive`. The reconnection state machine: `start_reconnect`, `on_event`, `tick`, which return
  `Out` (what to do). `view(now)` and `speculative()` are what it shows.
- **`reconnect()`**: drives an `OfflineClient` on the real network through a `Wiring` (the cloud
  `Client`, a `Registrar`, holder addresses, zones, a client ID for `changes_since`).
- **`pending::net`**: `HoldServer` and `hold_call`, a TCP stand-in for the peer transport.

## 3. The policy in one table

| Case | What happens |
|---|---|
| A newer version of a held update arrives | It replaces the held one (superseded) |
| The same or an older version arrives | Refused (duplicate, stale) |
| The incident's TTL ends | Refused if offered; dropped if held; never handed out |
| More than 256 updates or 64 KiB for one peer, or 4 MiB in all | Lowest priority first (summary = severity 1-5, ack = 0), then oldest (evicted) |
| Held longer than 2 minutes | Dropped (aged); the cloud's `changes_since` serves the client better by then |
| Holder restarts | What it held is gone; an ack for the old store is ignored (epoch) |
| Holder unreachable during reconnection | Given up after 3 s; its late answer is still taken |
| Client crashes during reconnection | Reopens its log and starts again; nothing shown is lost, nothing is shown twice |
| A logged report or ack whose incident has expired | Not sent (obsolete) |
| A logged report or ack not settled in 15 s | Stays logged for the next reconnection |
| A logged claim | Handed to reconciliation (student 4) once per reconnection |

Each number is a field of `Retention` or `ReconnectConfig`.

## 4. For the other roles

| Role | What to call or implement |
|---|---|
| 1 (transport) | Carry `HoldMsg`/`HoldReply` on `PeerLink` instead of `pending::net`; implement `Held` for the contract's summary and ack (key, version, expiry, size, priority) |
| 2 (dissemination) | When a subscriber cannot be reached, `PendingStore::offer(recipient, update, now)` (the sender holds it); a returning peer collects. Implement `Outbox::publish` to send a logged acknowledgement |
| 4 (claims) | Done (D139): `reconcile::LiveReconciler` implements `Reconciler::on_reconnect(claims)`, an outcome per claim (`Held`, `Refused`, `Reconciling`, `Expired`). A claim is the contract's `OfflineClaim` (owner's row key, request, lease, `acted`); `OfflineClient::act` acts on one only before it is handed over. Idempotent per claim: each goes under the request it was made with |
| 5 (directory) | Nothing: step 1 uses `ClientHost::reconnect` and `dir_query_at`, step 3 `Client::changes_since` |
| 6 (incident view, workload) | Implement `IncidentSink::apply(update)`: every update given to it is on disk already. `rm-load --peers` can drive `OfflineClient` and `reconnect()` for "go offline and come back" |

The stubs (`AcceptAll`, `AllNew`, `KeepOutbox`) stand in until each role's code is merged; `AcceptAll`
is replaced by `LiveReconciler` (D139) and stays for tests. A
`PeerUpdate`'s version is the shared-log index of its incident's last change (`changed_at`), so the
cloud's and the peers' copies compare directly; 0 means speculative.

## 5. Tests, mutation check, measurement, demo

```
cargo test --release --lib peer::          # 23 unit tests, two randomized (one on a fake network)
cargo test --release --test offline        # 2 tests on three real nodes in directory mode
python tools/mutation_check.py --group p2-offline   # 22 entries: each breaks a rule, a test must fail
tools/p2_offline_measure.sh                # the sweep on one machine (three nodes in process)
NODES=a:7001,b:7001,c:7001 LISTEN=<ip>:0 tools/p2_offline_measure.sh   # on the lab PCs
cargo run --release --example offline_peer # the demo scenario, narrated
```

## 6. Limits

- **Best effort.** Peer-only updates (never sent to the cloud) are lost if their holder drops them
  or restarts, or if only an unreachable holder kept them. Everything the cloud knows comes back.
- **Which holders.** The client collects from the holders it is given (in practice the peers of its
  zones); a holder outside that list is not asked.
- **Freshness of step 3.** `changes_since` is complete up to the `upto` of the first server that
  answers; in directory mode the log can lag the servers by a second or two (D90, D142).
- **Stand-ins.** The TCP hold service, `PeerUpdate`, and the three stubs are replaced when the
  contract and the other roles' code are merged (D120).
