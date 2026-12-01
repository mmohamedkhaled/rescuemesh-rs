# Phase 2 integration: what is connected, and what still needs a decision

Kept by role 6 (integration, design log D159). State on 2026-11-29, branch `p2-integration`: students
1's, 3's and 4's branches are merged, and everything builds and passes (340 unit tests, 12 end-to-end
suites; GitHub CI green). The whole tree also type-checks for Windows (`cargo check --target
x86_64-pc-windows-gnu --all-targets`); the Windows test run itself is still to do.

## Connected

| From | To | How | Test |
|---|---|---|---|
| Student 3's reconnection | Student 6's incident view | `impl offline::IncidentSink for IncidentView` | `tests/p2_integration.rs` |
| The workload's peers | Student 1's TCP link | `rm-load --peers N --p2p tcp` | `tests/p2_link_cross.rs`, three `rm-load` runs |
| Student 4's `rm-conflict`, student 3's `offline_peer` | the demo | scenarios 4 and 3 of `scripts/demo-phase2.sh` | the whole demo, run end to end |

## 1. Offline claims do not reach reconciliation yet (students 3 and 4)

**Done on 2026-11-30 (design log D139), as proposed below.** The offline log keeps the contract's
`OfflineClaim` (row key, lease, `acted`), `OfflineClient::act` acts only before a claim is handed over,
and `reconcile::LiveReconciler` implements `offline::Reconciler`: Held, Refused, Reconciling or Expired
per claim. End to end: `an_offline_peer_claims_restarts_reconnects_and_reconciles_through_its_offline_log`
(`tests/claims.rs`). The demonstration's scenario 3 hands its claim to the owner through it. What follows
is the note as written on 2026-11-29.

A claim made offline is logged by student 3's client and, on reconnection, handed to a `Reconciler`.
Today that is the stub `AcceptAll`, which says yes to every claim. So the project's case "two
disconnected clients both believe they hold a claim" never reaches student 4's code on the way through
reconnection, although each half works on its own.

**What does not fit.**

| Student 4's reconciler needs (`reconcile::OfflineClaim`) | Student 3's log has (`offline::OfflineClaim`) |
|---|---|
| `item: ResourceRef` | `item` |
| `request: RequestId` | `request` |
| `seen: Key`, the owner's row `(incarnation, version)` | `seen_version: u64`; **no incarnation** |
| `made_ms` | `made_ms` |
| `lease_ms`: how long the claim may count on the item | **missing** |
| `acted`: the client already acted on it | **missing** |

The incarnation is the point of D100's review fix: an owner that restarts counts its row versions from 1
again, so a version alone can make an old claim look current. Both shapes also differ:

- student 3's `Reconciler` trait is one async call that returns an outcome per claim (`Held`,
  `Reconciling`, `Refused`);
- student 4's `reconcile::Reconciler` is a state machine: `on_reconnect` returns claim messages,
  `OwnerLinks` sends them, `on_answer` takes the answers, `state(item)` says where each stands, and
  `take_effects` asks the application to undo what it did with a claim it lost.

**Proposal.**

1. **Student 3:** log what reconciliation needs. `OfflineClient::claim` takes the owner's row key
   `seen: Key` (the client saw the row: `Row::key()`), `lease_ms` and `acted`, or logs the contract's
   `peer::msg::OfflineClaim` plus those two, which `reconcile::OfflineClaim::from_contract` already
   reads. The offline log has no data to keep yet, so changing its record costs nothing now.
2. **Student 3, as the ring's cross-test of student 4:** an adapter
   `impl offline::Reconciler for ReconcileDriver` that wraps `reconcile::Reconciler` and `OwnerLinks`:
   send what `on_reconnect` returns, feed the answers to `on_answer` until every claim is settled or a
   timeout, and map each state:

   | Student 4's state | Student 3's outcome |
   |---|---|
   | Held | `Held` |
   | Contested | `Reconciling` |
   | Refused as stale | `Refused` |

   An `Effect::Undo` goes to the application, which calls `undone` once it has undone the action.
3. **Test:** the project's deliberate conflict through reconnection. Two clients go offline and both
   claim the pump, one of them acting on it. On reconnection the item is `Reconciling` on all three
   servers (`rm-ctl reconciling`) until the loser withdraws.
4. **Student 4** reviews the adapter.

## 2. One address per peer (student 1)

A peer's directory row has one address (`Row::addr`, D141), shared by claims and P2P. The TCP link can
take connections another listener accepted (`P2pAcceptor`), but `ClientHost` does not hand P2P
connections over yet (`PeerHost`, the work plan). Until it does, `rm-load --p2p tcp` gives the peers' rows
a host of their own whose advertised address is the link's listener. That works across machines, at the
cost of a second listener per process.

## 3. Held updates travel on their own protocol (students 1 and 3)

Student 3's held-update store talks over a small TCP protocol of its own (`pending::net`), not in the
contract's envelopes over `PeerLink`. It works and is tested. Moving it onto the contract would let one
listener carry everything; it is a choice for students 1 and 3, not a defect.

## 4. Dissemination (student 2)

Not on any branch. The workload's one-hop stand-in (D152) is what the demo's scenario 2 and the
measurements use until it exists.
