# Architecture and process model; experimental method and raw data

Report section of role 6, updated to the final build (Phase 1 report, sections on architecture and
method). Design log D73-D95 (the cloud), D100-D101 (the peer contract and the fake network), D140-D145
(the directory side of Phase 2), D150-D155 (this role's part).

## 1. The system at a glance

```
            ┌──────────────── cloud: three rm-node processes (one per cloud PC) ───────────────┐
            │  node: one event loop ── shared log (per-slot Paxos) ── replicated state machine   │
            │        ├ bidding and direct planning (no log in the request path, D84-D92)         │
            │        ├ directory copy (memory), subscriptions, changes since (D77-D83, D140-D145)│
            │        └ planner pool (OS threads)          log writer thread (fsync)              │
            └───────▲──────────────────────────▲──────────────────────────────▲─────────────────┘
     request, Take  │ plan, TakeAck/Refused    │ row, heartbeat, subscribe   │ claim / release
                    │                          │                              │ (servers → owners)
   ┌────────────────┴──────────────────────────┴──────────┐        ┌─────────┴───────────────┐
   │ client middleware (in rm-load, one per client PC)     │        │ resource clients         │
   │  users: closed loop of requests                       │        │ (ClientHost: many owners │
   │  peers: row, subscription, incident view, P2P link ◀──┼──P2P──▶│  behind one listener)    │
   └───────────────────────────────────────────────────────┘        └──────────────────────────┘
```

There is no coordinator. Every server proposes to the shared log. In directory mode, the server that
bids lowest plans at once, claims the resources from their owners and sends its plan straight to the
client. The client takes the first plan and tells every server (`Take`). The log only records what
happened (`Started`, `Taken`, and now `Aborted`) for a server that comes back. Peers talk to each other
directly. The cloud gives them discovery (the directory) and the confirmed state of incidents
(`changes_since`), and carries no P2P payload.

## 2. The process model

| Process | Where | Inside |
|---|---|---|
| `rm-node` ×3 | one per cloud PC | **One event loop** (a tokio task) owns all protocol state: the log, the state machine, bid rounds, jobs, claim rounds, the directory copy and its subscriptions, so nothing in it is locked. **Network tasks**: one reader and one writer per connection, talking to the loop through channels. **Planner pool**: a fixed set of OS threads (2 by default), because planning is CPU-bound and must not stall the loop. **Log writer thread**: disk writes and fsync, reported back as `Synced`; nothing is revealed before it is on disk. **Event-log thread**: JSON lines, so a slow disk never blocks the loop. |
| `rm-load` | one per client PC | **Users**: tasks in a closed loop of requests, sharing a few client middleware instances (`--transports`). **Resource clients**: one `ClientHost` serving many owners behind one listener (claims, heartbeats). **Peers** (`--peers N`, D152): one task each, plus a P2P world (`PeerWorld` over a `PeerLink`), a clock task polling it every 5 ms, one directory subscription per zone, and a task that hands refusals back to the peers. |
| `rm-ctl` | anywhere | status, checks, faults, the directory's and subscriptions' views. |

**The cores have no I/O.** The Paxos core, the state machine, the directory, the claim tables, the
subscription view, the receipt protocol (`peer::link`), the incident view (`peer::state`) and the
workload's peers (`peer::workload`) take time as an argument and return what to send. They run the same
way on the fake network, in tests and in the load generator. The rules of the project hold
throughout: no I/O in a core, no file I/O in the event loop, no clock, randomness or floats in the
state machine, nothing revealed before it is on disk, and every replicated command conditional.

**Phase 2's layers on a peer:**

| Layer | Module | Owner |
|---|---|---|
| contract: envelope, body, frames | `peer::msg`, `peer::PeerLink` | role 1 |
| receipt protocol: resend, `Ack`, at most once | `peer::link::LinkCore` | role 1 |
| transport: fake network / TCP | `peer::sim::SimLinks` / `peer::net::TcpLinks`, in `peer::host::PeerHost` with the rows (D102-D103) | role 1 |
| dissemination: seen set, hops, fanout, zone | `peer::gossip`: the split list, random push as the comparison (D110-D115) | role 2 |
| pending store, local log, reconnection | `peer::pending` (the workload's held updates too, one store per sender), `peer::offline` | role 3 |
| claims and reconciliation | `peer::reconcile`, claim commands in `sm.rs` | role 4 |
| discovery: subscriptions, listening, changes since | `directory::watch`, `node::changes`, `client` | role 5 |
| incident view; presumed abort; workload | `peer::state`, `node::direct`, `peer::workload`, `rm-load --peers` | role 6 |

## 3. The experimental method

**The workload.** The Phase 1 users send a request, wait for the answer, think 50 ms (exponential)
and send the next, so Phase 1 offers a fixed load below saturation (about 270 req/s on one machine;
the first campaign used no think time, which saturates the cloud, D155, D157). In directory mode,
2,000 resource clients each own one resource, spread over the 256 zones. The Phase 2 peers (D152) each
pick an operation by weight, with an exponential think time (5 s mean; 300 ms in `stress`):

- **report** an incident through the cloud, and tell the zone over P2P; 2% of reports crash before
  `Take` and retry 4 s later;
- **claim** a free resource of the zone directly from its owner;
- **move** to another zone;
- go **offline** for 3 s, then read `changes_since` on return.

**The experiments** (`tools/p2_campaign.sh`, `docs/p2-campaign.md`):
- **baseline:** Phase 1 alone;
- **phase2:** with peers, both with their reports and without them, which separates the cloud load
  the peers add from their control traffic;
- **failover:** a worker silenced for 5 s, without and with peers;
- **scale:** 100 to 2,000 peers;
- **stress:** twice the users, 10% crashes before `Take`, 5% P2P loss, and heavy offline churn.

**Controls.** Every run starts on a fresh cluster with fsync on. The experiments alternate run by
run, so a slow period of the machine falls on all of them. A 3 s warm-up is left out of the
statistics. The seeds are fixed (`SEED + run`), so a run's workload can be generated again. Five
runs per point give a mean and a 95% interval (Student's t, one sample per run).

**The rule, fixed before the runs.** Phase 1 is "not worse" with Phase 2 traffic for a metric if its
mean is within 10% of the mean without, or the two 95% intervals overlap, or it is better.

**Every run is checked against its raw data** as soon as it ends (`tools/p2_check.py`).
`tools/verify_run.py` recomputes the Phase 1 numbers (throughput, latency percentiles, worker shares,
failures, the longest gap) from `requests.csv`. The peers' numbers are recomputed from `peers.csv`.
Two kinds of result are kept and reported, never re-run away:
- **DIFF:** a number the load generator reported that its raw data does not give;
- **FINDING:** a rule broken during the run: replicas diverged, two plans taken for one request, an
  incident view that saw two contents at one version, a summary not delivered, or a crashed client's
  retry that got no plan.

**Provenance.** Each campaign logs the commit, a hash of any uncommitted source changes, the load
average and the CPU count.

## 4. The raw data

Each run directory holds:

| File | Content |
|---|---|
| `requests.csv` | every Phase 1 request: start time from the end of the warm-up, latency, outcome, retries, worker, attempt, the server that replied, kind, unmet needs |
| `peers.csv` | every peer operation: time, peer, operation, outcome, latency, attempt (or the incidents a `changes_since` brought) |
| `summary.json` | the run's settings and results, with a `peers` section |
| `timeline.csv` | per second: completions, mean and p99, completions by worker, retries |
| `injections.csv` | every injected fault and load change, with its time |
| `nodes_after.json` | every node's status at the end |
| `run-start.json` | when the measured window began, on the wall clock |

`runs.csv` adds one line per run. The Phase 1 columns stay in their places, and the presumed-abort and
Phase 2 columns are at the end (`docs/p2-campaign.md`). The campaign's `log.txt`, `checks.txt`,
`report.md` and `figures/` sit beside them.

**Threats to validity.**
- **P2P on one machine.** Campaigns 1 and 2 ran it on the fake network, whose latencies are those of
  the in-process wire plus the link's resends. Campaign 3 ran it over role 1's TCP link, but on
  loopback.
- **One process carries every peer.** Its world thread falls behind at 2,000 peers and under stress
  (campaign 3, D155), so those P2P numbers measure the harness as much as the system.
- **Two stand-ins in the three campaigns.** Dissemination was one hop with no forwarding, and the
  held updates were a simple store of the workload's own. On 2026-12-01, after those campaigns, role
  2's split list (D113) and role 3's pending store (D159) replaced them.
- **One machine.** In a local campaign the three nodes and every client share one host, and in these
  campaigns other jobs were running on it too (the load average is in `log.txt`).

The lab PCs remove the first and last threats; peers spread over several processes remove the second.
