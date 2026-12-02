# Phase 2: the work, for six students

Revised 2026-11-17 (second version); the state of student 5's part updated on 2026-11-20 (D145), and student 6's on 2026-11-28 (D150-D158). Phase 2
is due **Saturday, December 5, 8 PM**. The project text's Phase 2 list is in `docs/HANDOVER.md`,
section 7.

The goals of this version:
- **Equal shares.** Each student has an equal share of code, testing, measurement and report.
- **Independence.** Each student can work without waiting for another.
- **Built work stays with its role.** The work already built (subscriptions, subscribed zones,
  "changes since", D140-D142) belongs to role 5. It counts as part of role 5's code, and role 5
  takes on enough remaining work to stay level with the others.

## Where things stand

The final Phase 1 build is on `main`: the leaderless shared log (D73-D76), direct bidding (D84-D95),
and the directory with publish-subscribe (D77-D83). All of Phase 2 uses directory mode.

| Phase 2 requirement | State (2026-11-17; updated 2026-11-29 after the merges into `p2-integration`, D159) |
|---|---|
| Replicated Discovery/Presence service | Built (D77-D83). Heartbeat and expiry are not tuned (D80). |
| Clients subscribe to zones; find a zone's subscribers | **Built** (D140, D141; reviewed and fixed in D145). Branch `p2-directory`. |
| A returning client reads what changed | **Built** (D142; fixed in D145). Branch `p2-directory`. |
| Leases on resources; two online claimers | Built (D78, D89, D93). |
| Direct P2P after discovery | **Built** (D100-D102): the contract, `SimLinks` and the TCP link (PR #4); the workload runs over TCP (`--p2p tcp`, D159). `PeerHost` built (D103, branch `p2-peer-host`): one address per process for claims and P2P; the workload's peers use it over TCP (D159). The no-P2P-payload counters and `rm-p2pbench` built (D104, branch `p2-peer-bench`): the servers' bytes do not grow while peers talk directly. |
| Dissemination with duplicate suppression and bounded forwarding | **Built** (student 2, D110-D115, 2026-12-01, branch `p2-gossip`): the split list with acknowledgements and one repair (`peer::gossip`), random push as the measured comparison; it replaces the workload's one-hop stand-in. |
| Offline clients: pending updates, local log, reconnection | **Built** (D120-D126, 2026-11-27). Branch `p2-offline`; `docs/offline-design.md`. Feeds the incident view (D159); its claims go to reconciliation (`LiveReconciler`, D139). |
| Visible reconciliation state; a deliberate conflict | **Built** (D130-D139, branch `p2-claims`): `Reconciling` in the log on all three servers, `rm-conflict`, `rm-ctl reconciling`, the wall; offline claims reach it through the offline client's reconnection (D139). |
| A plan that is never taken (D92) | **Built** (D150, 2026-11-28): presumed abort, decided by the log; branch `p2-integration`. |
| Phase 2 demo scenarios and measurements | `scripts/demo-phase2.sh` runs scenarios 1, 3, 4, 5 and 6 with their owners' tools (2 waits for dissemination); workload, campaign and checks (D152, D153), two local campaigns (D155). Lab PCs to do. |
| The peer's incident view | **Built** (D151): `peer::state::IncidentView`, the same in any order. |

## How the work stays independent

The handover's rule for Phase 1 was to agree on the message types first. Here that goes one step
further: everything a student needs from another is either built already, or is a small interface
with a fake that exists from day 2.

1. **The contract, on Nov 19.** One small PR with types and interfaces only, written by student 1
   and signed off by everyone:
   - `src/peer/msg.rs`: the envelope and P2P frames;
   - the `PeerLink` interface: `send(Outgoing)` hands over an envelope, and `poll(now)` returns what
     happened since (`Received`, `Delivered`, `GaveUp`). The first draft had a callback; polling
     keeps the cores free of I/O and lets the fake network control time (design log D100);
   - `IncidentStatus::Reconciling`, and the claim and reconciliation commands, added last.
2. **A fake network from day 2.** Student 1 delivers `peer::sim::SimLinks`: an in-memory
   `PeerLink` with delay, loss, duplication and disconnection, driven by virtual time. Students 2,
   3 and 4 build and test their cores on it. Nobody waits for the TCP runtime.
3. **Cores without I/O.** Each student's logic is a state machine that takes time as an argument,
   like `directory::watch` and `paxos`. It plugs into the runtime through the contract.
4. **Hand-offs are functions, with stubs.**
   - Student 3 calls student 4's `reconcile::on_reconnect(claims)`; until it exists, a stub accepts
     everything.
   - Students 2 and 3 hand every incident update they receive to student 6's
     `peer::state::IncidentView::apply(update)`; until it exists, a stub says every update is new.
   - Students 2 and 3 use student 5's `dir_subscribe` and `changes_since`, which are built. What they
     can rely on, and how to work around what is missing, is in `docs/directory-design.md`, section 9
     ("For the other roles"); `tests/directory_roles.rs` shows each role's use as a test.
5. **One file set per student.** Each student works in their own files, on their own branch, with
   their own block of design-log numbers. Merge conflicts are then rare.

| Student | Own files | Branch | Design log |
|---|---|---|---|
| 1 | `src/peer/mod.rs`, `msg.rs`, `link.rs`, `net.rs`, `sim.rs`, `host.rs`, `bench.rs`, `check.rs`, `src/bin/rm-p2pbench.rs`, `rm-p2pcheck.rs`, the lab tests (`scripts/p2-peer-lab.sh`, `tools/p2_peer_report.py`, `docs/p2-peer-lab.md`) | `p2-peer` (then `p2-peer-sim`, `p2-peer-tcp`, `p2-peer-host`, `p2-peer-bench`, `p2-peer-bench-fixes`, `p2-peer-lab`) | D100-D109 |
| 2 | `src/peer/gossip.rs`, P2P dashboard panel | `p2-gossip` | D110-D119 |
| 3 | `src/peer/pending.rs`, `src/peer/offline.rs` | `p2-offline` | D120-D129 |
| 4 | `src/peer/reconcile.rs`, the claim commands in `src/sm.rs` | `p2-claims` | D130-D139 |
| 5 | `src/directory/`, `src/node/changes.rs`, client-side faults, directory panel | `p2-directory` | D140-D149 |
| 6 | `src/peer/state.rs`, `src/node/direct.rs` (D92), `src/bin/rm-load.rs` (`--peers`), `tools/p2_*` | `p2-integration` | D150-D159 |

## What every student does: equal parts

Every role has the same five parts. The work inside each part differs; its size does not.

| Part | What it means for every student |
|---|---|
| **Code** | One feature, of about the same size. |
| **Tests** | Unit tests of the core on the fake network. One randomized test with loss, delay and restarts, checking the role's invariant. One end-to-end test on three real nodes. Mutation-check entries for each rule. |
| **Cross-testing** | Write one extra adversarial test for the *next* student's part, and review their PR. The ring is 1→2→3→4→5→6→1. Everyone then knows two parts well, and nobody tests only their own code. |
| **Measurement** | Run your own experiment on the lab PCs with student 6's campaign tooling, and make its figures. |
| **Report** | Two sections of the report (listed per role), your part of the test plan, and your own contribution section. |
| **Demo** | Present one scenario, and be able to explain the whole system. |

## The six roles

### Student 1: P2P transport and the peer runtime

Name: ______________________

- **Code:**
  - the contract (by Nov 19);
  - `SimLinks`, the fake network (by Nov 20);
  - the TCP `PeerLink`: one connection per peer pair, opened lazily and closed when idle, with
    timeouts, retry with backoff, and an `Ack` for each `Deliver`, deduplicated by envelope ID;
  - `PeerHost`: many simulated peers behind one listener, like `ClientHost`;
  - counters showing that the cloud carries no P2P payload;
  - CI that runs all tests on every merge.
- **Invariant tested:** every message is delivered at most once to the application, and it is
  delivered once both ends are reachable for long enough.
- **Cross-testing:** student 2's gossip core.
- **Measure:** P2P delivery latency (p50, p95, p99) against the cloud path; bytes on the servers
  during a P2P exchange.
- **Report:**
  1. the P2P protocol and message formats, with timeouts, retries and duplicates;
  2. the cloud's fault model and recovery, updated to the final build (from the Phase 1 report).
- **Demo:** direct P2P exchange.

### Student 2: Zone dissemination

Name: ______________________

- **Code:**
  - `src/peer/gossip.rs`:
    - a seen set of envelope IDs, bounded in size and in age;
    - a hop limit;
    - a fanout limit;
    - forwarding only to the zone's subscribers (from `dir_subscribe`, `Filter::listening`);
  - incident summaries and acknowledgements, a newer version replacing an older one;
  - the P2P panel of the dashboard.
- **Invariant tested:** messages per delivered summary stay bounded, and every reachable subscriber
  gets the summary. Test it with a storm of 1,000 peers on `SimLinks`.
- **Cross-testing:** student 3's pending store.
- **Measure:** duplicate rate, forwarding overhead and delivery ratio, against hop limit and fanout
  (a sweep).
- **Report:**
  1. bounded dissemination and the sweep;
  2. the load-balancing and election rationale, updated to direct bidding (from the Phase 1 report).
- **Demo:** zone dissemination with no broadcast storm.

### Student 3: Offline clients

Name: ______________________

- **Code:**
  - `src/peer/pending.rs`: updates held for an offline peer, with retention limits (count, bytes,
    age), dropped as obsolete when a newer version arrives or the TTL ends;
  - `src/peer/offline.rs`: the local durable log of speculative actions, written before they are
    shown;
  - reconnection, in this order:
    1. re-register;
    2. collect held updates;
    3. call `changes_since` (built) from the `upto` saved before going offline, and save the new
       `upto`; an incident no longer reported may have been collected (`docs/directory-design.md`,
       section 9);
    4. send the logged updates;
    5. hand claims to student 4 through `reconcile::on_reconnect`, stubbed until then.
- **Invariant tested:** after reconnection the client holds every non-obsolete update meant for it,
  and nothing is shown that is not on disk.
- **Cross-testing:** student 4's reconciliation rules.
- **Measure:** reconciliation delay against time offline; updates held, delivered and dropped.
- **Report:**
  1. the offline policy and retention rules;
  2. the consistency model for offline changes.
- **Demo:** an offline peer.

### Student 4: Claims, conflicts and the reconciliation state

Name: ______________________

- **Code:**
  - claims by peers on resources (extend `DirectClaim`) and on response tasks;
  - claims made offline that carry the version they saw;
  - `src/peer/reconcile.rs`: conflict detection and the resolution rule;
  - the `Reconciling` state, as conditional commands in `sm.rs`, shown by `rm-ctl` on all three
    servers.
- **Invariant tested:** an item is held by one party or is `Reconciling`, never silently by two.
  Use a randomized test in the style of `claims_never_give_one_item_to_two_requests`.
- **Cross-testing:** student 5's subscriptions under client-link faults.
- **Measure:** number and type of conflicts; time in `Reconciling` against lease length.
- **Report:**
  1. the consistency model for resources, leases and claims;
  2. the conflict policy and its limits.
- **Demo:** a conflicting claim.

### Student 5: Discovery, presence and the cloud side

Name: ______________________

- **Code, already built (D140-D145, branch `p2-directory`):**
  - client subscriptions on all three servers, with the merged view (`directory/watch.rs`);
  - subscribed zones and `Query::Listening`, and checkpoint version 2;
  - the "changes since" read (`node/changes.rs`);
  - **client-side fault injection** (D144): `Client::set_cut`, `ClientHost::disconnect/reconnect`,
    `sim6.sh link` (namespaces `u1`-`u3`) and `ssh-cluster.sh link` (not yet run on the lab PCs);
  - **visibility** (D144): the directory panel of the dashboard, `rm-ctl dir subs|watch` and `changes`;
  - the review's twelve fixes (D145);
  - the tests: 38 unit, 10 end to end in `tests/directory.rs`, 5 in `tests/directory_roles.rs` (one
    per other role), and 39 mutation-check entries (`--group p2-directory`).
- **Code, still to do:** six API additions proposed for the team to decide (`docs/student5-work.md`,
  section 8); none is needed by the others to start.
- **Invariant tested:**
  - the subscription view equals the servers' copies after any interleaving (done);
  - under client-link loss, no online client is expired while its heartbeats keep getting through
    (the tuning test).
- **Cross-testing:** student 6's D92 fallback and incident view.
- **Measure:**
  - discovery query latency and presence convergence on the lab PCs;
  - push latency and server cost at thousands of subscribers (measured on the emulated machines in
    D144; the lab PCs remain);
  - heartbeat and expiry tuning under client-link loss (D80);
  - the option A/B comparison (D94), for the team to decide.
- **Report:**
  1. the discovery and presence design: subscriptions, subscribed zones, "changes since";
  2. the consistency model for presence, with the heartbeat and expiry results: delayed heartbeats,
     expired and duplicate registrations, server failure, reconstruction and zone moves.
- **Demo:** peer discovery.

### Student 6: Workload, campaign and integration

Name: ______________________

- **Code (logic):**
  - **D92, presumed abort (D143)** in the direct-bidding flow (`src/node/direct.rs`): a plan the
    client never takes has its claims released after a timeout, and the request waits for the
    client's retry with the same request ID, which starts a new plan. Choose the timeout and where it
    runs, and check that a late `Take` after the release is handled safely. For `changes_since` to
    show the release, it must be a command in the log about the request, accepted by the state
    machine, and listed in `Node::on_apply` (`traced_request`; D145).
  - **The peer's incident view** (`src/peer/state.rs`, no I/O): the client-side copy of the
    incidents it knows. It merges updates from three sources: plans and `changes_since` from the
    cloud, summaries from peers, and updates held for it. Its rules:
    - a higher incident version wins, and an equal one is a duplicate;
    - it tracks who acknowledged each incident;
    - it labels speculative entries until the cloud confirms them;
    - it drops expired incidents.
- **Code (tooling):**
  - on day 1, merge `ipc-rpc-tests` into `main`;
  - `rm-load --peers N`, the Phase 2 workload mix, driving peers and their incident views:
    - register;
    - subscribe;
    - report incidents;
    - claim;
    - go offline and come back;
    - move zones.
    It is written against the contract and run with `SimLinks` until the runtime is ready.
  - `tools/p2_campaign.sh`, with a check of each run against its raw data, and the list of metrics
    in `runs.csv`.
  - `scripts/demo-phase2.sh` as a frame; each student writes their own scenario in it.
- **Invariant tested:**
  - the incident view is the same whatever order its updates arrive in, and from whichever source
    (randomized);
  - a plan that is never taken frees its resources within the timeout plus one lease.
- **Cross-testing:** student 1's TCP runtime under the workload.
- **Measure:** scale and stress with every new part on; that Phase 1 latency, failover and recovery
  do not get worse with Phase 2 traffic.
- **Report:**
  1. in-flight requests and D92, and the client's incident view (how a peer combines what the cloud,
     its peers and its held updates tell it);
  2. the architecture and process model, and the experimental method and raw data.
- **Demo:** scale and stress, including a client that crashes before `Take` (D92).

The decisions changed during the project (Raft to the shared log, the log in the path to direct
bidding, and those of Phase 2) are collected by everyone: each student writes the changes in their
own area.

The report is assembled by **everyone**, not by student 6 alone. Each student puts their sections in
`docs/report/` by Dec 2; on Dec 3 each student proof-reads the sections of the next student in the
ring.

## Is it fair? The load per role

Each mark is about one unit of work, estimated before the work is done. Role 5 counts its built code.

| Role | Code | Tests | Measurement | Report | Demo | Waits on |
|---|---|---|---|---|---|---|
| 1. Transport | ●●● | ●● | ●● | ●● | ● | nobody (writes the contract) |
| 2. Dissemination | ●●● | ●●● (storm) | ●● (sweep) | ●● | ● | the contract and `SimLinks` (day 2) |
| 3. Offline | ●●● | ●● | ●● | ●● | ● | `SimLinks` (day 2); a stub for 4 |
| 4. Claims | ●●● | ●●● (randomized) | ●● | ●● | ● | nobody (a stub for 3) |
| 5. Discovery | ●●● (about half built) | ●● (most built) | ●●● | ●● | ● | nobody |
| 6. Incident view, D92, workload | ●●● (two pieces of logic plus the workload) | ●●● (randomized) | ●● | ●● | ● | the contract; uses `SimLinks` until the runtime is ready |

## Milestones

| Date | Milestone |
|---|---|
| Wed Nov 18 | `ipc-rpc-tests` merged; `p2-directory` merged; branches created |
| Thu Nov 19 | Contract merged; each student's first design-log entry (problem, options, proposal) |
| Fri Nov 20 | `SimLinks` merged |
| Mon Nov 23 | Each core merged with its unit and randomized tests on `SimLinks` |
| Sun Nov 29 | TCP runtime in; every part end to end with its `tests/*.rs`; demo scenarios drafted |
| Wed Dec 2 | Freeze; report sections in `docs/report/`; campaign on the lab PCs (Dec 1-3) |
| Thu Dec 3 - Fri Dec 4 | Ring proof-reading; figures; two demo rehearsals |
| Sat Dec 5, 8 PM | Submit; tag `phase2-final` |

There is a 30-minute walkthrough every Monday and Thursday.

## Rules for everyone

- **Variants last.** New enum variants go last.
- **The invariants:**
  - no I/O in a core;
  - no file I/O in the event loop;
  - no clock, randomness or floats in the state machine;
  - nothing revealed before it is on disk;
  - every replicated command is conditional.
- **Tests on both sides.** Run `cargo test --release` on Windows and on Linux before merging. One
  command each: `scripts/test-all.sh` on Linux (by level, `--list` for the steps),
  `scripts\test-all.ps1` on Windows, and `scripts/lab-all.sh` for the lab PCs from a laptop.
- **No names in tracked files.** No names or student IDs go in tracked files; names go only in the
  report.
- **Honest contribution sections.** Each contribution section states what that student actually
  wrote and ran, and must agree with the commit history.
