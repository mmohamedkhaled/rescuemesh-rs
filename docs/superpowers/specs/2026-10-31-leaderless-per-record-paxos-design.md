Not chosen; see D73. Kept as an alternative that was considered.

# Replacing Raft with per-record Paxos

Date: 2026-10-31. Status: proposal, waiting for the team's approval.
Phase 1 deadline: Wednesday, November 4, 8 PM.

This document says what changes, and how, if the three cloud servers stop using Raft (one elected
coordinator) and use per-record Paxos instead (no leader at all). It is written for the team, who
know the current code. Section 15 lists the choices made by the author of this document rather than by
the team or the professor, so they can be checked.

---

## 1. Why

The professor does not want a coordinator. On 2026-10-31 the team confirmed this means no leader of
any kind among the three cloud servers, including a leader that only orders updates. Raft is built
around such a leader, so it has to go.

His example was a shared database where the servers find the correct, latest state. A single
database machine would be a leader in disguise (if it fails, everything stops), so the "shared
database" is kept on all three servers instead: every server holds a copy, any server may change a
record, and a change is final once 2 of the 3 servers have accepted it.

## 2. Goals, non-goals, anti-goals

**Goals**
- No leader for ordering, housekeeping, reads or failure handling. Every server has the same role.
- Keep every guarantee the system has today:
  - one worker per attempt, and one accepted completion per request (D15);
  - a resource is held by at most one plan at a time;
  - retried or duplicated messages are harmless (every change is conditional);
  - the system keeps working while one server is silent for up to 20 s;
  - a returning server takes no work until it has caught up (D11);
  - nothing that was final is lost when a server crashes and restarts.
- Keep the six demo scenarios working (normal operation, load imbalance, server failure, server
  recovery, peer discovery, scale/stress).
- Keep everything above the agreement layer: the client protocol and middleware (`src/client.rs`),
  worker election by bidding (`src/select.rs`, `src/loadmon.rs`), the planner (`src/planner.rs`) and
  the workloads in `rm-load`.

**Non-goals**
- Changing how the worker is elected. Bidding stays exactly as it is.
- Changing the set of servers. There are still three fixed servers, and progress needs two.
- Protection against servers that lie (Byzantine faults). The failure model stays: servers crash or
  go silent, messages are lost, repeated or delayed.
- The peer-discovery directory. It has its own design, does not use Paxos, and can be built in
  parallel (only the owner of an entry ever changes it, so no agreement is needed).
- The one-round-trip shortcut that skips step 1 for repeated changes by the same server. Later, if
  there is time.

**Anti-goals** (failures even if the system runs)
- A leader in disguise: one fixed server, or a "preferred server", through which all changes go.
- A decision that one server makes alone and the others must trust.
- A returning server taking work before it has caught up.
- A final change lost after a crash.

## 3. Constraints

- Four days. The design favours what can be built and tested by Wednesday over what is fastest.
- Same language and libraries: Rust, tokio, bincode, the existing transport (`src/net.rs`) and the
  disk-writer thread pattern from D9.
- Three servers, majority of two.
- The Raft version is kept: tag the current `main` as `raft-final` before starting, and do the work
  on a branch named `leaderless`. The report needs the old version to explain the change, and the
  team may need it as a fallback (section 14).

---

## 4. The idea in one page

Today there is one replicated state machine (`src/sm.rs`). The coordinator puts every command into
one log, and every server applies the log in the same order.

After the change there is no log shared by all servers. The state is split into **records**: one per
request, one per resource, plus a membership record and a configuration record. Each record is
agreed on separately. Two changes to different records never wait for each other.

To change a record, a server runs two steps with the others:

1. **Reserve** (Paxos *prepare*). The server picks a ticket number higher than any it has seen for
   this record and asks the others to promise to ignore lower tickets. Each one answers with the
   latest value it has accepted for the record.
2. **Write** (Paxos *accept*). With 2 promises, the server takes the newest value among the
   answers, applies its change rule (the same conditions `sm.rs` checks today, such as "only if
   unassigned"), and asks the others to accept the new value under its ticket.

With 2 acceptances the new value is **final**. The server then tells all servers the final value.

Why two servers changing the same record cannot both win: any 2 servers out of 3 share at least one
server. That shared server has seen the first change, so it passes it on (step 1) or refuses the
lower ticket (step 2).

Each server plays all three Paxos roles: it proposes changes, votes on other servers' changes
(acceptor) and learns final values (learner).

---

## 5. Records

| Record (key) | Contents | Changed by (today's command) |
|---|---|---|
| `request:<RequestId>` | incident spec, attempt, worker, assigned time, the plan once done | `Assign`, `Reassign`, `Complete` |
| `resource:<ResourceId>` | spec, version, lease (request, attempt), expiry | `OfferResource` (creates it), new `Claim` and `Release`, `ExpireLeases` (now one resource at a time) |
| `membership` | the set of eligible servers, the pending agreed fault | `MarkIneligible`, `MarkEligible`, `FaultInject` |
| `config` | `SharedConfig` | `SetConfig` |

Every record carries a **version** that goes up by one on each final change. Versions decide which
copy is newer during catch-up (section 9).

`membership` is one record on purpose: `FaultInject` needs "every server eligible and no fault
pending", and `MarkEligible` clears the fault of its victim. Keeping both in one record keeps those
rules single-record. It changes rarely, so it is not a bottleneck.

**What disappears from the agreed state**
- `Noop`: only needed by a new Raft coordinator.
- `Gc`: each server removes old records on its own (section 8).
- `next_resource`: a single counter every offer would fight over. A resource's ID is derived from
  the request ID of the offer instead, so offering the same resource twice is the same record.
  Duplicate detection for offers (`offers` today) comes from the resource record itself.
- `applied`, `stats`, `open`, `zone_load`, `hazard`: these become local data, computed by each
  server from the final records it knows. The planner already plans against a local view
  (`planner::WorldView`), and a plan's validity is checked by the resource versions, not by these
  numbers.

**Rules that read other records.** `Assign` and `Reassign` check the bids against the set of
eligible servers and the configuration version (`select::validate`). The proposer checks them
against its own latest copy of `membership` and `config`. That copy can be slightly out of date. The
two cases that can follow are both handled:
- an assignment to a server that was just marked ineligible: a regular sweep moves such work
  (section 8);
- a configuration version that has just changed: the assignment is rejected and the request is
  bid for again, as today.

---

## 6. The agreement protocol (per record)

The style is known as CASPaxos: single-decree Paxos used as a replicated compare-and-set register,
one per key.

**Tickets.** A ticket is `(number, server id)`, so no two servers ever use the same ticket. A higher
number wins. A server remembers, per record, the highest ticket it has seen, and always picks a
higher one.

**Messages** (a new `PeerMsg::Paxos(PaxosMsg)` replaces `PeerMsg::Raft`):

| Message | From → to | Meaning |
|---|---|---|
| `Prepare { key, ticket }` | proposer → all | "Promise to ignore tickets below mine; tell me your latest accepted value." |
| `Promise { key, ticket, accepted }` | acceptor → proposer | The promise, with the acceptor's latest accepted `(ticket, value)`, if any. |
| `Accept { key, ticket, value }` | proposer → all | "Accept this value under my ticket." |
| `Accepted { key, ticket }` | acceptor → proposer | Accepted. |
| `Reject { key, highest }` | acceptor → proposer | Refused; the highest ticket the acceptor has seen. |
| `Final { key, version, value }` | proposer → all | The value is final. |

**Acceptor rules.**
- On `Prepare`: if the ticket is higher than any it has promised for the key, it saves the promise to
  disk, then answers `Promise`. Otherwise it answers `Reject`.
- On `Accept`: if the ticket is at least the highest it has promised, it saves the value to disk,
  then answers `Accepted`. Otherwise it answers `Reject`.

Answers are sent only after the disk write, the same rule as D9 ("never tell another server
something is stored before it is on disk").

**Proposer rules.**
1. Send `Prepare` to all three servers (including itself) and wait for 2 promises.
2. Take the accepted value with the highest ticket among the answers (or "no record yet") as the
   current value. Run the change rule on it. The change rule returns the new value and an outcome
   (`Ok`, `Duplicate`, `Stale`, `Conflict`, `Rejected`, as today).
3. Send `Accept` with the new value, even when the rule changed nothing; in that case it writes back
   the same value. This makes sure the outcome is based on a final value, not on a value only one
   server had seen.
4. With 2 `Accepted`, send `Final` to all servers and report the outcome to whoever asked for the
   change.
5. On `Reject`, or without enough answers within a timeout, wait a random 5–50 ms and start again
   from step 1 with a higher ticket. Give up after the same limit as today (`CMD_MAX_TRIES`).

A server runs at most one change at a time per record. Further local changes to the same record wait
in a queue, so a server never competes with itself.

**Event-loop priority.** Paxos messages are handled first, as Raft messages are today
(`is_urgent` in `src/node.rs`), so a busy server does not hold up agreement.

**Disk.** The acceptor's promises and accepted values go through the existing writer thread
(`WalStorage` in `src/raft/storage.rs`), which already batches many writes into one sync and reports
when they are durable. The entries stored change: per-record promises and accepted values, plus the
final values the server has learned. Every so often (the `--snapshot-every` setting) the server
writes its whole table as a snapshot and truncates the file. This is a local file, not a log shared
between servers.

---

## 7. Completing a plan (changes to several records)

Today `Complete` is one log entry: it checks the request's attempt and every resource in the plan,
then leases them all at once. With per-record agreement, one change can only touch one record, so a
completion becomes several steps:

1. The worker plans as today, against its local copy of the resources.
2. **Claim.** It claims every resource in the plan **at the same time**, one change per resource:
   "if the version is the one my plan saw and there is no lease, set the lease to (my request, my
   attempt) and increase the version."
3. **Complete.** If every claim succeeded, it changes the request record: "if my attempt is still the
   current one and the request has no plan yet, store my plan."
4. **On a failed claim** (`Conflict`): it releases the claims it did get ("if the lease is mine,
   remove it") and plans again. This is the existing `on_conflict` path with its retry limit
   (`MAX_CONFLICT_RETRIES`).
5. **On a failed completion** (`Stale` or `Duplicate`): it releases its claims.
6. **If the worker dies halfway**, its claims run out like any lease (section 8).

The lease taken in step 2 is the plan's lease. It runs for `lease_ms`, measured by each server on its
own clock from when it saw the lease, as today (D25, D44).

**Safety rule for step 3.** The worker does step 3 only if less than `lease_ms` minus a margin has
passed on its own clock since it started step 2. Otherwise it releases and plans again. Every other
server starts timing the lease when it hears of it, which is never before the worker made the claim,
so no other server can expire the lease before the worker's deadline. This assumes clocks run at
about the same rate, the same assumption the system already makes for leases.

**Why claims need no fixed order.** Nobody waits for a resource held by someone else: a claim on a
held resource fails at once. Without waiting there is no deadlock, so the claims can all be sent at
the same time.

---

## 8. The coordinator's jobs, shared by all servers

Today `leader_duties` (`src/node.rs`) runs only on the coordinator. Each job moves as follows.

| Job | Today | After |
|---|---|---|
| **Failure detection** | The coordinator suspects a server that has not acknowledged its 50 ms heartbeats for `suspect_ms` (400 ms) | Every server sends a small `Alive` message to the others every 50 ms (pings are every 500 ms today, too slow for this). A server that hears nothing from another for `suspect_ms` proposes `MarkIneligible` for it on `membership`. Both other servers may propose it, which is harmless. A wrongly suspected server asks to be let back in, as today |
| **Work held by an ineligible server** | Rounds started when `MarkIneligible` is applied | Same, plus a sweep every second on every server: open work held by an ineligible server goes out for bids again. The sweep catches assignments that became final after the server was marked |
| **Overdue work** (`work_timeout_ms`) | The coordinator notices, then bids or sends `CallForBids` | Every eligible server times each assignment on its own clock. When work is overdue, it starts a bid round for the next attempt, leaving out the stuck worker, exactly as for a new request. The `Reassign` change on the request record makes sure only one new worker wins. `CallForBids` is no longer needed |
| **Lease expiry** | The coordinator proposes `ExpireLeases` | The server whose plan holds the lease expires it after `lease_ms`. Any other server does it after twice `lease_ms` (the worker may be dead). The change is "only if the version is unchanged", so a repeat is harmless |
| **Cleanup** (`Gc`) | An agreed command every 5 s | Each server removes, on its own, final records older than `retain_ms` (completed requests, expired incidents and resources), and its Paxos data for them. No agreement is needed. Same retention rule and same limit as today: a duplicate arriving after `retain_ms` is not recognised |
| **Fault injection** | The coordinator picks a victim and a duration | Every server runs the fault timer, offset by its server ID so they do not all fire at once. When it fires, the server proposes `FaultInject` on `membership` with the existing condition (no fault pending, every server eligible). The first one wins and the others get `Rejected` |
| **Shared configuration** | `rm-ctl config` → coordinator | `rm-ctl config` → any server, which proposes the change on `config` |
| **Status query** (`GetStatus`) | The coordinator answers with a Raft read index | An authoritative read: a Paxos change on the request record that changes nothing (section 6, step 3). So that the three servers do not all do it for one query, each waits a delay set by its rank for that request (rank from a hash of the request ID): rank 0 at once, rank 1 after 100 ms, rank 2 after 200 ms. A server skips the read if the answer has already reached it. The ranking changes from request to request, so no server is special |
| **Resource offer** | The coordinator orders `OfferResource` | Same ranking as the status query. Creating the resource is "only if it does not exist yet", so a second attempt is a harmless `Duplicate` |

---

## 9. Recovery: how a returning server catches up

This replaces "replay the coordinator's log, then wait until applied ≥ the coordinator's commit
index" (`check_ready` in `src/node.rs`).

**Change counter.** Each server numbers the final values it learns, 1, 2, 3 and so on (its own
counter, not shared). For every record it remembers the counter value of its last change.

**Steps**
1. A returning server (after silence or a restart) starts in **catching-up** mode. It votes in Paxos
   at once, which is safe even with old data (any 2 servers include one that stayed up), but it does
   not bid, plan or answer status queries.
2. It asks each other server: "send me every record that changed after your change #X". X is the
   last counter value it received from that server. A server restarting with nothing saved uses
   X = 0, meaning everything.
3. Each server answers with a **bookmark** ("I am at change #18,402") and the records, newest version
   only, in batches of 512, at most 2 batches beyond what has been acknowledged (the pacing that
   D31–D34 introduced after sending everything at once overloaded the servers).
4. Meanwhile the returning server receives new `Final` messages live, like any server.
5. Values a server accepted but never saw become final (because the proposer crashed at the wrong
   moment) are sent separately, marked "unresolved". The returning server finishes each one with a
   read (a change that changes nothing) before counting itself as current.
6. Once it has everything up to the bookmark of every server it can reach (at least one, since it
   plus one other is a majority), it is **current**. Older changes came through the batches and newer
   ones arrived live, so nothing is missing.
7. It then proposes `MarkEligible` for itself on `membership`, and bids again once that is final.
   This is the existing rule (D11): prove you are current before you take work.

**The same exchange runs in the background** every 2 s between all servers. When nothing is missing
it costs one small message. It repairs `Final` messages that were lost.

**A server that lost its disk** (wiped data directory, or `--no-fsync` plus an operating-system
crash) does not answer `Prepare` or `Accept` until it has caught up and then waited a safety period
of 2 s, so that it cannot go back on a promise it no longer remembers. When all three servers start
with no data (a new cluster), they vote at once.

**What a returning server does not do while catching up:** react to old values as if they were new.
Today the `live` flag (`boot_floor`) stops a replayed `FaultInject` from silencing the server again
or a replayed assignment from starting work twice. The same role is played by "learned during catch-up".
Work assigned to the returning server is picked up once it is current, as `check_ready` does today.

**What the demo shows:** `rm-ctl status` shows the server as "catching up, N behind", then
"current", then "eligible". The consistency check (section 11) then shows the same fingerprint on all
three servers.

---

## 10. What a server does when it learns a final value

This replaces `on_apply` in `src/node.rs`. The reactions stay the same; only their trigger changes
from "a log entry was applied" to "a record's final value changed".

- A request is assigned or reassigned to this server, and the server is current: queue the job.
- A request has its plan: reply to the client if this server holds its waiting connection, and drop
  the request's bid rounds and jobs.
- A resource was created: reply `ResourceOffered` to a waiting client.
- `membership` marks a server ineligible: put its open work out for bids.
- `membership` names this server as the victim of a fault: go silent, as today, only for a fault
  learned live.
- `config` changed: use the new settings.

The event names written to `events.jsonl` stay the same where the meaning is the same (`assigned`,
`reassigned`, `ineligible`, `eligible`, `fault_agreed`, `recovered`, and so on), so the analysis
scripts keep working. Raft-only events (`became_leader`, elections) are dropped. New events:
`catchup_start`, `catchup_done`, `paxos_retry`.

---

## 11. Consistency check

Today `rm-ctl check` compares one state hash per server at the same log position
(`src/bin/rm-ctl.rs`, lines 128–142). There is no shared log position any more.

- **Fingerprint:** a hash over every final record's key, version and value. Local data (counters,
  derived tables) is left out.
- **`rm-ctl check`:** after the load stops, poll until all reachable servers report the same
  fingerprint, or give up after 5 s and list the records that differ.
- Records removed by cleanup at slightly different moments on different servers would show as
  differences. The check leaves out records within a few seconds of their removal age.

---

## 12. Changes, file by file

| Where | Change |
|---|---|
| `src/raft/` | Replaced by `src/paxos/`: `mod.rs` (the protocol core, a pure state machine with an output buffer, like `Raft` today, so it can be tested with a simulated network), `storage.rs` (adapted from `raft/storage.rs`) and `tests.rs` |
| `src/sm.rs` | The change rules, one set per record type, taken from the current conditional commands; the local view used by the planner; the fingerprint |
| `src/node.rs` | `submit`, `dispatch` and `retry_pending` become per-record proposals. `on_apply` becomes the reactions of section 10. `leader_duties` becomes the shared jobs of section 8. `check_ready` becomes the catch-up of section 9. The `read_index` path becomes the Paxos read. Completion becomes claim, then complete (section 7). `Alive` messages are added |
| `src/types.rs` | `PeerMsg::Paxos` replaces `PeerMsg::Raft`. `PeerMsg::Forward` is removed (there is no coordinator to forward to). `CmdKind` loses `Noop` and `Gc` and gains `Claim` and `Release`. `NodeStatus` loses role, term and leader, and gains the change counter, "records behind", Paxos retries and the fingerprint |
| `src/net.rs` | Message classes for the new messages |
| `src/bin/rm-node.rs` | Remove `--election-min`, `--election-max`, `--heartbeat`, `--no-pre-vote` and `--no-check-quorum`. `--snapshot-every` now sets how often the local file is compacted |
| `src/bin/rm-ctl.rs` | Remove `transfer`. Status columns without role and leader. The new `check` |
| `src/bin/rm-load.rs` | Remove `--transfer-at` and `--silence-node leader`; keep `--silence-node N` and `worker`. Replace `leader_changes` and `coordinator_gap_ms` with `paxos_retries`, messages per request and `catchup_ms` |
| `src/bin/rm-audit-log.rs` | It reads the retained Raft log. Rewrite it for the new local file, or drop it |
| `src/bin/rm-dashboard-bridge.rs`, `dashboard/` | Remove leader and coordinator fields so the dashboard keeps working. No new dashboard features |
| `examples/` | `raft_in_memory.rs` becomes `paxos_in_memory.rs`. `failover.rs` silences the elected worker instead of the coordinator. `election_baselines.rs` and `src/baseline.rs` stay, as the record of the leader elections considered and why no leader was chosen in the end |
| `tests/cluster.rs` | The 24 end-to-end tests: remove leader assumptions; add the tests of section 13 |
| `scripts/demo.sh` | Step 3 silences the elected worker (`--silence-node worker`). Step 4 shows catching up, current, eligible, then the check |
| `tools/` | `mutation_check.py`, `study.sh`, `study_summ.py` and `overview/` lose the leader-only fields and studies |
| `docs/` | A new design-log entry: Raft replaced by per-record Paxos, why (the professor's requirement), the alternatives considered (keeping Raft, EPaxos, Mencius) and the costs. This is the "changes in decisions and why" the professor asked for. README, `phase1-status.md`, `known-issues.md`, `verification.md`, `HANDOVER.md` and `phase1-remaining-work.md` updated to match |

---

## 13. Testing

**Protocol core, with a simulated network and clock** (like `src/raft/tests.rs`, run over many random
seeds):
- One proposer: the value becomes final on all three servers.
- Two proposers on the same record at the same time: exactly one value becomes final per version.
- Lost, repeated and reordered messages: never two different final values for the same record and
  version.
- A server crashes and loses everything not yet synced: no final value is lost.
- The proposer crashes between the write step and `Final`: the value is finished by the next server
  that touches the record, or by catch-up.
- A server that lost its disk does not vote before it has caught up and waited.
- Catch-up: one server misses 1,000 changes, returns, and ends with the same fingerprint, including
  while new changes keep arriving.

**Change rules** (the current `sm.rs` tests, moved to the per-record rules):
- `Assign` only if unassigned and the bids are valid.
- `Reassign` only for the current attempt.
- `Complete` only for the current attempt and only once.
- Lease expiry only if the version is unchanged.
- `FaultInject` only with no fault pending and every server eligible.
- `SetConfig` only for a newer, usable configuration.

**Completing a plan:**
- Two plans claim the same resource: exactly one completes, and the other releases and plans again.
- A worker dies after claiming: its leases run out and the resources are free again.
- A replaced worker finishes late: its completion is `Stale` and its claims are released.
- The deadline rule: a completion attempted too late is not sent.

**Full system** (`tests/cluster.rs`, three real servers on one machine):
- The existing tests without leader assumptions.
- Silence any one of the three servers under load: every request is answered once.
- Recovery: the returning server is current before it is eligible, and the check passes.
- Agreed faults: one at a time, never two servers silent together.

**Mutation check:** point `tools/mutation_check.py` at the new critical lines (ticket comparison,
"save before answering", the claim condition, the readiness rule), so the tests are shown to catch
those mistakes.

---

## 14. Measurements, schedule and fallback

**Measurements to redo on the new design** (30 runs per configuration where time allows, on the real
machines if possible):
- normal load, imbalance, failure, recovery and scale;
- new: Paxos retries (collisions), messages per request, catch-up time, latency and throughput.

**What to expect, to be confirmed by measurement:**
- Higher latency. Each change takes two round trips and two disk syncs, and a request now needs
  about three changes in a row (assign, claims, complete) where Raft needed two log entries.
- Possibly better throughput scaling. Today the coordinator's event loop orders every command and is
  the ceiling (`known-issues.md`, section 3). After the change, the work of agreeing is spread over
  all three servers.

**Studies that no longer apply:** election timeouts, leadership transfer, pre-vote and cold starts.
The report presents them as results of the earlier Raft design. **Still valid:** bucket width, cost
weights, lossy links, growth (growth to be re-run if time allows).

**Schedule**

| Day | Work |
|---|---|
| Sat Oct 31 | Tag `raft-final`, branch `leaderless`. Paxos core and its simulated-network tests. Change rules moved from `sm.rs`, with tests |
| Sun Nov 1 | `node.rs`: proposals, reactions, shared jobs, claims, catch-up, disk. The end-to-end tests pass on one machine |
| Mon Nov 2 | Tools, demo script, dashboard fields. The six scenarios on the real machines. Core measurements |
| Tue Nov 3 | Remaining measurements. Design log, docs and report sections. Demo rehearsal |
| Wed Nov 4 | Spare time. Submit by 8 PM |

**Checkpoint and fallback.** If on Monday, November 2, at noon the server-failure and server-recovery
scenarios do not pass on the new design, the team chooses between:
- demonstrating the Raft version and presenting the Paxos work as in progress; or
- asking the professor for more time.

This is the team's decision.

The discovery directory is built in parallel. It touches `src/node.rs` only through a small hook, to
keep merges with this work simple.

**Main risks**
- **Time:** this is the largest risk.
- **Subtle protocol bugs:** reduced by simulation over many seeds, crash and disk-loss tests, and
  the mutation check.
- **Collisions under heavy load** on popular resources: retries and latency spikes, softened by the
  random wait before retrying.
- **The clock-rate assumption** in the lease deadline (section 7), which the system already makes
  today.

---

## 15. Who decided what

**Decided by the professor and the team**
- No leader of any kind among the three servers.
- Per-record Paxos instead of Raft.
- Everything above the agreement layer stays (bidding, planner, client middleware).

**Calls made in this document** (check them)
- Claims sent all at once and failing instead of waiting (section 7), instead of one by one in ID
  order.
- The claim is the plan's lease, plus the deadline rule for completing.
- Eligibility and the pending fault in one `membership` record.
- Status queries and resource offers handled by a per-request ranking of servers with delays.
- `Alive` messages every 50 ms for failure detection.
- Cleanup done by each server on its own, without agreement.
- Overdue work bid for by all eligible servers; `CallForBids` dropped.
- Catch-up with per-server change counters, bookmarks and a background exchange every 2 s.
- The 2 s safety wait for a server that lost its disk.
- Bully and ring baselines kept as a historical comparison.
- The dashboard only adjusted to keep working, with no new features.

**Left to the builder**
- Exact message layouts and timer values (retry wait, timeouts, compaction interval).
- How the resource ID is derived from the request ID.
- How to split the code across files.
- Whether to add the one-round-trip shortcut if time allows.
