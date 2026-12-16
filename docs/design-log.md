# RescueMesh design log

A running record of design decisions: what was chosen, what else was considered, and why.
Decisions that were later changed are kept, with the reason for the change. Add new entries at the
bottom of the relevant section, with a date and your name.

Numbers in sections 1-6 come from the first development laptop running all three peers and the
load generator (8 cores, NVMe SSD). From section 7 on they come from the emulated six machines on
the second machine (WSL2, 20 cores, another job using 6-8 of them). They explain a decision; the
report must use the full campaign, and real machines where available.

Entries are kept as written. Where a later entry closes something an earlier one left open, the
earlier one says so in a line starting "Closed" or "Answered".

| Sections | Entries | Topic |
|---|---|---|
| 1-5 | D1-D22 | The original design: architecture, both elections, state, transport |
| 3 (added later) | D23-D26 | First audit: vote durability, lost entries, fault timing, frame size |
| 7 | D27-D30 | Emulated machines: network emulation faults, encoding off the loop, priority |
| 8 | D31-D36 | Rejoin fix (paced catch-up), promised work in bids, input checks |
| 9 | D37-D41 | Audit of the measurement code and of the tests |
| 10 | D42-D46 | Parameter studies, clock independence, client layout |
| 11 | D47-D52 | Third audit: two Raft safety gaps, overdue work, tests, examples |
| 12 | D53-D58 | Gaps against the survey: configuration check, leadership transfer, Bully and ring baselines, new measurements; a machine crash |
| 13 | D59-D62 | The rest of the survey's plan: lossy links, CPU/memory/queue sampling, failover measure, cold starts; what was judged not worth doing |
| 14 | D63-D68 | The final campaign read; default weights; experiments repeated on a quiet machine; election timeout; six-machine tooling; a local dashboard |
| 15 | D69 | Open Phase 1 items closed without real machines: a test for D50, a measurement fix, real CPU load, election overhead |
| 16 | D70-D72 | Local dashboard audit, measurement fixes, and the pre-vote ballot deadline correction |
| 17 | D73-D76 | Raft replaced by a leaderless shared log (branch `shared-log`; Raft kept at tag `raft-final`): the decision, what changed around it, two bugs found, first measurements |
| 18 | D77-D83 | The publish-subscribe directory and resource-decided claims (branch `pubsub-middleware`): a full copy on each server kept in step without the log, claims decided by the resource, directory mode |
| 5 (added later) | D99 | TCP rather than UDP, recorded after the fact |

---

## 1. Architecture

### D1. Two elections, kept separate (2026-10-11)
**Decision.** Electing the worker for a request (N1) and electing the coordinator (N2) are different
mechanisms. The coordinator orders commands; it does not automatically do the work.
**Alternatives.** (a) One Bully-style leader that also does all the work: no load balancing.
(b) Elect a Raft leader per request: an election costs a timeout, far too slow per request.
**Why.** This is the conclusion of the Phase 0 survey. N1 is frequent and must be cheap and
load-aware; N2 is rare and must be safe under false suspicion.

### D2. One event loop per node owns all protocol state (2026-10-11)
**Decision.** A single async task handles every message and timer. Network I/O runs in separate
tasks and plans are computed on a pool of OS threads; both talk to the loop over channels.
**Alternatives.** Shared state behind locks with one task per connection.
**Why.** Raft, bidding and the state machine interact on almost every message. With one owner
there are no lock orderings to get wrong and every state transition is atomic with respect to the
others. The cost is that the loop must never block (see D9).

### D3. The Raft core does no I/O (2026-10-11)
**Decision.** `Raft` is a plain state machine: input is ticks and messages, output is a list of
messages to send and entries to apply. Storage is a trait.
**Why.** It lets the whole protocol run under a simulated network with virtual time, where we can
inject loss, delay, silence, restarts and power loss reproducibly from a seed. Those tests found
problems that would have been very hard to reproduce on real machines.

---

## 2. Worker election (N1)

### D4. Only the peer that believes it won proposes the assignment (2026-10-11)
**Decision.** Peers exchange bids all-to-all (six sends). Each computes the winner locally. Only
the local winner proposes `AssignIfUnassigned`, with the bid set attached.
**Alternatives.** (a) Every peer proposes its view: three log entries per request, two wasted.
(b) Only the coordinator collects bids and proposes: two fewer sends, but the coordinator becomes
part of every election and the mechanism no longer matches "the peers elect".
**Why.** One log entry per request in the normal case, and the outcome is still decided by the
log: replicas re-validate the evidence, and if two peers disagree about the winner because they
saw different bids, the first valid proposal to commit wins.
**Limitation.** If no peer believes it won (different bid sets), nothing is proposed and the round
is repeated after `assign-timeout` (250 ms). The `bid_retries` counter measures how often.

### D5. Bucketed tie rule instead of a tolerance (2026-10-11)
**Decision.** Winner = minimum of `(floor(cost / bucket), nonce, node id)`.
**Why.** "Equal if within 0.05" is not transitive, so the result could depend on comparison order.
Buckets give a total order. The random nonce spreads work among peers in the same bucket; without
it the lowest ID would always win ties and the policy would degrade towards static.

### D6. Costs are integers (2026-10-11)
**Decision.** Costs are millionths in a `u32`; weights are per-mille.
**Why.** The state machine re-computes the winner on every replica. Floating-point results can
differ between machines or compiler settings; integers cannot.

### D7. Baselines exchange no bids (2026-10-11)
**Decision.** Static-ID and uniform-random policies compute the winner from replicated state
(the eligible set and a hash of the request) with no messages.
**Why.** That is their real advantage, and the comparison with metric bidding should charge the
bid exchange to the policy that needs it. All three use the same agreement layer underneath.

### D8. Cost weights and queue limit — changed (2026-10-11)
**First version.** Weights queue/CPU/delay/service/I-O/reliability = 350/250/50/200/50/100,
queue normalized against 64.
**Problem measured.** With one peer made slow (60 ms extra per plan) the slow peer still received
22% of the work and p95 latency was 306 ms. Two causes: a queue of 3 on a 2-thread peer is already
bad, but 3/64 is almost zero; and a peer that is slow but idle has low CPU, which the CPU term rewards.
**Change.** Weights 400/150/50/250/50/100, queue normalized against 16.
**Result.** Slow peer's share 15%, throughput 193 → 270 req/s, p95 306 → 131 ms in the same test.
**Still open.** These weights were tuned on one scenario. The report should vary them.
**Answered (2026-10-12).** Six weight sets were compared (D42). Weighting service time most is
clearly better with a slow peer and no worse otherwise. The default has not been changed yet.

---

## 3. Coordinator and replicated state (N2)

### D9. Log writes moved to a writer thread — changed (2026-10-11)
**First version.** The event loop appended to the log and called `fsync` itself before sending
acknowledgements.
**Problem measured.** With fsync taking 2–3 ms, a light-load request took about 40 ms, because
every commit waited behind one or two blocking syncs on each peer. Worse, the event log showed
loop iterations of 300–1700 ms in which the only work was a file write: the disk stalled, the loop
sent no heartbeats, and the other peers started elections against a healthy coordinator.
**Change.** A dedicated thread owns the log file. The loop queues appends and sync requests and
continues. When a sync completes, the thread reports a ticket and Raft advances its durable index.
An acknowledgement that claims an entry is stored is held inside the Raft core until that entry is
durable, so nothing unsafe can be sent early. The coordinator also counts itself towards a majority
only up to its durable index. Votes are still written synchronously (rare, and must not be forgotten).
**Why this is safe.** The rule "never tell another peer an entry is stored before it is on disk" is
unchanged; only the waiting moved off the loop. A simulated-disk test restarts nodes with loss of
all unsynced entries and checks that no committed entry is ever lost. Removing the hold makes
`nothing_commits_until_a_majority_has_synced` fail, so the tests do exercise it.
**Follow-up bug (same day).** Holding acknowledgements also held heartbeat replies whenever a
follower had entries waiting for the disk. During a slow sync (0.5–1.1 s observed) the coordinator
heard from nobody, check-quorum made it step down, and an election storm followed. The slow-disk
simulation reproduced it at step 301 (just past the election timeout).
**Fix.** When the full acknowledgement must wait, the follower immediately sends one that claims
only its durable prefix. Liveness and leadership confirmation continue; commitment still waits for
the disk. A newer held acknowledgement replaces an older one to the same peer.
**Second follow-up.** The JSON event log was written from the event loop, so logging a slow sync
blocked on the same stalled disk. Event lines now go to a writer thread too. Rule adopted: the
event loop performs no file I/O except writing a vote.
**Remaining limitation (closed 2026-10-11, second session, see D23).** A vote was still written
synchronously, so an election during a disk stall blocked the loop.

### D23. The term and vote are written on the writer thread too (2026-10-11, second session)
**Decision.** `save_meta` now goes through the same writer thread as the log (`WalOp::Meta`) and is
reported with a ticket. While a term/vote write is in flight the Raft core holds back **every**
outgoing message (`Raft::gate`) and releases them when the ticket is reported durable.
**Why every message and not only vote replies.** A vote reply is the obvious case. But a candidate
also votes for itself before sending `RequestVote`, a leader's `Append` reveals its term, and a
follower that acknowledges a leader's entries has adopted that term. If any of these were visible
and the write were then lost, a restarted node could vote again in the same term, and two leaders
in one term become possible. Holding all messages is simple and costs one disk write only when the
term or vote changes.
**Rule now:** the event loop performs no file I/O at all.
**Test.** `a_vote_is_not_revealed_before_it_is_durable` fails if `gate` is disabled. The earlier
churn tests did not catch that mutation, which is why this one was added.

### D24. A follower that lost acknowledged entries is repaired (2026-10-11, second session)
**Problem.** Raising B11 (a test that hung when acknowledgement holding was removed) found the
cause: the leader remembered that a follower had acknowledged entries up to `matched`; when the
follower rejected a position below that, the leader clamped its retry to `matched + 1`, sent the
same Append again, got the same rejection, and so on without delay. Each heartbeat started another
such chain, so messages piled up. The same thing happens on real machines for B10 (OS crash with
`--no-fsync`). It was a protocol-level loop, not a harness fault.
**Change.** A rejection whose hint is below `matched` resets `matched` to 0 (the follower lost data),
so the leader backs up to the hint and re-sends. Lowering `matched` can only delay commitment,
never advance it, so it is safe. A stale, reordered rejection costs at most one extra resend.
**Limit.** This restores liveness, not the safety Raft assumes: if a node loses entries it had
acknowledged, a committed entry may now exist on fewer than a majority. Do not use `--no-fsync` where
machines can lose power.
**Test.** `follower_that_lost_acknowledged_entries_is_repaired`.

### D25. Fault duration counts from when the victim applies the decision (2026-10-11, second session)
**Problem.** The victim computed the end of its silence from the coordinator's timestamp. On
separate machines whose clocks differ by seconds, the silence would be shortened, lengthened, or
skipped entirely.
**Change.** The victim silences itself for `duration_ms` starting when it applies the entry, but only
if the entry is new (after startup) and the node is caught up (`ready`).
**Remaining.** Other timestamps still come from the clock of the node that created the command:
lease length, the 5 s work timeout, and garbage-collection horizons. They assume clocks agree to
within a fraction of a second (NTP or chrony on the demo machines). Check with `chronyc tracking`
or by comparing `date +%s%3N` across machines before measuring.
**Closed (2026-10-12)** for the work timeout and lease expiry: D44. Retention and expiry times of
a minute or more still compare clocks, which a skew of seconds does not disturb.

### D26. Large frames are not trusted up front (2026-10-11, second session)
`read_frame` allocated the announced length (up to 512 MiB) before reading it, so a stray
connection could claim half a gigabyte. Frames above 1 MiB are now read incrementally and the
buffer grows only as bytes arrive.

### D10. Pre-vote and check-quorum on by default (2026-10-11)
**Decision.** Both are implemented and switchable (`--no-pre-vote`, `--no-check-quorum`).
**Why.** The project silences a node for up to 20 s and then brings it back. Without pre-vote the
silent node times out repeatedly, raises its term each time, and deposes the working coordinator
the moment it returns. The simulation test `returning_node_disrupts_without_pre_vote` shows this.
The `prevote` experiment measures the difference on the real system.

### D11. A returning node must prove it is caught up — bug fixed (2026-10-11)
**Rule.** A node may bid only when (a) it has heard from the current coordinator since returning,
(b) it has applied everything that coordinator had committed, and (c) `MarkEligible` has committed.
**Bug.** The first version recorded the coordinator's commit index only when an AppendEntries passed
the log-consistency check. The first message after a long silence fails that check, so the node
compared against a stale value and declared itself caught up in 1 ms with 11,000 entries missing.
**Fix.** Record the coordinator's commit index from every accepted message, before the consistency
check. Found from the event log (`recovered` with `entries_replayed: 0`).

### D12. Fault injection is a committed command (2026-10-11)
**Decision.** The coordinator nominates a victim and a random duration up to 20 s; the choice takes
effect when a majority commits `FaultInject`. The state machine rejects it unless all peers are
healthy, so there is one injected failure at a time. The victim may be the coordinator itself.
**Alternatives.** Each node decides locally with a timer: two nodes could go silent together and
the cluster would lose its majority, which the project does not ask us to survive.
**Note.** `FaultInject` does not mark the victim ineligible. The others must detect the silence
themselves, so measured failover time includes real detection.

### D13. Eligibility lives in replicated state (2026-10-11)
**Decision.** `MarkIneligible` / `MarkEligible` are log commands. Bids from an ineligible peer are
rejected by the state machine.
**Why.** All replicas must agree on who may win, or they would validate the same assignment
differently. A wrong suspicion costs one round trip: the peer sees it was marked and asks to return.

### D14. Snapshots keep a tail of the log (2026-10-11)
**Decision.** Snapshot every 20,000 entries; keep the last 2,000 entries behind it.
**Why.** Without the tail, a follower that is a few entries behind at the moment of compaction
would need a full snapshot transfer. A node that was silent for 20 s under load does need the snapshot.

---

## 4. Requests, resources and consistency

### D15. One accepted completion, not one execution (2026-10-11)
**Decision.** After a timeout a request is reassigned as attempt N+1. The old worker may still be
computing. We do not try to stop it; its `CompleteIfCurrent(attempt N)` is rejected as stale.
**Why.** A node cannot tell a slow peer from a dead one, so "exactly one execution" cannot be
promised. Planning has no external side effect until its completion commits, so duplicate
execution is harmless and only one result is ever visible. The cost is wasted CPU, counted in
`stale_completions`.

### D16. Plans are validated against resource versions (2026-10-11)
**Decision.** A plan lists each resource with the version the planner saw. `CompleteIfCurrent`
accepts the plan only if every version still matches and the resource is unleased; otherwise the
result is `Conflict` and the worker plans again on fresh state (three times, then it commits a plan
that claims nothing and escalates).
**Alternatives.** Lock resources before planning: a lock held by a worker that then goes silent
blocks everyone until it expires.
**Why.** Optimistic validation never blocks, and a conflict is detected at one well-defined point.
**Supporting measure.** A node hides resources named in its own submitted-but-uncommitted plans
from its next snapshots, which removes conflicts between jobs on the same node.

### D17. Synthetic resource mix follows demand — changed (2026-10-11)
**First version.** Resources of the ten kinds were offered uniformly.
**Problem measured.** Technicians are needed by four of seven incident categories. They ran out,
every plan fought over the few released each second, and 18–25% of completions were conflicts.
**Change.** The generator offers kinds in proportion to demand. Conflicts fell to about 1%.
**Note.** Scarcity is a legitimate experiment (it is the "conflicting claim" scenario), but it
should be chosen deliberately, not be an accident of the workload.

### D18. Time in the state machine comes from commands (2026-10-11)
**Decision.** Lease expiry and garbage collection use the timestamp carried by the command, never
a replica's own clock. A local timer only proposes `ExpireLeases(resource, version)`.
**Why.** Replicas apply the same command at different real times; a local clock would make them
diverge. The version condition makes a late or repeated expiry harmless.

### D19. Request records are kept for 60 s (2026-10-11)
**Decision.** A completed request and its plan stay in replicated state for `retain_ms`; a retry
inside that window returns the stored plan. `Gc` removes older records.
**Limitation.** A retry that arrives later than the horizon would be treated as new. The client's
total deadline (60 s) is set equal to the horizon for that reason.

---

## 5. Transport and client

### D20. Peer links drop instead of queueing (2026-10-11)
**Decision.** If a peer is unreachable or its queue is full, messages to it are discarded.
**Why.** Every protocol above the transport already retries on its own timer. A backlog delivered
after a reconnect would be stale Raft messages and bids for rounds that have ended.

### D21. Clients multicast and take the first reply (2026-10-11)
**Decision.** Requests go to all peers; any peer with the waiting connection replies when the
completion commits; duplicates are counted and dropped.
**Alternatives.** Send to one peer and redirect: the client would need to know the coordinator,
which breaks transparency, and a failed peer costs a client timeout.
**Cost.** Up to three replies per request. Measured as `duplicate_replies`.

### D22. Simulated failure is a "silent" switch in the transport (2026-10-11)
**Decision.** A silent node drops all peer and client traffic in both directions but keeps running.
**Why.** This is the failure the project describes ("ignore communication"). It is harder than a
crash in one respect: the node keeps its timers and may still believe it is the coordinator. The
control channel (`status`, `silence`) stays reachable so the demo can show the node's state.

### D99. TCP rather than UDP for every link (2026-11-02, Adham Ahmed)
Recorded after the fact: the choice was made with D20-D22 but never written down. It still holds
for the shared log (D73) and the directory and claim links (D77-D78).
**Decision.** Server-to-server, client-to-server and claim traffic all use TCP, with our own
length-prefixed frames (`net.rs`, `directory/net.rs`).
**Alternatives.** UDP datagrams, which would also allow IP multicast of client requests.
**Why.** (1) Some messages are large: a catch-up `Slots` message carries up to 512 slots of up to 512
commands each, and a snapshot can be megabytes, while a UDP datagram is limited to about 64 KB, so
UDP would need our own fragmentation, numbering, retransmission and reassembly. (2) One TCP link
delivers frames whole and in order. (3) TCP reports a broken connection, so a link knows when to
reconnect (every 100 ms between servers, 200 ms for clients and claim links). (4) Loss tolerance is
not lost: links drop rather than queue (D20), and Paxos, bidding, claims and the client retry on
their own timers.
**Cost.** (a) No IP multicast: the client sends one copy per server (application-level multicast,
D21). (b) Loss on the wire appears as a retransmission stall rather than a missing message (D27).
(c) The running system cannot drop or reorder on its own, so loss and duplication are injected at
the transport's send (D59), and reordering is covered only in the simulations.

---

## 6. Open questions for the team

*Status on 2026-10-12: the first question is answered by measurement (metric bidding was faster
than random at every load on the emulated machines, 640 vs 474 req/s at 16 users and 819 vs 591 at
64; see `known-issues.md`). The second is answered in D43: both values are kept. The third and
fourth are still open.*

- Is the bid exchange worth its cost on a healthy, uniform cluster? On one machine, random selection
  had higher throughput than metric bidding when all peers were equally fast, and metric bidding won
  clearly when one peer was slow. The survey predicted exactly this trade-off (Table 14). The six-machine
  runs must settle it.
- Bid window (20 ms) and suspicion timeout (400 ms) are guesses. Both trade latency during a failure
  against false suspicions.
- Should the coordinator bid with a penalty, since it also carries the ordering work?
- Planner effort 300 gives roughly 5–20 ms per plan on the laptop. Choose a value on the demo machines
  that makes peers CPU-bound at the intended load.

---

## 7. Found on the emulated six machines (2026-10-12)

The cluster was run as three cloud machines and a client machine in network namespaces
(`scripts/sim6.sh`), each with its own address and CPU cores. Failure-and-rejoin under 32 users
exposed problems that the single-process runs never showed. Symptom: when a silenced node returned,
a healthy follower lost contact with the coordinator for seconds, started pre-vote elections
repeatedly, and the coordinator marked it ineligible; throughput collapsed for 3-15 s.

### D27. Part of it was the emulation (2026-10-12)
`tc netem` drops packets beyond a 1000-packet queue (a 2 MB catch-up burst exceeds it) and reorders
packets whenever it adds jitter (TCP then retransmits and stalls for 200 ms or more, close to the
election timeout). Both were fixed in `sim6.sh`: queue limit 100000 and a constant delay. TCP
retransmissions fell from about 300 to about 20 per node. Lesson: check `nstat` before blaming the protocol.

### D28. Serialization moved off the event loop (2026-10-12)
`PeerNet::send` serialized every message on the loop. A catch-up Append of 512 entries is about
2 MB, so a node helping a peer catch up spent milliseconds per batch encoding. Messages are now
queued as values and encoded by the link's own task.

### D29. Keep-alive traffic has priority over load (2026-10-12)
The loop was the throughput ceiling (one core per node, 100-150 microseconds per event). When load
plus catch-up exceeded it, the queue grew and heartbeat acknowledgements waited behind client
requests, so healthy peers looked dead. Events are now split: Raft messages, pings, disk reports,
admin and planner hand-offs go first; client requests, bids, forwarded commands and finished plans
wait in a second queue and get at most 10 ms per iteration. Under overload the clients see higher
latency, but the cluster stays up. A `backlog` event records when more than 2,000 events wait.
Dropped or delayed low-priority events are covered by the existing retries.

### D30. Before and after
Repeating "32 users, silence the coordinator for 2-20 s" on one long-lived cluster until a node was
still not ready 3 s after the run: first version, between 2 and 12 runs; after D28 and D29, 34 runs.
It still happens occasionally: a returning node can need 10-15 s to catch up at 32 users because it
also receives the full client load while behind. The foreign CPU load on the test host (load average
10-13 on 20 cores) is part of that; repeat on dedicated machines.
**Closed (2026-10-12)** by D31-D34. The cause was the coordinator sending the whole backlog at once,
not the client load alone.

---

## 8. Second audit and the rejoin fix (2026-10-12)

### D31. Catch-up is paced by acknowledgements (2026-10-12)
**Problem.** The real cause of the rejoin disturbance (D30). `replicate` runs after every batch of
events and sent the next 512 entries to any peer that was behind, without waiting for an answer. A
peer 20,000 entries behind was sent all of them (about 80 MB) within milliseconds: the coordinator
copied them on its loop, the link filled, and the peer was buried. Worse, each rejected batch made
the coordinator back up and resend, and each resend started its own stream of acknowledgements and
further sends.
**Change.** Each peer has a window: entries are sent only up to two batches beyond what the peer is
believed to hold (`Progress::acked`, a pacing guess; `matched` is still what commitment counts). A
heartbeat into a full window carries no entries; if earlier batches were lost the peer rejects it
and the coordinator backs up once. A second rejection with the same position within two heartbeat
periods is ignored. While a snapshot is on its way the peer still gets empty heartbeats (before, it
heard nothing for up to 2 s and started elections).
**Why an index window, not a count of unanswered messages.** A follower answers one Append twice
when its disk is slower than the network (an immediate liveness reply, then the durable one, D9), so
counting answers doubles the window on every round. That version was tried and measured: 85
batches in flight instead of 2.
**Test.** `catch_up_is_paced_by_acknowledgements` (541 batches in flight without the window, at most 6 with it).

### D32. A node that is catching up drops client requests and bids (2026-10-12)
It cannot take work, and the other two peers hold the same multicast request. Queueing them only
delayed its own recovery (7,000 events were waiting in one observed case). Status queries and
everything Raft needs are still handled. The count is in the `recovered` event (`shed`).

### D33. Snapshots are staggered (2026-10-12)
All peers apply the same entries, so with one threshold they rewrote their logs at the same instant
and every commit waited for all three. Node N now snapshots at `snapshot_every * (1 + (N-1)/10)`.

### D34. Result of D31-D33 (2026-10-12)
"64 users, silence the coordinator for 2-20 s", 40 consecutive runs on one long-lived emulated
cluster: longest gap 178-335 ms, no run left a node unready. Before: mean 907 ms, worst 16,381 ms.

### D35. A bid counts work the node has just won (2026-10-12)
**Problem.** Found as a test that failed one run in four in debug builds: 120 requests submitted at
once all went to one peer. Every bid of a burst is made before any assignment reaches a queue, so
all of them see the same idle queues, and whichever peer is one cost bucket cheaper wins every one.
**Change.** Rounds this node has decided in its own favour but whose assignment has not been
applied yet are added to its queue length when it bids. Failure rate of that test: 1 in 37.
**Limit.** Bids already sent are not corrected, so a burst that arrives within one bid exchange
(about a millisecond) can still herd.

### D36. Inputs that end up in the log are checked (2026-10-12)
- `SetConfig` is validated by the node that receives it and again by the state machine. Before, a
  bucket width or queue limit of 0 was accepted and no assignment could ever be valid again.
- Timestamps derived from client-supplied lifetimes use saturating arithmetic. An overflow would
  have wrapped in release builds and stopped every replica at the same log entry in debug builds.
- A vote or snapshot file that exists but cannot be read stops the node. Before, it was treated
  as "new node": a forgotten vote, or a log numbered from 1 behind a lost snapshot.
- If the log writer thread fails, the process stops instead of running without a log.
- `rm-ctl fault` asks a node that is not silent; the CPU-burn request is capped; a cancelled client
  request no longer leaves an entry behind.

### Not fixed, by decision
- The control channel (`rm-ctl`) has no authentication. Anyone who can reach a node's port can
  silence it or change the shared configuration. Acceptable on a lab network; say so in the report.
- The "communication delay" term is peer-to-peer round-trip time, not reliability towards the
  originating client, which the project text lists as one possible criterion.

---

## 9. Audit of the measurement code and of the tests (2026-10-12)

### D37. The numbers are recomputed independently (2026-10-12)
`tools/verify_run.py` recomputes completed requests, throughput, mean, p50, p95, p99, worker shares,
failures and the longest gap from each run's raw `requests.csv`, in Python, without using
`rm-load`. For all 460 runs of the first emulated campaign it agreed with `summary.json` on every
value. It also showed that no request failed at any time and that 16 of 3,991,763 plans had unmet
needs, so the workload was not starved of resources.

### D38. Four things the summary could hide - fixed (2026-10-12)
None of them changed a number in the campaign above (checked with D37), but each could have:
- **Failures after the window.** A request fails only after its 60 s deadline, usually after the
  measured window has closed, and such requests were not counted. `failed` now counts every
  request that started in the window. New column `answered_late` counts requests answered only
  after the window closed (normally about one per user; many means the run ended in a stall).
- **An outage that lasts to the end of the run** was not part of the longest gap, and a run with
  no completion at all after the fault reported a gap of 0. The gap now runs to the end of the window.
- **Recovery time from an earlier run.** A node reports its latest recovery; if it had not finished
  one in this run, the previous run's value was reported (seen as the same 4915 ms twice). New
  column `recovered`; the recovery columns are 0 when it is 0.
- **Consistency checked on two nodes.** A node still catching up was left out silently. All three
  are now given five seconds, and `consistent_nodes` records how many were compared.
Also new: `unmet_plans` per run, and a warning from `aggregate` when lines do not match the header.

### D39. "Before / during / after the fault" is by overlap, not by start time - changed (2026-10-12)
**Problem.** p99 "before the fault" was 280-390 ms in every failure run, against about 100 ms
during and after. It looked like a start-up effect. It was not: the requests in flight when the
node went silent started just before the fault, so they were counted as "before", although they
are exactly the requests the fault delayed.
**Change.** A request belongs to the fault if it was open at any moment of it. "Before" means
answered before it began; "after" means started after it ended.
**Consequence.** `p99_during_fault_ms` in results produced before this date is too low and
"before" too high. The corrected values come from the campaign that follows.

### D40. Tests added, and each is shown to fail without its fix (2026-10-12)
`tools/mutation_check.py` removes each fix in turn and runs its test; all 14 are caught. New tests:
keep-alive priority, what a catching-up node may drop, staggered snapshots, bids counting promised
work, CPU measurement under real load on Linux and Windows, frames above 1 MiB and a frame that
announces more than it sends, client clean-up on cancel and on deadline, heartbeats to a peer
waiting for a snapshot, the longest-gap and fault-phase rules, one value per CSV column, a
reproducible workload, the agreed fault lasting the agreed time, **periodic agreed faults under load**
(the project's own failure model, end to end), and **restoring a node from a snapshot on real files**.
Two property tests on the state machine, 20 seeds x 1,500 random commands each, valid and invalid:
replicas that apply the same log (or a snapshot plus the rest of it) hold the same state, and
applying any command twice changes nothing more.
Totals: 61 unit tests, 4 in `rm-load`, 8 end to end.
**Not covered by a test:** fault duration under clock skew (checked by hand, `tools/skew.sh`);
`rm-ctl` itself; the emulation scripts; `plot.py`.

### D41. Formatting and lints (2026-10-12)
`rustfmt.toml` (`max_width = 180`, `use_small_heuristics = "Max"`) reproduces the style the code was
written in; `cargo fmt --check` is clean. `cargo clippy --all-targets` reports 14 style suggestions
and no correctness lint; they were left alone.

---

## 10. Parameter studies on the emulated machines (2026-10-12)

`tools/study.sh`, 8 runs per setting, 16 users, means with 95% confidence intervals
(`tools/study_summ.py`). 198 runs, all consistent, no failed request. The other job on the host
was running throughout. These answer B5-B7 of `known-issues.md`.

### D42. Cost weights: the service-time term matters most - default NOT changed yet (2026-10-12)
One peer made 60 ms slower per plan (weights are queue, CPU, delay, service time, I/O, reliability):

| Weights | Throughput (req/s) | p95 (ms) | Slow peer's share |
|---|---|---|---|
| default 400/150/50/250/50/100 | 461 +- 16 | 132 +- 2 | 6.2% |
| queue only 1000/0/0/0/0/0 | 529 +- 9 | 115 +- 16 | 5.4% |
| **service-heavy 250/100/50/500/50/50** | **580 +- 28** | **45 +- 4** | **3.0%** |
| equal | 418 +- 12 | 234 +- 6 | 7.0% |
| first version 350/250/50/200/50/100 | 434 +- 11 | 200 +- 5 | 6.8% |
| no queue term 0/300/100/400/100/100 | 317 +- 10 | 291 +- 19 | 8.8% |

On a healthy cluster the sets do not differ beyond noise (587-663 req/s, 3 runs each), except
"no queue term" (514). So service-heavy is better where it matters and costs nothing elsewhere.
**Not adopted as the default yet**, for two reasons: the team decides defaults, and this is one kind
of imbalance (a peer that is slow per plan). A peer that is short of CPU, or one with a slow disk,
has not been tried. The campaign runs the imbalance experiment with both sets at 30 runs
(`results/study30`).

### D43. Bid window, suspicion timeout, reliability term (2026-10-12)
Scenario: a worker (not the coordinator) silent for 8 s.
- **Bid window** 5 / 20 / 50 / 100 ms: p99 over the run 43 / 54 / 80 / 130 ms. The requests that
  arrive between the start of the silence and its detection each wait one full window, and they are
  just over 1% of the run. Mean latency and throughput do not change. No setting produced a missed
  bid from a healthy peer on a 0.2 ms link. 20 ms is kept; on a network with larger delays the
  window must stay well above the round-trip time, and 5 ms would be enough here.
- **Suspicion timeout** 150 / 400 / 1000 / 2000 ms: no difference in throughput, mean or p99, and
  exactly one suspicion per run in all 32 runs, so no false suspicion even at 150 ms at this load.
  What the timeout changes is how long the few requests already assigned to the silent worker wait
  before they are reassigned, which p99 does not show. 400 ms is kept. Untested: 64 users, where
  the loop is busier and a short timeout is more likely to fire wrongly.
- **Reliability term** (B7), weight 100 / 0 / 200: the returning node again completes a quarter of
  the work 1.2 / 0.9 / 0.9 s after it returns. The "3-4 seconds" seen on the laptop is not there
  any more. The term is kept; it is not worth a decision.

### D44. Timeouts are measured on the deciding node's clock - changed (2026-10-12)
**Measured.** With the cloud machines' clocks 6 s apart (`faketime`), a run had 862 reassignments
instead of 3 and four times the conflicts. Replicas stayed consistent and no request failed, but
almost every plan was computed twice. With 2 s apart there was no effect.
**Cause.** The coordinator compared its own clock with the timestamp in the assignment, which the
proposing peer had written from its clock. With a 5 s work timeout and clocks 6 s apart, every
assignment from the "late" machine was overdue the moment it was made. Lease expiry had the same flaw.
**Change.** Each node records when it first saw an open request at its current attempt and a
leased resource at its current version, on its own monotonic clock (`util::FirstSeen`). The
coordinator's decisions "this work has taken too long" and "this lease has run out" use that. The
commands that carry out the decisions are unchanged and still conditional, so the state machine
stays deterministic. A node that learns of an item late (snapshot, restart, new coordinator that
was behind) counts from then, which can only delay a timeout.
**Result.** 6 s apart: 4.2 reassignments per run and 228 conflicts, the same as with no skew
(3.0 and 229).
**Still clock-dependent:** how long completed requests are kept for duplicate detection (60 s),
when an incident or an offer expires (their own lifetimes, minutes to an hour), and the planner's
"age" term. A skew of seconds is small against all of them.

### D45. One client machine or three makes no difference (2026-10-12)
63 users from one emulated client machine with six cores: 1165 +- 38 req/s, p99 110 ms. The same
users from three client machines with two cores each: 1148 +- 29 req/s, p99 112 ms. The load
generator is not the bottleneck and the client layout does not change the result.

### D46. An emulation bug that invalidated one study, found and fixed (2026-10-12)
Under `faketime` the recorded process ID is the wrapper's, so `sim6.sh stop` left the nodes
running; the next start failed with "Address already in use" and the following runs talked to
leftover nodes. The first skew and clients studies were discarded and repeated. `stop` now also
ends whatever is still running in the node's namespace.

---

## 11. Third audit: the whole implementation and its tests (2026-10-12)

Every source file, test, script and document was read again. Each defect below was first shown
by a test that failed, then fixed; `tools/mutation_check.py` removes each fix and confirms its test
fails again (21 mutations, all caught). The full campaign (`results/sim-final`) was running on the
code before these changes and was not disturbed; see D52 for what that means for its numbers.

### D47. A snapshot does not replace entries the follower already holds (2026-10-12)
**Problem.** A follower that received a snapshot cleared its whole log whenever the snapshot ended
beyond its commit index, even when it already held the snapshot's last entry and more. Those later
entries had been acknowledged, so the coordinator may have counted them towards a majority. The
case arises when the coordinator wrongly believes a peer is far behind (a late rejection resets
`matched`, D24) while the peer's commit index lags. The entries then exist durably on one node
fewer than committed them; one more failure could lose a committed entry.
**Change.** If the follower's log has the snapshot's last entry with the same term, it keeps its
log, advances its commit index to that entry and applies from its own log. This is the rule in the
Raft paper (InstallSnapshot, step 6), which the first version left out.
**Alternatives.** Never reset `matched` (brings back the loop D24 removed).
**Test.** `a_snapshot_keeps_the_entries_a_follower_already_holds`: before the fix the follower was
left with 5 of its 10 entries, in memory and on disk.

### D48. What a log sync releases also waits for a term write (2026-10-12)
**Problem.** D23 holds every outgoing message while a term or vote write is in flight. One path
escaped: when the disk reports a log sync that was queued *before* the term write, the
acknowledgements it releases were sent at once. If a new coordinator re-sent entries the follower
already had, that acknowledgement carried the new term before the term was on disk. A node that
then lost power would restart in the old term and could accept entries from the old coordinator
over ones it had acknowledged to the new one.
**Change.** `on_synced` applies the same gate as every other entry point (one line).
**Test.** `an_acknowledgement_waits_for_the_term_write_too`.

### D49. Overdue work is offered to the others under every policy, whoever holds it (2026-10-12)
**Problem.** When work stays assigned longer than `work_timeout_ms` (5 s) although its worker looks
alive, the coordinator opens a new round. Only the coordinator knows about that round, and the
other peers learn of a round only from a bid. So:
- under the static and random baselines (no bids, D7) the work moved only if the coordinator
  itself was the computed winner; otherwise nothing happened, however long the work stayed;
- under metric bidding the same held when the coordinator could not bid, most importantly when
  the overdue work was its own.

Measured in a test: a request assigned to a peer made 4 s slow was answered after 4,007 ms by that
peer in both cases, with a 300 ms work timeout.
**Change.** (a) Baselines: the coordinator proposes `Reassign` naming the winner. Every replica
checks the choice against replicated state as before, so no trust is added. (b) Metric: a new peer
message `CallForBids(request, attempt, round)`, sent only by the coordinator for an overdue round
in which it has no bid. Receivers join the round exactly as they would on a first bid.
**Alternatives.** Commit a "work is overdue" command so that every replica opens the round (as
`MarkIneligible` does): one more log entry and disk sync per overdue request, for something the
bidding layer can say in one unreliable message that the round's own retry covers.
**Not affected:** reassignment after a peer is suspected (every replica opens those rounds), which
is the path the failure experiments exercise.
**Tests.** `overdue_work_is_reassigned_under_a_baseline_policy` (answered by the replacement as
attempt 2, inside 3 s), `overdue_work_of_the_coordinator_itself_is_reassigned`.

### D50. One new plan per rejected completion (2026-10-12)
**Problem.** A command that is retried (every 150 ms until its origin sees it applied) can be in
the log twice. The state machine is safe against that, but the worker's reaction to `Conflict` was
not: both copies made it plan the request again, so two plans ran for one request and the retry
budget (3 conflicts, then escalate with nothing assigned) was used up twice as fast.
**Change.** A job remembers the sequence number of the completion it submitted; only that copy's
outcome starts a new plan.
**No automated test.** It needs a duplicate in the log at a chosen moment, which the end-to-end
tests cannot force. Checked by reading only; the conflict counters of a run are the place to look.

### D51. Smaller defects fixed (2026-10-12)
- **Client:** two tasks asking for the same request ID on one client displaced each other; the
  first then polled a finished channel and its task panicked. Both now wait and both get the answer.
- **Control channel durations** (`silence`, `slow`, fault period) use saturating arithmetic; a huge
  value stopped a debug build and wrapped to "already over" in a release build. The per-plan delay
  of `slow` is capped at 60 s, like the CPU load.
- **Reads** waiting for a leadership check are dropped when the coordinator steps down (they were
  kept, with their client connections, for the life of the process).
- **`rm-load`** refuses a `--silence-node`, `--burn-node` or `--slow-node` that does not exist
  (it used to stop mid-run, at the moment of the injection).
- **Confidence intervals** for more than 31 runs used the t value of the *largest* sample size in
  each range (up to 1% too narrow). They now use the smallest. No campaign so far has more than 30
  runs per configuration, so no reported interval changes.

### D52. The tests, the examples, and what the audit left alone (2026-10-12)
**Tests changed.** `serves_requests_and_replicas_agree` asserted that a burst of 120 simultaneous
requests is spread over two peers, which D35 says is not guaranteed; it failed 1 run in 8 here
when all end-to-end tests ran together. The burst now checks only "each request completed once";
spreading is checked with eight users who wait for each answer. Full end-to-end suite afterwards:
0 failures in 40 release runs and 20 debug runs on Windows; one release and one debug run on Linux.
**Tests added.** Seven for D47-D51, plus `rm-ctl`'s option handling (it had no test at all) and
the t table. Totals: 68 unit, 1 in `rm-ctl`, 5 in `rm-load`, 10 end to end.
**Examples added** (`examples/`, six programs; see the README). They double as a check that the
public interface can be used from outside the crate.
**The campaign in progress** runs the code before D47-D52. The changes touch rare paths (a stale
snapshot, a term change during a slow sync, work overdue by 5 s, a duplicated conflict), not the
request path, so its throughput and latency figures should stand; that is an expectation, not a
measurement. `conflicts` and `unmet_plans` are the columns D50 could move.
**Found and left alone, to state in the report:**
- An assignment's evidence is checked for being correct, not for being of the kind the current
  policy asks for. For a moment after `rm-ctl config --policy`, an assignment decided under the
  old policy can still commit. Harmless between honest peers.
- Peer messages carry the sender's ID unauthenticated, like the control channel.
- A node that is replaying its log opens bid rounds for old `MarkIneligible` entries. They cannot
  win and are dropped, but they inflate that node's `bid_retries` during recovery.
- State snapshots and the state fingerprint in `status` are computed on the event loop
  (`encode_ms` is in the `snapshot` event).
- `cargo clippy --all-targets`: style suggestions only, as in D41.

---

## 12. Closing the gaps against the Phase 0 survey (2026-10-12, evening)

The code was compared with the survey's proposal and evaluation plan (`docs/phase1-status.md`).
The survey's algorithms were in use, but six things it wrote were not done or done differently
without a recorded reason, and several planned measurements had never been run. This section
closes what could be closed in code; `phase1-status.md`, section 3, lists what is still missing.

### D53. An assignment must have been decided under the configuration in force (2026-10-12)
**Problem.** The survey says the state machine checks the configuration version carried by an
assignment. The version and the bucket width were carried but never compared, and the kind of
evidence (bids, static, random) was not compared with the policy. An assignment decided just before
`rm-ctl config --policy` could commit just after it.
**Change.** `select::validate` receives the replicated configuration and refuses bids made under
another configuration version or bucket width, and evidence of a kind the policy does not ask for.
**Cost.** A decision in flight when any setting changes is refused and made again at the next
round (250 ms). Configuration changes are rare and made between runs.
**Alternatives.** Accept the previous version for a grace period: a second rule to reason about,
for no measured need.
**Tests.** `evidence_from_another_configuration_is_rejected`,
`an_assignment_decided_under_another_policy_is_rejected`. The state-machine property tests now
change policy inside their random command streams.

### D54. Leadership transfer (2026-10-12)
**Why.** The survey's plan: "Leadership transfer is tested separately from hard failure." There
was no such operation, so every change of coordinator was a failure.
**Decision.** The transfer from Ongaro's dissertation (section 3.10): the coordinator stops
accepting commands, waits until the target holds its whole log, and sends `TimeoutNow`. The target
starts an election at once, without a pre-vote, and marks its vote request so that voters do not
refuse on the grounds that they still hear from a leader (the check-quorum rule, D10). If the
target has not taken over after one election timeout, the coordinator carries on.
`rm-ctl transfer --to N`; `rm-load --transfer-at S`.
**Safety.** A transfer only causes an ordinary election one term later; every rule about votes and
logs applies to it.
**Found while measuring it.** A first run showed a gap of 167 ms without a completed request,
although the new coordinator was known after about 20 ms: commands refused during the hand-over
waited for their next retry (every 150 ms). A node now re-sends its waiting commands as soon as it
learns of a new coordinator. This also helps after a failure.
**First look** (local cluster in WSL on two cores, 8 users, 3 runs each, not a measurement):
longest gap 27 / 41 / 33 ms for a transfer; 287 / 180 / 309 ms for a coordinator silenced for 3 s.
No failed request, one election per run. The study on the emulated machines is queued (D57).
**Tests.** `leadership_is_handed_over_without_waiting_for_a_timeout` (10 seeds: elected within 40
simulated ms, one new term, one election, nothing lost),
`a_transfer_to_an_unreachable_peer_is_abandoned`,
`the_coordinator_role_can_be_handed_over_under_load` (three real nodes, 200 requests in flight).

### D55. Coordinator replacement time and bid age are measured (2026-10-12)
Two quantities from the survey's plan that nothing reported.
- **`coordinator_gap_ms`** in `runs.csv`: the longest time a peer that stayed up was without a
  coordinator during the run, on its own clock, from giving up on the old one to hearing from the
  new one. It needs no agreement between clocks. It does not include the time to notice the
  failure, which is the election timeout (the survey's "coordinator replacement time" from the
  moment of the fault is this plus the detection time; the longest gap covers both).
- **`bid_age_ms`**: mean time from making a winning bid to starting the work it won. The survey
  warns that "bids can be stale by the time computation starts"; this is how stale.
First values on the local cluster: coordinator gap 10-28 ms, bid age 16-18 ms at 8 users.

### D56. Bully and Chang-Roberts as baselines, in simulation (2026-10-12)
**Why.** The survey's plan: "Bully and compare-and-forward baselines are tested under their own
assumptions." Only the static-ID ranking rule existed, which is Bully's rule on top of Raft, not Bully.
**Decision.** `src/baseline.rs` implements classic Bully and the Chang-Roberts ring as pure state
machines, with a simulated network (fixed delay, no loss, a failure detector that is right).
`examples/election_baselines.rs` compares them with the Raft core on the same kind of network.
**Not** connected to the cloud node: neither algorithm replicates anything, so running the real
service on them would need a second replication protocol, which is the survey's own argument for Raft.
**Result** (three peers, 2 ms per message, leader fails):

| Algorithm, who notices | Messages | Time to agree |
|---|---|---|
| Bully, node 2 | 2 | 7 ms |
| Bully, node 1 (worst case) | 5 | 9 ms |
| Ring, node 2 | 4 | 8 ms |
| Ring, node 1 (worst case) | 5 | 10 ms |
| Raft with pre-vote, 20 seeds | 8.0 | 199 ms |

The Bully counts are the ones worked out by hand in the survey (section 3.2). Bully and the ring
are counted from the moment a node already knows the leader is dead; Raft's 199 ms is mostly its
election timeout, which is its failure detector. So the textbook algorithms are cheaper per
election, as the survey said. What they cost instead, shown by tests: a returning Bully leader takes
the role back after one message delay without learning anything
(`a_returning_bully_leader_takes_over_without_catching_up`), and a leader that is only slow gives
two leaders at once (`a_slow_bully_leader_gives_two_leaders`). In the Raft runs the returning node
never took the role back (20 of 20).
**Alternatives.** Build Bully into the node as a second coordinator election: without a
replicated log the comparison on the running system would be between a correct service and an
incorrect one.

### D57. Loss of majority on real nodes; three studies queued (2026-10-12)
- `without_a_majority_nothing_commits_and_service_resumes_afterwards`: two of three nodes silent;
  the remaining one steps down and its commit index does not move; a request sent meanwhile is
  answered only after the others return, and completes once.
- `tools/study.sh` has three new studies: `bucket` (width 0.01 / 0.05 / 0.2 / 1.0 of the cost
  range, with a slow peer and on a healthy cluster), `election` (timeouts 50-100, 150-300,
  500-1000 ms with the heartbeat at a third of the minimum, coordinator silent for 8 s) and
  `transfer` (a planned change against a failure). `tools/after_campaign.sh` waits for the
  campaign to end and then runs them into `results/study2`. **Not yet run**; the default election
  timeout and bucket width stay unjustified until they are read.

### D58. A machine crash, and what it cost (2026-10-12)
At 19:32 the test machine stopped without a clean shutdown (Windows event 41; the cause is not
known, and the machine was busy: the campaign, the other job, a test build in WSL and the mutation
check on Windows). It came back at 19:54.
- **`src/node.rs` was left as 68,233 zero bytes.** `tools/mutation_check.py` rewrites a source file
  in place while it tests a mutation, and the crash hit in that window. The file was restored from
  `~/rm-test`, which `tools/selfcheck.sh` had synced minutes earlier; every other file was compared
  with that copy and was identical. Nothing was committed, so without that copy an afternoon of
  work on the most central file would have been lost.
- **Change.** The mutation script now saves the original next to the file (fsynced) before it
  mutates, and puts a leftover backup back when it starts. **Commit the work**: that is the real fix.
- **The campaign died** in `prevote`, after `imbalance`, `failure` and `periodic` had finished
  (`results/sim-final`, all on the code before D47). It was started again at 20:08 on the current
  code, from the beginning, into `results/sim-final2` (`tools/restart_campaign.sh`), so the report
  can use one campaign on one version of the code. The old results are kept for comparison.
- The other job on the machine was also stopped by the crash. It is the user's and was not touched.

Totals after this section: 77 unit tests, 1 in `rm-ctl`, 5 in `rm-load`, 12 end to end; 27
mutations, all caught; seven examples. End-to-end suite: 25 release runs in a row without a failure
on Windows; release and debug once each on Linux.

---

## 13. The rest of the survey's plan: what was worth doing, and what was not (2026-10-12, night)

Six items of the survey were still missing after section 12. Each was judged on whether the
survey had actually promised it and whether doing it tells us something. Three were done
(D59-D61), three were not (D62).

### D59. Loss and duplication on the running system (2026-10-12)
**Why.** The survey's plan lists "delay, loss, duplication and reordering" with "retries,
stale-attempt rejection, duplicate-result handling". The Raft simulation injects all of them, but
the running system had never seen a lost peer message: the links are TCP, so loss on the wire only
shows up as delay (and `tc netem` loss produced stalls that looked like protocol faults, D27).
**Decision.** Inject at the transport's send, where D20 already says a message may be dropped:
`AdminReq::Chaos` makes a node drop a share of its outgoing peer messages and send another share
twice, for a limited time. `rm-ctl chaos --drop PCT --dup PCT --ms D`; `rm-load --chaos-drop
--chaos-dup` for a whole run; counters `chaos_dropped`, `chaos_duplicated` in `runs.csv`.
**Not done:** reordering. A single TCP link does not reorder, and the simulation covers it.
**Test.** `lost_and_duplicated_peer_messages_are_survived`: 10% dropped and 10% sent twice by
every node, 200 requests from eight users; each is answered and completed exactly once and the
replicas agree.
**First look** (local cluster on two cores of a busy host, one run of 2,000 requests each; not a
measurement): 0% / 5% / 10% gave 167 / 131 / 119 req/s and p99 115 / 234 / 354 ms, with no failed
request, no election and no client retry. Loss costs latency (a lost bid waits for the bid window,
a lost forward for its 150 ms retry) and nothing else. The study `lossy` (0, 1, 5, 10%, 8 runs) is queued.

### D60. Each run records CPU and memory; a node can be sampled during a run (2026-10-12)
**Why.** The project text asks for "CPU, memory, network, and queue behavior", and the survey's
plan for "queue spread" and for "long runs and growing request count: retained log, bid and
deduplication space; coordinator utilization". None of these was recorded.
**Change.**
- Every run now reports `cpu_cores` (CPU time used by the three nodes during the measured window,
  from their own process counters) and `rss_mb` (largest resident memory of a node at the end;
  read on Linux only).
- `rm-load --sample-ms N` asks every node every N ms for its queue, cost, CPU time, memory, log
  size, applied index and number of retained request records, and writes `nodes_timeline.csv`.
  `queue_spread` in `runs.csv` is the mean difference between the longest and shortest queue.
- The sampler uses a new request, `AdminReq::Sample`, which leaves out the state fingerprint: the
  fingerprint encodes the whole state on the event loop, and asking for it every second would
  disturb what is being measured. Sampling is off unless asked for, for the same reason.
- The study `growth` is one 10-minute run at 32 users with a sample every second;
  `tools/study_summ.py` prints log size, memory and retained records minute by minute. Queued.
**First look** (same local cluster, 145 req/s): the three nodes together used 1.1 cores and 11-23 MB each.

### D61. "First accepted completion of an affected request", and cold starts (2026-10-12)
- The survey defines worker failover from the fault to a committed replacement, and asks for "the
  first accepted completion of an affected request" separately. `first_reassigned_done_ms` in
  `runs.csv` is the time from the start of the fault to the first answer for a request that was
  open at that moment and was answered as a later attempt. It comes from the request log alone, so
  `tools/verify_run.py` recomputes it. The commit time of the replacement assignment itself is
  not recorded (it precedes this by one plan). First look: 447 ms for a silenced worker under the
  static policy, which is the 400 ms suspicion timeout plus the reassignment and one plan.
- The survey's "three simultaneous candidates: split votes, additional terms, time to establish a
  coordinator" was covered only in simulation. The study `coldstart` starts all three peers at the
  same moment 30 times and reads their event logs: time to a coordinator, its term, and how many
  elections were started. Queued.

### D62. Judged and not done (2026-10-12)
- **Delay and reliability towards the originating client in the bid.** The survey's Equation (1)
  says "communication delay" and "recent reliability" without saying to whom; the project text
  lists reliability towards the client among criteria that "may" be used. So it was not promised.
  It was also judged not worth its cost here: every client is on the same LAN as every peer, so
  the term would be the same for all three; it would need a client-to-peer ping protocol and a
  bid that differs per client; and the delay term carries 5% of the cost. If Phase 2 puts clients
  behind unequal links, revisit.
- **Bully and the ring inside the running cloud.** Neither replicates state (D56). The comparison
  stays in simulation and the report must say so.
- **A visible reconciliation state.** It belongs to client-side claims, which are Phase 2.

Totals after this section: 79 unit tests, 1 in `rm-ctl`, 7 in `rm-load`, 13 end to end; 29
mutations. End-to-end suite: 15 release runs in a row without a failure on Windows, debug once;
the new measurements were run once on Linux (`tools/try_new.sh`).

---

## 14. Reading the final campaign, and what followed (2026-10-19)

The campaign started on Oct 12 (`results/sim-final2`, 1,380 runs) and the six studies queued behind
it (`results/study2`) finished on Oct 13. `tools/analyse.sh` produces every summary below;
`tools/inspect_runs.py` looks inside single runs.

### D63. The default cost weights put service time first (2026-10-19)
**Decision.** `SharedConfig::default` weights are now 250/100/50/500/50/50 (queue, CPU, delay,
service time, I/O, reliability), was 400/150/50/250/50/100.
**Why.** D42 left the choice to the team until the comparison was repeated at the campaign's sample
size. It was, 30 runs each, one peer made 60 ms slower per plan (`results/study30`): 759 +- 14
against 672 +- 9 requests per second, p99 80 against 186 ms, the slow peer's share 3.1% against
4.3%. On a healthy cluster: 887 +- 9 against 903 +- 19 requests per second and p99 33 against 32 ms over 10 runs each
(`results/study3/weights-healthy`), so no measurable difference. Changed while closing the open Phase 1 items; it is one
line in `src/types.rs`, and the team should confirm it.
**Consequence.** `results/sim-final2` was measured with the old weights. The experiments where the
weights matter (`imbalance`) were repeated with the new ones (D64); on a healthy cluster they make
no measurable difference, so `scale` and `durability` stand.

### D64. Three experiments repeated on a quiet machine (2026-10-19)
**Why.** The campaign's load-average log shows that the other job on the host ran during
`imbalance`, `failure` and `periodic` (load average 15-24 on 20 cores) and had stopped by `prevote`,
`scale` and `durability` (5-10). The first three are therefore pessimistic: `imbalance` with the
metric policy gave 334 requests per second in the campaign and 707 in the bucket study a day later
with the same setting.
**What.** `tools/rerun_quiet.sh` repeated the three on Oct 19 with nothing else running, on the
current code and default weights, into `results/sim-final3`: 241 runs, no failed request, identical replicas in every run, and every number recomputed from the
raw data (`tools/verify_run.py`: 0 disagreements). 4 slow log syncs in all, against 261 in the
campaign's runs of the same experiments.

| Experiment | Campaign (loaded host, old weights) | Repeated on a quiet machine |
|---|---|---|
| `imbalance`, metric | 334 req/s, p99 225 ms, slow peer 9% | 751 +- 21 req/s, p99 83 ms, slow peer 3% |
| `imbalance`, random / static | 90 / 30 req/s | 96 / 30 req/s |
| `failure`, longest gap at 8 / 32 / 64 users | 318 / 226 / 249 ms (worst 3,067) | 225 / 211 / 224 ms (worst 306) |
| `failure`, recovery at 8 / 32 / 64 users | 419 / 622 / 1,019 ms | 485 / 803 / 658 ms |
| `periodic`, longest gap at 16 / 64 users | 164 / 166 ms | 165 / 185 ms |
| `periodic`, throughput at 16 / 64 users | 432 / 500 req/s | 615 / 662 req/s |

The first answer for a request that had to move to another worker (D61) came 666, 659 and 702 ms
after the fault at 8, 32 and 64 users: a new coordinator is elected first (about 200 ms), then it
suspects the silent peer after its own 400 ms. Recovery time rises with the entries missed (about
42 ms per 1,000, correlation 0.45) but varies from run to run.
**Use.** For the report: `imbalance`, `failure`, `periodic` from `sim-final3`; `prevote`, `scale`,
`durability` from `sim-final2`. Both are the same code apart from the default weights (D63).

### D65. The election timeout stays at 150-300 ms (2026-10-19)
The coordinator silenced for 8 s at 16 users, 8 runs per range (`results/study2`, `results/study3`):

| Range | Longest gap (ms) | Elections per run (mean / max) |
|---|---|---|
| 50-100 ms | 103 | 1.25 / 3 |
| 75-150 ms | 131 | 1.0 / 1 |
| 100-200 ms | 151 | 1.0 / 1 |
| **150-300 ms (default)** | **222** | **1.0 / 1** |
| 500-1000 ms | 629 | 1.0 / 1 |

**Decision.** Keep 150-300 ms for now.
**Why.** The outage is roughly proportional to the timeout, and 100-200 ms would cut it by a third
with no extra election in these runs. But these are 0.2 ms emulated links, and D58 showed that a
disk under load slows vote writes enough to cause extra elections. 50-100 ms already does that here.
The campaign was also measured with 150-300.
**Open.** Re-test 100-200 against 150-300 on the physical machines (30 runs of `failure`). Adopt
100-200 if it starts no extra election there.

### D66. What the campaign showed, and three things that looked wrong (2026-10-19)
- **No failed request and no divergence** in any of the 1,621 runs and 219 study runs.
- **On a healthy cluster, bidding does not beat a random choice.** 647 against 691 requests per
  second at 16 users, 724 against 725 at 32, 603 against 591 at 128. The first emulated campaign
  (older code, `sim-full`) had shown 640 against 474 at 16 users, and the documents said bidding was
  faster at every load; on the final code it is not. Bidding pays off under imbalance (D64), which
  is the trade-off the survey predicted (its Table 14). Statements in `known-issues.md` and section 6
  of this log that relied on the older result are superseded.
- **One failure run with a 3 s gap** (`failure/u8_r6`; every other run under 400 ms). Not a protocol
  fault: that run alone contains all 36 slow log syncs (100 ms or more) of the whole experiment and
  7 elections. The other job was loading the shared disk; with one peer silenced, every commit needs
  both remaining disks, and the vote writes of the election were slow too. Repeated on a quiet
  machine in D64.
- **One 465 ms pause at one user** (`scale/metric_u1_r23`): one request, during a run with 5 slow
  log syncs. The disk again.
- **One run where the verifier disagreed** (`scale/metric_u8_r13`, longest gap 30.1 against 27.7 ms).
  `rm-load` writes start times with three decimals, so a request that began a fraction of a
  microsecond before the window reads "-0.000", which Python parsed as -0.0 and counted inside the
  window. `tools/verify_run.py` now treats a leading minus as outside. Afterwards all 1,381 + 241 runs agree.
- `periodic` compared only two replicas in 8 of 60 runs: a fault was still in progress when the run
  ended, so the victim was silent. Expected, and recorded in `consistent_nodes`.

### D67. Running on real machines, and an overview document (2026-10-19)
- `scripts/ssh-cluster.sh` starts, stops, restarts and cleans the three cloud peers on separate
  machines over SSH, with the same commands as `cluster.sh` and `sim6.sh`, so `demo.sh` and
  `experiments.sh` run unchanged (`CLUSTER=scripts/ssh-cluster.sh MANAGED=1`). It also deploys the
  sources and builds, copies binaries, reports clock offsets and collects event logs. Tried against
  three stand-in machines on one host (`tools/try_ssh_cluster.sh`: start, status, load, restart,
  consistency, collect, clean); not yet on real machines. The clock reading uses nanoseconds divided
  down, because `date +%s%3N` returned nanoseconds with the `date` in this WSL image.
- `docs/RescueMesh-Phase1-overview.pdf`, built by `tools/overview/build.py` from the result sets,
  explains the system, the decisions, the results, the status, and the procedure for six machines
  (including Windows lab machines, where a node inside WSL is not reachable from other machines).
  Every number in it is computed from the runs when it is built.


### D68. A local interactive experiment dashboard (2026-10-20)

The user requested a website for interacting with simulated clients, changing loads and other
criteria, and exploring the measurements required by the supplied PDFs. They chose local operation.

**Implementation.** `dashboard/` serves a browser interface using Python's standard-library HTTP
server. It supervises only its own Rust processes on free loopback ports. The new
`rm-dashboard-bridge` reads JSON on stdin and calls the existing client and admin API. It adds no
alternative consensus, selection, or reservation path. A hosted Worker cannot launch these local
executables or speak their raw TCP protocol, so the complete application runs on this PC.

**Controls.** Client groups have independent concurrency, think time, traffic mix and seeds. A load
edit restarts the group and labels the unfinished run cancelled. Manual clients submit actual
incidents/offers and can retry a fixed request. Shared settings, startup timers and fault controls
are exposed with validation. Controlled campaigns start fresh state for each repetition and lock
manual interventions so their conditions are not changed by the operator mid-run.

**Evidence.** Native `rm-load` summaries and CSV files supply results. Comparisons pool independent
repetitions within a campaign and configuration, with run-level Student-t intervals; one repetition
has no interval. Live plan throughput and completed-run all-operation throughput are labelled
separately. Monitoring uses `AdminReq::Sample` rather than hashing full state every second.
Configuration, seed and raw output accompany each result. The interface displays Windows memory
as unavailable and explicitly shows how many replicas participated in a consistency check.

**Limits.** This is still one physical host, using closed-loop clients. CPU load is shared. Native
resource seeding/timer randomness is not a deterministic replay. Phase 2 discovery, P2P and offline
reconciliation remain unimplemented and are listed in the requirements view. The dashboard does
not turn a Phase 1 online resource-version conflict into a Phase 2 disconnected-client scenario.

**Verification.** The 100 Rust tests and five dashboard validation/statistics tests pass. Chromium
exercised actual incident submission and retry, client load edits, node silence/recovery, a four-run
comparison, exports and mobile layout. Seven further presets were exercised in nine actual runs,
including pre-vote and durability variants. Independent recomputation checked all 13 campaign
runs with zero numerical disagreements. These short application checks are not report-quality
performance evidence; larger repeated experiments and six physical machines remain necessary.

---

## 15. Closing the open Phase 1 items that need no real machines (2026-10-20)

### D69. A test for D50, a measurement fix, real CPU load, and election overhead (2026-10-20)
- **D50 now has a test.** `Node::assemble` builds a node without its listener and planner threads
  (`start` calls it), so a unit test can apply log entries to one node and count the jobs it starts.
  `a_conflicting_completion_in_the_log_twice_starts_one_new_plan`: two requests plan against one
  pump, the other plan takes it, and this node's completion is committed twice; both copies
  conflict in the state machine, one new plan starts. Removing the `awaited` guard makes it fail
  (added to `tools/mutation_check.py`).
- **`coordinator_gap_ms` was wrong in `periodic` runs.** rm-load excludes the silenced peer only
  when it injected the fault itself; with agreed faults it does not know the victim, so the
  victim's own silence (up to 20 s) was counted: 11.4 s on average in `sim-final3/periodic`. No
  document used that value. The node now does not time a leaderless period that begins while it is
  silent, and drops one that is open when its silence starts. Checked with 10 new `periodic` runs (`results/check-d68`): 7-14 ms where an
  election happened, 0 where none did. Only that column is read from those runs: the log sync was
  1.9-2.1 ms that day against 4-4.5 ms on Oct 19, so their throughput is not comparable.
- **Real CPU load on one peer** (`cpuload`, new in `experiments.sh`). Four busy threads on node 3,
  which has four cores of its own on the emulated machines, instead of the added delay of
  `imbalance`. Known-issues item 6 said this was meaningful only on separate machines; with each
  node pinned to its own cores it is meaningful here too. 30 runs per policy, 16 users,
  `results/sim-final4`: bidding 722 +- 22 requests per second, p99 47 +- 2 ms, and
  the loaded peer gets 20% of the work; random 587 +- 6, p99 63 +- 2 ms, 33%; highest-ID 225 +- 14,
  p99 95 +- 6 ms, 100%. No failed request, no election, all 90 runs consistent and verified against
  their raw data. Bidding sees the load through the node's own CPU time, which includes the busy
  threads. The gain is smaller than with the added delay of `imbalance` (751 against 96), because
  a node with four busy threads on its four cores still finishes plans, only more slowly, while
  the added delay holds every plan back by 60 ms.
- **False suspicion under load.** The other half of item 6: in the 630 healthy `scale` runs of
  `sim-final2`, up to 128 users, no peer was suspected and no election started (0 reassignments,
  0 elections). The 400 ms suspicion timeout holds at that load.
- **Election overhead,** from `sim-final3/failure` (one coordinator silenced per run, 30 runs at
  each load): exactly one election per fault; 6.6-7.6 vote messages (250-290 bytes) per election;
  the peers that stayed up were without a coordinator for 12 ms on average (at most 29) after
  giving up on the old one. The outage clients see (about 225 ms, D64) is mostly detection, the
  election timeout. On a healthy cluster no election runs; the steady cost is bidding, about 5.7
  messages per request.
- **Bid age grows with load:** about 6 ms at 8 users, 22 ms at 32 and 70 ms at 64 (`sim-final3`),
  10.5 ms in `cpuload`. At high load a peer is chosen on measurements that much older.
- **Checks on Oct 20:** 101 tests pass in release and debug builds (80 unit, 1 rm-ctl, 7 rm-load,
  13 end-to-end), the seven examples run to completion, `cargo fmt --check` is clean, and the
  mutation check catches all 30 mutations. `cargo clippy` reports only style suggestions (mostly
  `map_or` that could be `is_some_and`); they are left, because two mutation patterns match that
  text. All of it is repeated by `tools/close_phase1.sh`.
- **A stale release build after the mutation check.** The mutation check leaves the release build
  compiled from its last mutation. `rsync -a` then copied the correct sources back with their older
  modification times, and cargo, which rebuilds by modification time, kept the mutated build: the
  D50 test failed in `~/rm-test` while the sources were right. The measurements were not affected
  (they ran in `~/rm`, before the mutation check). `tools/mutation_check.py` now removes the
  crate's release build when it finishes.
- **Merged with the dashboard (D68)** on Oct 20; both entries were numbered D68 at first, and this
  one became D69. The merged code builds without warnings and the 101 tests pass.

### D70. Audit dashboard experiments against their raw evidence (2026-10-20)

The user requested extensive testing following the supplied slides, investigation of surprising
results, fixes, and a report. The saved evaluation plan uses fresh state, 30 repetitions per main
condition, paired workload seeds and randomized condition blocks. Fixed-budget comparisons use
10,000 measured requests; scheduled faults use timed windows. The report under
`docs/dashboard-audit-2026-10-20/` contains the actual coverage and run-level intervals. Raw
requests, timelines, commands, event logs, before-fix reproductions and audit indexes stay local
under ignored `dashboard/runtime/audit-20261020/`.

**Measurement fixes.** A 50-request imbalance run ended after 0.123 seconds, before its scheduled
slowdown. Scheduled conditions now require timed runs, with sufficient observation for recovery.
The requested campaign seed was also ignored: 1234 became 1. The campaign now preserves the
starting seed and increments per repetition. Conditions are shuffled within each seed block.
The plan pins startup settings so a comparison ending with sync or pre-vote disabled cannot
silently change the next experiment. Recorded native settings and injection events are checked.

**Presentation fixes.** Same-policy variants receive distinct, order-stable curve colors. Summary
CSV exports preserve variant flags and workload settings. The inspector calls the native sync
field a terminal sample, rather than a mean, and displays observed coordinator changes. The
report distinguishes completed requests from incident plans with all needs fulfilled, rejected
version races from accepted conflicting reservations, and native metrics from external working
sets. A report link opens the local HTML, figures, CSV and printable PDF.

**An unsuccessful transfer is an outcome.** The audit initially stopped at a delivered transfer
that did not cause a takeover. The coordinator's 300 ms transfer deadline is intentionally bounded;
the trace records 254-337 ms disk-sync stalls nearby, and the coordinator continued serving.
Requiring takeover success confused an observed condition with its outcome. The corrected audit
requires delivery and records takeover frequency separately. The first 12 attempts, including
the unsuccessful handover, remain in the analysis; repetitions 13-30 continue in a second
campaign. The original audit index and cancelled next run are preserved. This avoids retrying
an unsuccessful attempt until the result looks favorable. No Raft rule or timeout was retuned.

**Windows persistence.** A reader briefly held the audit index without delete sharing, and its
atomic replacement raised WinError 5 while native runs continued. JSON persistence now uses
unique temporary files and bounded retries for `PermissionError`, keeping the old complete
document until replacement succeeds. A persistent denial still raises. The audit can resume
its recorded active campaign and collect already completed runs without changing their state
or timing. The original/pending indexes are retained, and temporary/persistent denial have
separate regression tests. The same persistence helper is used for dashboard metadata.

**Censored recovery.** Another new-audit assumption required recovery by the native timing
sample. A pre-vote-disabled peer took 6,138 ms to catch up and recorded 47 election attempts;
its recovery event occurred after the measured window. The later consistency check correctly
waited for three matching replicas. This run remains in the comparison, with its false native
timing-sample recovery flag and separate later event evidence. Fifteen complete seed pairs were
retained and the remaining fifteen continued separately. The guard now requires fault delivery,
while delayed recovery is a measured outcome. Native summaries are not rewritten. The UI and
report make the observation windows explicit, and a regression covers censored recovery.

**Additional checks.** The raw CSV verifier recomputes numerical results. `rm-audit-log` reads a
stopped peer's snapshot and retained log without writing, replays the production state machine,
and separately checks current-attempt and resource-version/lease preconditions for accepted
completions. It does not recheck compacted history or establish which persisted tail entries
were committed. Separate dashboard trials exercise simultaneous starts, quorum loss, stable-ID
retry, delayed old workers and recovery before renewed eligibility. Browser checks cover actual
variant data, exports, stable colors, report assets and mobile layout.

**Interpretation.** Healthy-load metric bidding is not universally faster than random selection.
It avoids an intentionally slow peer, where random and static routing approach the slow peer's
capacity bound. Shared-host disk and scheduling stalls sometimes approach the election timeout;
snapshot encoding also runs on the node event loop. These observations remain in the report,
including outliers and unsuccessful transfers. Three processes on one laptop do not establish
six-machine isolation, real power-loss durability, live reordering or Phase 2 completion.

### D71. Give the actual ballot a fresh deadline after pre-vote (2026-10-20)

**Trigger.** In the dashboard study, pre-vote-enabled run
`cd0ab9ba1e8f49c791c5f0227ee53aad` had a 5,592 ms service gap and repeated pre-vote/ballot rounds
before a coordinator appeared in term 9. The trace did not contain one five-second event-loop
pause. Inspection found that the successful pre-vote path called `campaign` without resetting
the deadline set when pre-vote began. A delayed grant could leave only a few milliseconds for
the actual ballot, including its durable vote writes.

**Reproduction and fix.** The new deterministic test delivers the required pre-vote one
millisecond before the old deadline, then checks that the real candidate survives its full
minimum election interval. The original implementation fails: it has already become a
pre-candidate again. Resetting the deadline immediately before the real election fixes the
test. No majority, persistence or log rule changes. This proves a timing defect; it does not
attribute every millisecond of the observed service gap to that defect.

**Checkpoint verification.** The regression fails before the change. After merging upstream
084b62f, all 104 Rust tests pass sequentially (81 library, two retained-log auditor, one rm-ctl,
seven rm-load and thirteen end-to-end); 14 dashboard tests, formatting, JavaScript syntax and
actual-data Chromium checks pass. One periodic integration test initially observed one rather
than two silences in eight seconds during the parallel suite; it passed in isolation and in the
full serial suite. Both outcomes are retained. Dedicated protocol trials and the fresh 60-run
paired performance retest remain pending at this interim publication.

**Report rendering.** Chromium caught leading blank lines being treated as raw Markdown tables
and figure links. The generated-block renderer now strips those boundaries. Exported PDF
pages were inspected for readable tables and figures.

**Measurement revisions.** Existing broad-matrix measurements use the original native
executables. Their hashes were retained and verified unchanged during the narrow library/bin
test commands. Remaining original-matrix runs will keep those executables; the focused
post-fix campaign rebuilds all executables and is reported separately. This preserves the
diagnostic evidence and avoids silently mixing binaries within one comparison.

### D72. Complete the Windows dashboard evaluation and preserve adverse outcomes (2026-10-20)

**Coverage.** The completed local report records 702 controlled runs and 9,978,139 measured
completed operations, independently recomputed from raw request CSV. No request failed and
no replica divergence was observed: 700 runs compared all three replicas; two final periodic
faults were still active when only two replicas were compared. There were 90 additional
protocol trials: 30 simultaneous starts, 30 majority-loss/stable-ID retries and 30 delayed old
workers. All completed their stated checks. The stopped-log auditor checked 2,106 node
logs and 8,570,765 per-log accepted completion preconditions, with no failed audit. These
checks can repeat a completion across replicas; compacted history is not independently
rechecked, and persisted tails can include uncommitted entries.

**Load and fulfillment.** Thirty repetitions per load gave metric throughput of 63.5, 475.8,
1,204.0 and 1,300.9 ops/s at 1, 16, 128 and 256 users. Raising 128 to 256 added 97.0 +/- 89.7
ops/s but increased p99 by 217.1 +/- 98.0 ms (paired 95% intervals). More concurrent clients
therefore gave diminishing throughput gains and longer tails. Metric was slower than random
at 8 healthy users and inconclusive at 64; it is not universally faster. After a 60 ms slow-peer
injection, metric/random/static achieved 786.6/99.4/34.4 ops/s, with 1.4%/32.2%/100% of incident
work sent to the slow peer. The fixed-pool ten-minute run had 57.2% unmet plans; the run with
new offers had 1.5%. A returned answer does not guarantee that all resource needs were met.
Each long condition has one observation, rather than a replicated causal interval.

**Failure and elections.** All sixty 20-second coordinator-silence runs recovered; the worst
observed service gap was 1,448.4 ms. Only 23 of 30 delivered transfers produced an observed
target takeover; all seven unsuccessful attempts remain in the results. In the rebuilt
pre-vote comparison, enabled/disabled mean longest gaps were 257.1/557.7 ms and election
attempts 1.13/38.97 per run. All sixty focused runs recovered. The deterministic before/after
regression isolates the D71 deadline defect. Before/after laptop throughput also changes with
host time and upstream node/measurement changes, so it is not attributed solely to that fix.
Fourteen of thirty cold starts needed term 2, with recorded term-1 ballots from all three peers;
this is consistent with split votes. First coordinator observation averaged 584.7 ms (worst
781), distinct from process-launch/readiness API time. No timeout was retuned to remove it.

**Retention and resource pressure.** After minute two, the fixed-pool run retained roughly
44,000-61,000 requests per peer, with 1,000 resources; the resource-offer run intentionally grew
to about 25,840 resources with a one-hour TTL. Log compaction kept observed tails below about
5 MB. External working sets varied with Windows pressure and resource creation; this does not
prove every internal map is bounded or rule out a leak. Timeline endpoints are asynchronous;
the authoritative later check compares equal applied indexes.

**Verification and presentation.** The release suite passes sequentially: 104 Rust tests,
14 Python tests, formatting and JavaScript syntax. Actual-data Chromium checks pass for
variant separation, CSV/SVG export, filtering, report assets and mobile bounds. A full browser
workflow also passes cluster start, resource/incident submission, stable-ID retry, client-load
editing, silence/recovery, a four-run campaign and raw ZIP export. Those small QA runs are
excluded from the performance matrix. Final mobile QA exposed an unbroken executable hash
extending outside the page; the report now wraps long text. Its PDF is printed and checked.
The initial parallel periodic-test timing failure remains recorded rather than hidden.

**Reproducibility.** Original executables were retained through 642 runs. Before the separate
60-run focused retest, source timestamps were refreshed so Cargo cannot reuse an older build
after source copying (the D69 handover warned about this). Executable/source hashes identify
both revisions. Full raw evidence remains local; Git contains the report and aggregate data.
The checkpoint was published first at the user's request, then these remaining checks ran.

**Still outside the evidence.** Six physical machines, independent disks/network links, real
power-loss durability, live TCP reordering and Phase 2 discovery/P2P/offline behavior remain.
The team must integrate the analysis into its formal report and add actual member contributions.

---

## 17. Raft replaced by a leaderless shared log (2026-10-31)

Everything in sections 1-16 that mentions a coordinator describes the Raft design, which is kept at
the git tag `raft-final` (commit 09c328a) and built from the worktree `../rescuemesh-raft` for
comparisons. The work below is on the branch `shared-log`.

### D73. Raft replaced by a leaderless shared log (2026-10-31)
**Decision.** The three peers keep one numbered log of commands and apply it in order to the
unchanged state machine (`sm.rs`), as before. No peer fills the log for the others: the value at
each position (slot) is decided by its own single-decree Paxos instance among the three peers, and
any peer may propose the next empty slot. A slot holds a batch of up to 512 commands. A slot is
final once two of the three have accepted a value for it. Worker election (bidding, D4), the cost
function, the planner, the client middleware and the workloads are unchanged.
**Why.** The course instructor requires that the cloud peers have no coordinator or leader of any
kind, not even one that only orders updates (confirmed by the team on 2026-10-31). Raft has a
leader by construction, so it had to go.
**Alternatives considered.**
- *Keep Raft:* violates the requirement.
- *Per-record Paxos* (`docs/superpowers/specs/2026-10-31-leaderless-per-record-paxos-design.md`): one
  Paxos register per record (request, resource, ...). Better under heavy contention, because unrelated
  records never collide; but it splits the state into records and needs claiming of several records
  at once (a plan takes several resources), a new recovery and a new consistency check. Much more
  work and risk four days before the deadline.
- *"Announce and do":* a peer that takes work tells the others. Two peers can take the same work or
  the same resource.
- *"Announce and wait for two OKs" with one-time votes:* a tie gets stuck when one peer is down, and a
  vote, once given, can never be changed (Paxos's ballots are exactly what fixes this).
- *Majority locks that expire:* a slow holder overlaps the next one.
- *Agreement of all three, or Lamport-clock ordering:* stops when one peer fails.
- *An external database:* a large extra system that hides the part the course grades.
**What the design keeps.** The deterministic state machine, multi-resource completion as one atomic
conditional command, recovery by replaying the slots a peer missed, the consistency check at the
same applied index, and the durability rule of D9 (a `Promise` or `Accepted` is never sent before
its write is on disk).
**Expected costs, to confirm or refute** (measured in `docs/raft-vs-shared-log.md`, D76):
higher latency (two round trips and two disk syncs per slot, against one of each for a Raft
follower's entry); collisions when several peers propose the same slot; more messages; no "nothing
commits until a new coordinator is elected" phase when a peer fails; agreement work spread over all
three peers instead of concentrated on the coordinator.
**How it was checked.** `src/paxos/tests.rs`: 27 tests (and 6 for its storage), including two randomized ones over 200 seeds
each (loss 15%, duplication 5%, delay up to 25 ms, random silence, restarts, compaction, and power
loss on asynchronous disks) that check after every message that no slot is chosen with two values
and that every node's applied log is a prefix of the others'. Twelve mutations of the critical rules
(ballot comparisons, durable before reply, adopting the highest accepted value, the gap filler, the
majority, the readiness bookmark, the lost-disk rule, the empty slot, the snapshot install) each make a test fail; all 47 entries of `tools/mutation_check.py` are caught.
The 14 end-to-end tests run on real nodes; the four demo scenarios pass on one machine (D76).

### D74. What changed around the shared log (2026-10-31)
- **The coordinator's jobs run on every ready peer** every 50 ms: suspicion, lease expiry, overdue
  work, `Gc`, fault injection. Every command is conditional, so copies are harmless; offsets (a
  second per node ID for `Gc` and the fault timer, twice the lease time for a lease whose plan is
  another peer's) only keep the copies down.
- **Failure detection** uses `Alive` (every 50 ms to each peer, carrying `chosen_upto`): a peer heard
  from not at all for `suspect_ms` (400 ms) is suspected. A node returning from a silence resets its
  clocks for this; otherwise it suspected both healthy peers at once.
- **Readiness.** A returning or restarted peer is ready once it has applied what the first peer it
  hears from had chosen (`chosen_upto` in that peer's `Alive`); that peer and itself are a majority.
  Until then it votes (its disk is intact) but proposes nothing of its own, bids on nothing and
  answers no reads. Then `MarkEligible` and bidding, as D11.
- **Overdue work.** Every eligible peer except the stuck worker opens the round for the next attempt
  on its own clock. `CallForBids` (D49) existed because only the coordinator noticed overdue work and
  could not bid on its own; it is no longer needed and was removed. Under the baselines each such
  peer proposes `Reassign` for the computed winner; a second copy is `Stale`.
- **Status reads** pass a no-op through the log as a barrier and are answered when it is applied.
  Reads and resource offers are taken by the peers in turn: the order of the three peers is drawn
  from a hash of the request ID, and the peer of rank r acts after r x 100 ms. The order changes with
  every request, so no peer is special.
- **Lost disk.** A peer that starts with an empty disk while another reports `chosen_upto > 0` votes
  only after it has caught up from both others and waited 2 s, then refuses ballots below the
  highest round it has seen, plus one. A stricter test (any slot or round seen) was tried first and
  misfired on a new cluster, where a proposal sent before the first `Alive` made the others think
  history existed; the rule is the one in the design. A lost disk can still lose a vote given just
  before the loss: the same class of limit as `--no-fsync`.
- **Results keep their shape.** Message counter classes keep their names: `vote_msgs` now counts
  Paxos phase 1, `append_msgs` phase 2, `Chosen` and catch-up, `snapshot` snapshot transfers, and
  `ping` also counts `Alive`. In `runs.csv` the Raft-only `elections`, `leader_changes` and
  `coordinator_gap_ms` are gone, and `proposals`, `slots_lost`, `paxos_rejects`, `gap_fills`,
  `catchup_slots`, `catchup_snapshots` are added at the end; every other column keeps its name and
  meaning. In `nodes_timeline.csv` the `role` column became `state` (silent, syncing, ready).
  `NodeStatus` lost `role`, `term`, `leader`, `commit` and `last_index` and gained `chosen_upto`,
  `max_slot_seen`, the counters above and `amnesic`.
- **Removed:** leadership transfer (`AdminReq::Transfer`, `rm-ctl transfer`, `rm-load --transfer-at`),
  the Raft flags of `rm-node`, the `prevote` experiment, and the election, transfer and cold-start
  studies. `rm-load --silence-node` takes a node number, `worker` or `any` (a peer drawn from the
  seed); `leader` is refused with an explanation.
- **Tests that changed with the design.** The coordinator hand-over test is gone; "service continues
  while the coordinator is silent" runs once for each peer; "overdue work of the coordinator itself"
  became "overdue work of any peer" (nodes 1 and 3). New: a returning peer goes from not ready to ready
  to eligible while the other two are never suspected; a status read sees a completion that came
  before it; two winners for one request assign once (node-level). Because a slot holds a batch, 300
  offers and 120 simultaneous requests made only 76 slots, so the test cluster's snapshot interval is
  100 instead of 300.

### D75. Two defects found while building, both fixed with a test that failed first (2026-10-31)
- **A status could mix two moments.** The status reported the core's applied index, which counts a
  slot when the core hands it to the node; the node applies it at the end of the event batch. A
  status request handled in between showed the new index with the old state's fingerprint, and the
  end-to-end check reported diverged replicas (1 run in 5 of the periodic-fault test; every
  replicated counter was equal, only the last `Gc` was missing). The Raft build has the same window,
  smaller because only the leader's periodic `Gc` could fall into it. Now the status reports the state
  machine's own index. Test: `status_reports_the_index_its_state_hash_belongs_to`; the end-to-end
  suite then passed 10 runs in a row.
- **An empty slot.** A proposer that had given way to another peer's accepted value, and later found
  no accepted value in a retried phase 1, proposed an empty batch: a slot that applies nothing and
  leaves the state machine's index behind the log's. It now proposes a no-op. Test:
  `a_proposer_that_gave_way_never_proposes_an_empty_slot`.
- **A test that passed for the wrong reason.** The mutation check first missed "majority = 1": in
  `two_silent_peers_choose_nothing` the remaining node had never heard a peer, so its own acceptor
  never voted and nothing was chosen anyway. The test now lets the peers hear each other first, and
  the mutation is caught.
- **Rules checked twice hide each other.** The full mutation check (45 entries) first caught 41. The
  four misses were tests that could not see their rule: a Raft entry still pointed at an end-to-end test
  that no longer runs Raft; the baseline "propose for the winner" path was masked because the winner
  now notices overdue work itself; the not-ready read gate existed twice, so removing one changed
  nothing; and the suspicion-clock reset after a silence was masked by readiness timing. Each got a
  test that isolates it (or the duplicate check was removed), and all 47 entries are now caught.

### D76. First measurements: the shared log against Raft (2026-10-31)
**What was run.** Both builds on the same laptop through the same scripts, alternating between them,
5 runs per configuration (quick mode): healthy cluster at 1, 8, 32 and 64 users, one slow peer, one
CPU-loaded peer, one peer silent for 8 s, one silent for 10 s, periodic agreed faults. 100 runs, no
failed request, every run consistent. Full method and tables: `docs/raft-vs-shared-log.md`.
**Results.** Raft is faster everywhere: 27 against 11 req/s for one user (median 33 against 84 ms),
784 against 279 req/s at 64 users, 280 against 90 with a slow peer, 310 against 93 with a peer silent.
The shared log needs fewer agreement messages per request under load (2.3 against 7.5 at 64 users,
because one slot carries a batch), never elects anything (longest gap when a peer fails 251-288 ms,
against 392 ± 416 ms when Raft's coordinator fails), and a returning peer is ready after 13-15 ms
against 98-622 ms. Both avoid a slow peer (1% of the work).
**Why it is slower.** Each slot needs two disk syncs in a row (the promise and the acceptance), and
syncs take about 11 ms on this laptop's virtual disk, so a request, which needs two slots, pays about
50 ms of disk before its plan. Under load, each peer also has only one proposal in flight (the
starting setting of the design), so commands queue behind it; collisions cost less (0.03-0.14 lost
slots per request).
**Long pauses.** A few runs of both builds paused for seconds (Raft up to 2.6 s, the shared log up to
4.1 s, once on a healthy cluster). Every such run also recorded log syncs of 100 ms or more, and no run
without slow syncs paused that long. The shared log syncs more often and so meets them more often
(12 of 50 runs against 4 of 50). Correlation, not a proven cause.
**Tie-break.** Equal rounds are broken by node ID, so in a collision node 3's proposal wins more often.
It is not a role (node 3 has no duty the others lack, and loses to any higher round), but it is an
unevenness; the work shares stayed even (about 0.33 each).
**Open.** Let each peer have a few proposals in flight (the design allows about 4, after measuring),
and repeat on a machine with a faster disk. Neither has been done yet.

## 18. The directory and resource-decided claims (2026-10-31)

The instructor's sketch for "no coordinator": users and resources are both clients; resources
register their zone and capabilities in middleware; servers find them there and assign them. This
section is that middleware. It sits on the shared log of section 17 but does not go through it.
The design is explained, with an example, in `docs/directory-design.md`.

### D77. The directory: a full copy on each server, kept in step without the log (2026-10-31)
**Decision.** Each of the three cloud servers keeps the whole directory in memory. Each row has one
writer, its client. The client adds 1 to its version on every change, sends every update to all
three servers, and re-sends its full row every 2 s. A server keeps the highest `(incarnation,
version)` and deletes a row after 6 s without hearing from its client, on its own clock. A server
that returns after being silent copies a peer's table and waits one heartbeat period.
**Alternatives.**
(a) A separate broker process: a single point of failure that decides alone, i.e. a coordinator
again, which the instructor ruled out.
(b) Partitioning by zone, each zone with a home server: a per-zone coordinator, which needs
failover when its server goes silent.
(c) Every update through the shared log: each one a Paxos round (two round trips and a disk write
on each server). At 1,000 clients re-sending every 2 s that is 500 rounds per second, competing
with incident traffic.
(d) A hybrid, with membership changes (register, leave) through the log and heartbeats in memory:
more code, and it still needs the expiry argument for clients that stop without a word.
**Why.** With one writer per row and a version that only goes up, the copies need no agreement
between servers. Each applies the highest version it has seen, and the heartbeat repairs any lost
update within one period. The table only finds candidates; the resource decides (D78). So a copy
that is briefly behind costs at most one refused claim, never a resource given to two requests.
**Course grounding.** Ch. 2 slide 19 (provider, broker, requester), Ch. 2 slides 10-11 (one service
on several servers, replicated), Ch. 2 slide 46 (discovery service). Details:
`docs/directory-design.md` section 8.

### D78. Claims are decided by the resource (2026-10-31)
**Decision.** A claim goes to the resource's own address, from its directory row. The resource holds
each item for at most one `(request, attempt)` at a time, for `lease_ms` on its own clock, and
refuses other requests while it is held. A newer attempt of the same request takes over; an
attempt lower than one already seen for that request is refused. A release counts only if it names
the holder. Every change of holder changes the owner's row (availability, version + 1). A plan
that needs several items claims all of them; if one is refused, it releases the others and plans
again without that item.
**Alternative.** Leases in replicated state through the log, as Phase 1 does with resource versions
(D16): a plan is accepted only if every resource version still matches.
**Why.** There is one authority per resource, the resource itself, so the servers need no agreement
about who holds what. The same messages serve a user client that claims a resource directly, the
"client to resource" path in the instructor's sketch. Leases end on the resource's own clock, so
no server has to expire them, and a claiming server that dies simply lets them run out.
**Cost.** A resource must be online to be claimed. A plan costs one extra round trip per owner
before `Complete` is proposed (to be measured at stage D).

### D79. Incarnations, the attempt rule, and one listener for many simulated resources (2026-10-31)
- **Incarnation.** The version alone cannot tell a restarted client (version 1 again) from old news.
  The client's start time in ms is its incarnation, compared before the version. Two live
  processes with one ID show up as two incarnations that alternate. The higher one is kept, and
  each update from the lower one is counted and reported to the node's event log. A late message
  from a client's previous run also counts once; a duplicate registration counts once per heartbeat.
- **Attempt rule.** An owner remembers the highest attempt it has seen for each request (for
  `retain_ms`, 60 s). It refuses lower attempts on **all** of its items, not only on the item the
  newer attempt holds. An attempt number only goes up when the log reassigns the request, so a
  lower attempt's plan cannot be accepted anyway.
- **Simulation shortcut.** One `rm-load` process may host many resource clients behind one listener
  and route claims by client ID. Their rows share `host:port`. Allowed by the project text for
  simulation, and listed in the known issues.

### D80. Heartbeat 2 s, expiry 6 s (2026-10-31) - values chosen, not yet measured
**Decision.** Defaults of 2,000 ms between heartbeats and 6,000 ms to expiry (three missed
heartbeats). Both are command-line flags (`--dir-heartbeat-ms`, `--dir-expiry-ms`, D82).
**Why these.** Three missed heartbeats before a row is deleted tolerates two lost messages in a row.
At 1,000 clients, 2 s gives 500 updates per second per server.
**To do at stage D.** Measure convergence (update until all three servers hold it, with and without
loss), heartbeat overhead (messages, bytes, CPU per server), and the time a stopped client stays
visible. Then record the values and the numbers behind them here.
**Answered (D83), on one laptop.** 0.49 messages and about 50 bytes per second per client per
server; with 20% loss 88% of updates reach all three within one heartbeat. Both values are kept
until the run on the physical PCs.

### D81. Found while building the cores (2026-10-31)
- **Two kinds of remembered keys.** After a `Leave`, a server remembers the key and accepts only a
  higher one. After an expiry it accepts the same key. A client that was cut off still sends the
  version it had, and must come back. Both are forgotten after 30 s.
- **A returning server merges, it does not replace.** It applies each of the peer's rows like an
  update, so it never takes an older version than the one it has. The peer sends ages ("last heard
  4,000 ms ago"), not timestamps, so expiry stays on the receiver's own clock (D44).
- **The plan number (bug found by the randomized test).** Plan 1 of request R fails and releases
  item X; plan 2 of the same attempt claims X again. If plan 2's claim reached the resource first,
  the answer was "the same grant"; plan 1's release, arriving next, then ended plan 2's lease
  without plan 2 knowing. Claims and releases now carry the plan number, and a release counts only
  if its plan is not older than the holder's. With this check removed, the test finds two requests
  counting on one item.
- **A repeated claim gets the time left (bug found by the randomized test).** The first version
  answered a repeated claim with the full `lease_ms`. A later plan of the same attempt then counted
  a lease that ended after the resource's. The answer now carries the time left. The claimer
  counts from its first send, which is never later than the grant. With the full `lease_ms`
  restored, the test again finds two requests counting on one item.
- **A failed round releases the unanswered items too,** because a claim can arrive although its
  answer is lost. A grant that arrives after the round is over is released at once.
- **Refusals carry the owner's row version and how long the holder has had the item.** With the
  claimer's own record of when it read the directory, stage D can split refusals into "stale
  directory" (the hold began before the claimer's read) and "genuinely held" (two claimers at once).
- **Capabilities are a 64-bit set.** Bits 0-9 are the resource kinds; the rest are free for user
  skills. It keeps rows small, which matters for the heartbeat overhead.
- **Tests.** Two randomized tests over 200 seeds each, plus 18 focused tests. Network: delay up to
  200 ms (which reorders), 10% loss, 5% duplication. Over all seeds, the directory test ignored
  1,897 older updates, restored 316 tables, expired 2,318 rows and checked 376,327 times that a
  stopped client was gone. The claim test ran 16,564 rounds that held everything and 29,166 that
  failed, with 4,858 takeovers, 4,545 superseded refusals and 16,417 lease expiries. Twelve rules
  were each removed in turn, and a test failed every time (`tools/mutation_check.py`, D82).

### D82. Directory mode: plan from the directory, claim, then propose (2026-10-31)
**Decision.** A node started with `--resources directory` (the default stays `cloud`) works a request
like this:
1. It plans from its own copy of the directory: every resource its owner shows as free, minus those
   this node is claiming or holds, and minus those refused to this request.
2. It claims every resource in the plan from its owner (D78).
3. Once all are granted, it proposes `CompleteClaimed { request, attempt, plan, claimed }`, but only if
   at least `--claim-margin-ms` (500 ms, at most half the lease) is left on its own count.
4. The log accepts it if the request is known and not completed and the attempt is current, with one
   `claimed` entry per plan item and none twice. It checks no resource and keeps no lease: the owners
   hold them.
5. The node keeps the leases only if the log now holds this round's plan. It releases them at once if
   the attempt was replaced, the request is unknown, or another attempt's plan was accepted. A
   duplicate of its own accepted plan keeps them. A finished request cannot be reassigned (`sm.rs`,
   `reassign`), so its attempt names the plan that was accepted.
6. After a refusal, or with too little time left, it releases, waits 10-60 ms, and plans again without
   the refused resources: at most three more plans (as for a conflict, D50), then a plan that claims
   nothing and escalates.
**Why a new command and not a changed `Complete`.** The existing mode keeps exactly the checks of
D16. `CompleteClaimed` is the last variant of `CmdKind`, so logs and snapshots written before can
still be read. A plan item names its owner (`resource` is the owner's client ID); the item number is
in `claimed`, in the log entry. Storing it with the result too would change the state machine's
layout, and data directories written before could no longer be restored.
**Why the margin.** A lease starts when the owner grants it, not when the log accepts the plan. The
default `lease_ms` is 1,000 ms, and a whole request on the shared log takes 645-991 ms at p99 under
load (D76), so a plan could be accepted after its leases ended. If acceptance still comes after the
node's own count has run out, it counts a late acceptance and writes an event. The value is a
setting, to be chosen from measurements on the machines of the final tests together with `lease_ms`
(`rm-ctl config --lease-ms`). Approved 2026-10-31, as a setting rather than a value the node adjusts
on its own: simpler, and the PC measurement is needed for the report anyway.
**Integration.**
- Directory traffic goes through the same silent switch as everything else (D22). A silent server's
  copy misses updates and expires its rows; on its return it asks both peers for their tables and
  merges them (D81).
- A copy answers queries, and in directory mode its node takes work, only once settled: one
  heartbeat period after it started or took in a table.
- A claim's answer is urgent in the event loop: its lease is already running. Directory updates and
  queries are load.
- Claims go over one link per resource listener, opened on first use, lossy like the peer links (D20).
  A claim for an owner the node's copy does not hold counts as refused.
- Counters: `NetCounters::dir_in`, `dir_out`, `claim`; `NodeStatus::dir_*` and `claims`. Tools:
  `rm-ctl dir status|query|check`, `rm-load --resource-clients N`, and `rm-audit-log` checks
  `CompleteClaimed` by attempt.
**How it was checked.** `tests/directory.rs`: six end-to-end tests on three real nodes (500 clients
register and every copy answers six queries the same; a silenced server recovers its table; a
stopped client expires within expiry plus a heartbeat and a leaving one at once; a zone move; two
claimers, one granted; every resource in an accepted plan was granted to that request and attempt).
Node tests: a plan the log does not accept releases its leases, an accepted one keeps them, a grant
with too little time left is given back, a refused resource is left out of the next plan, only a
settled copy answers. On three local processes (no fsync) with 2,000 resource clients and 16 users:
924 req/s, no failure, 8,243 claim rounds, 0 late acceptances, and the three copies counted the same
2,016 rows added, 39,143 changed and 2,016 left. With node 2 silenced for 10 s its copy expired all
1,016 rows and was restored from a peer on return; `rm-ctl dir check` then showed one hash.

### D83. First measurements of the directory, and a returning copy that answered too early (2026-11-01)
**What was run.** `tools/dir_measure.sh` in quick mode on one laptop (Apple M4, 10 cores, other
programs running), all nodes and clients over loopback, fsync on, 5 runs per configuration. Full
tables and method: `docs/directory-measurements.md`. No network delay is in any of these numbers.
**Results.**
- Query, first of three answers: under 0.2 ms for zone and capability queries at up to 5,000 clients;
  "who is online" at 5,000 clients 0.68 ms at p50 (it returns every row).
- Convergence: 0.38 ms without loss. With 20% of the client's messages lost per server, 49% of
  updates at once, 39% at the next heartbeat (2 s), 12% later: what the rules predict (51%, 11.5%).
- A server silenced for 20 s loses every row; on its return its hash matches its peers' after 11 ms
  (it merges their tables), and it answers again one heartbeat (2,008 ms) later.
- Heartbeats: 0.49 messages per second per client per server, 101 bytes each; at 5,000 clients
  0.25 MB/s and about 1.2% of one core more per server.
- Claims: a user claiming directly 0.07 ms at p50. Servers in incident service: 0.14-0.20 ms to hold
  every item; 0.4-1.3% of requests planned again after a refusal; almost every refusal was two
  claimers at once (11.0 of 11.2, 38.8 of 40.4 per run), not a stale copy.
- Incident service, before (the shared-log build) and after (this build in cloud and in directory
  mode): no difference within the confidence intervals at 16 and 64 users, no failed request. In
  cloud mode the log rejects 52-226 plans per run for a resource taken first; in directory mode the
  resource refuses at once instead (11-40 per run).
**Late acceptances.** 5, all in one run that paused for 3.7 s with three disk syncs of 100 ms or
more: plans claimed before the pause were accepted after their 1 s leases ended. The margin cannot
cover a pause longer than the lease; the counter reports it.
**A bug found by the recovery measurement.** A copy returning from a silence counted as settled
until a peer's table arrived, a few milliseconds in which it held only unexpired rows and would
have answered queries from them (two of five runs showed "settled" 4-5 ms after the silence). It is
now marked behind for one heartbeat as soon as the silence ends (`Directory::mark_behind`), as the
design says. `node::tests::a_copy_returning_from_a_silence_answers_no_query_for_a_heartbeat` fails
without it, and the mutation check has the entry. The recovery numbers above are from after the fix.
**Also added.** Refusals are split into "stale directory" (the holder had the resource before the
server read its copy) and "two claimers at once"; `runs.csv` has the claim counters as its last
columns; `rm-dirbench` runs each measurement.
**Values.** Heartbeat 2 s, expiry 6 s, margin 500 ms, lease 1 s are kept. The margin and the lease
must be set from the run on the physical PCs, where claims and log rounds include the network.

## 19. Choosing the worker without the log (2026-11-01)

In a meeting on 2026-11-01 the instructor said that choosing the worker needs no coordination step:
every server announces its cost by bidding, the lowest cost is then known to all, and **the server
that knows it is the cheapest starts planning right away**, with no further round to confirm the
assignment. When a server is detected as crashed, the others re-bid its requests. A shared log is
still wanted, so that a server returning from a failure can catch up. Until then the log sat between
winning the bid and starting to plan (`Assign`, D73), and between finishing and answering
(`CompleteClaimed`, D82). The work is on the branch `direct-bidding`; the tag `log-in-path` keeps the
build before it, for comparison. It applies in directory mode (`--resources directory`); cloud mode
keeps the path of section 17 (D92). How it works, in one place: `src/node/direct.rs`.

### D84. The cheapest bidder starts planning at once (2026-11-01)
**Decision.** Bidding is unchanged (the cost, the 20 ms window, the winner rule of D4), with two
differences. The candidates are this server's own list of working servers (D88), not the log's
eligible set; and the server that decides it has won enqueues the plan at once. In directory mode
`Assign`, `Reassign` and `CompleteClaimed` are no longer proposed. A bid also carries the server the
attempt leaves out, because no log record names the previous worker any more; a server that has not
suspected it yet can then join (D88). A server bids only if it holds the incident, that is, if it
received the client's multicast: it needs a waiting connection to send its plan to anyway. Bids that
arrive before the multicast are kept and used when it arrives. `Policy::StaticId` and
`Policy::Random` work the same way: the winner computed from the server's own list starts at once.
**Why.** The instructor's model; the log round before planning was the step he objected to.
**Alternative.** Keep `Assign` (the tag `log-in-path`): a winner is certain, but every request pays
two Paxos rounds (two disk syncs each, D76) before its plan starts.
**How it was checked.** `node::direct::tests`: the winner starts without any log entry being
applied; early bids are kept; the baselines start the winner of the server's own list. End to end:
`tests/direct.rs::every_request_ends_with_exactly_one_taken_plan`. Measured: D94.

### D85. A late bid is not ignored: a cheaper one stops the plan in progress (2026-11-01)
**Decision.** After deciding, a server keeps the round open until the request is confirmed. A bid
for the same attempt that arrives after the decision makes it compute the winner again over every bid
it now knows, with the same rule. If it was planning and the new winner is another server, it stops
(D91) and releases its claims. Adding bids can only move the win to the new bidder (the minimum of a
larger set is the old minimum or the new element), so a server that decided another server won can
never become the winner through a late bid. **Builder's call:** a plan already sent to the client is
not stopped; the client decides (D86). Bids that arrive from a suspected server are not counted.
**Why.** Bids go over TCP, so one is lost only when a link is down; the real case is a late bid (a
busy server, a slow network, or the request reaching the servers at different times).
**Alternatives.** (a) Wait for every bid unless that server is suspected: fewer duplicates, but
requests wait up to 400 ms while a server is failing. (b) Let both plan and keep whichever finishes
first: late bids mostly come from busy servers, and duplicate work makes them busier.
**How it was checked.** `a_cheaper_late_bid_stops_a_queued_job`, `..._a_running_job`,
`a_late_bid_does_not_stop_a_plan_already_sent`, and the property test
`a_server_that_decided_another_won_never_wins_through_a_late_bid` (2,000 random bid sets). End to
end, `late_bids_from_a_server_the_requests_reach_late`: a relay delays the client's messages to node 3
by 40 ms, so nodes 1 and 2 decide without its bid; late bids arrive and some stop a plan. Counter
`late_bid_stops` (and `late_bids`).

### D86. The client middleware chooses the plan (2026-11-01)
**Decision.** The planning server, once its claims are granted with at least the claim margin left
(D82), sends its plan straight to the client (`OpResult::Plan { plan, worker, attempt }`). Only the
planning server sends a plan; every server keeps its waiting connections until the request is
confirmed. The client middleware takes **the first plan that arrives**, even if it is not the
cheapest bidder's. Before handing it to the application it sends `Take { request, worker, attempt,
plan }` to all three servers, and re-sends to each until it acknowledges (`TakeAck`), with the
request's backoff, until the request's deadline. A later plan from another server or attempt is
answered with `NotTaken`, naming the plan taken; a later copy of the taken plan is a duplicate, as
before. On `Take`, the taken worker keeps its claims (they run out at the owners); every other server
stops planning the request, releases its claims and forgets its round; every server acknowledges. On
`NotTaken` the server releases and records the outcome. A retry of a confirmed request gets the
stored plan; a retry of a request whose plan this server has sent but not seen confirmed gets that
plan again. In cloud mode every server answers with the plan the log accepted, so the copies are
duplicates; servers acknowledge `Take` and change nothing.
**Why.** Without the log, two servers can believe they won (a late bid after a plan was sent, a wrong
suspicion), so someone must choose one plan. The client that asked is one decider per request, and
not a coordinator: each client decides only about its own request.
**Alternatives.** (a) Paxos (the log): the step the instructor objected to. (b) The servers converge
on the lowest bid's plan: an answer can change after it was sent. (c) A plan is final after a fixed
wait: wrong exactly when a server is slowed, which the demonstration does on purpose. (d) Each server
takes "the first plan" it sees: every server sees its own plan first, so this needs consensus again.
Chosen: the requesting client. Precedent: the Contract Net Protocol (R. G. Smith, IEEE Transactions on
Computers, 1980), where the task's announcer awards the contract; here the award comes after planning,
so planning still starts at once. **First or cheapest plan:** the first to arrive (speed over cost).
**Builder's calls.** `Take` is sent before the plan is handed over and re-sent from a background task;
a server that has not acknowledged by the request's deadline is given up on (`take_unacked`); the
taken record is kept until that deadline to answer later plans; `NotTaken` is not acknowledged.
**How it was checked.** `client::tests`: the first plan is returned and `Take` sent before (re-sends
are 5 s apart, and it reaches both servers at once); re-sent until acknowledged; stopped at the
deadline; a later plan gets `NotTaken`. `node::direct::tests`: on `Take` the taken worker keeps its
claims and every other server releases its own; `NotTaken` releases; a retry gets the plan already
sent; a `Take` after the lease counts a late acceptance. End to end: every request ends with exactly
one taken plan, and every server's record of it is that plan.

### D87. A server that knows the outcome answers a re-bid (2026-11-01)
**Decision.** A server that has the request confirmed and receives a bid for it (any attempt) answers
the bidder with `AlreadyTaken { request, worker, attempt, plan }`; the bidder treats it like `Take`.
The client's `NotTaken` is then needed only if every server missed the `Take`. Counter
`already_taken_replies`.
**Alternative.** Ignore the bid: the re-bidder plans for nothing and locks resources for a while.
**How it was checked.** `already_taken_stops_a_rebidding_server_before_it_plans` (two nodes in one
test, the messages carried by hand); `a_confirmed_request_is_never_rebid`.

### D88. Failure detection and re-bidding without agreement (2026-11-01)
**Decision.** Suspicion is unchanged: a peer silent for `suspect_ms` (400 ms) is suspected; any
message from it counts; `Alive` every 50 ms. But each server acts on its own suspicion and nothing is
agreed. Its own list of working servers is itself, if it can take work, and every peer it does not
suspect that has said it is ready. A peer says so with a flag added to `Alive` (the Paxos core's
`active`: caught up and not silent); a bid from it says so too. On suspecting server X, a server
re-bids every unconfirmed request whose newest attempt it believes X won, as attempt + 1 leaving X
out. A peer that has not suspected X yet joins (the bid names X). If X was alive after all, it keeps
planning its attempt and the client takes whichever plan arrives first. Overdue work: a request this
server believes another server won and that is not confirmed after `work_timeout_ms` (5 s, on this
server's clock from its decision) is bid again without that server. A round in which nobody could
bid is opened again after `assign_timeout_ms` (250 ms), the only use of that flag in directory mode.
`MarkIneligible` and `MarkEligible` are still written to the log, as records nobody waits for, so
that `rm-ctl status` and the fault-injection rule ("only when every server is eligible") keep
working. A suspicion ends when the peer is heard from; within 2 s of the suspicion it counts as wrong
(builder's call). A returning server's own suspicions from before its silence are dropped.
**Why.** The instructor's model. The client's single choice (D86) means a wrong suspicion can only
cause duplicate work, never two taken plans.
**Alternative.** Agreement through the log (`MarkIneligible` applied, then everyone re-bids): what
the build before did; it puts the log back into the failure path.
**How it was checked.** `suspecting_a_server_rebids_exactly_its_unconfirmed_requests_leaving_it_out`,
`a_server_that_has_not_suspected_yet_joins_a_rebid`,
`a_wrong_suspicion_is_counted_and_the_suspect_keeps_planning`, `overdue_work_is_rebid_without_its_worker`.
End to end: `a_server_silenced_under_load_and_its_return` (the other two re-bid its requests; every
request ends with one plan; on its return it is counted again), `a_returning_server_is_counted_once_ready`
(no work for it while silent; counted again once ready). Counters `rebids_after_suspicion`,
`wrong_suspicions`. In the demonstration (scenario 4) node 2 came back ready 116 ms after its silence
and node 1 counted it again about 170 ms later, at its first `Alive`.

### D89. The owner's attempt rule checked: a newer attempt no longer takes over (2026-11-01)
D79 justified the attempt rule with "an attempt only goes up when the log reassigns the request, so a
lower attempt's plan cannot be accepted anyway". That is no longer true: an attempt now goes up on
one server's own suspicion, and the lower attempt's plan can still be the one the client takes. The
check found one rule unsafe. An owner let a claim from a newer attempt of the same request **take
over** an item an older attempt held (D78). Example: the client takes server A's plan for R (attempt
1, holding pump X); server B suspected A wrongly and re-bid R as attempt 2; B's copy of the
directory was a moment stale, so B claimed X and the owner handed X to B; B then got the client's
`Take` and released X. X was free while A's taken plan still counted on it, and another request could
be granted it.
**Decision (approved by the user on 2026-11-01).** A newer attempt does not take over: its claim is
refused `Held` (counted as `refused_same_request`), and it plans without the item. The rest of D79
stays: once an owner has seen a higher attempt it refuses every claim with a lower attempt on all its
items, so a lower attempt that has not finished is refused and stops (a `Superseded` refusal now
stops the attempt instead of planning again); a plan the client already took keeps the leases it was
granted, which run out at the owner.
**Alternatives.** Keep the takeover and let a losing server keep items whose owner appears in the
taken plan (it misses a late-bid stop that happens before the `Take` arrives); or keep it and record
the race as a limit (the end-to-end check "no resource granted to two requests at overlapping times"
could then fail).
**Cost.** After a real crash, the re-bid cannot use the dead worker's held items until their lease
ends (1 s by default).
**How it was checked.** `directory::tests::a_higher_attempt_does_not_take_over_and_a_lower_one_is_refused`;
the randomized claim test now checks that no two claims (not only no two requests) count on one item
at once, over 200 seeds; `node::direct::tests::a_taken_plan_keeps_its_leases_when_a_later_attempt_claims`
plays the race with two nodes and a real claim table.

### D90. The shared log only records (option A) (2026-11-01)
**Decision.** The log stays (`src/paxos/`, `src/sm.rs`), but nothing in the request path waits for
it. Two commands are added at the end of `CmdKind`: `Started { request, attempt, worker, incident }`,
proposed by a server when it starts planning, and `Taken { request, attempt, worker, plan, claimed }`,
proposed by the taken worker when the client's `Take` arrives. Another server that holds the outcome
proposes `Taken` (without `claimed`) only if it has not been applied after its turn (100 ms times one
plus its rank, the mechanism of status reads), so normally there is one proposal per fact. The state
machine records facts and never refuses one because of order: two `Started` for one attempt (a late
bid) are both counted; a `Started` creates the incident and the open request, or raises the attempt;
a `Taken` completes it, also before its `Started`; a second `Taken` equal to the first (ignoring
`claimed`) is a duplicate, and a different one is `Conflict`, changes nothing, and is counted
(`accept_conflicts`, an `accept_conflict` event). Both reuse the existing request records, so data
written before stays readable. Everything else stays in the log as before (`SetConfig`,
`FaultInject`, `Gc`, `MarkIneligible`/`MarkEligible`, cloud mode).
What the log is for: a returning server catches up from it and learns every outcome it missed
(applying `Taken` stops its own plan exactly as a `Take` would); retries and status reads answer from
the server's own record first, then from the log; `rm-ctl check` compares the state at one applied
index as before and, in directory mode, the servers' records of which plan was taken (requests not
yet confirmed everywhere may differ). Each server forgets its records `retain_ms` (60 s) after the
outcome, as `Gc` does in the log.
**Priority.** In directory mode only `Alive` and catch-up (`CatchUp`, `Slots`, `Snapshot`,
`Compacted`) stay urgent in the event loop; `Prepare`, `Promise`, `Accept`, `Accepted`, `Reject` and
`Chosen` wait behind bids, client traffic and finished plans. Cloud mode keeps D29's order. Installing
a snapshot in directory mode no longer touches claims or rounds (it used to settle them against the
log).
**A switch for the measurement.** `rm-node --record background|off` (default `background`); `off`
proposes neither command.
**Alternatives.** Option A, Paxos with nobody waiting (chosen for now); option B, each server keeps
its own list of facts and a returning server copies what it missed from a peer, without Paxos. The
user decides between them from the measurement (D94); option B is not built.
**How it was checked.** `sm::tests`: `started_records_every_fact_and_never_refuses_one`,
`a_repeated_taken_is_a_duplicate_and_a_different_one_a_conflict`, `a_taken_before_its_started_is_recorded`,
and both randomized state-machine tests now draw `Started` and `Taken` too. `node::direct::tests`:
`the_winner_records_started_and_the_taken_worker_taken` (and nothing with `--record off`),
`another_server_records_taken_only_if_it_is_not_applied`,
`a_taken_record_from_the_log_stops_a_server_that_missed_the_take`,
`installing_a_snapshot_keeps_a_directory_mode_plan_and_its_claims`, `in_directory_mode_the_log_waits_behind_load`.
`rm-audit-log` counts the new records and refuses a log with two different taken plans for one request.
End to end, every test of `tests/direct.rs` waits until the log has recorded every outcome on every
node and then checks the state hashes and the outcome records.
**Measured (D94).** Against no recording at all, A's p99 is within 10% at 8-128 users and 1 ms higher
at one user; it costs 3-12% more CPU, about one Paxos message per request, and a record log up to
0.5-0.7 s behind.

### D91. Stopping a plan (2026-11-01)
**Decision.** A job still in the queue is skipped when its turn comes: the "still mine?" check
(`job_input`) refuses a job that was stopped, replaced, or whose outcome is known (`jobs_stale`). A
running job has a cancellation flag shared with its planner thread, read once per travel-time
scenario in `planner::plan_until` (the planner's algorithm is unchanged); a cancelled job returns
early and is discarded (`jobs_cancelled`). The artificial slowdown (`rm-ctl slow`) is cut short the
same way. Either way the claims of the plan are released.
**Alternative.** Let a running plan finish and discard the result: simpler, but a busy server keeps
working for nothing.
**How it was checked.** `planner::tests::the_planner_returns_early_when_cancelled` (effort 100,000
returns in under 50 ms); `a_cheaper_late_bid_stops_a_running_job`.

### D92. Directory mode only; a client that crashes before `Take` is not handled (2026-11-01)
**Decision.** The new flow applies with `--resources directory`. Without the log, nothing in cloud
mode would stop two different requests on two servers from taking the same resource, because cloud
resources have no owner; in directory mode the owner grants the first claim (D78). Cloud mode keeps
the log path of section 17 in the same binary.
**Resources, alternatives.** The owner decides (chosen); a server that owns each resource (stuck
while that server is down); Paxos for the pool (keeps the log in the path).
**Not handled.** A client that crashes before sending `Take`: the request stays open until the client
retries with the same request ID (then a server that knows the outcome, or whose plan is out,
answers). The planning server keeps its claims until their leases run out. A real rescue system would
need a fallback (for example the servers making a plan final themselves after a long timeout); it is
not built (`docs/known-issues.md`).

### D93. Found while building (2026-11-01)
- **Two servers on one attempt shared a grant (fixed; the claim protocol changed).** The owner named a
  hold by `(request, attempt)`. Without the log two servers can plan the same attempt (a late bid
  after a plan was sent), and the owner answered the second server's claim as "the same grant again".
  The loser's release (after the client took the other plan, or after a refusal elsewhere in its
  round) would then end the winner's hold. Found while reading the owners' log of claims for the
  failing check below: that run had not hit it, but nothing prevented it. The owner now records who claimed (`Claimer`), refuses another
  claimer of the same attempt like a newer attempt (D89), and a `Release` names its claimer and counts
  only for the holder. Test that fails without it:
  `directory::tests::two_servers_on_one_attempt_do_not_share_a_grant`.
- **The end-to-end check was first wrong.** It recorded every release by `(item, request, attempt)`,
  so a plan that failed and released an item, followed by a later plan of the same attempt that held
  it and was taken, looked like a taken plan losing its item. The owners' log of the claims showed the
  real order (server 2's plan 1 granted and released; server 3's plan 1 the same; server 3's plan 2
  granted and never released). The record now keeps each hold with its claimer, in order
  (`ClientHost::hold_log`), and the check looks at the taken worker's last grant.
- **A snapshot would have released a plan the client may take.** Installing a snapshot used to settle
  every claim round against the log; in directory mode the log decides nothing, so this would have
  released the claims of a plan in flight. Now skipped in directory mode (Review Focus of the plan;
  test above).
- **The log behind the load.** On one laptop at about 380 req/s with no fault, the oldest record
  waited up to about 2 s: all three servers now propose a steady stream of records, and with the Paxos
  phases behind the load in the event loop, proposals collide and retry (87 of 409 proposals lost
  their slot in a 6 s smoke run). Nobody waits for these records; D94 measures the cost. `log_lag_ms`
  counts commands still queued in the proposer as well, so it is not cut off when a node stops
  re-sending one after 40 tries (6 s).
- **The four node tests of D82** drove directory mode through `Assign` and `CompleteClaimed` in the
  log. Two became `Take` tests (`on_take_...`); the margin and refusal tests were moved to the new
  flow (`a_grant_with_too_little_time_left_is_given_back`, `a_refused_resource_is_left_out_of_the_next_plan`,
  which also covers a `Superseded` refusal). `settle_claims`, which released claims the log had not
  accepted, is gone: nothing reaches it any more.
- **The mutation check** has 94 entries: the rules of D84-D93 were added (the late-bid stop, `Take`
  sent before the plan is returned, `NotTaken`, the acknowledgement, `AlreadyTaken`, keeping and
  releasing on `Take`, the re-bid's server left out and its own bid ignored, early bids kept, a wrong
  suspicion counted, overdue work, the cancellation flag, the snapshot rule, the priority rule, the
  records, no takeover and no sharing at the owner), and
  the entries whose code changed were moved. All 94 are caught (2026-11-02, on an LF copy of the tree
  on the Linux disk; the originals are written with `\n`).
- **A plan never confirmed held its claim round for ever.** When a client never sends `Take` (D92),
  the job is forgotten with its request after 120 s, but its claim round stayed, and its resources
  looked busy to this server's planner from then on. Now the round goes too
  (`a_plan_never_confirmed_is_forgotten_with_its_claims`).

### D94. Measured: the log in the path, recording in the background, no recording (2026-11-02)
**What was run.** `tools/direct_compare.sh` on one laptop (i7-12700H, WSL2, three nodes and every
client on one machine, fsync on, no network delay): Today (tag `log-in-path`), A (`--record
background`) and Off (`--record off`), directory mode with 2,000 resource clients, 1, 8, 32, 64 and
128 users, 10 s per run, 5 runs per build and level, the builds alternating run by run. 75 runs, no
failed request; `verify_run.py` recomputed every run from its raw requests (0 disagreements). Tables
and method: `docs/direct-bidding-measurements.md`.
**Removing the waits (Today against A).** At light load about 8 times faster: one user, p50 62 ms
against 8.1 ms and 15 against 122 req/s; eight users, 38 against 491 req/s and p99 420 against 80 ms.
The gap closes with load (Today batches more per slot) and is gone past saturation (128 users: p99
666 against 656 ms), where the planners limit both.
**Recording in the background (A against Off).** A's p99 is within 10% of Off's at 8, 32, 64 and 128
users (ratio 0.98-1.00) and 10% above it at one user (10.8 against 9.8 ms); throughput is within the
confidence intervals everywhere. The price is elsewhere: 3-12% more CPU, more disk syncs, about one
Paxos message per request, collisions between the three proposers (75-123 lost slots per run), and
a record log that runs up to 0.5-0.7 s behind. By the rule set beforehand the cost is negligible
except at one user, where it is about 1 ms.
**Limits.** One shared CPU and disk (which makes A look worse than on separate machines), no network
delay (so no late bid happened: the new counters stayed at 0 on this healthy cluster), 5 runs per
point. The lab PCs are still to do. The user chooses between option A (built) and option B (each
server's own list of facts, no Paxos) from this.

### D95. An idle server's service time fades (2026-11-02)
**Found.** In the first run of `scripts/demo-direct.sh` on the six lab PCs (cloud nodes on -28, -29,
-30), node 3 got no work after scenario 2 (60 ms more per plan for 12 s) although it was fast again.
Scenario 1 straight after gave shares 0.50/0.50/0.00, and in scenario 3 node 3 did nothing until node 2
was silenced. Its bid cost stayed at 0.16 against the others' 0.02 (0.18 after 30 s idle);
`ssh-cluster.sh restart 3` brought the shares back to a third each.
**Cause.** Service time is the largest term of the bid (500 of 1000, D63) and an average over finished
jobs (`LoadMon::record_service`, called only from `on_job_done`). A server that wins nothing finishes
nothing, so it keeps the value of its last jobs: 60 ms is 0.3 of the 200 ms limit, 0.15 on the cost,
three 0.05-wide buckets above the others, so it loses every round. The other terms refresh on timers
(CPU and fsync samples, pings, the queue counter). D42 and D63 measured a peer slow for the whole run,
so the time after a slowdown was never looked at; D63's larger weight made the effect stronger. Cloud
mode has the same bid (`make_bid`).
**Decision.** On every CPU sample (200 ms), a node with nothing queued or running that has finished no
job for 1 s (`SERVICE_IDLE_MS`) lowers its service time by one EWMA step (20%): 60 ms becomes about
13 ms in 1.4 s, the node wins a job and measures itself again. A node that is still slow drops out
again after that job, so the price is a few slow requests (0-2 a second on node 3 during scenario 2).
Not chosen: sending an idle node a test job now and then (more code, and a request sent on purpose to
a server that may be slow); resetting the value when an injected slowdown ends (fixes the test only).
**Assessed.** Tests `a_slow_service_time_fades_once_the_node_is_idle`,
`a_node_with_work_in_hand_keeps_its_service_time`, `a_finished_job_restarts_the_idle_wait` (loadmon)
and `a_server_that_was_slow_gets_work_again` (tests/direct.rs: node 3 had 0 of 111 requests without
the change); five mutation-check entries, all caught; the full suite (225 tests) passes. On the lab
PCs: scenario 2 then 1 gave 0.33/0.33/0.34 without a restart, node 3's cost 0.02 three seconds after
the slowdown. The full six-scenario demo had no failed request and every check consistent; in scenario
3 all three servers worked before the fault, longest gap 18 ms against 154 ms, 908 against 861 req/s;
scenario 2's shares were unchanged (0.46/0.46/0.09).
**Limits.** One run each on the PCs. The 1 s wait and the 20% step are first choices, not tuned. The
imbalance study (D42, D63, D64) was not repeated with the change.

## D96 — Physical campaigns, component walkthroughs, and bounded storage replay (2026-11-03)

**Problem.** Repeat the Raft, shared-log cloud and direct directory paths on the six lab PCs,
including failures, and explain the middleware and Incident Processing and Coordination service
in the dashboard. The older dashboard coverage text still described directory features as absent.

**Changes.** The new How it works page has three protocol paths and seven examples each: normal,
slow worker, failure, recovery, quorum loss, retry/competing replies and resource contention.
It distinguishes the IPC service from process IPC (the Python/Rust bridge's stdin/stdout), in-process
channels, framed TCP, planner threads, resource authority and durable storage. Component inspection,
stepping/playback, keyboard access and SVG export work without changing the local engine. Actual
local peer state and the separate physical reports are explicitly identified.

**Physical evidence.** Dedicated directories and port 17401 preserved existing team folders and
processes. Three cloud PCs and three client PCs ran 171 main trials, 27 focused crash/control/stress
trials and six fenced snapshot trials: 204 verified trials / 612 native client runs / 5,268,779 measured
completions, with no failed request or observed replica divergence. Worker policies were metric,
random and static. Focused checks include real SIGKILL/restart, Raft transfer and election flags,
periodic faults, 3,000 users, fast-worker settings, directory queries, update loss and recovery.
The main comparisons have three repetitions; selected stress variants have one and no CI.

**Audit findings.** Four stopped Paxos logs had a gap in their later chosen tail, after the separately
observed common applied index. Full replay refusals remain in the evidence. `rm-audit-log --through`
can now explicitly replay an observed prefix, still checking every retained record for corruption
or conflicting chosen values and refusing gaps inside the requested prefix. All four reconstructed
exactly the captured state hash; their later incomplete tails are not declared safe. Compacted
history and commitment of every retained Raft tail entry remain outside the audit.

Shorter snapshot-configured failures often recovered from retained entries. Six preliminary forced
attempts were retained separately; one did not transfer a snapshot because the peer advanced between
reading its applied index and delivering an SSH kill. The replacement first disables its traffic,
captures max_slot_seen (including unapplied work), kills it, waits until both healthy compaction
bases exceed that frontier, then restarts. All six replacement trials installed a newer snapshot.

**Validation and limits.** Both pinned builds passed their full suites on all six PCs (1,974 test
executions). The edited tree passes 228 Rust tests, 15 dashboard tests and five harness/report tests.
All 99 rule mutations were caught. Chromium checked 21 walkthroughs / 152 steps, mobile layout,
keyboard controls, playback, SVG export and separation of explanation from actual engine state.
612 stopped storage copies were audited; all requested applied prefixes checked safely, with the
four full-tail refusals retained. Raw CSVs were independently recomputed. The resource pool was
finite: 4,360,701 measured plans had unmet needs; 27,954 requests finished after their measured window.
These are not fully resourced-capacity figures, a long soak, physical power-loss testing or proof
against every schedule. No measured protocol was changed. See `physical-audit-2026-11-03/verification.md`
and `physical-campaign.md` for provenance, exact coverage, source/binary identities and cleanup.

### D97 — Expand component internals and directed fault coverage (2026-11-03)

The walkthrough now expands nine component workbenches, with four animated internal
stages each. Editable examples expose fixed-point metric normalization, bucket/nonce
ordering, priority, backoff, frame bytes, worker capacity estimates, quorum boundaries,
nominal route/matching costs, claim/lease fences, and durable catch-up boundaries.
Cloud resource allocation and owner claims use different explanations. Illustrative
inputs stay separate from the live engine. Playback pace, inner replay, collapse,
keyboard interaction and reduced motion are supported.

The protocol models enumerate all 64 directed link graphs: 512 Raft configurations
(two disk models, four pre-vote/check-quorum settings) and 128 Paxos configurations.
Additional real TCP tests cover concurrent duplicate callers, all minority read
boundaries, malformed/fragmented/coalesced streams, and recovery after bad sessions.
WAL parsers are checked at every byte boundary of a short fixture. Local clock offsets
and the boundary of volatile owner grants are explicit tests. Owner restart does not
provide durable lease fencing; it remains an open limitation.

A new six-PC harness uses fixed-destination frame proxies to exercise directional
partitions without modifying the host network. It includes every minority, asymmetric
cuts, one-way isolation, delayed/lost/duplicated frames, rolling and whole-cluster
SIGKILL/WAL restarts, and policy-changing 60 s workloads. Independent audits validate
fault counters and majority progress, raw CSV arithmetic and final state. Physical
results are recorded separately after completion, not inferred from the plan.

The independent audit also exposed a diagnostic gap: `Confirmed` returned only the
volatile cache, omitting outcomes restored from snapshots that `d_outcome` could still
return. The API now includes both retained state and cache entries, with the same
precedence as request handling. `rm-ctl check` requires every requested peer and a
complete agreeing inventory; an agreeing intersection is labeled incomplete. The
runner enforces the same condition. A separate direct-mode retest uses 300000 ms
retention so the 60 s workload does not cross its own diagnostic retention horizon.
This changes diagnostics; worker selection, agreement, resource granting, and client
acceptance remain as before. Original attempts and findings are retained.

D97 validation: 239 Rust tests, 15 dashboard server tests, 12 harness/auditor tests,
and four calculation tests pass. Chromium visits 21 walkthroughs / 152 outer steps,
108 internal stages across all three explanations, editable calculations, keyboard,
mobile, reduced motion, playback and SVG export. Its live-cluster check submits an
incident, checks replicas, and stops the local cluster afterwards.

### D98 — Verify the directional campaign and corrected inventory retest (2026-11-03)

Completed 108 additional six-PC trials / 324 native client streams: the original
81-trial matrix and all 27 direct conditions repeated with D97's corrected
snapshot-outcome diagnostics and 300000 ms retention. They recorded 2,149,948
measured completions, no failed requests, 1,196 late answers and 1,781,006 plans
with unmet needs. All original fault rules, proxy counters, restart identities,
three-peer state comparisons and raw CSV calculations were independently checked.

Six original direct inventory checks failed completeness: all three mixed-soak
and all three rolling-restart trials. Their common cache entries agreed, but that
did not establish complete retained outcomes. Those failures remain in the
original report. All 27 corrected direct retests passed; the rolling-restart
checks included 10,250 outcome rows beyond the volatile caches. The qualifying
81-trial matrix uses the original 54 Raft/Paxos cases and corrected 27 direct
cases, and has 1,411,823 measured completions. Different source/retention variants
are not pooled for performance inference.

All 239 Rust tests passed on each physical PC (1,434 executions), including the
640 directed-graph model configurations. Local checks include 15 dashboard,
15 harness/auditor and four calculation tests. Chromium verifies the expanded
walkthroughs, real local engine state, preserved findings, corrected retest links
and JSON downloads. Every physical source commit and node/load/control/auditor
binary has a recorded identity.

All 324 stopped storage copies were audited. Two full replay refusals remain
explicit in Paxos full-restart r2, nodes 2 and 3: a tail gap at 7101 after 7099.
Each separately captured applied prefix through 7070 matches hash
779b88fb15e7d500. No unresolved prefix finding remains; compacted history and
commitment of every retained Raft tail entry are outside the replay audit.
All owned cloud/client/proxy/controller processes were checked stopped on all six
hosts, and campaign ports were free. Original data and the failed overlong Unix
socket setup attempt remain intact. Physical power loss, multi-day endurance,
dynamic membership, authenticated transport and durable resource-owner grants
remain outside the qualified scope. See `physical-audit-2026-11-03/resilience/verification.md`.

## Phase 2 (2026-11-17 onward)

Phase 2 is divided among six students in `docs/phase2-work-distribution.md`, each with a block of
numbers: D100-D109 student 1, D110-D119 student 2, D120-D129 student 3, D130-D139 student 4,
D140-D149 student 5 (the directory and the cloud side), D150-D159 student 6.

### D100. The peer contract: one envelope, and cores that return what to send (2026-11-27)
**Decision.** The types and the one interface that every P2P part builds on (`src/peer/`), so that each
student can write and test their part on the fake network without waiting for the others. The design
is in `docs/superpowers/specs/2026-11-27-peer-contract-design.md`.
- **The interface (outbox).** A core never touches the network. It takes what arrived and the time,
  and returns `Vec<Outgoing>`. A driver loop hands these to a `PeerLink` (`send`) and reads back
  `LinkEvent`s (`poll`): `Received`, `Delivered` or `GaveUp`. The trait's documentation lists the seven
  promises every link keeps. The main ones: at most once per `(from, to, id)` (the receiver is part of
  the key, because one link serves many peers), delivery while both ends are reachable, and only
  envelopes that passed `Envelope::check` reach a core (the link checks, and drops what fails).
- **The envelope.** `Envelope { id, from, to, hops, created_ms, body }`. The `MsgId` (origin,
  incarnation, seq) is made once by the origin and kept when the message is forwarded or held; `from`
  and `to` are this hop's. IDs come from `MsgIds`, exactly one per peer, owned by the runtime and lent
  to the cores, so two cores never reuse an ID.
- **Two kinds of duplicate.** The link drops a resend from the same sender. A copy of the same `id`
  from another sender reaches the application, where dissemination's seen set counts it.
- **The body.** `Summary(IncidentChange)`, the same type `changes_since` returns, with `changed_at` as
  the version (0: not confirmed by the cloud yet), and `IncidentAck`. The other roles add variants after
  these.
- **On the wire.** `Frame::P2p(P2pFrame)`, with `Deliver(Envelope)` and `Ack`, the link's receipt for
  every copy. A server skips any P2P frame and goes on serving the connection.
- **Shared by offline support and reconciliation.** `IncidentStatus::Reconciling`, and `OfflineClaim`
  with a `ClaimTarget` (a resource or a response task) and the version the claimer saw, as a directory
  `Key` `(incarnation, version)`: an owner's row version starts again at 1 when it restarts, so the
  version alone could make an old claim look current. The commands that act on them belong to
  student 4.
- **Limits.** `Envelope::check` refuses an ID that starts at 0, a send to oneself, and more than
  `MAX_HOPS` (32) hops; `MAX_P2P_FRAME` is 64 KiB.

**Alternatives.**
- **Callbacks:** a core holds the link and calls `send`, and the link calls a closure on arrival. In Rust
  a callback into a core that is itself sending needs shared locks, and an arrival can interleave with
  a send: harder to reason about and to test.
- **Async channels:** cores as tokio tasks. A core would then do I/O, against the Phase 2 rules, and the
  fake network could no longer control time.
- **A new ID for every hop:** simpler for the link, but a forwarded message would no longer be
  recognisable as the same message, and the seen set would need its own ID inside every body.

**Why.** No I/O in a core, the same style as `paxos` (`handle(.., now, out)`) and `directory::watch`
(`on_changes(..) -> Vec<SubEvent>`), so the cores are deterministic and testable on virtual time. The
duplicate rate stays measurable.

**Compatibility.** `Frame::P2p` and `IncidentStatus::Reconciling` are the last variants, so old
frames, logs and snapshots still decode (`existing_frame_variants_keep_their_numbers`,
`incident_status_keeps_its_numbers`).

**Left to the team.**
- **Student 4:** confirm `ClaimTarget` and `OfflineClaim`, and whether `Reconciling` belongs on
  incidents only.
- **Student 6:** confirm that `changed_at` is the incident version and that 0 means speculative.
- **Student 2:** say whether a summary needs more than `IncidentChange`.

### D101. SimLinks: the receipt protocol written once, on a fake wire (2026-11-28)
**Decision.** The fake network that the other P2P parts build and test on, and the protocol that keeps
the contract's promises (D100), written once for it and for the TCP link. The design is in
`docs/superpowers/specs/2026-11-28-simlinks-design.md`.
- **The receipt protocol (`peer::link::LinkCore`, no I/O, no clock).** It holds the state of every
  peer one link serves and follows five rules:
  1. a send is transmitted at once and resent until its `Ack` comes back or it is time to give up;
  2. a second send of a pending `(from, to, id)` is folded into it, and both end together;
  3. a receiver answers every good `Deliver` with an `Ack`, and passes it on only if it does not
     remember `(from, to, id)`. It drops a `Deliver` that fails `Envelope::check` or is for a peer it
     does not serve, with no `Ack`;
  4. an `Ack` ends its send with `Delivered`;
  5. a peer whose process stopped is forgotten, and its sends end with no event.

  A send from a peer the link does not serve, or one whose frame is over `MAX_P2P_FRAME`, gives up at once.
- **The timers.** The first resend after 200 ms, each gap twice the last, up to 1.6 s. A send gives up
  after 6 s, the directory's `expiry_ms`: when the link gives up, the directory is about to call the
  peer offline. A receiver remembers what it got for 12 s. Promise 1 needs that memory to outlast the
  give-up time plus the longest time on the wire, so `SimLinks` refuses a delay over 6 s; the TCP link
  will state its own bound.
- **SimLinks (`peer::sim`).** One `LinkCore` for every peer of a fake world, an address per peer
  (several can share one, as behind `PeerHost`), and a wire of frames, each due at a time. Each frame
  can be lost, duplicated, delayed (which reorders) or dropped by a test's rule. A peer can be offline,
  move, leave or restart, and a direction can be blocked. `poll(now)` handles everything due in time
  order, an arrival before a timer in the same millisecond, so one poll far ahead equals many small
  ones and the wall clock works too (`rm-load`). The same seed gives the same events.

**Alternatives.**
- **Dice per send:** each send is directly given a fate (arrives, is lost, or arrives with its receipt
  lost), with no frames. Smaller, but the promises would hold by construction: nothing would test
  resending or the receiver's memory, and the TCP link would write both from scratch.
- **The fake network inside the TCP link:** sockets on localhost. No virtual time, no reproducible
  seeds, and too slow for a storm of 1,000 peers.

**Why.** Student 1's invariant ("at most once to the application, and delivered once both ends are
reachable long enough") is tested on code that can break it: `delivery_invariant_holds_under_random_faults`
runs 50 seeds of loss, duplication, delay, offline peers, blocks, restarts and moves, then a quiet
period in which every send must arrive. `a_storm_of_1000_peers_ends_every_send` runs 100,000 sends in
under a second. Each rule has a mutation-check entry (`--group p2-peer`).

**Left to the team.**
- **Students 2, 3, 4 and 6:** whether these controls cover the faults each part needs to test.
- **Student 3:** the 6 s give-up, which decides when the pending store takes over an envelope.

### D102. The TCP peer link: LinkCore over real sockets, and a wire budget for promise 1 (2026-11-28)
**Decision.** `peer::net::TcpLinks`, the `PeerLink` between processes. It runs the receipt protocol of
D101 unchanged and adds the sockets. The design is in
`docs/superpowers/specs/2026-11-28-tcp-peerlink-design.md`.
- **One listener, shared.** A peer has one address, `Row::addr`, which also takes claims (D141). The
  link listens on a port of its own, or takes connections another listener hands it
  (`P2pAcceptor::adopt`, `adopt_after` for one whose first frame was already read). `ClientHost`
  will hand over any connection whose first frame is `Frame::P2p`.
- **Connections.**
  - The first frame for an address opens a connection to it, and later frames for that address go on
    it.
  - A connection with no frame either way for 30 s is closed.
  - A failed one backs off for 200 ms, doubling up to 1.6 s, and what comes meanwhile is dropped (the
    protocol resends it).
  - An `Ack` comes back on the connection its `Deliver` came in on: an envelope names peers, not
    addresses, so the receiver cannot open one back. Two processes that both send use one connection
    each way.
- **Never waiting.** `send` and `poll` only offer frames to bounded queues; tasks spawned through the
  runtime handle taken at `start` do the I/O. So the link works from any thread, and a full queue
  drops a frame instead of blocking the driver. A reader checks a frame's announced length against
  `MAX_P2P_FRAME` before allocating, and closes a connection that sends anything but `Frame::P2p`.
- **The wire budget.** Promise 1 needs every copy to reach the receiver's protocol within
  `remember_ms - give_up_ms` of being sent. TCP can hold a frame on a stalled connection and deliver
  it long after, so each place a frame can wait has a limit:
  1. 1 s in the sender's queue;
  2. 5 s on a connection for a `Deliver`'s `Ack`, after which the connection is aborted. Every close of
     an outgoing connection is a reset (zero linger, and no FIN first), so the kernel throws away what
     it holds rather than delivering it late;
  3. 5 s in the receiver's inbox, waiting for a poll;
  4. none in the receiver's kernel. A reset throws away only what the sender's kernel holds; the
     receiver can still read what reached its own. So a reader never waits for room in the inbox: a
     full inbox drops the frame (`dropped_inbox_full`). The review found a reader that waited, which
     let a copy be `Received` twice, and `a_copy_held_back_by_a_full_inbox_is_not_received_twice`
     now pins it.

  The memory is raised from 12 s to 30 s on TCP so that the 11 s fit inside 24 s. `start` refuses
  settings where they do not fit. One case stays outside the budget: a receiving process that is
  frozen (suspended or stopped) with frames in its kernel buffer reads them as new when it resumes.
  Catching it would need a sender timestamp on the wire.
- **Time.** `poll(now_ms)` drives the protocol, as on `SimLinks`. `Ack`s are written when the receiver
  polls, so a driver waits on `wake()` (a frame arrived) or until `next_due()`, not a fixed sleep.

**Alternatives.**
- **A second address in each row, for P2P only.** `ClientHost` would stay unchanged, but the row
  format, its size checks and the saved-snapshot test would change for every role.
- **Receipts at the TCP level** (a write that succeeds counts as delivered). It is wrong when a
  connection breaks after the kernel accepts the bytes. It would also leave the TCP link with a
  protocol different from the one tested on `SimLinks`.
- **No wire budget, a longer memory only.** Any fixed memory is outlasted by a long enough partition
  that holds bytes in a kernel buffer.

**Why.** The demo, the latency and server-bytes measurements, and the cross-test under `rm-load` need
the real network, with the promises tested on it.
- The 25 tests in `tests/peer_tcp.rs` run on real sockets. They cover each promise, garbage and
  oversized frames, a handed-over connection, restarts on the same port, a receiver that never
  reads, and a proxy that holds bytes past the stall limit (they never arrive).
- `delivery_invariant_holds_over_tcp_with_breaks_and_restarts` runs 5 seeds of cuts, stalls,
  refusals and restarts, then a quiet period in which every send must arrive.
- Each rule has a mutation-check entry (`--group p2-peer`).

**Left to the team.**
- **Student 5:** the hookup in `ClientHost`'s `serve_claims`: decode the first frame, and hand a
  `Frame::P2p` connection to a `P2pAcceptor` given to the host. It comes with `PeerHost`.
- **Student 6:** `rm-load` drives the link with `wake` and `next_due`. The memory is 30 s on TCP and
  12 s on `SimLinks`.
- **Student 2:** byte counts include the 4-byte length prefix on TCP, but not on `SimLinks`.

### D103. PeerHost: one address per process for claims and P2P (2026-11-30)
**Decision.** `peer::host::PeerHost` hosts many simulated peers behind one listener, as `ClientHost`
hosts many clients. That listener takes claims and P2P alike, because a peer has one address,
`Row::addr` (D141). The design is in `docs/superpowers/specs/2026-11-30-peerhost-design.md`.
- **The first frame decides.** `ClientHost::start_with_p2p` gives the host a `P2pAcceptor`, and each
  connection is sorted by its first frame:
  - a `Frame::P2p` first frame hands the whole connection to the TCP link (`adopt_after`); one over
    `MAX_P2P_FRAME` closes it, as the link's own reader would;
  - anything else is served as a claim, or skipped, exactly as before.

  `start` and `start_persistent` have no acceptor and are unchanged, so none of their roughly 20
  callers changed.
- **One call per lifecycle step.** Each call changes the peer's row (`ClientHost`) and its place on
  the link (`TcpLinks`) together, so the two never disagree:
  - `add`, and `add` of a peer already hosted, which is a restart, so that both sides start again;
  - `restart`;
  - `set_online`, which takes the row's `disconnect`/`reconnect` and the link's new offline;
  - `stop`;
  - `leave`.

  A call for a peer the host does not hold does nothing. A process that starts again is back in
  coverage, so `add` also takes the peer back online on the link.
- **Offline on the TCP link** (`TcpLinks::set_online`) is out of coverage while the process keeps
  running, as on `SimLinks`:
  - envelopes and `Ack`s for the peer are dropped before the protocol (`dropped_offline`);
  - its own `Deliver`s are not put on the wire, so both directions end in `GaveUp`;
  - what it received before is still remembered.

  A stopped process is `remove_peer` instead, which forgets.
- **Driving is unchanged.** `PeerHost` is a `PeerLink`, polled on the wall clock like `TcpLinks`. It
  does not poll at start: a first poll at another clock's time would hold the link's time there.

**Alternatives.**
- **A loop inside `PeerHost`, with a mailbox per peer** (approach B). It is easiest for new
  programs, but it duplicates the workload's `PeerWorld`, costs a channel per peer, and adds a hop
  to the P2P latency being measured. It can be added on top later.
- **A second address in each row, for P2P only** (D102). It would change the row format for every
  role.

**Why.** A peer that owns a resource could not receive P2P at its address. `rm-load` avoided this
only because its peers own nothing. On the lab PCs, one port per client machine now takes everything.
- `tests/peer_host.rs` covers each lifecycle step on both halves: the link (envelopes received or
  not) and the row (claims answered or not, `the_row_follows_the_lifecycle_too`, added after the
  review, which also shows a stopped peer is not brought back by `set_online`). It also covers both
  kinds of mail at one address, 200 peers on one connection, garbage and oversized first frames, and
  a plain thread.
- `discovery_then_p2p_on_three_real_nodes` is the role's end-to-end test: three nodes, two hosts.
  Peers find a zone's listeners through the directory, reach each one at its row's address, and claim
  a pump at the same address. The three directory copies agree.
- Each rule has a mutation-check entry (`--group p2-peer`).

**Left to the team.**
- **Student 5:** the hookup in `serve_claims` (their file), for review.
- **Student 6:** whether `rm-load --peers --p2p tcp` moves to `PeerHost`, which drops its second host
  and listener. Also, whether offline becomes `set_online` (process running) instead of `remove_peer`
  (process stopped).

### D104. The servers carry no P2P: socket counters and `rm-p2pbench` (2026-11-30)
**Problem.** Student 1's list asks for counters that show the cloud carries no P2P payload, and
measures P2P delivery latency against the cloud path and the servers' bytes during a P2P exchange.
Until now a P2P frame that reached a server was skipped without being counted. The per-type
counters also missed traffic: replies to clients were counted as 0 bytes, and nothing counted the
bytes a server received from the other servers or the claim answers. The design is in
`docs/superpowers/specs/2026-11-30-p2p-cloud-counters-design.md`.

**Decision.**
- **Socket counters.** `NetCounters` gains `wire_in`, `wire_out` and `p2p_in` (frames, bytes).
  - `wire_in` counts every frame a server reads, before decoding: from clients, from servers, admin
    requests, frames skipped while silent, frames that do not decode, and claim answers.
  - `wire_out` counts every frame it writes: to servers, replies and pushes to clients, and claims.
  - `p2p_in` counts frames that decode as `Frame::P2p`. These are still skipped (D100), and the
    count should stay 0.
  - The per-type counters keep their meaning. `rm-ctl status` prints the three per node.
- **A bench, `rm-p2pbench`** (core in `peer::bench`). Pairs of peers, a pinger and an echoer in
  zones `zone_base + 2i` and `+ 2i + 1`, find each other through the directory. After a warm-up, three
  windows of the same length run, with every server's counters read around each:
  - **idle:** heartbeats only;
  - **direct:** pings and their answers over the P2P link;
  - **via the servers:** the same exchange as row changes. The pinger's row version is the ping; the
    echoer's `caps` names the version it answers. Both are pushed to the partner's subscription.
- **Round trips.** Both paths are timed there and back on the pinger's clock, so no two machines'
  clocks need agree. Each pair has one ping in flight: the next waits for the answer and the rate.
- **The verdict.** No P2P frame reached a server, and the servers' bytes in the direct window grew by
  at most 5% of its P2P bytes over the idle window. The 5% covers heartbeat timing noise.

**Alternatives.**
- Adding a P2P class to the per-type counters was rejected: those counts miss traffic, so the
  "server bytes" figure would be low.
- A request and reply to the servers as the cloud path was rejected: it is not one peer telling
  another. Directory pushes are how one client reaches another without P2P.
- Only the zero counter, with no bench, was rejected: a zero shows that no P2P frame arrived, not that
  the servers' traffic is independent of the P2P traffic.

**Why.** On three in-process servers (`tests/peer_bench.rs`, 3 pairs, 1 s windows) the servers'
bytes were 6.7 KB/s in and 10.2 KB/s out idle, and 6.6 and 10.1 KB/s during a direct exchange of
96 KB/s. The same exchange through the servers cost them 164 KB/s in and 319 KB/s out. Round trips on
one machine were p50 0.59 ms direct against 1.69 ms through the servers.
- Every counter has a unit test with exact byte counts.
- The bench's run test also checks the contrast: the via-servers window must grow the servers' bytes
  by more than its row changes. Otherwise a broken counter could pass the first check by counting
  nothing.
- The verdict, the pacer and a server that does not answer have tests too. Each rule has a
  mutation-check entry (`--group p2-peer`).

**Known limits.**
- The bench needs servers no other client is using: others' traffic can't be told apart from its own.
- On one PC the direct path never crosses the network. For network figures, run `--echo` on a second
  PC and `--remote-echo` on the first.
- `NodeStatus` changed shape, so `rm-node`, `rm-ctl` and `rm-load` must come from the same build on
  the lab PCs.

**Left to the team.**
- Student 6 decides whether `rm-load` reports `wire_in` and `wire_out`.
- The report's run on the lab PCs (one PC, or two with `--echo`) is for the team to schedule.

**Follow-up (2026-12-01): two minors from the review, done before the lab run.**
- **The two-PC modes check the address in the rows.** That address is `--advertise`, or else the
  address bound on `--listen`. `--echo` and `--remote-echo` refuse it, with exit code 2, when:
  - its host is loopback or unspecified (127.x, ::1, localhost, 0.0.0.0, ::);
  - its port is missing or not a number;
  - it is an advertised port 0.

  Before, `--echo` with the default `--listen` ran until stopped, and its rows led the other PC back
  to itself. The other side's warm-up then timed out without saying why. One process given both
  `--echo` and `--remote-echo` is refused too: `--echo` used to win without a word.
- **`--json` writes the settings and the verdict.** The report's figures stay at the top level.
  `settings` holds the servers, `remote_echo`, the pairs, the rate, the window, the zone base, the
  loss timeout, the heartbeat, `listen`, `advertise` and the margin. `verdict` sits beside them.
  A figure in the report can then be traced to the run that made it.
- Each rule has a mutation-check entry (`--group p2-peer`).
### D110. Zone dissemination: the problem, the options, and the split list (student 2, 2026-11-30)
**Problem.** The project text asks that a peer can subscribe to incident updates for its zones, and
that peers spread incident summaries and acknowledgements "without creating uncontrolled broadcast
storms", with "duplicate suppression and a bounded forwarding policy". The work plan adds the rule
this role is tested on: *the messages per delivered summary stay bounded, and every reachable
subscriber gets the summary*, with a storm of 1,000 peers on `SimLinks`. Until now the workload had a
stand-in (D152): one hop to at most `fanout` listeners, no forwarding.

**Options considered.**
- **(A) Random push gossip.** Each peer that gets a new summary forwards it to F random listeners
  until a hop limit, with a seen set. Classic, and robust to dead peers, but it only reaches everyone
  with high probability: a randomized test over many seeds finds a miss, and raising F or the limit
  until it never misses gives up the bound.
- **(B) Split list (chosen by the user, 2026-11-30).** The origin splits the zone's listener list into
  F parts and sends each part's first member the summary with the rest of the part; each receiver
  splits its part again. Listeners acknowledge to the origin, which repairs once, directly, after a
  timeout. About one summary and one acknowledgement per listener, and every reachable listener is
  reached. Its weak spot, a forwarder that crashes after receiving, is what the repair covers.
- Flooding (every peer to every listener: n squared messages, the storm the text forbids) and the
  origin sending to every listener itself (n messages, but fanout and hop limit would mean nothing,
  and the origin's link does all the work) were not built.

**Decision.** B, in `src/peer/gossip.rs`, with A built as a mode of the same core
(`gossip::Mode::RandomPush`) for the measured comparison only. The design document, with the review
that settled its open points, is `docs/superpowers/specs/2026-11-30-zone-dissemination-design.md`.

### D111. The split list's rules (student 2, 2026-12-01)
One new body, `Body::Disseminate(Dissem { summary, origin, origin_addr, part })`, added after the
contract's two variants (bincode's format depends on the order). The acknowledgement is the
contract's own `Body::IncidentAck`. The rules:
1. **Split.** Into F parts of near-equal size, more if a part would exceed `max_part` (1,000), so a
   message always fits in `MAX_P2P_FRAME`. The order depends on the incident, so different incidents
   use different trees and the forwarding work spreads.
2. **Seen set.** Each message ID is handled once; a further copy is counted and dropped. The set is
   bounded in age (60 s) and size (100,000), the oldest first.
3. **Forwarding is a duty.** On the first copy of an ID a receiver always forwards its part and
   acknowledges, whatever its incident view says (a head that already had the version must not
   starve its part).
4. **Hop limit.** A receiver whose forward would reach the limit sends the rest of its part
   directly: the limit bounds the depth and never leaves anyone out.
5. **Pass on `GaveUp`.** The failed member's job goes to the next member of its part, under the same
   ID: that member was never sent it by this peer, so the contract's "never the same ID to the same
   peer" holds. The origin skips members that acknowledged meanwhile.
6. **Repair.** The origin waits `ack_timeout_ms` (7,000 ms, longer than the link's 6,000 ms give-up,
   so passes come first), then sends every listener that has not acknowledged, once, under a new ID.
   One that still does not acknowledge is counted as unreached.
7. **Held, not forwarded.** What goes to the pending store is a plain `Body::Summary`: the part is
   dropped, so a peer that comes back does not forward to it long after the fact.

**Why acknowledgements to the origin.** They are already in the contract and in the role (summaries
*and* acknowledgements), and the reporter's view already tracks them (D151). They cost one message
per listener, and they are what lets the origin repair a crashed forwarder's part.

### D112. Who starts, and what the bound counts (student 2, 2026-12-01)
- **One origin per change.** Only the incident's reporter starts a dissemination, when its own report
  (`Source::Local`) or the cloud's plan for its own request (`Source::Cloud`) is news to its view. A
  peer that hears of another's incident from the cloud (a `changes_since` answer), from a held update
  or from a peer stays quiet. Before, the stand-in told the zone on any news from the cloud, so
  several peers could start the same change; with full trees that would multiply the cost by the
  number of starters. Test: `only_the_reporter_starts_a_dissemination`.
- **The bound** counts every envelope the cores ask the link to send for one dissemination: first
  sends, forwards, passes, repairs and acknowledgements. The link's own resends are not counted (they
  are the link's, D102). With no loss it is 2n for n listeners; the storm test asserts at most
  4n + F under 5% loss, 2% duplication, delays up to 40 ms, five crashed forwarders and five restarts
  per run.

### D113. Dissemination in the workload, and the tests (student 2, 2026-12-01)
- **The workload** (`peer::workload`, student 6's file) now disseminates with the core instead of the
  one-hop stand-in: `tell_zone` calls `GossipCore::publish`, a received `Disseminate` goes through
  `on_received` and then to the incident view, `GaveUp` goes through `on_gave_up` before the store,
  and every poll runs the cores' repair timers. `WorldConfig` gained `hop_limit`, `ack_timeout_ms`
  and `mode`; `fanout` now means parts per split. The edits to student 6's files are the smallest the
  new variant needs: one arm in `IncidentView::apply_body`, and the workload's helpers that match on
  `Body`. Every delivery-ratio target is now every listener of the zone, not only the `fanout` the
  stand-in sent to.
- **Tests** (`peer::gossip::tests`, on `SimLinks`): the worked example of the design (9 listeners,
  18 envelopes, no repair); a forwarder that crashes after receiving (its part repaired); a give-up
  passed to the next member before the repair is due; a second copy counted and not forwarded; the
  hop limit sending the rest directly; a held dissemination stripped to a summary; an
  acknowledgement for a newer version clearing an older wait; the seen set's limits; the storm of
  1,000 peers over 12 seeds; and random push against the split list.
- **Mutation check:** ten entries (`python tools/mutation_check.py --group p2-gossip`), each rule
  removed in turn; all caught. One finding: removing "remember the ID on receipt" was not caught by
  the storm test, because the split list almost never delivers one ID twice. The direct duplicate
  test catches it, and the entry points there. Two older entries of D159 were updated to the new
  lines of `workload.rs` they break.

### D114. The dissemination sweep: method and results (student 2, 2026-12-01)
**Method.** `cargo run --release --example gossip_sweep` runs both modes of `GossipCore` on `SimLinks`,
on virtual time: one summary from its reporter to every other listener of one zone. Grid: mode (split
list, random push) x zone (100, 1,000 listeners) x fanout (2, 3, 4, 8) x hop limit (2, 3, 4, 6) x
loss (0, 5%), five seeds per point, delays 1-5 ms, no duplication and no crashed peers (the storm test
of D113 covers those). Random push is the textbook protocol: forward to F random listeners on the
first copy while under the hop limit, no acknowledgements, no repair. Output:
`docs/gossip-measurements/sweep.csv`, 128 rows: delivery ratio, duplicate rate, envelopes per listener
(everything the cores asked the link to send), acknowledgements per listener, repairs, wire frames per
listener (the link's frames and its own acknowledgements, resends included), delivery p50/p99, the
deepest hop, and the busiest sender (the most summaries one peer sent). The run takes about 25 s.

**Results.**
- Split list: delivery 1.0000 at all 64 points, exactly 2.000 envelopes per listener, no duplicates,
  no repairs. 5% loss adds about 0.1 wire frames per listener (link resends) and moves the p99 from
  15-35 ms to 215-635 ms (the link's 200 ms first resend).
- Random push, 1,000 listeners, 5% loss: F=3, hop 4 delivers 0.271 at 0.32 envelopes per listener
  (a ceiling of the settings: hops 0-4 carry at most 3+9+27+81+243 = 363 summaries, so the fair
  comparison is the rows whose ceiling exceeds n: F=8 with hop 4 or more, F=4 with hop 6);
  F=4, hop 6 delivers 0.976 at 3.59; F=8, hop 4 delivers 0.9988 at 7.57 (6.58 duplicates per
  delivery); F=8, hop 6 delivers 0.9990 at 8.00. In a zone of 100, F=8 with hop 3 or more reaches
  everyone at about 8 envelopes per listener.
- Fanout and hop limit change the split list's shape, not its cost. With F=2 and hop limit 2 the last
  forwarders send their whole part directly (busiest sender 249 of 1,000); with F=2 and hop limit 6
  the tree is deep (p99 635 ms under loss). The defaults, F=3 and hop limit 4, give a busiest sender
  of 11 and a p99 of 425 ms under loss.

**Decision.** Keep F=3, hop limit 4 as the core's defaults. The workload keeps F=8 from D152 (its
zones are small; the depth is then two or three hops). The measurements count messages and hops
exactly but are on one machine and virtual time; the TCP link's cost is not in them.

**Checks in the workload** (`rm-load --peers`, local three-node cluster, 2026-12-01). Over student 1's
TCP link (demo scenario 1: 60 peers, 4 zones) the split list reached 27,183 of 27,183 listeners at 2.00
envelopes per listener, no duplicates, no repairs. On `SimLinks` with 100 peers in 8 zones, F=3, hop
limit 4: split list 23,192/23,192 at 2.00 envelopes per listener, P2P p50 7 ms; random push
22,774/23,189 (0.982) at 3.18, 51,038 duplicates, p50 7 ms. With 500 peers (demo scenario 2) random
push's P2P p50 rose to 394 ms against 11 ms for the split list: the one machine was overloaded (the
cloud's p99 was about 2 s in both runs) and random push sends more frames, so its delay is the
machine's, not the protocol's; at 100 peers the two are equal.

### D115. The cross-test of the pending store, and dissemination's limits (student 2, 2026-12-01)
**Cross-test** (`tests/gossip_cross_pending.rs`). Dissemination hands what the link gave up on to
student 3's `PendingStore` (D121), as a plain summary (D111 rule 7). One randomized test, 300 seeds of
400 steps each, drives the store in the order a busy zone produces: offers of 12 incidents in 6
versions for 8 recipients, collects, acknowledgements that arrive after newer versions replaced what
was collected, acknowledgements from an older epoch, expiries, and limits small enough (6 per
recipient, 1,500 bytes per recipient, 6,000 in all, 4 s of age) that evictions happen all the time.
After every step it checks the store's own five promises: one update per (recipient, key) and the
newest one; no expired update handed out; an ack never removes a later offer, and an ack of another
epoch removes nothing; the limits hold; every kept update ends in exactly one counted way or is still
held. Result: all pass; no change to student 3's code was needed.

**Limits of dissemination** (also in the report):
- If the origin stops before its repair is due, the listeners under a crashed forwarder are not
  repaired by dissemination; they learn the incident from the cloud (`changes_since`) or a held update.
- Every acknowledgement goes to the origin: n incoming messages for a zone of n listeners.
- A listener under a crashed forwarder hears of the incident about 7 s later than the others (the
  repair waits longer than the link's give-up, so that passes come first).
- No authentication: any peer can send a summary for any zone.
- Random push, kept as a mode for the comparison, can miss listeners; it is not used by default.

### D105. The lab tests of the link: one package that someone else runs (2026-12-01)
**Problem.** The team changed how the lab is used. Instead of every student running their own
experiments, each student hands over the complete tests of their part, and one person runs every
package on the six PCs. Role 1's invariant had only been tested on one machine: on the fake network,
and on loopback through a proxy. Its measurements (latency against the cloud path, server bytes during
an exchange) had run on one PC only.

**Decision.** One script, `scripts/p2-peer-lab.sh`, run on -04, in the style of the Phase 1 runs
(`scripts/outage-20s.sh`):
- **Setup.** It checks that nothing else runs and its ports are free, copies and builds the sources
  on all six PCs, and starts a fresh cluster for every run. The servers are on the three cloud PCs and
  one peer process on each client PC.
- **Checking.** It checks each run as it ends, and writes one results folder with a README of tables.
- **Scenarios.** 0.1 (the tests on every PC), 2 and 3.1–3.2 (`rm-p2pbench` per client-PC pair and at
  16× the rate), and 3.3–6.2 (a new tool, below). The list and the pass criteria are in
  `docs/p2-peer-lab.md`.
- **A new tool, `rm-p2pcheck`** (core in `peer::check`).
  - `run`: each client PC's process hosts its peers behind a `PeerHost` and finds the other hosts'
    peers by zone queries every 500 ms, so a restarted partner is found again. From a common `t0` it
    sends numbered messages to them in turn, and logs every send, ending and receipt with its epoch
    time.
  - `verify`: reads every PC's log and `faults.csv`, and checks four rules: at most once per receiver
    incarnation; one ending per send of a process that ended cleanly; delivered while reachable; and an
    acknowledged message is in a receiver's log.
  - Rule 3 applies to a send when no cut, freeze or kill touched either PC from 1 s before it until
    the give-up time plus 1 s after it, and the receiver incarnation it aimed at was running. Loss,
    delay and server faults excuse nothing.
- **Faults.** On a client PC, a cut uses `tc netem` (`scripts/ssh-cluster.sh link`) when `sudo -n`
  works there. Otherwise the process cuts itself off (`PeerHost::set_online`), and loss and delay are
  skipped. Server faults use `rm-ctl silence` and the cluster script; a killed peer process starts
  again on another port.

**Alternatives.**
- A mode of `rm-p2pbench` was rejected: the bench keeps one ping in flight per pair, which is the wrong
  traffic for the invariant, and the bench would do two jobs.
- `rm-load --peers` with faults added was rejected: it counts messages, so it cannot show that no
  message arrived twice across machines.
- Checking inside each process was rejected: the rules need every PC's log at once.

**Found while building it.** `ClientHost::add` gives each row its own incarnation (its clock when the
peer is added), not the one in the row it is given. So a sender's view of a partner's incarnation and
the partner process's start time differ by a few ms. The tool records each peer's row incarnation in
`meta.json` and uses it for the message IDs and the receipts. The first version of the check had
matched only a third of the sends to their receiver this way, and the no-fault test caught it
(`three_hosts_with_no_fault_deliver_everything_once` requires every send to be checked).

Also found while building it: **stalls.** The laptop's Linux virtual machine (WSL) now and then
stands still for 1–6 s. In the tool's tests that showed up two ways:
- the sends were paced on the wall clock, which then jumped, so the send window shrank;
- a sender that did not run past the give-up time had its sends give up, and rule 3 called that a
  failure.

So the schedule now runs on each process's monotonic clock, with `t0` converted once; event times stay
on the wall clock. Each process also records every gap of over 500 ms between turns of its loop as a
stall. The checker treats a stall like a freeze of that host, and reports how many there were and how
long they lasted. A lab PC can stall too, so a run with stalls is shown as such rather than as a
false failure.

Excusing stalls opened a hole, which the laptop dry run then showed. With the logs and the servers'
data on the Windows disk (`/mnt/c`, which WSL reaches through a slow file share), two runs stalled
for most of their length. Every send was excused, and they passed with nothing checked. So a run now
passes only if rule 3 applied to at least one send. The README lists every run's stalls. The lab PCs
write to their own disks.

**Why.**
- **Tests:** 15 unit tests of the checker, each rule broken on hand-written logs, and 4 tool tests.
  Two of those run three hosts on three in-process servers: no fault, and a 1.5 s cut plus a host
  killed and restarted on a new port. Fourteen mutation entries (`--group p2-peer`).
- **Dry run.** `LOCAL=1 QUICK=1` runs the whole procedure on one machine. In a first try, all three
  servers stopped mid-run and all 8,178 messages were still delivered. After a killed process
  restarted, its partners found it in 11 ms and it received again after 336 ms.

**Known limits.**
- An app-mode cut drops traffic in the process: connections stay open, so their resets and the
  reconnection backoff are tested only on loopback (`tests/peer_tcp.rs`).
- The clocks of four PCs are compared; the 1 s margin covers NTP's ~35 ms.
- Delivery latency is the time to the acknowledgement, on the sender's clock.

### D120. Offline clients: the problem, the options, and what was built on (2026-11-27)
**Problem.** The project text asks for three things about clients that go offline: a peer may keep a
best-effort pending update for an offline peer, with retention limits and a rule for obsolete updates;
an offline client logs selected updates locally and reconciles on reconnection under a documented
policy; speculative actions are labelled. The work plan adds the rule this role is tested on: *after
reconnection the client holds every non-obsolete update meant for it, and nothing is shown that is
not on disk.*

**Options considered.**
- **Where pending updates live.** (a) In the cloud: the cloud would carry peer payload, which the
  project text forbids while peers are reachable. (b) With the sender only. (c) With any peer that
  could not deliver, handed over when the recipient asks. (c) is chosen; (b) is its common case.
- **Who starts the hand-over.** (a) Holders push when the recipient's row comes back in their
  subscription. (b) The recipient collects. (b) is chosen: the recipient knows when it is ready (its
  log is open, it is registered), and it can measure when collection ended.
- **How a returning client learns what the cloud changed.** Only `changes_since` (D142, built by
  student 5) gives "everything after index N"; reading the whole incident table grows with the table.
- **How the log is written.** A sync per action is simple and makes the rule "nothing shown before it
  is on disk" true by construction; where many records arrive at once (a holder's answer, a
  `changes_since` answer) they are written with one sync per batch.

**What was missing on 2026-11-27, and the stand-ins.** The work plan's contract (`peer::msg`,
`PeerLink`, due Nov 19) and `SimLinks` (due Nov 20) were not on any branch, and neither were student
4's `reconcile` and student 6's incident view. So that this role does not wait:
- `pending::Held` is a trait: the store works for any update that has a key, a version, an expiry,
  a size and a priority. `offline::PeerUpdate` implements it until the contract's types do.
- `pending::net` is a three-message TCP service (hold, collect, ack) on the existing frame format. It
  goes when `PeerLink` is merged; the store does not change.
- The reconnection is a state machine without I/O (`OfflineClient`). Its unit and randomized tests
  drive it on a fake network written in the test itself; `SimLinks` can replace that later.
- Student 4's `on_reconnect` is the `Reconciler` trait (stub `AcceptAll`; `LiveReconciler` since D139); student 6's
  `IncidentView::apply` is `IncidentSink` (stub `AllNew`); student 2's dissemination of a logged
  acknowledgement is `Outbox` (stub `KeepOutbox`).
- `changes_since` and `ClientHost::disconnect/reconnect` exist only on `p2-directory`, which the
  milestones had merged on Nov 18 but was not. `p2-offline` merged `p2-directory` (one conflict in
  `src/node.rs`: both sides had added a module line).

### D121. Held updates: retention limits and the obsolete rule (2026-11-27)
**Decision.** `peer::pending::PendingStore` keeps, per recipient, at most one update per key (an
incident's summary, or one peer's acknowledgement of an incident):
- **Obsolete.** A newer version replaces the held one (*superseded*). An equal version is a
  duplicate and an older one is stale; both are refused. An update whose incident's TTL has ended
  is refused when offered and dropped when held (*ttl ended*); none is ever handed out after its TTL.
- **Retention.** At most 256 updates and 64 KiB per recipient, 4 MiB in all, two minutes each.
  Past a count or byte limit the lowest-priority update goes first (a summary has its incident's
  severity, 1-5; an acknowledgement 0), and among equals the oldest (*evicted*). Past two minutes an
  update is dropped (*aged*).
- **Hand-over in two steps.** `collect` returns the held updates with sequence numbers and keeps
  them; `ack(epoch, upto)` removes them after the recipient has them on disk. A lost answer is
  collected again; the recipient drops the duplicate by version. Sequence numbers only grow and a
  replacement gets a new one, so an ack never removes an update that arrived after its collect. The
  epoch changes when a holder restarts, so an old ack cannot remove a new store's updates.
- **Counted.** Every kept update ends in exactly one of delivered, superseded, ttl ended, aged,
  evicted, or still held; the tests check the sum.

**Why these numbers.** The store is best effort and the cloud is the backstop for everything it
knows (D124), so the limits only need to cover a typical absence cheaply. Two minutes is twenty
directory expiries (6 s): after that the client is better served by `changes_since`, which returns
the newest version in one read. 256 per peer covers two minutes of a zone at more than two new
incidents a second. An encoded summary is 72 bytes, 209 with a plan of three resources, and an
acknowledgement 80 (`an_update_fits_the_default_retention`), so 64 KiB holds the 256 even when every
one carries its plan. 4 MiB bounds a holder that keeps updates for many peers. All are fields of `Retention`, and
`rm-offbench --per-peer --max-age-ms` measures other values (D126).

**Limit.** A holder keeps its store in memory: a holder that restarts loses what it held. Peer-only
updates (never sent to the cloud) are then lost; cloud-known ones come back through `changes_since`.

### D122. The local log: written before shown (2026-11-27)
**Decision.** `peer::offline::OfflineLog` is an append-only file (`offline.log`) of records, in the
same framing as the Paxos log (length, checksum, bincode body), after an 8-byte magic. Its records:
an action and its settlement, an update received, the `upto` of `changes_since`, going offline and
coming back, and a `Base` written by compaction.
- **Sync, then show.** A write appends and syncs (`fsync`), and only then changes the in-memory
  state. That state *is* what the client shows, so nothing can be shown that is not on disk.
- **A failed sync fences the log.** After a failed sync nobody knows what reached the disk, so the
  log takes no more writes (as the resource owner's store does, D82). A restart reads what is there.
- **A torn tail** (a crash during a write) is cut on open; any other damage refuses to open.
- **Compaction** rewrites the file atomically once it holds 4,096 records and four times what still
  matters: unsettled actions, the newest update per key, and a `Base` with the sequence counter, the
  `upto` and the offline time. The counter makes the request IDs of reports, so it never goes back.
- **One process per log.** `offline.lock` is locked exclusively on open.

**Alternatives.** A sync per record without batching costs one fsync per update during catch-up;
batching per answer keeps it to a handful per reconnection. A database (sled, SQLite) would hide the
write-before-show rule inside a library; the project text asks that such mechanisms be the team's own.

### D123. The consistency model for changes made offline (2026-11-27)
**What an offline client may do**, and nothing else:
- **Report an incident.** The report gets its request ID when it is logged, from a client ID used
  only for this client's reports and the log's counter. Sending it again on reconnection, or twice
  after a crash, is the same request: the cloud's duplicate detection keeps one incident.
- **Acknowledge an incident** it knows, at the version it saw.
- **Claim a resource**, carrying the owner's row version it saw. The claim is not decided here: on
  reconnection it goes to student 4's reconciliation, which grants it, refuses it, or puts the item in
  the visible `Reconciling` state.

**Labels.** Each such action is *speculative* until it is settled (`Confirmed`, `Delivered`, a claim
outcome, or `Obsolete`), and the client lists it as such. An update with version 0 is a peer's
speculative summary that the cloud has not confirmed, and is labelled the same way.

**Versions.** An update's version is the shared-log index where its incident last changed
(`changed_at`, D142, D145), so the cloud's copy and peers' copies compare directly: the higher one
wins, an equal one is a duplicate. A speculative summary (0) never replaces a confirmed one.

**What it guarantees.** After reconnection the client holds, for every incident in its zones that
changed up to the `upto` it read, a version at least as new as the cloud's; and every update a
reachable holder still kept, unless it became obsolete. It does *not* guarantee peer-only updates
that a holder dropped (a limit, a restart) or that only an unreachable holder kept: those are best
effort, as the project text allows.

**What it does not do.** An offline client never changes state another party owns: it cannot change
another reporter's incident, grant a resource, or decide a conflict. That keeps the model simple to
state, and makes every offline action either idempotent (reports, acknowledgements) or explicitly
reconciled (claims).

### D124. Reconnection: the order, the timeouts, and the cloud as the backstop (2026-11-27)
**Decision.** `OfflineClient` reconnects in the order the work plan gives, as a state machine that
takes time and events and returns what to do (`Out`):
1. **Register** again (`Registrar`; for a hosted client, `ClientHost::reconnect`, then wait until a
   majority of servers list the row). Asked again every 500 ms until it succeeds.
2. **Collect** from every holder at once. A holder with no answer after 3 s is given up for this
   reconnection; a late answer is still written, shown and acknowledged.
3. **`changes_since`** from the saved `upto`. The updates and the new `upto` are written in one sync
   (`upto` last, so a torn write only makes the next read start earlier). Only the answer to the read
   from the saved `upto` counts. Asked again every 500 ms until answered.
4. **Send** the logged reports (to the cloud, the same request ID every time) and acknowledgements (to
   dissemination). Resent every 500 ms; what is not settled after 15 s stays logged for next time.
   Actions whose incident's TTL has ended are not sent (`Obsolete`).
5. **Hand the claims** to reconciliation, once.

**Why this order.** Steps 2 and 3 put everything the client missed on disk before its own
speculative actions go out, so a claim is decided with the newest state the client can know, and an
acknowledgement refers to a version the client has. Collecting before reading the cloud lets a
holder's newer peer copy and the cloud's copy meet in one place, where the higher version wins.

**Delivery.** Holders hand over at least once (until acknowledged); the client applies at most once
(by version). A client that crashes during reconnection opens its log and starts again from step 1;
the tests check that nothing shown before the crash is lost and nothing is shown twice.

**The backstop.** A held update can be dropped (limits, age, a restart, an unreachable holder). For
anything the cloud knows, `changes_since` brings the newest version anyway. What the client can miss
is only what never reached the cloud.

**Limit.** `changes_since` takes the first server's answer, which is complete up to that server's
log (D142); in directory mode outcomes reach the log in the background, up to a second or two late
(D90). A reconnection therefore holds every change up to the `upto` it read, not necessarily the last
second's; the next read from that `upto` brings the rest.

### D125. Offline clients: the tests (2026-11-27)
- `peer::pending::tests`, nine tests: versions and duplicates, TTL, age, the per-peer and total limits
  and the eviction order, collect and ack, the epoch, a randomized test (60 seeds of 800 random
  operations under tight limits: the limits always hold, every kept update is counted once, the held
  version is the newest kept), and the TCP stand-in with a cut holder.
- `peer::offline::tests`, fourteen tests: a restart, a torn tail at every byte, a failed sync
  (nothing shown, the log fenced), compaction and the request-ID counter, versions and expiry, the
  file lock and a compaction on a real file, the encoded sizes behind the retention limits; the five steps in order with every timing in the report,
  a holder given up and its late answer, obsolete actions, a stale `changes_since` answer, actions
  not settled in time, a crash during reconnection.
- **The randomized test of the rule** (`after_reconnecting_under_loss_and_crashes_...`): 150 seeds.
  Each has 1-3 holders with random tight limits (one sometimes cut off for the whole reconnection), up
  to 60 s offline while the cloud changes and peers leave summaries, speculative summaries and
  acknowledgements, and the client logs reports, acknowledgements and claims (some becoming
  obsolete); then a reconnection over a network with up to 30% loss, 15% duplicates and 400 ms delay,
  with up to three client crashes. Checked: every alive cloud incident is held at least at the
  cloud's version; every update a reachable holder kept and did not drop is held; every `Show` is on
  disk at that moment and survives every crash; nothing is shown twice in one life; every ack a holder
  gets names updates already on disk; every report is in the cloud once or obsolete; every claim
  reached reconciliation; the holders' counters add up.
- `tests/offline.rs`, two tests on three real nodes in directory mode: the offline-peer demo
  scenario (expired from the directory, twenty incidents reported meanwhile, a holder with a
  superseded copy, an ack, a speculative peer-only summary and an obsolete one, a report, an ack and a
  claim logged offline; then every step checked, and a restart reads back exactly what is shown); and
  the faults (an unreachable holder whose update still arrives through `changes_since`, a server
  silent during the absence, a crash after the report reached the cloud: one incident, not two).
- 22 mutation-check entries, `python tools/mutation_check.py --group p2-offline`.

### D126. Offline clients: the measurements (2026-11-27)
`rm-offbench` (run by `tools/p2_offline_measure.sh`) measures reconciliation delay (the start of a
reconnection to the end of step 5) against time offline, and what the holder kept, delivered and
dropped. In each run 20 peers in 4 zones go offline together; the cloud gets 10 incidents a second in
their zones (one in ten with a TTL of half the time away); a holder keeps a summary of each incident
for each offline peer of its zone, and the newer version when the incident changes; each peer logs a
report, an acknowledgement and a claim; then all 20 reconnect at once. Five runs per point; one run
is one sample (the 20 peers share a holder and a cloud).

**First results, one machine** (2026-11-27, WSL2 Ubuntu 22.04, 8 logical CPUs, 7 GB; the three
nodes, the holder and the 20 peers in one process, every log with `fsync` on one virtual disk; the
code of `a676bdb`-`2329e10` plus the benchmark). Raw data: `docs/offline-measurements/`.

| Offline | Reconcile, mean of run means (95% CI) | p50 | p95 | Held per peer | Delivered | Superseded / TTL ended / aged / evicted | Missed |
|---|---|---|---|---|---|---|---|
| 1 s | 130 ms (±31) | 128 ms | 194 ms | 1.2 | 120 | 0 / 0 / 0 / 0 | 0 |
| 5 s | 136 ms (±15) | 134 ms | 182 ms | 11.2 | 1,040 | 0 / 85 / 0 / 0 | 0 |
| 10 s | 510 ms (±1,026) | 158 ms | 2,024 ms | 42.0 | 4,065 | 5 / 135 / 0 / 0 | 0 |
| 20 s | 185 ms (±55) | 186 ms | 266 ms | 95.3 | 9,245 | 5 / 280 / 0 / 0 | 0 |
| 40 s | 347 ms (±346) | 216 ms | 858 ms | 192.0 | 18,425 | 285 / 490 / 0 / 0 | 0 |

Mean time per step (ms): register 2-11, collect 5-98, `changes_since` 17-244, send 86-163, claims
12-22. The send step is the largest at short absences: it is a full incident request, planned by the
cloud, for the peer's logged report.

**Reading.**
- **No update was missed** in 500 reconnections: every incident a peer should hold (changed at or
  before the `upto` it read, still alive) was on its disk. Every TTL-ended update was dropped at the
  holder, none delivered.
- **The median grows slowly with time offline** (128 ms at 1 s, 216 ms at 40 s) as the held updates
  per peer grow from 1 to 192; the work per reconnection is bounded by the retention limits, not by
  the time away. No update was aged or evicted at these rates: the limits were not reached.
- **The 10 s and 40 s intervals are wide because of single runs.** In run 4 of the 10 s point every
  one of the 20 peers lost about 1 s at the same moment, in its collect or its `changes_since` step
  (one 1.9 s). A pause that hits every peer at once, at whichever step it was in, points to the
  machine rather than the policy: here everything shares one process and one virtual disk. Run 0 of
  the 40 s point is slower throughout (812 ms mean), most likely for the same kind of reason; neither
  was investigated further. These runs are kept, not removed.
- **Still to do:** the same sweep on the lab PCs (`NODES=... tools/p2_offline_measure.sh`), where the
  nodes, the holder and the peers are on different machines and disks, before the numbers go into the
  report as the system's.

### D130. Claims when someone is offline: the problem, the options, and a proposal (2026-11-24) - option B chosen by the user
**The problem.** Today a claim is safe because one place decides it: the resource's owner (D78, D89,
D93). That only works while the claimer can reach the owner. Phase 2 adds three cases that nothing
handles yet:
1. A peer claims a resource, or a response task, directly, with no server in between.
2. A peer, or the owner, is offline, and the peer still wants to claim. The project text asks for the
   case where "two disconnected or delayed clients believe they have claimed the same resource".
3. When a conflict cannot be resolved safely, the item must move into a reconciliation state that all
   three servers show, instead of being held silently by two parties.

Today a claim needs the owner to answer, `IncidentStatus` has only `Open` and `Planned`, and response
tasks cannot be claimed at all.

**Options.**
- **A. No offline claims.** A claim needs an answer from the owner. Conflicts cannot happen, but an
  offline peer can do nothing, and there is no conflict to show in the demo.
- **B. Speculative claims that carry the version they saw, settled by the owner.** Offline, the peer
  writes the claim to its local log with the version of the owner's row it last saw, and labels it
  speculative. On reconnect it sends the claim to the owner. If the item still has that version and
  is free, the owner grants it. If the version moved, someone claimed it in between: a conflict.
  The owner stays the only authority for its items, so one version number per row (one writer, D77)
  is enough to detect it.
- **C. Vector clocks per item.** Detects concurrent claims exactly, even with no single authority.
  More state and larger messages, and not needed while every item has one owner that orders all its
  changes.
- **D. Claims decided through the shared log.** The servers decide by Paxos. This works when the
  owner is offline but the servers are reachable. It does not help a disconnected peer, and it puts
  the log back in the request path, which D90 removed.

**Proposal: B, with a visible `Reconciling` state.**
- **Resolution rule.** A claim the owner granted while online wins over a speculative one. Between two
  speculative claims, the first to reach the owner wins. The loser is refused with a new reason,
  `Stale` (the version it saw has moved), and its speculative action is marked lost.
- **When it cannot be resolved.** If the loser already acted on its claim (for example, a responder
  was already sent), two parties believe they hold the item, and refusing one of them does not undo
  that. The owner reports the conflict, and the item is recorded as `Reconciling` by a conditional
  command in the shared log (`MarkReconciling { item, holders }`), so all three servers show it
  (`rm-ctl`), and the incident whose plan depends on it shows `IncidentStatus::Reconciling`. It
  leaves the state when one side releases or its lease runs out, recorded by `ResolveReconciling`.
- **The owner offline.** Speculative claims wait at the claimers until the owner returns; the owner
  then settles them in the order they arrive.
- **Response tasks (tentative).** A task belongs to its incident, which already lives in replicated
  state, so claiming a task is a conditional command in the log (`ClaimTask` if not yet claimed), with
  the same speculative path when offline.

**Invariant to test.** An item is held by one party or is `Reconciling`, never silently by two: a
randomized test in the style of `claims_never_give_one_item_to_two_requests`, on `SimLinks` with
disconnections.

**Costs and limits.** An offline claim is only a hope until the owner confirms it. A conflict stays
hidden while both sides are offline, and appears when they reconnect. To measure: the number and type
of conflicts, and the time items stay `Reconciling` against the lease length.

**For the team.** Student 3 hands the claims made offline to `reconcile::on_reconnect(claims)`. The
contract needs `IncidentStatus::Reconciling`, the `Stale` refusal, and the commands `MarkReconciling`,
`ResolveReconciling` and `ClaimTask`.

### D131. Claims made offline are settled by the owner; a contest names everyone who counts on the item (2026-11-24)
**Decision (option B of D130).** A peer that cannot reach an owner may claim on its own. The claim is
*speculative*: the application must show it as such (`Reconciler::is_speculative`). It is kept with the
owner's row key `(incarnation, version)` the peer last saw showing the item free, its own lease, and whether
the peer has already acted on it. A claim not acted on may not be acted on until the owner confirms it. On
reconnect it goes to the owner as `ClaimMsg::Speculative` with what is left of its lease. The owner decides
(`ClaimTable::speculative`, `src/directory/claim.rs`):

| The item at the owner | Not acted on | Acted on |
|---|---|---|
| free, unchanged since `seen` | granted | granted |
| free, changed since `seen` | granted | granted, counted as a past overlap |
| held by someone else, or in a contest | refused `Stale`: the peer drops it | a contest: refused `Contested` |

A contest is open while anyone but the holder counts on the item. Its losers must undo what they did
(`Effect::Undo`) and send `Withdraw`; it closes when every loser has, or when the losers' own leases have run
out. Each loser's end is counted on the owner's clock from when its claim arrived plus what was left of its
lease, so never before the loser stops counting on the item. While it lasts, the owner refuses every other
claim on the item (`RefuseReason::Contested`) and shows the item taken, even if its holder lets it go.
"Changed since `seen`" is per item: the owner keeps the row key at which each item last changed holder, so a
change to another item or to the zone is not a conflict.

**The rule kept.** An item is held by one party, or is in a contest that names everyone else who counts on it.
It is never held silently by two. A double use that happens while both sides are offline cannot be seen
until a claim reaches the owner; it is found then (the limit of D130).

**Why per-item versions and not vector clocks (option C).** Every item has one owner that orders every
change to it, so one counter per item tells whether anything happened since the claimer looked. A vector
clock would also order changes the owner never sees, and would cost a vector per item.

**A restarted owner.** A persistent owner saves its contests with its claim table (owner checkpoint version
3, which still reads versions 1 and 2). From version 3 the checksum covers the version too: the existing test
that corrupts every byte of a checkpoint found that a damaged version byte made a version-3 file read as
version 2 and lose its contests. After a restart every item counts as changed, so a claim made against the
old incarnation is never granted on trust while someone holds the item.

### D132. The owner reports each contest to the shared log until it is recorded (2026-11-24)
**Decision.** Each open, new loser and close of a contest is a `ContestReport` kept in the owner's book
(`ContestBook::reports`) until the log has it. The owner's host sends it to all three servers as
`ClientOp::Reconcile` under its own request ID (`client = REPORT_CLIENT | owner`), and sends it again every
second until a server answers `Recorded`, which it does only once the command is applied. The servers take
turns proposing it, like an offer. A server that already holds it answers at once.
**Alternative.** Fire and forget. A lost report would leave a contest that the log never shows, or one it
never closes.
**Checked.** `a_report_made_while_a_server_is_silent_reaches_it_after_its_return` (`tests/claims.rs`): two
servers record it, and the silent one shows it after it catches up.

### D133. `Reconciling` in the shared log: conditional commands, visible on all three servers (2026-11-24)
**Decision.** `MarkReconciling { item, id, holder, losers }` opens a contest or adds losers to it;
`ResolveReconciling { item, id }` closes it and every older one on the item. Contest ids only go up per item:
`(owner incarnation, owner counter)` for a resource, `(0, last closed + 1)` for a task. Both commands are
conditional, so any order and any copy is harmless: a close that reaches the log before its open is
remembered (`reconciled`), and the open is then stale; a newer contest replaces an older one. An incident
named by an open contest (a party's request, or the incident a contested task belongs to) has
`IncidentStatus::Reconciling`, and goes back to `Planned` or `Open` when it closes. `changes_since` reports
those incidents as changed. `rm-ctl reconciling` shows every server's open contests and says whether they
agree; `NodeStatus` counts them.
**Checked.** `sm` tests `a_contest_marks_its_incidents_reconciling_until_it_is_closed`,
`contest_reports_in_any_order`, `a_snapshot_keeps_contests_and_tasks`, and the existing property tests with the
four new commands in their random stream (replicas that apply the same log agree; a command applied twice
changes nothing more). The second of those found that a task contest numbered by its log index differs between
two copies of the command; it is numbered from the state instead.

### D134. Response tasks are claimed through the log (2026-11-24)
**Decision.** A task is one action of the plan taken for an incident (`TaskRef { incident, index }`). It
belongs to the incident, which already lives in replicated state, so the log decides it, in log order:
`ClaimTask` takes a free task; a claim for a held task is refused unless it was acted on offline, which opens a
contest; `ReleaseTask` gives the task up, or withdraws a loser, and the last withdrawal closes the contest. A
loser that withdrew is remembered (`task_settled`), so that a late copy of its claim does not reopen the
contest. Tasks, and contests on them, are collected with their plan record.
**Alternative.** An owner per task, as for resources. A task has no process that owns it; the log is the
natural authority, and claiming a task is rare enough for one log entry.
**Checked.** `task_claims_and_their_contests`, and end to end `a_conflicting_task_claim_is_reconciling_until_the_loser_withdraws`.

### D135. Measured: conflicts by type, and time `Reconciling` against the lease (2026-11-24)
**Method.** The randomized test of `src/peer/reconcile_sim.rs`: 6 peers and 3 owners of 2 items each, 20 s per
run, 30 runs per row. Peers go offline every 0.2-1 s for 0.05-0.65 s, and claim an item about every 60 ms,
online or (from their last copy of the owners' rows) offline; half the offline claims are acted on at once. A
loser undoes within 200 ms, except one in five, which never does. The network loses 8% and duplicates 6% of
messages, with 1-25 ms delays; owners go down now and then and half the time restart with their saved state.
Offline claims last between the lease shown and twice it. `cargo test --release --lib reconcile_sim::measure
-- --ignored --nocapture`.

| Offline lease (ms) | Claims answered | Granted | Past overlap | Stale | Contested (losers) | Contests | Closed by withdrawal | Closed by lease | Mean time Reconciling (ms) | Per contest: withdrawn / lease end (ms) |
|---|---|---|---|---|---|---|---|---|---|---|
| 250-500 | 3,461 | 598 | 734 | 738 | 1,391 | 1,277 | 654 | 623 | 140 | 123 / 157 |
| 500-1,000 | 3,695 | 465 | 663 | 860 | 1,707 | 1,485 | 1,047 | 438 | 233 | 134 / 468 |
| 1,000-2,000 | 2,912 | 372 | 496 | 637 | 1,407 | 1,197 | 897 | 300 | 416 | 137 / 1,251 |
| 2,000-4,000 | 1,941 | 225 | 334 | 473 | 909 | 788 | 594 | 194 | 800 | 137 / 2,829 |
| 4,000-8,000 | 1,157 | 142 | 210 | 276 | 529 | 450 | 331 | 119 | 1,617 | 138 / 5,729 |

**What it shows.** A contest that the loser resolves takes about 130 ms whatever the lease: the time to undo
and send `Withdraw`. A contest whose loser never undoes lasts until the loser's lease ends, so it grows with
the lease (about 0.7 of the longest lease). The lease therefore bounds how long a crashed or careless peer
can keep an item `Reconciling`, and a longer offline lease gives a peer more time offline at the price of a
longer worst case. The workload is deliberately hostile (about half of all offline claims end in a contest),
so the counts show the mix of outcomes, not their rate in practice.

### D136. Found by the measurement run: a claim sent once is never acted on later, and a late answer counts (2026-11-24)
With offline leases of 1-2 s, the randomized check failed (seed 1020, t = 6,854 ms): a peer acted on an item
the owner had refused it. The claim, not acted on, was sent four times with no answer in time, so it went
back to waiting for the next reconnect. The owner's `Stale` answer arrived just after and was ignored, because
the peer was no longer waiting. Then the peer, offline again, acted on the claim. **Fix:** a claim that was
sent once may no longer be acted on (the owner may have it as not acted on), and an answer to a sent claim
counts even after the peer stopped waiting. Either fix alone prevents the failure; both are kept. Test:
`a_late_answer_counts_and_a_sent_claim_is_never_acted_on`. The randomized check now also runs the seeds and
lease lengths that found it (`1_000..1_030`, 1-2 s), and fails at the same moment if both fixes are undone.
The mutation group `p2-claims` (`python tools/mutation_check.py --group p2-claims`) breaks each rule of
D131-D136 on purpose and checks that a test fails.

### D137. Limits of the claim rule, accepted (2026-11-28)
- **An owner that does not save its state forgets its contests.** `ClientHost::start` (the simulation host)
  keeps its claim table in memory only; after a restart it knows neither holders nor contests, so a loser
  still counting on an item is not known to it. Only a persistent owner (`ClientHost::start_persistent`,
  checkpoint version 3) keeps the rule across restarts, which the randomized test checks with restarts.
- **Clocks must run at the same rate, not show the same time.** Leases are durations: the owner counts a
  loser's lease from when the claim arrived, the peer from when it claimed. That the owner never ends
  first relies on both clocks advancing at the same speed. A clock that runs fast by a few parts per
  million changes this by microseconds per second of lease; a clock that jumps is not covered.
- **A double use while both sides are offline is found late.** Nothing can see it until one of the claims
  reaches the owner (D130). The owner then counts it: as a past overlap if the item is free again, or as a
  contest if someone holds it.
- **Undoing an action is the application's job.** The claim protocol tells a loser to undo (`Effect::Undo`)
  and waits for its `Withdraw`, or for its lease to end. It cannot recall a responder by itself.

### D138. The contract's offline claim carries its request, lease and `acted` (2026-11-29)
D100 asked student 4 to confirm `ClaimTarget` and `OfflineClaim`. Reconciliation needs three more fields in
`peer::msg::OfflineClaim`, added at the end so that every other field keeps its place:
- **`acted`.** The owner's rule (D131) turns on it: a claim not acted on is refused quietly (`Stale`), one
  acted on makes the item `Reconciling`. It is written to the local log before the action is shown; a
  claim that forgot it after a restart would hide a double use.
- **`lease_ms`.** A contest whose loser never comes back ends when the loser's lease does (D131, D135).
  Without it the owner would have no bound.
- **`request`.** The request the claim is made under. Before, the caller of `from_contract` gave one. A
  claimer that made up a new one after a restart would be a second party to the owner: a claim it had
  acted on and that the owner had already granted would then lose to itself and open a contest. Test:
  `a_claim_sent_again_after_a_restart_is_the_same_claim`.

`OfflineClaim::from_contract` now reads all three, `to_contract` writes them for the local log, and
`Reconciler::on_reconnect_contract` takes the local log's claims as they are, keeping this peer's resource
claims (a task claim goes to the log, D134). Two mutation-check entries (`--group p2-claims`).

**Left to the team.**
- **Student 1:** the fields are in student 1's file; the change is made on `p2-claims` so that both sides
  build together, for student 1 to review.
- **Student 3:** store the contract's claim as it is, set `acted` only before the claim is sent (D136),
  and hand the claims over last on reconnect. Done when the offline log merged (D139).
- **Settled in D139:** `ClaimTarget::Task` now carries a `TaskRef`, one action of the plan.

### D139. Student 3's offline log and reconciliation joined; the cross-test of subscriptions (2026-11-29, 2026-11-30)
Student 3's offline client (D120-D126) hands the claims it logged offline to reconciliation through a
trait, `offline::Reconciler`, with the stub `AcceptAll` until this role merged. Its claim was a stand-in
too: the item, the owner's row version (without the incarnation), the request and the time. What
reconciliation needs is the contract's claim (D138), so the two are joined here.

**In the offline log (`src/peer/offline.rs`).**
- A claim is the contract's `OfflineClaim`: a resource or a response task, the owner's row key, the request
  it is made under, its lease, and `acted`. The log's version goes to 2 (`RMOFFL02`): a version-1 log is
  refused rather than read with its claims cut off as a torn tail.
- `claim`, `claim_task`, and `act`. `act` writes an `Acted` record before it returns, so the action is on
  disk before it is shown, and it is refused once the claim was ever handed to reconciliation.
- Step 5 writes a `Handed` record before it hands the claims over: from then on the owner may have the
  claim as not acted on (D136), across restarts and compactions.
- One more outcome, `Expired`: the lease ended before an answer came.

**`LiveReconciler` (`src/peer/reconcile.rs`)** implements `offline::Reconciler`. Resource claims go to their
owners through the `Reconciler` core and `OwnerLinks` (the address comes from the row the client saw);
task claims go to the shared log as `ClientOp::ClaimTask`, each under the request it was made with. The
answers map to the log's outcomes: granted is `Held`, `Stale` is `Refused`, a contest after acting is
`Reconciling`, a lease that ran out is `Expired`. A claim with no answer in time gets none and stays logged
for the next reconnection; handing it over again is harmless, because it is the same request. `undone`
and `task_undone` send the withdrawal after the application has undone its action.

**`claim_or_offline` extends `DirectClaim`.** It claims from the owner; a grant or a refusal is an ordinary
claim. If no answer comes, the claim goes into the offline log under the same request. If the online claim
did reach the owner and only its answer was lost, the owner already has that request as holder, so the
claim sent on reconnect is granted again instead of opening a contest with itself.

**Contract.** `ClaimTarget::Task` carries a `TaskRef` (incident and action index, D134) instead of the
incident alone, so that an offline task claim names the action it is on.

**History.** On 2026-11-29, before student 3's branch was on GitHub, these rules were written as a claim
file of this role's own (`claim_log.rs`, with `ClaimLog` and `OfflineClaims`). When the offline log
merged on 2026-11-30 it took them over, and that file was removed, so that a client has one local log.

**Cross-test (student 5's subscriptions under client-link faults).** `tests/cross_subscriptions.rs`. The
watcher's link and the resource host's link flap out of step for 30 rounds, under three seeds, while users
join, move between zones, leave and expire, a server is silent for 1.5 s, and subscriptions are made and
dropped (one always while cut). At the end each subscription equals every copy, its events replayed give
the same view and no key goes back, and every server holds exactly the live subscriptions. A second test
cuts both sides past the expiry period and checks that the users come back with keys no older than before.
Both pass; each catches the removal of one of student 5's fixes (two mutation entries). The live wall
shows each server's count of items and incidents `Reconciling` (`dashboard/live.py`, `wall.js`).

**Found by running the demonstration: a task claimed before its plan is recorded.** A volunteer claims a
task as soon as the plan reaches it, which is before the worker's `Taken` is in the log. Two servers
proposed the claim within one turn of each other. The first copy reached the log before the plan and was
refused as "no such task", and that answer went back to the volunteer; the second copy came after the
plan and was granted. The volunteer then held a task it had been told did not exist, and nobody else could
take it. Two fixes: the log remembers a claim refused for want of a plan (`task_settled`), so a later copy
of it is `Stale` and agrees with the first answer; and a server holds a task claim for a plan it has not
applied yet for up to `TASK_WAIT_MS` (2 s) before proposing it, so that the volunteer is granted the task
rather than told it does not exist. Tests: `a_claim_before_its_plan_is_never_granted_by_a_later_copy`, and
end to end `a_task_claimed_before_its_plan_is_recorded_waits_for_the_plan_and_is_granted`, which sends the
claim together with the incident's report, so that it always arrives first. A first version claimed as
soon as the plan came back; it raced, and the mutation check caught the wait's removal only some of the
time. The earlier end-to-end test waited for the plan before claiming, so it never raced at all.

**Checked.** In the offline log: `a_claim_is_acted_on_only_before_it_is_handed_over_and_the_disk_keeps_both`
(a restart and a compaction keep `Acted` and `Handed`). End to end on three nodes:
`an_offline_peer_claims_restarts_reconnects_and_reconciles_through_its_offline_log`: a peer that cannot
reach the owner claims into its offline log, acts, restarts, runs the five reconnection steps, and its
claim comes back `Reconciling`, visible on all three servers until it withdraws; then the same for a task.
Student 3's own tests pass with the contract's claim. The mutation group `p2-claims` has 27 entries, and
`p2-offline` still finds every one of its 22. Three entries of earlier groups that no longer found their
code (`client.rs`, `node/direct.rs`, after D150) point at the current code again and are caught.

**Found by student 3's cross-test (2026-12-02): a loser that restarts before undoing could not withdraw.**
The contest lived only in the memory of `LiveReconciler`, so after a restart `undone` found nothing and the
item stayed `Reconciling` for the loser's whole lease (300 s in the lab scenario). Safety held (nobody else
could take the item), but the undo no longer ended the contest. The offline log holds everything a
withdrawal needs, so `OfflineClient::reconciling` lists the claims it recorded as `Reconciling`, and
`LiveReconciler::undone_logged` withdraws from such a claim (a resource through
`Reconciler::undone_restored`, a task through `ReleaseTask`). Test:
`a_loser_that_restarts_before_undoing_withdraws_from_its_offline_log` (a 300 s lease; both contests close
at the undo). Limit: a compaction of the offline log drops settled actions, so a client that restarts
after one falls back to the lease end.

**Found by reviewing the claim path again after that (2026-12-02).**
- *A claim granted offline could not be given back.* The item stayed taken until the claim's lease ended
  (300 s in the lab scenario), also after the volunteer was done with it, and after a restart nothing knew
  of the grant. The owner already accepts a release for such a claim (attempt 0, plan 0), so
  `Reconciler::release` and `LiveReconciler::release_logged` send it, for a resource or a task, also from
  the offline log after a restart (`OfflineClient::held`). Test:
  `a_claim_granted_offline_is_given_back_before_its_lease_ends_also_after_a_restart`.
- *A `Gc` could forget a claim refused before its plan.* The log collected that memory at any `Gc` while
  the plan was not recorded, so a later copy of the claim could still be granted. It is now kept while the
  incident is known (`Started` comes before the plan). Test:
  `a_claim_refused_before_its_plan_is_remembered_across_a_gc`.
- *A race in a test of student 3's:* `an_offline_peer_comes_back_with_every_update_meant_for_it` read
  "changes since" before the log held its fourth incident, and failed 3 times in 10 under load; it now
  waits for every copy of the log first (10 of 10).
- *More seeds:* `reconcile_sim::soak` (ignored by default) ran 2,000 seeds with short, long and very long
  leases: about 298 million checks, 51,073 contests, and no item ever held silently by two.

**Tests written for the team on 2026-12-02.**
- *Student 5's cross-test of student 6, written by student 4 in that slot* (`tests/cross_abort_and_view.rs`):
  a client that never takes its plan while the plan's worker goes silent ends with exactly one plan
  recorded, the same on every server, and the abandoned plan's resources freed (in these runs the other
  servers bid again after suspecting the worker, so no abort was needed); and the incident view, fed with
  each server's own `changes_since` (one of them silenced and caught up), a stale answer and repeats, in
  any order and from any source, is the same and holds the newest versions. A mutation entry checks that
  an older version replacing a newer one in the view is caught.
- *Student 3's cross-test of student 4, written by student 4 in that slot at the team's request*
  (`tests/cross_offline_reconcile.rs`): two peers that acted reconnect at once (exactly one holds); a crash in step 5
  (the same answer, one loser); a failed write of "acted" (never counted, nothing Reconciling).

**The lab test.** `rm-conflict --check` waits until all three servers show the contest, then until all
three have closed it, times both from the moment the loser's claim (then its `Withdraw`) leaves the peer,
and exits with status 1 if a server does not within 10 s. `scripts/p2-conflict-lab.sh` repeats it (20
resource and 3 task conflicts) and writes the medians; `scripts/lab-all.sh` runs it as its `conflict`
step, and student 5's `scripts/p2-dir-lab.sh` as its `dir-lab` step, so one command runs every role's lab
tests (`testing/README.md`). On one machine under load: shown on all three after a median of about 230
ms, closed after about 180 ms.

**Left to the team.**
- **Student 3:** review the changes to `offline.rs` (the claim, `act`, `Acted`, `Handed`, `Expired`, the
  log's version 2). The application calls `act` to act on a claim, and passes a `LiveReconciler` to
  `reconnect` in place of `AcceptAll`.
- **Student 5:** nothing to fix; the cross-test is there to keep it so.

### D140. Clients subscribe to the directory on all three servers (2026-11-17)
**Decision.** A client sends `DirMsg::Subscribe { sid, filter }` to all three servers. Each server
answers in the list-then-watch style:
- **The list.** It first sends `Subscribed` with every matching row, once its copy is settled.
- **The changes.** It then sends `Notify` with each change, pushed right after the update that
  caused it.
- **Lists again.** It sends the full list again when it cannot vouch for the changes in between:
  after the subscriber's queue overflowed (`SUB_QUEUE`, 10,000), or after a silence (`end_silence`).
- **Ending.** A closed connection ends the subscription, and so does `Unsubscribe`.

The client re-sends its subscriptions on every new connection. It merges the three streams in
`directory::watch::Watch`, a core with no I/O, using the servers' own rule (D77): a row's
`(incarnation, version)` only goes up. A copy of a change that does not move a row forward is a
duplicate. It is counted, not passed on. The application sees one `SubEvent` per change:
- `Up`: a row came into the view, or changed;
- `Down`: a row left the view, with the reason `Expired`, `Left`, `MovedOut` or `Gone`.

**Alternatives.**
- **(a)** Clients poll with queries. The delay is at least the polling period, and the load grows
  with the number of clients times the polling rate.
- **(b)** Subscribe at one server. That server becomes the source for its subscribers, and its
  failure needs a handover: a special role, which the instructor ruled out (D73).
- **(c)** Spread presence changes peer to peer. That is dissemination (student 2), not discovery.
  The directory is where a peer learns whom to send to.
- **(d)** All three servers, merged at the client. This is the one chosen. It needs no agreement
  between servers, it uses the same rule as the copies, and a server that dies, even one whose
  connection stays open, costs nothing: the other two keep pushing. *Corrected by D145:* a server
  that dies with its connection open still keeps, in the view, the rows only it held, until it lists
  again or its connection closes.

**Found while building.**
- **A row could be lost for good from the view.** The randomized test
  `the_view_matches_the_servers_after_any_interleaving` failed on seed 188 of 300. The view first
  refused to let a list bring back a row at the same key after an expiry, because the list could
  come from a server that had simply not expired the row yet. But a server that expired a row and
  then heard from the client again had its `Added` replaced by a list, so the row stayed out of the
  view although every server held it.
- **The fix.** Now a list may bring the row back, as an `Added` can. The price is a possible flap: a
  slower server's list brings the row back, and its own `Expired` follows within the servers'
  expiry skew. A brief flap that ends by itself is better than a row lost for good. 1,000 seeds pass.
- *Replaced by D145 (2026-11-20).* The view now records which servers hold each row, and a row leaves
  it with its last holder. The first-report rule above let one server's expiry hide a row the others
  held, and let a late copy bring back a client that had left. The flap is gone with it.

**Cost.**
- On the server, an update visits only the subscribers whose filter matches (`Directory::ready`),
  not all of them. *Corrected by D145:* it visited every subscriber; `ready` only spared the flush. Since
  D145 the subscribers are indexed by zone, and a change visits those of its zones.
- Each change is pushed up to three times, once per server. The duplicate count in
  `Subscription::stats()` measures exactly this.

**Tests.**
- `directory::watch::tests`: 11 tests, one of them randomized over 1,000 seeds.
- `client::tests::a_subscription_is_sent_again_on_a_new_connection`: a fake server that dies.
  In-process, `NodeHandle::shutdown` leaves the connection tasks open, so a restart there does not
  close the client's connection the way a real process exit does.
- `tests/directory.rs`, three tests:
  - `a_subscriber_sees_a_join_a_move_and_a_leave_once_each`: one event per change, and dropping the
    subscription ends it on all three servers;
  - `zone_subscribers_are_found_by_query_and_by_subscription`;
  - `after_a_silence_a_server_lists_again_and_the_view_matches_every_copy`.
- Six `tools/mutation_check.py` entries.

**Not yet measured.** The push latency, and the servers' cost at thousands of subscribers. The test
only asserts that a join arrives within 500 ms at a 200 ms heartbeat. The measurement belongs with
the discovery measurements (D83, `tools/dir_measure.sh`).

**Limits.**
- Neither side has flow control beyond `SUB_QUEUE`. A server keeps at most 10,000 changes per slow
  subscriber, then sends the full list again. The client's event channel is unbounded. *Corrected by
  D145:* the bound did not hold, because the changes moved on into the connection's unbounded reply
  channel. Since D145 a connection holds at most 10,000 rows and changes not yet written.
- A list is sent whole, so a subscription to everyone in a large directory costs one large message
  on each list.

### D141. The subscribed zones are part of the row; the P2P endpoint is the existing address (2026-11-17)
**Decision.** `Row::subscribed: Vec<ZoneId>`, the zones whose incident updates the client wants.
- **Limits:** at most 16 zones, each below `ZONES`, and none twice. Every copy checks these, as it
  checks the rest of the row (D26, D36).
- **New query:** `Query::Listening(z)`, and `Filter::listening`, find a zone's subscribers.
- **The endpoint:** a peer's P2P endpoint is `Row::addr`, already documented as "where claims and
  direct messages go".
- **Who sends the updates:** the updates themselves go peer to peer (student 2). The servers only
  say who listens.

**Alternatives.**
- **(a)** A subscription table kept by the servers. The servers would write state for clients, which
  breaks the one-writer rule that keeps the copies in step without agreement (D77).
- **(b)** Bits of `Caps`. Only 54 bits are free, and there are 256 zones.
- **(c)** A fixed 256-bit mask: 32 bytes in every heartbeat. With bincode a list costs 8 bytes plus
  2 per zone, so it is smaller for the usual one to three zones.

**Compatibility.**
- **On the wire:** the row changes its encoding, so every binary that sends or reads rows must be
  rebuilt together. Servers and clients are deployed together anyway.
- **On disk:** the resource-owner checkpoint gets a new magic, `RMOWNR02`. A version-1 file is still
  read, with no subscribed zones (`a_version_1_checkpoint_is_still_read`).
- **Enum variants:** `Query::Listening` is the last variant, so older encodings of the other
  variants still read.

### D142. "Changes since": what a returning client missed (2026-11-17)
**Decision.** `ClientOp::ChangesSince { since, zones, limit }` returns the incidents that changed in
the shared log after index `since`, with their taken plan if there is one, and `upto`, the index to
continue from.
- **The index.** Each node derives it from the log as it applies it (`node::changes::ChangeIndex`),
  not from the replicated state machine: the index of the last command about each incident.
- **After a snapshot.** Every incident in it counts as changed at the snapshot's index. An answer may
  therefore report an incident that did not change, but never misses one that did.
- **Who answers.** Every ready, non-silent node whose applied index is at least `since` answers at
  once from its applied state, and the client takes the first answer.
- **Size.** At most 1,000 incidents per answer (`CHANGES_MAX`). Incidents changed at one index are
  never split between two answers, so continuing from `upto` loses none. `Client::changes_since`
  continues by itself. *Corrected by D145:* about 1,000. An answer goes past the limit to finish
  the index it reached, and after a snapshot every incident has the same index, so one answer then
  holds them all.

**Alternatives.**
- **(a)** A linearizable read through a `Noop` barrier, as `GetStatus` does: one Paxos round per read
  for data that is already recorded in the background.
- **(b)** The whole incident table on every reconnect. Its size grows with the incidents kept, not
  with what changed.
- **(c)** A replicated "changed at" field in the state machine. It changes the snapshot encoding and
  the state hash, so existing data directories would no longer read.
- **(d)** The node-local index, derived from the log. This is the one chosen. It is rebuilt when a
  node replays its log, and the state machine is unchanged.

**Staleness.** In directory mode the records reach the log in the background (D90), so an answer can
be behind the servers' own records by the log's lag: up to 0.5-2 s in D93-D94.

**Limit.** An incident that is collected (`Gc`, after its TTL) disappears without a record. A client
should treat an incident it knew and no longer gets as expired. *Added by D145:* a `Gc` that collects
only the plan's record is now a change, and a duplicate record is not one. A collected incident still
leaves no record; reporting it is one of the proposals in `docs/student5-work.md`, section 8.

**Tests.**
- `node::changes::tests`, five tests: the order, zones, cutting without a split, after a snapshot,
  collected incidents.
- `tests/directory.rs::a_returning_client_gets_the_incidents_that_changed_since_it_left`: on three
  real nodes in directory mode.
- Two mutation-check entries.

### D143. A plan that is never taken: presumed abort (option B) (2026-11-17) - chosen, not built
**Decision (by the user).** When a client goes offline or crashes between receiving a plan and sending
`Take` (D92), the servers do not make the plan final. After a timeout they release its claims, and
the request waits for the client to retry with the same request ID. A retry starts a new plan.

**Alternatives.**
- **Presumed commit:** the servers make the plan final themselves after a timeout. A plan the client
  never saw would then hold resources, and two servers would need to agree on which plan.
- **Today's behaviour:** the claims are held until their leases run out, and the job is forgotten
  after 120 s (D93).

**Why.** It is the simpler and safer side of the two-phase-commit choice. Nothing is decided without
the client, and the leases already bound how long resources stay held.

**To do.** The timeout and where it runs, a test, and the measurement. *Added by D145:* for
`changes_since` to show the release, it must be a command in the log about the request, accepted by the
state machine, and listed in `Node::on_apply` (`traced_request`).

### D144. Faults on the client side, two subscription fixes, and the directory measured on the emulated machines (2026-11-17)
**Fault injection on the client side.** Phase 2 needs offline clients, and one machine hosts many
simulated clients. So there are faults at three levels, all logged:
- **One process:** `Client::set_cut(true/false)` (`rm-load --cut-at S --cut-ms MS`) drops every frame
  in both directions while the connections stay open, as in a partition. It is the clients'
  counterpart of the servers' silent switch (D22) and needs no root, so it also works on the lab
  PCs. On reconnecting, the client subscribes again, so every server lists it in full.
- **One simulated client:** `ClientHost::disconnect/reconnect` (`rm-load --offline-at S --offline-ms MS
  --offline-share F`) stops its heartbeats and its answers to claims. It returns with the same key,
  which the copies (D77) and the views (D140) take back.
- **One machine:**
  - `sim6.sh link NS cut|loss PCT|delay MS|heal [FOR_MS]` puts netem on both ends of a machine's veth.
    The delay is constant and the queue limit high, because of handover trap 6.
  - `ssh-cluster.sh link client|cloud N ...` does the same on a lab PC with `sudo -n tc`. This shapes
    outgoing traffic only, and it has not been run on the lab PCs yet.
  - Checked in WSL: loss 30% each way lost 46.5% of round trips (51% expected); delay 25 ms each
    way gave a 50.6 ms round trip; a cut lost every packet; the automatic heal came after 1,509 ms
    and 3,009 ms for 1,500 and 3,000 ms cuts. One earlier run logged its heal after 885 ms. Two timed
    runs did not repeat that, so it is noted, not explained. *Added by D145:* a heal timer from an
    earlier `FOR_MS` fault was never cancelled, and could end a later fault early; that is the likely
    cause. Fixed in D145.

**Two fixes, found in the first smoke test of `rm-ctl dir watch`.**
- **(1) Each server listed a new subscription twice.** The client queues `Subscribe`, and also sends
  it again when its link connects. A repeat with the same `sid` and the same filter on the same
  connection now changes nothing (`a_subscriber_sees_a_join_a_move_and_a_leave_once_each` checks
  one list per server).
- **(2) A client that went away kept its subscriptions** until a push to it failed. If nothing
  changed, that was never. The server's reply writer now stops when the read side of the
  connection ends, so the node's sender reports closed, and the 250 ms expiry timer ends the
  subscription (`a_client_that_goes_away_loses_its_subscriptions_without_any_change`, under 2 s).
  *Replaced by D145:* stopping the writer lost the answers to a client that half-closes (0-9 of 50).
  The connection now only marks that its read side ended, and the timer ends its subscriptions.
- Both fixes, and `set_cut` and `reconnect`, have mutation-check entries, and all four are caught.
  The entry for `reconnect` was missed at first. Without the fix, the row was sent once and came back,
  but its heartbeats never restarted, and the test did not wait long enough to see it expire again.
  The test now checks that the client is still on every copy two expiry periods later.

**Also built.**
- `rm-ctl`: `dir subs`, `dir watch`, `dir query --listening`, and `changes --since`.
- The dashboard's directory panel (each copy, whether they agree, subscriptions, lists, pushes and
  changes-since reads). The engine's "Resources planned from" setting (cloud or directory). The
  client groups' "Directory resource clients".
- `rm-dirbench push` and `rm-dirbench expiry`, and `tools/p2_dir_measure.sh`.

**Measured** (`results/p2-dir/campaign1`): the emulated machines, nodes in `c1`-`c3`, the benchmark in
`u1`, so every message crosses the emulated network. All six "machines" share one host's CPU and
disk; the load average was 1.0-1.4 (the other job was not running). Five runs per point; means with
95% intervals across runs.

*Push* (D140): one client in zone 7 changes its row 100 times, 50 ms apart; 1,000 other clients; S
subscribers of zone 7, 50 to a client connection. All 2,055,000 deliveries arrived.

| Subscribers | p50 ms | p99 ms | Last subscriber, p50 ms | Pushes per change per server | Server CPU per change |
|---|---|---|---|---|---|
| 10 | 1.18 ± 0.01 | 1.48 ± 0.04 | 1.18 | 10 | 0.55 ms |
| 100 | 1.43 ± 0.02 | 1.82 ± 0.05 | 1.52 | 100 | 0.74 ms |
| 1,000 | 2.94 ± 0.07 | 4.93 ± 0.19 | 3.84 | 1,000 | 3.8 ms |
| 3,000 | 6.51 ± 0.44 | 9.97 ± 0.37 | 8.29 | 3,000 | 9.8 ms |

- **Cost.** The cost is linear in the subscribers of the changed zone: about 3.3 µs of server CPU per
  push (3.1-3.4 µs between the measured points). Exactly one push per subscriber per server, as
  designed.
- **Limits of the setup.** The worst single delivery was 14.7 ms. Subscribers share connections
  here, and real peers each have their own.

*Discovery queries.* A query takes about 1 ms (p50) for 1,000 and 5,000 clients. Listing all 5,000
clients takes 1.77 ms (p99 2.6 ms). This repeats D83 across the emulated network.

*Heartbeat and expiry* (D80). 1,000 clients that never stop, so every expiry is a false one. Loss on
`u1`'s link, each way, for a 30 s window only. Afterwards: the time until every copy holds every
client again.

| Heartbeat / expiry | False expiries per server, 0% loss | 5% | 15% | 30% | Back after 30% loss, s |
|---|---|---|---|---|---|
| 500 / 1,500 ms | 0 | 116 ± 201 (2 of 5 runs) | 5,540 ± 908 | 1,633 ± 446 | 9.7 ± 8.7 |
| 1,000 / 3,000 ms | 0 | 0 | 2,668 ± 558 | 1,365 ± 217 | 16 ± 18 |
| 2,000 / 6,000 ms | 0 | 0 | 748 ± 574 | 1,150 ± 113 | 22.6 ± 9.0 |

- **Why loss shows up as delay.** All links are TCP (D99), so a lost packet is a delayed heartbeat,
  not a lost one. A row expires when the delay passes the expiry time, which is three heartbeat
  periods here.
- **At 15%,** rows flap: they expire and come back many times. At 30% the connection mostly stops,
  so a row expires once and stays out. That is why 30% shows fewer expiries than 15% at the short
  timers.
- **After the heal,** TCP's backoff keeps a connection quiet for a while. At 30% all copies were whole
  again only 2-38 s after the link healed, and the slower the heartbeat, the longer it took.
  *Corrected by D145:* the data do not show that trend. The means (9.7 ± 8.7, 16 ± 18 and
  22.6 ± 9.0 s) overlap.

**Decision: keep 2,000 / 6,000 ms.**
- **Why.** It is the only setting with no false expiry at 5% loss and the fewest at 15%. Halving the
  period halves the heartbeat traffic the other way round (D83). *Corrected by D145:* 1,000 / 3,000 ms
  also had none at 5% (0 in 5 of 5 runs). 2,000 / 6,000 ms is chosen for the fewest at 15%: 748 ± 574
  against 2,668 ± 558.
- **The price.** A client that really leaves without a word is noticed after about 6 s (expiry plus
  up to one 250 ms sweep).
- **The alternative.** 1,000 / 3,000 ms is also free of false expiries up to 5%, and notices a
  departure twice as fast. Choose it if the lab network is clean.
- **Not chosen:** the phi-accrual detector. It adapts to the observed delays but needs per-client
  delay statistics on each server, and a fixed number of missed periods is what the measurement
  supports.
- **Not built:** a client that reconnects when a link stalls would shorten the recovery after heavy
  loss.

**Limits.**
- One host, not the lab PCs, and a single lossy machine.
- The 1,000 clients share one process and one link per server, so one stalled connection takes
  them all. On real machines, peers have their own connections.
- Five runs per point; the 30% recovery times vary widely (2-38 s).

### D145. The review of 2026-11-17 fixed: a view merged by holders, bounded pushes, and ten other repairs (2026-11-20)
**What the review found.** Twelve problems (`docs/student5-work.md`, section 7) and seven rules with no
test. Each problem now has a test that failed on the code before this entry and passes after it,
including the four found only by reasoning or by reading the code. None of the twelve was wrong.

| # | Problem | Failing test, before | Fix |
|---|---|---|---|
| 1 | A client that half-closes loses its answers | `a_client_that_half_closes_its_connection_still_gets_every_reply`: 0 of 50 answers | Decision 3 |
| 2 | A subscription made during a silence never reaches that server | `a_subscription_made_while_a_server_is_silent_reaches_it_afterwards`: 0 subscriptions on node 2 | Decision 4 |
| 3 | A subscription dropped while cut stays on every server | `a_subscription_dropped_while_cut_ends_on_every_server`: still 1 per server after 10 s | Decision 5 |
| 4 | A late heartbeat brings back a client that left | `a_leave_is_final_even_after_another_servers_expiry`: `Up` after the leave | Decision 1 |
| 5 | A row only a dead server held stays forever | `a_row_held_only_by_a_server_that_went_away_leaves_the_view` (client), `a_row_only_a_lost_server_held_leaves_the_view` (core): no `Down` in 3 s | Decisions 1, 2 |
| 6 | One server's expiry hides a row the others hold | `one_servers_expiry_does_not_hide_a_row_the_others_hold` | Decision 1 |
| 7 | An older version returns after a newer one moved out | `an_older_version_does_not_come_back_after_a_newer_one_moved_out`: `Up` of version 5 | Decision 1 |
| 8 | `set_cut(false)` loses its own re-subscribe | `reconnecting_after_a_cut_always_subscribes_again`: 125 of 300 lost | Decision 5 |
| 9 | A stalled subscriber grows the server's memory | `a_stalled_subscriber_costs_bounded_memory`: 30,001 messages queued | Decision 6 |
| 10 | `ClientHost::set_cut` still answers claims | `a_cut_host_answers_no_claims`: granted | Decision 10 |
| 11 | `reconnect` publishes the row from before its leases ran out | `a_reconnected_client_publishes_its_row_as_it_is_now`: `available: false` | Decision 10 |
| 12 | `Gc` removes a plan with no new change index | `a_plan_collected_while_its_incident_stays_is_a_change`: nothing after index 2 | Decision 9 |

**Decision 1: a row is in the view while at least one server holds it (problems 4-7).** The view
(`directory::watch::Watch`) now records which servers hold each row, at which key.
- **Expiry is one server's opinion.** An `Expired`, or a list without the row, or the loss of the
  server, removes only that server's hold. The row leaves the view when the last holder lets it go.
- **A leave or a move out is final for its key.** It retires that key and every older one, for every
  server, for `forget_ms`. A late copy from a server that has not seen it is ignored.
- **The row shown is the newest seen.** After the row left the view by expiry, the same key may come
  back (the client was cut off and is heard again), an older one may not.

So the view is the union of the copies of the servers the client is connected to.

- **Alternatives:**
  - **(a)** The first report wins (D140). That was the cause of problems 4, 6 and 7. A row that one
    server expired stayed hidden until it changed, which for a client that only sends heartbeats is
    never.
  - **(b)** A majority of servers decides. A row that only one server can reach would be hidden,
    although that server's queries find it.
  - **(c)** Servers send a keepalive to each subscription, and a server not heard from for a while
    counts as lost. That is one more message per subscription per heartbeat: 1,500 per second per
    server at 3,000 subscriptions and 2 s.
  - **(d)** The union of the holders. This is the one chosen. It is what the randomized test checks.
- **The price.**
  - **Later expiry.** A row whose client is gone leaves the view at the last server's expiry, not the
    first. That is later by the servers' expiry skew: up to one 250 ms sweep plus the spread of the
    last heartbeat's arrival.
  - **A silent server.** A server that is silent, with its connection still open, keeps the rows only
    it holds until it lists again or its connection closes.
  - **The flap is gone.** The flap of D140 (a slower server's list bringing a row back) no longer
    happens: the row did not leave while that server held it.
- **Test.** `the_view_matches_the_servers_after_any_interleaving` now also has leaves, restarts and
  lost servers that list again. It checks, at every step, that no key goes down and that every row in
  the view has a holder. It passes for 1,000 seeds.

**Decision 2: a closed connection is a lost server (problem 5).** The client learns from each server's
pushes which server is at the other end of each link. When that connection ends, it calls
`Watch::on_server_lost` for every subscription. On the next connection the client subscribes again,
and the server's list puts its rows back. A row that only that server held flaps, out and back in,
when the connection is only briefly broken.

**Decision 3: subscriptions end when the client's side closes; answers are still written (problem 1).**
- **The bug.** D144's fix stopped the reply writer as soon as the client's side of the connection
  closed. A client that half-closes after its last request lost the answers: 0 of 50 here, 9 of 50 in
  the review, 50 of 50 on `a4ed442`.
- **The fix.** The connection now marks a shared record (`net::ClientConn`) when its read side ends.
  The reply writer goes on until every sender is gone or a write fails, as on `a4ed442`. The 250 ms
  timer ends the subscriptions of a connection whose read side has closed.
- **Interfaces.** `Event::Dir` carries the record. `ReplyTx` keeps its type, so `node/direct.rs` is
  unchanged.
- **Alternative.** Wait for a failed write, as before D144. That is never, if nothing changes.
- **The price.** A client that half-closes cannot keep a subscription.

**Decision 4: `Subscribe` and `Unsubscribe` pass the silent switch (problem 2).** A silent server keeps
them and serves them when the silence ends: the list goes out with the others in `end_silence`. That is
the end state of a real failure, where the client reconnects and subscribes again. Everything else
from clients is still dropped while silent.

**Decision 5: nothing `set_cut(false)` sends is lost (problems 3, 8).**
- **Unsubscribing while cut.** A `Subscription` dropped while cut keeps its `Unsubscribe`, under the
  same lock as the switch, and `set_cut(false)` sends it.
- **The writer.** The link's writer checks the switch frame by frame. Before, it dropped everything
  queued once it saw the switch on, and that could include the frames `set_cut(false)` had just queued.
- **Numbers.** Before: 125 of 300 re-subscribes lost. After: 0 of 1,000, three runs. With the old
  drain put back, the test (with a paced flood of heartbeats) loses 1-3 of at most 1,000, three runs of
  three.
- **The price.** A few frames queued during the cut may still go out just after it.

**Decision 6: at most `SUB_BACKLOG` rows and changes waiting per connection (problem 9).**
- **The bug.** The node moved every change from the copy's bounded queue (`SUB_QUEUE`, 10,000) into
  the connection's unbounded reply channel. The bound never held.
- **The fix.** The connection's record counts the rows and changes pushed and not yet written. At
  `SUB_BACKLOG` (= `SUB_QUEUE`, 10,000) the node sends that connection nothing more. Its changes wait
  in the copy's queue, which overflows into a full list once the client reads again.
- **Numbers.** A subscriber that reads nothing, after 30,000 changes: before, 30,001 messages queued;
  after, at most 10,002.
- **Alternatives.**
  - **(a)** A bounded channel for every reply. It would drop answers to Phase 1 requests.
  - **(b)** A bound per subscription. A connection with 50 subscriptions (as in `rm-dirbench push`)
    could then hold 500,000.

**Decision 7: lists are paced (found in this review).**
- **The problem.** After a silence a server owes every subscription a full list, and it sent them all
  in one turn of its loop.
- **The cost.** One list of 5,000 rows from a 5,000-row table costs 0.20 ms (0.02 µs per row looked
  at), measured with the other job's load at 5.7. 3,000 such subscriptions would hold the loop for
  about 0.6 s.
- **The fix.** At most about `LIST_BUDGET` = 50,000 rows are looked at per turn (the table plus the
  list), so at most about 1 ms. The rest wait for the next 5 ms tick. At least one list goes out per
  turn.
- **Test.** `lists_owed_after_a_silence_are_paced_over_ticks`.

**Decision 8: subscribers are indexed by zone (found in this review).**
- **The problem.** D140 said "an update visits only the subscribers whose filter matches". It visited
  every subscriber. `ready` only spared the flush.
- **The fix.** Subscribers are now kept by the zone their filter names, or by the zone they listen to,
  and the rest. A change visits those of the old and new zones and subscribed zones, plus the rest.
- **Test.** `a_change_reaches_exactly_the_subscribers_it_matches`.

**Decision 9: what counts as a change, and the order of the index (problem 12, and found in this
review).**
- **What counts.**
  - A command counts only if the state machine accepted it (`Outcome::Ok`). Before, a duplicate
    `Started` or `Taken` moved the incident's index. Up to three servers record each one in the
    background (D90), so the index moved while nothing changed. That breaks the use of `changed_at`
    as a version (student 6).
  - A `Gc` that collects a plan's record while its incident stays is a change at the `Gc`'s index, with
    no plan (problem 12).
  - A collected incident still leaves the index without a record (D142's limit).
- **The order.** The index is also kept ordered by log index. An answer then costs the incidents after
  `since`, not a scan and sort of every incident.
- **Tests.** `a_duplicate_record_is_not_a_change`, `a_plan_collected_while_its_incident_stays_is_a_change`,
  `a_collected_incident_leaves_the_index`.

**Decision 10: a cut host answers no claims, and a returning client sends its row as it is now
(problems 10, 11).**
- **`ClientHost::set_cut`** also stops the host's claim answers, as in a partition.
- **`reconnect`** first ends the leases that ran out while the client was away. If that freed an item,
  the row it sends has a new version.

**Also fixed.**
- **The heal timer.** `sim6.sh link ... FOR_MS` left a heal timer that a later fault on the same
  machine did not cancel, so it could end that fault early. That is the likely cause of D144's 885 ms
  heal. Each timer is now registered per machine and cancelled by the next `link` command.
  - **Checked in WSL.** A 1,500 ms cut replaced after 0.3 s by a 5% loss: the loss was still in place
    at 2.3 s. A 500 ms cut left alone healed after 515 ms.
  - **`ssh-cluster.sh link`** has the same fix, not run (no lab PCs).
- **The campaign's provenance.** `tools/p2_dir_measure.sh` now logs `git describe --dirty`, a hash of
  the uncommitted source changes, and the untracked files. `campaign1` logged `449ca36`, older than the
  code it ran.
- **`Client::changes_since`** retried forever on an answer of another type (an ID already used by
  something else). It now gives up after three.
- **Finding a subscription.** A `Subscribe` or `Unsubscribe` looked through every subscription to find
  its own. It is now found by connection and `sid`.

**The seven rules that had no test.**

| Rule | Test |
|---|---|
| Lists wait for a settled copy | `a_subscription_is_listed_only_once_the_copy_is_settled` |
| A silent server pushes nothing | `a_silent_server_pushes_nothing_and_lists_again_when_it_returns` |
| `Gc` prunes the index | `a_collected_incident_leaves_the_index` |
| An installed snapshot rebuilds the index | `an_installed_snapshot_rebuilds_the_change_index` |
| The view remembers rows it has not got | `a_leave_for_a_row_the_view_never_got_stops_a_late_copy` |
| A push for a dropped subscription gets `Unsubscribe` | `a_push_for_a_dropped_subscription_is_answered_with_unsubscribe` |
| An overflow gets a full list | `a_subscriber_whose_queue_overflowed_gets_the_full_list` |

**The other roles.** `tests/directory_roles.rs` uses this API the way roles 1, 2, 3, 4 and 6 will
(`docs/student5-work.md`, section 6). The API keeps its shape: no public function, message or enum
the other roles use was renamed or changed. The only changed type is `Event::Dir`, which is internal
to the server. Four behaviours changed (`docs/directory-design.md`, section 9, "For the other roles").
Six additions were proposed (`docs/student5-work.md`, section 8) and are not built. They are left for
the team to decide, because each is a change the other roles would have to follow.

**Mutation check.** The p2-directory entries are now one group, run whole with
`python tools/mutation_check.py --group p2-directory`. There are 39 entries; the old command missed the
`node.rs` ones.

**Phase 1 still holds.**
- **Latency and failover.** These were measured on loopback in WSL, with the load average at 3.3 at
  the start and 7.7-9.2 during the runs (part of it the benchmark itself). Each run: directory mode,
  16 users, 300 resource clients, the worker silenced for 3 s at 10 s. Five interleaved runs per
  configuration, means with 95% intervals. "300 subscriptions" means 300 subscriptions attached, each
  on its own client, which received about 12,850 pushes per server per run.

  | Build | Throughput/s | p50 ms | p99 ms | Failed | Longest gap ms | p99 during the fault ms |
  |---|---|---|---|---|---|---|
  | `a4ed442` | 1,113 ± 50 | 12.33 ± 0.93 | 73.8 ± 1.9 | 0 | 14.9 ± 2.9 | 83.3 ± 1.6 |
  | this entry | 1,099 ± 19 | 12.61 ± 0.22 | 74.3 ± 0.7 | 0 | 12.7 ± 1.6 | 83.3 ± 1.7 |
  | this entry, 300 subscriptions | 1,092 ± 36 | 12.63 ± 0.34 | 75.1 ± 2.2 | 0 | 13.3 ± 2.7 | 84.9 ± 3.5 |

  No difference is measurable at this precision.
- **The wire.** Nine Phase 1 frames are byte for byte the same in both builds and decode in both
  directions: requests, admin requests, `Take`, `NotTaken`, a plan, `TakeAck`.
- **The checkpoint.** A resource owner's checkpoint written by `a4ed442` (`RMOWNR01`), holding a live
  grant, is read by this build with the grant kept, and written back as `RMOWNR02`.
- **The status reply.** A status read by a tool built from `a4ed442` works against a new node. A new
  tool reports an `a4ed442` node as "unreachable", because the status reply has new fields.

**Limits that stay.**
- **The client's event channel is unbounded.**
- **A list is sent whole.**
- **A silent server with an open connection** keeps the rows only it holds until it lists again
  (Decision 1).
- **`NodeStatus` gained fields in D140-D142.** See "The status reply" above.

### D146. The lab tests of student 5's part, ready for someone else to run (2026-12-02)
**Decision.** Someone other than student 5 runs the tests on the six lab PCs. So they are one command,
`scripts/p2-dir-lab.sh all`, run from a laptop over SSH. It deploys and builds on the six PCs, runs
twelve steps in order, prints PASS or FAIL where a step has a pass rule, and puts everything to send back
in one folder. The plan for the tester is `docs/p2-directory-lab-test-plan.md`.

**What it covers.** The open measurements of `docs/student5-work.md`, section 8:
- discovery query time and presence convergence;
- push latency with one connection per subscriber;
- false expiries under client-link loss for three heartbeat settings;
- the tuning test (pass rule: no false expiry at 1% and 5% loss, at 2,000 / 6,000 ms);
- `ssh-cluster.sh link` on a real PC;
- the option A/B comparison (D94).

It also runs the unit and end-to-end tests and the mutation group on a lab PC.

**Two changes it needed.**
- **`rm-dirbench expiry --hosts H`** spreads the clients over H hosts, each with its own connection to
  every server. The script uses 100 hosts of 10 clients. In campaign 1 all 1,000 clients shared one
  connection per server, so one stalled connection counted as about a third of all clients expiring
  (D144, "What limits these numbers"). The alternative, one process per host, needs many processes on
  one PC; 100 hosts in one process is enough to make the connections independent.
- **`ssh-cluster.sh start` raises each node's open-file limit to the machine's maximum.** 3,000
  subscribers with a connection each need more than the usual default of 1,024 descriptors on every
  server.

**Checked.** A full dry run on one WSL machine passed every step: a fake `ssh` played the six PCs (one
home folder each), the nodes ran on loopback, and the loss went on a dummy interface, so it had no
effect. The tuning rule was also fed a made-up failing table: it reports FAIL, and it reports FAIL
when a run printed no table.

**Not checked.** The real PCs: SSH, `sudo -n tc`, the network interface, and the times. The plan says
what to do if a step fails or hangs.

### D150. A plan that is never taken: presumed abort, built (student 6, 2026-11-28)
**Decision.** D143's choice (presumed abort), built in `src/node/direct.rs` and `src/sm.rs`:
- **Where it runs.** On the server whose plan was sent, the only one that holds the plan's claims, in
  its periodic duties (every 50 ms), on its own clock from the moment the plan went to the client.
- **The timeout.** `take_timeout_ms`, 2 s by default (`rm-node --take-timeout-ms`; 0 gives the build
  before). The client sends `Take` as soon as the first plan arrives, before it hands the plan over
  (D86), so a `Take` comes within one round trip unless the client stopped or its link broke. Two
  seconds is twice the default lease (1 s): a plan sent with at least the claim margin left (D82) has
  had its whole lease by then, so the abort never cuts short a plan the client is about to take in
  time. It is well below `work_timeout_ms` (5 s), so the other servers learn of the abort from the log
  (0.5-0.7 s behind under load, D94) before they would bid the request again as overdue. A longer
  timeout only keeps a dead plan's request open longer; a shorter one turns slow clients into refused
  `Take`s.
- **The log decides the race.** The worker proposes `Aborted { request, attempt, worker }`
  (AbortIfNotTaken) and keeps its claims until that is applied. The state machine accepts the first of
  `Taken` and `Aborted` for one plan and refuses the other (`Stale`). Only an accepted abort releases
  the claims, so a `Take` that wins the race in the log still finds them held. An abort names one plan,
  `(attempt, worker)`: the client may still take another plan of the same request (a re-bid, D88, or
  an older attempt after a wrong suspicion, D89).
- **A late `Take`.** At a server that knows the plan was given up: `TakeRefused { request, worker,
  attempt }` (a new `NodeReply`), and nothing is recorded. At the worker while its abort is pending:
  it proposes `Taken` (once) and answers each such `Take` when the log has decided (`TakeAck` or
  `TakeRefused`). A server that acknowledged an early `Take` before it heard of the abort undoes its
  confirmation when the abort is applied, drops its turn to record `Taken`, and refuses on the client's
  connection. `NotTaken` and `AlreadyTaken` naming a given-up plan confirm nothing.
- **Afterwards.** The request waits, not open, for the client's retry: no server bids it again as
  overdue (D88) or on a suspicion of its worker. The retry, with the same request ID, starts the
  attempt above every attempt given up (each server reads that from its log), and planning any attempt
  at or below it is refused. `Gc` collects a request left waiting once its abort is as old as a done
  record would be kept (`retain_ms`).
- **`changes_since` shows the release.** `Aborted` is a command about the request, accepted by the
  state machine, and listed in `Node::on_apply` (`traced_request`), as D145 asked: the incident is
  listed again at the abort's index, with no plan.
- **The client.** A `TakeRefused` is counted once per plan, ends the resends, and is handed to the
  application (`Client::take_refusals`), which asks again with the same ID. `request_without_take`
  plays a client that crashes between its plan and its `Take`, for the tests, the demo and the workload.
- **Compatibility.** `CmdKind::Aborted`, `NodeReply::TakeRefused` and `RequestState::Aborted` are new
  last variants. The state machine gained `aborted` (last); a snapshot written before restores
  (`StateMachineV1`, tried when the current layout runs out of bytes).
- **`--record off`.** There is no log to decide the race, so the worker releases at the timeout and
  refuses later `Take`s itself; another server may still confirm such a `Take`. A limit of the
  measurement mode, stated in `docs/known-issues.md`.

**Alternatives.**
- **Release at the timeout, without the log** (what `--record off` does). A `Take` that reaches
  another server just before the timeout is confirmed there while the worker releases: the client holds
  a plan whose resources may be granted again, and the log may record it as taken.
- **A round of acknowledgements before releasing** (two-phase, with every server): more messages, and
  one silent server blocks the release.
- **Presumed commit** (D143): a plan the client never saw would hold resources, and the servers would
  need to agree which plan.
- **Hand the plan to the application only after a `TakeAck`:** one more round trip on every request,
  to protect a rare case. The incident view (D151) labels such a plan speculative instead.

**Why.** Nothing is decided without the client, the leases still bound every hold, and the only
agreement needed is on the rare abort path, where the shared log is already running and nobody waits
for it in the normal path.

**The cost.** A request whose client crashed stays open for the timeout plus the log's delay; a client
whose `Take` is more than about 2 s late loses its plan and asks again; one more log record per plan
given up.

**How it was checked.**
- **State machine** (`sm::tests`): `of_a_take_and_an_abort_of_one_plan_the_first_in_the_log_wins`
  (both orders), `an_abort_refuses_only_the_plan_it_names`,
  `a_retry_after_an_abort_reopens_the_request_and_gc_collects_one_left_waiting`,
  `a_snapshot_from_before_presumed_abort_restores`; both randomized state-machine tests now draw
  `Aborted` (replicas agree; a repeated command changes nothing).
- **Node** (`node::direct::tests`): `a_plan_never_taken_is_given_up_and_released_once_the_log_accepts_it`,
  `a_take_that_races_the_abort_is_decided_by_the_log` (both orders),
  `a_take_after_the_abort_is_refused_and_confirms_nothing`,
  `an_early_confirmation_is_undone_when_the_abort_is_applied`,
  `a_given_up_request_waits_for_the_retry_which_starts_the_next_attempt`,
  `the_worker_does_not_send_a_plan_it_is_giving_up_and_retries_above_it`,
  `with_record_off_the_plan_is_released_at_the_timeout`, `a_take_in_time_is_not_given_up`.
- **Client:** `a_refused_take_is_reported_once_and_ends_the_resends`, `a_request_without_take_sends_no_take`.
- **End to end** (`tests/direct.rs`): `a_plan_never_taken_frees_its_resources_within_the_timeout_plus_one_lease`
  (ten clients crash before `Take`; with 5 s leases and a 1 s timeout every item is released by the
  abort, not by its lease, in about 1.5 s; nothing is open; `changes_since` lists each incident again
  with no plan; each retry gets a later attempt, which is taken, recorded and keeps its resources) and
  `a_take_after_the_abort_is_refused_by_every_server_and_never_recorded`.
- **Mutation check:** D157.

**Limits.** The application has the plan before its `Take` is acknowledged (D86); a refusal comes
after it. A `Take` later than the client's request deadline (60 s) is not sent again.

### D151. The peer's incident view (student 6, 2026-11-28)
**Decision.** `peer::state::IncidentView`, no I/O and no clock: a client's own copy of the incidents it
knows, merged from the cloud (its own plans, `changes_since`), its peers (summaries and
acknowledgements) and its held updates. `changed_at` is the version (confirmed by student 6 as D100
asked: D145 made it move only when the incident changes), and 0 means speculative.
1. **A higher version wins; an equal one is a duplicate.**
2. **Speculative entries are labelled.** A speculative plan (version 0: the plan the client got from its
   worker before the log recorded it, D90) is shown over a confirmed version without a plan, because
   the log records `Started` before `Taken`; it gives way to any confirmed version with a plan.
3. **A refused plan is never shown** (`refuse`, from `TakeRefused`, D150), even when a peer repeats it.
4. **Acknowledgements** are kept per peer at the highest version, also before the incident arrives.
5. **Expired incidents are dropped** (`created_ms + ttl_ms`) and not taken back from a late copy.

The state of an entry is a set of candidates combined by union and maximum (the newest confirmed
version, speculative plans by `(attempt, worker)`, refused plans, acknowledgements); what is shown is a
function of that state. So the result does not depend on the order or the source of the updates, or
on copies. `apply` returns `Applied` (`New`, `Newer`, `Duplicate`, `Older`, `Expired`, `Refused`), so
dissemination can forward only news, as the plan for students 2 and 3 asked; `summaries` gives what to
tell a peer, with a speculative plan as a version-0 change of its own so that it never looks confirmed.

**Alternatives.**
- **Last writer wins** by arrival: simple, but the view would depend on order (a held update delivered
  late would replace a newer one).
- **The highest version only, speculation hidden** until confirmed: the plan the client holds would
  vanish whenever `changes_since` shows the `Started` record first.
- **A sequence of operations replayed in log order:** needs the log's order, which peers do not have.

**How it was checked.** `the_view_is_the_same_whatever_the_order_and_source`: 1,000 seeds, histories of
several incidents (rising versions, plans, plans given up and refused, `Gc`s, acknowledgements, short
and long TTLs), each played in four random orders with random copies and an expiry half-way; the views
equal the reference, which shows the newest version, never a refused plan, no expired incident and
every peer's highest acknowledgement. Eight directed tests for the rules.

**Limits.** A speculative plan that was given up, heard of only from a peer (no `TakeRefused`), is
shown until a confirmed plan or its TTL: a confirmed version with no plan does not say which plan was
given up. Acknowledgements and refusals for incidents not yet held are kept for at most 10,000.

### D152. The Phase 2 workload: `rm-load --peers N` (student 6, 2026-11-28)
**Decision.** `peer::workload::PeerWorld` drives many peers, each with its incident view, over any
`PeerLink`, with no I/O; `rm-load --peers N` runs it with the real cloud and directory, next to the
Phase 1 users. Each peer registers (a row subscribed to its zone), and the workload keeps one
subscription per zone (`Filter::listening`) for the zones' listeners. Each peer then repeats, with a
think time, one of: **report** an incident through the cloud and tell its zone (a share crash before
`Take` and retry, D150); **claim** a free resource of its zone straight from its owner (`DirectClaim`);
**move** zones; go **offline** and come back, reading `changes_since` from its saved `upto`. P2P runs on
`SimLinks` on the wall clock until student 1's TCP link exists.

**Stand-ins**, to be replaced by the roles that own them: one-hop dissemination to at most `fanout`
listeners of the incident's zone (student 2), and a pending store that holds what the link gave up on,
the newest per incident, bounded, sent again when the receiver is back (student 3).

**Measured per run** (`peers.csv`, `summary.json` "peers", columns at the end of `runs.csv`): the
peers' reports and their cloud latency, P2P latency (direct and through the store), the delivery ratio
(of every peer a summary was sent to, how many hold it at that version or later), zone agreement,
duplicates and frames per news, held/obsolete/dropped/received, presumed aborts and the crashed
clients' time to a new plan, claims, moves, offline periods and the `changes_since` read on return.

**Checked.** Five tests of `PeerWorld` on `SimLinks`, one randomized (30 seeds, 10% loss, 5%
duplicates, 1-40 ms delay, peers offline and back): every zone converges and every peer a summary was
sent to holds it.

### D153. The campaign tooling: `tools/p2_campaign.sh`, `p2_check.py`, `p2_summary.py` (student 6, 2026-11-28)
**Decision.** One script runs the Phase 2 experiments (baseline; phase2 with and without the peers' own
reports; a silenced worker without and with peers; scale; stress), alternating them run by run, with a
fresh local cluster per run or an existing one (the lab PCs). Each run is checked against its raw data
as soon as it ends (`p2_check.py`): `verify_run.py` recomputes the Phase 1 numbers from
`requests.csv`, and the peers' numbers are recomputed from `peers.csv`; a number the raw data does not
give is a DIFF, a broken invariant (replicas diverged, two plans taken, an incident-view conflict, a
summary not delivered, a crashed client's retry with no plan) a FINDING, and both are kept. The report
(`p2_summary.py`) gives the mean and 95% interval per label and the comparison decided before the
campaign: Phase 1 is "not worse" with Phase 2 traffic if the mean is within 10%, the intervals overlap,
or it is better. The columns of `runs.csv` are listed in `docs/p2-campaign.md`. Provenance: the commit,
a hash of uncommitted source changes, the load average and the CPU count go to `log.txt`.

### D154. The Phase 2 demonstration's frame (student 6, 2026-11-28)
`scripts/demo-phase2.sh`: one function per student and scenario, each with "look for" lines; it starts a
fresh local cluster or uses `NODES`. Scenario 6 is complete: `rm-load crash --late-take` shows one
client crashing before `Take`, the abort accepted and the items released, the late `Take` refused by
every server, and the retry's new plan; then a stress run with crashes, P2P loss and a silenced worker,
checked against its raw data. Scenarios 1-5 run what exists today and are marked for their owners.

### D155. The Phase 2 measurements on one machine (student 6, 2026-11-29)
**What was run.**
- **Two local campaigns** (`tools/p2_campaign.sh`), each 50 runs of 20 s, each run checked against its
  raw data, plus a Phase 1 run at equal load. Everything ran on one shared Linux machine (32 cores, load
  average 30-40 from other jobs). Tables, method and evidence: `docs/p2-measurements.md`.
- **Campaign 1** saturated the cloud: 16 users with no think time, and peers acting every 0.5 s. It led
  to D157.
- **Campaign 2** keeps Phase 1 below saturation (16 users with a 50 ms think time, about 270 req/s)
  and gives the peers a realistic rate (5 s).

**Results (campaign 2, mean ± 95% half-width over 5 runs).**
- **Phase 2's control traffic does not make Phase 1 worse.** 1,000 peers subscribing, moving, going
  offline and back with `changes_since`, and claiming: throughput 272 → 271 req/s, p50 6.9 → 7.2 ms,
  p99 22 → 24 ms. All within the rule set beforehand.
- **The peers' reports are cloud load like any other.** At +127 req/s the users' p99 rises to 64 ms,
  and Phase 1 alone at the same total load has 55 ± 3 ms: the intervals overlap.
- **Failover is not worse.** With a worker silenced for 5 s, the longest gap stays 32 ms and recovery
  tens of milliseconds.
- **Scale, 100 to 2,000 peers:** every peer a summary was sent to held it (delivery 1.0000), and the
  users' p99 and the servers' CPU grew with the peers' reports.
- **Presumed abort:** every client that crashed before `Take` got a new plan on its retry, about 4 s
  later (its own retry wait), and no `Take` was refused in any run, stress included. Campaign 1, before
  D157's fix, had up to 178 refused per stress run.

**Limits.**
- One shared machine.
- P2P on the fake network, with stand-ins for dissemination and the pending store.
- Under stress the fake network's single thread falls behind, and 4 of 5 stress runs could not measure
  their delivery ratio (marked NOTE by the check, which now flags such a run instead of passing 0/0).
- The lab PCs are still to do. Role 1's TCP link: campaign 3, below.

**Campaign 3: the same campaign over role 1's TCP link (added 2026-11-29).** Only the transport
changed (`P2P=tcp`, D159). The machine was as busy as for campaign 2 (`machine-load.txt`). All 50 runs
agree with their raw data.
- **Phase 1 with Phase 2 traffic: the same verdicts as campaign 2,** with numbers within a few percent.
  For example, the full Phase 2 p99 is 61.7 ± 4.9 ms (63.5 ± 5.6 there), and control traffic only
  gives 20.8 ± 2.0 ms against 22.9 ± 5.0 alone.
- **P2P over real sockets:** delivery 1.0000 at every scale. Up to 1,000 peers, the P2P p50 is
  1.6-3.6 ms, under half the reporter's own round trip to the cloud (6.7-8.1 ms).
- **Found: one `rm-load` process, one world thread, falls behind** at 2,000 peers and under stress.
  - The TCP link's bounded inbox then drops, by design (D102).
  - A diagnosis run with each drop's reason (`p2p_drops`, new in the summary and in the check's
    finding) puts most of them at a full inbox: 93% under stress, 84% at 2,000 peers.
  - At 2,000 peers, every summary still arrives through the stand-in store's resends, but the P2P p50
    rises to 22 ms.
  - Under stress, 48% of the pairs measured at the end had arrived. On `SimLinks` the same backlog
    had no bound, and delivery could not be measured.
  - It is the harness's limit (about 1,000 peers at 5 s per process on this machine), not the link's.
    A P2P stress figure needs the peers in several processes.
- **Presumed abort over TCP:** no `Take` refused in any run, and every crashed client's retry got a
  plan.
- `docs/p2-measurements.md`, "Campaign 3", and `docs/p2-measurements/campaign3-tcp/`.

**Campaign 4: the real parts in place of the stand-ins (added 2026-12-01).** Student 2's gossip
(D113), student 1's `PeerHost` (D103) and student 3's pending store (D121, D159), at commit `f835711`.
The settings and the machine were campaign 3's. All 50 runs agree with their raw data.
- **Phase 1 with Phase 2 traffic: the same verdicts as campaign 3, except one.** Full Phase 2 now
  raises Phase 1's p50 by 5% (6.54 to 6.89 ms), within the rule's 10%; in campaign 3 the rise was 17%.
  The p99 verdicts are unchanged (21.3 to 56.8 ms with full Phase 2), for the same reason: the peers'
  127 req/s of reports.
- **The cost of a news item no longer grows with the peers.**
  - It is 4.5 frames at every scale, against 4.2-26.1 with the one-hop stand-in.
  - The duplicate rate is 0.07-0.08, against up to 0.86.
  - Delivery is still 1.0000 at every scale.
  - At 2,000 peers the world thread keeps up: 962 updates held a run, against 953,205, and a P2P p50
    of 8.6 ms against 22 ms.
- **Stress is still overload, with the same FINDING.**
  - 88% of the pairs had arrived, against 48%, but later: P2P p50 2.9 s.
  - The users' throughput rose from 171 to 260 req/s, likely because the peers sent 20 times fewer
    frames per news item in the same process.
  - The store's limits dropped about 102,000 updates a run.
- `docs/p2-measurements.md`, "Campaign 4", and `docs/p2-measurements/campaign4-real-parts/`.

### D156. `ipc-rpc-tests` merged, and `main` brought under the Phase 2 branch (student 6, 2026-11-28)
`ipc-rpc-tests` was already merged into `main` (`b91048c`). `p2-directory` (with student 1's contract
and `SimLinks`) was 16 commits behind it; `main` was merged into `p2-integration`. One conflict, in
`src/node.rs` (`mod trace;` against the change index and `ClientSub`): both kept. The full suite
passed before any Phase 2 change of this role.

### D157. Found by the first campaign and by the mutation check (student 6, 2026-11-28)
**1. A `Take` that has arrived lost to the abort's timer under overload (fixed).** In the first
campaign's stress runs, up to 360 `Take`s per run were refused. Their clients were alive: the `Take`
had arrived, but it waited in the event loop's low-priority queue behind the load (D90's priority
order), while the timer runs on every tick. A plan is now given up only if no answer about it has
*arrived*. When an abort is due and the loop has a backlog, the queued `Take`s, `NotTaken`s and
`AlreadyTaken`s are looked at first, and those plans wait (counter `aborts_deferred`). The scan of
the backlog happens only when an abort is due, which is rare. Test:
`a_take_waiting_in_the_queue_defers_the_abort`. *Alternative:* make `Take` urgent. It is small and
it releases resources, but that changes D90's priority order for every request, whereas this
changes only the abort.

**2. The load generator stalled itself (fixed; a measurement bug, not the system's).** With 1,000
peers the users' throughput fell from 679 to 11 req/s, while the servers' CPU did not change. The
1,000 peer tasks shared the P2P world behind a `std::sync::Mutex`, and a task waiting for it blocked a
runtime thread. The resource owners hosted in the same process then answered claims 47 times slower
(the claim round went from 1.2 to 56 ms), and their rows reached the servers late (refusals because
of a stale copy rose from about 100 to about 1,400 per run). The P2P world now runs on a thread of its
own and takes commands from a channel: the claim round is back to 1.1 ms. A cost that remains: under
that overload the one thread simulating 1,000 peers is itself busy, and the fake network's P2P
latency (p50 254 ms) is the simulator's, not a network's.

**3. The first campaign's workload saturated the cloud.** 1,000 peers acting every 0.5 s offer
about 1,400 reports per second, twice the cloud's capacity on that machine. That answers "past
saturation", not "does Phase 2 make Phase 1 worse". The second campaign gives the users a think time
(a fixed offered load below saturation) and the peers a realistic one (5 s), and keeps the overload
in `stress` only (`docs/p2-measurements.md`).

**4. Incidents concentrated in few zones make claims contend (a property, not a bug).** With the
peers in 16 of the 256 zones, 36% of claim rounds are refused, against 13% when the same peers are
spread over all zones. Each refusal is a wasted plan, and the same planners finish 30% fewer requests.
It is the cost of D78 (claims decided by the resource, no reservation in advance) under a hotspot.

**5. The mutation check: 32 entries, two gaps closed.** 30 were caught at first. The incident view's
merge of speculative reports was never exercised, because every generated history had a confirmed
version. The pending store's "newest per incident" passed its test by the order of the test. New
tests close both: `speculative_reports_that_disagree_still_converge` and
`the_store_keeps_the_newest_held_envelope_in_either_order`. The first also found an unconfirmed
incident whose only plan was refused shown as `Planned`; it is shown `Open`. All 32 are caught
(`python tools/mutation_check.py --group p2-integration`).

**6. Smaller ones.**
- The client tests' stand-in server does not set `TCP_NODELAY`, so its acknowledgements can come
  40 ms late, and the two new client tests resend 300 ms to 1 s apart.
- `verify_run.py` and `rm-load` disagree on the longest gap when a fault is scheduled after the
  window ends (0 against a negative number). This is a pre-existing edge case; the campaign schedules
  its fault a third of the way into the window.
- "Zone agreement" is low by design with one hop and a fanout smaller than a zone, so the delivery
  ratio (to the peers a summary was sent to) was added.
- With a take timeout equal to the lease, the owners' leases run out before the abort's release; the
  end-to-end test uses 5 s leases to show the release itself.
- `runs.csv` had two `takes_refused` columns; the peers' one is `peer_takes_refused`.

### D158. Cross-testing role 1's runtime (student 6, 2026-11-28)
The ring has role 6 test role 1's TCP runtime under the workload. On 2026-11-28 the TCP link and
`PeerHost` were not on any branch: only the contract (D100) and `SimLinks` (D101) were. The
cross-test is written against the `PeerLink` contract (`tests/p2_link_cross.rs`), and runs the Phase
2 workload over any link: 200 peers behind four addresses, 5% loss, 3% duplicates, delays, and peers
going offline and back. It checks the promises from outside the link (at most once per
`(from, to, id)`, one ending per send once the network is quiet, delivery once both ends are
reachable), and that every peer a summary was sent to holds it. It passes on `SimLinks` over 10 seeds.
When the TCP link is merged it needs one implementation of `TestNet` (add a peer, take one offline)
and one line. Not yet done: role 1's PR review.

### D159. Integration: the Phase 2 branches merged, and the hand-offs connected (student 6, 2026-11-29)
**What was merged into `p2-integration`.** Student 1's TCP peer link (`p2-peer-tcp`, D102, PR #4, no
conflicts); student 4's claims, conflicts and `Reconciling` (`p2-claims`, D130-D137); student 3's held
updates, offline log and reconnection (`p2-offline`, D120-D126). Student 2 had no branch yet. The full
suite passes after each merge (340 unit tests and 12 end-to-end suites at the end).
- **One order for the new variants.** Both students 4 and 6 appended to `CmdKind`, `NodeStatus` and
  the state machine. Student 4's go first (built 2026-11-24), then presumed abort's (D150), so every
  build from now on encodes them alike; `main`'s `Trace` comes before `Reconciling` in the admin
  request and reply.
- **Old snapshots.** Student 4 added counters inside `SmStats`, so the snapshot fallback
  (`StateMachineV1`) now spells out the Phase 1 layout field by field, old `SmStats` included. A
  snapshot written by the `p2-claims` branch alone (its tables, no `aborted`) does not restore; none
  exists outside its tests.
- **Mutation groups.** `p2-claims` and `p2-offline` join `p2-directory`, `p2-peer` and
  `p2-integration`; every entry still finds its text after the merges.

**What was connected.**
- **Student 3 → student 6.** `impl offline::IncidentSink for IncidentView`, the hand-off the work plan
  named, in place of the `AllNew` stub: a `changes_since` update (`from` 0) is `Source::Cloud`, a held
  one `Source::Held`, an acknowledgement the peer's acknowledgement. Test on three real nodes:
  `tests/p2_integration.rs`.
- **Student 1 → the workload.** `rm-load --peers --p2p tcp`. Peers' rows live in a host of their own
  that advertises the link's listener, so a row's address is the peer's P2P endpoint (D141) across
  processes, until the claims listener hands P2P connections over (`P2pAcceptor`, `PeerHost`). Since
  2026-12-01 they live in `PeerHost` (the addendum below).
- **Found by the first TCP run.** A TCP link has no "unreachable but running" switch, so a peer that goes
  offline is no longer served, which stops its process; the link then drops its unfinished sends with
  no event (promise 6). 9 of 21,832 summaries never arrived. `PeerWorld::stop_peer` now keeps them in the
  store, as an offline client's local log would, and they go out once it is back: three runs of 200
  peers then delivered every summary (about 21,000 each), P2P p50 2 ms.
- **The demo.** Scenario 1 runs the workload over TCP, 3 student 3's `offline_peer`, 4 student 4's
  `rm-conflict` and `rm-ctl reconciling`. The whole demo ran end to end on a local cluster.
- **The cross-test of role 1** now also runs on the TCP link (D158).

**Not connected yet, for the owners to decide.**
- Student 3's offline claims and student 4's reconciliation use two different `OfflineClaim` types;
  student 3's lacks the owner's incarnation, which the contract's has (D100 review). Until one is
  chosen, offline claims still go to the `AcceptAll` stub.
- Student 3's held-update store uses its own small TCP protocol, not the contract's envelopes.
- Dissemination (student 2): the workload's one-hop stand-in stays until it exists.

**Addendum (2026-12-01): the second round.**
- **Merged by their owners.** Student 1's `PeerHost` and the no-P2P bench (D103-D104, PRs #5 to #8) and
  student 2's dissemination (D110-D115). Student 2 replaced the workload's one-hop stand-in with
  `peer::gossip` (D113).
- **Merged by this role.** `p2-claims`: student 3's offline log joined to student 4's reconciliation
  (D138-D139), which closes the first item under "Not connected yet". Three documentation conflicts,
  resolved by keeping both sides' news. The full suite passes on the merge (370 library unit tests, 16
  end-to-end suites).
- **D103's two questions to this role, decided.**
  - `rm-load --p2p tcp` moves to `PeerHost`. The second host and its listener are gone: one address per
    process takes the peers' claims and P2P, as on the lab PCs. The flags are unchanged.
  - A peer that goes offline is out of coverage (`PeerHost::set_online`): its row stops, and the link
    drops what is for it or from it but keeps its memory, as on `SimLinks`. Its own sends end in
    `GaveUp` and go to the store, so `rm-load` no longer needs `PeerWorld::stop_peer`. It stays for a
    process that really stops, with its test.
  - On both links a peer's row and its place on the link now change together, in the world's thread
    (the workload's `Net::admit`, `moved` and `online`), as D103 asks. Before, the peer's task changed
    the row and then told the world.
- **Checked before and after** (`docs/p2-measurements/peerhost-check/`): the Phase 2 experiment over TCP,
  3 runs on each side, every run OK against its raw data. Both deliver every summary. P2P p50 is 4 ms
  after and 5 ms before, and Phase 1's latency is the same within the runs' spread. Fewer updates go
  through the store (210-243 a run, against 1,026-1,658), and each takes at least the link's 6 s
  give-up, against 3 s before. Frames dropped at an offline peer are now counted (`offline`, about
  40,000 a run).
- **The workload's held updates in student 3's store** (`peer::pending`, D121), in place of the
  workload's own (D152).
  - **Who holds.** Each sending peer has a `PendingStore` of its own, as the design says: the peer that
    could not reach another keeps the update. The old store was one map for the whole world, per
    receiver. The store's limits are student 3's (`Retention::default()`); its key is
    `(incident, kind)`, and its version is a summary's `changed_at` (with a plan above without one at
    the same `changed_at`) or an acknowledgement's version. The TTL is the incident's; an
    acknowledgement has none, so the age limit drops it.
  - **A hand-over is the store's two steps.** `collect` gives what is held for the receiver, and each
    envelope is sent again. `ack` removes them only once the link delivered every one of that
    hand-over. If one gives up, they all stay held and go again on the next try. A pair with a
    hand-over under way waits for it, a holder that stops ends its hand-overs, and a hand-over is tried
    when the receiver or the holder comes back and every `retry_held_ms`.
  - **Tests.** The four store tests now run on it, and `a_hand_over_that_fails_keeps_its_updates_held`
    is new. Two mutation entries changed (the version rule; acknowledging a failed hand-over), and the
    five store-related entries are caught.
  - **Checked before and after** (`docs/p2-measurements/pending-store-check/`): the Phase 2 experiment
    over TCP, 3 runs on each side, all OK. Every summary is delivered on both sides, at the same P2P
    times, and nothing is left held. Updates counted as obsolete went from 1-11 a run to 0: the old
    store's one slot per receiver made two listeners' acknowledgements to one reporter collide.
- **One command for every test.**
  - `scripts/test-all.sh` runs by level: `quick` (the suite), `ci` (all of GitHub CI), `phase2`
    (Windows type-check, the sweep, the examples, the demo, the bench, a short campaign, the offline
    measurement), `full` (every Phase 2 mutation group) and `everything` (the Phase 1 mutation check,
    the full campaign). It prints a summary with PASS, FAIL or SKIP per step.
  - `scripts/test-all.ps1` runs the same suite on Windows.
  - `scripts/lab-all.sh` runs from a laptop on the six lab PCs: deploy, the cloud, student 2's T1-T7,
    student 1's bench across two PCs, student 3's offline measurement, the campaign, student 1's own
    lab tests (`scripts/p2-peer-lab.sh`, D105, once merged; run after our nodes stop, since it refuses
    to start beside them), the fetch, and the results sheet filled in from the runs' summaries
    (`tools/lab_sheet.py`).
  - The `phase2` steps all passed on this machine before the change above. `lab-all.sh` was checked
    with `--dry-run` only: the lab PCs were not reachable from here.
  - The whole `everything` level then ran on `f835711` (5 h 22 min): 18 of 20 steps passed, with
    campaign 4 (D155). The two mutation steps missed one entry, the same in both: student 5's
    `reconnecting_after_a_cut_always_subscribes_again` catches it only when two threads race at once,
    which the busy machine allowed in 1 of 7 runs. Every other entry was caught: 210 of 211 in the
    Phase 2 groups, and 309 of the whole list's 310 (Phase 1's 99 and the Phase 2 entries again).
    Proposed to student 5: `docs/known-issues.md`, item 18. The step `mutation-phase1` now runs only
    Phase 1's 99 (`tools/mutation_check.py --group phase1`), not the Phase 2 groups a second time.

### D160. Resource offers straight between peers, and the audit of the final branch (2026-12-02)
**Problem.** The project text asks that peers exchange incident summaries, assignments *and resource
offers* directly once discovery gave them an address. On `p2-final` the first two went peer to peer, but
a resource offer was only a row in the cloud's directory: a peer that wanted a resource read the
directory, and only then spoke to the owner. With the cloud down, a peer could reach an owner it already
knew but could learn of no new offer.

**Options considered.**
- **(A) The directory row is the offer** (as it was). No new message, but it is the cloud that carries
  offers, which is what the text asks peers to do without.
- **(B) The owner sends its row to every listener of its zone, one hop (chosen).** `Body::ResourceOffer`
  carries the same `Row` that the directory holds, so there is one format and one version rule. One
  envelope and one receipt per listener and advertisement.
- **(C) Spread offers with the split list**, as summaries are. It would cost the owner fewer sends, but an
  offer is true only until its first claim: a longer path makes it staler, and an acknowledgement tree
  and a repair for information that expires in seconds buys nothing. Not built.

**Decision (B), and its rules** (`peer::msg`, `peer::workload`):
- **Only the owner speaks for its items.** The link refuses an offer whose sender, origin or incarnation
  is not the row's, or that was forwarded (`Envelope::check`).
- **An offer is never a grant.** The peer that picks an item claims it from the owner, who answers as for
  any other claim (D78). A stale offer costs a refused claim.
- **Thirty seconds at most** (`OFFER_TTL_MS`), and no longer whatever the owner's clock says: the
  receiver takes the earlier of the owner's time and its own arrival time. A newer row replaces an older
  one by `(incarnation, version)`, never the other way round.
- **Only for the zone one is in.** A peer keeps offers of its own zone; after a move the old ones are
  not used.
- **A refused item is not asked for again** until its owner advertises it in a newer row.
- **An offer that cannot be delivered is held** like a summary (D121), and is not handed over once its 30 s
  are over.
- Off by default: the optional fifth weight of `rm-load --peer-mix`. The earlier campaigns are unchanged.
  Scenario 1 of the demonstration and the lab step `resource-offers` use it.

**Why one variant at the end of `Body`.** bincode numbers variants by position, so the earlier three keep
their numbers; a process of an earlier build drops an offer as a frame it cannot read.

**Found by the audit of the final branch, and fixed here.**
- The first version trusted the sender's clock for an offer's end: an owner whose clock was an hour ahead
  had an offer used for an hour. Now bounded by the receiver's clock.
- A refused item stayed a candidate, so peers asked for it again at every turn.
- Held updates for a peer *of another process* were never handed over: the workload looked only among
  its own peers. They now go to the address the directory lists, and wait while the receiver is not
  listed.
- A held summary handed over from another process was not acknowledged to its reporter, because the
  reporter's address was looked up among the process's own peers only.
- `scripts/lab-all.sh` stopped fetching at the first PC that did not answer, and left the others'
  results on the PCs. It now fetches from every PC and fails at the end.
- `scripts/p2-dir-lab.sh` could not work after its own `mutation` step: the mutation check removes the
  release binaries, so `rm-ctl` was missing on CLIENT1, and all six measuring steps of the baseline's lab
  run failed with "nodes did not start" although the nodes ran (`docs/p2-measurements/lab-61b5c37/dir-lab/`).
  The step now rebuilds them.
- `three_hosts_with_no_fault_deliver_everything_once` did not catch its own mutation on a fast machine:
  the process and the host it started could get the same millisecond as incarnation. The host now starts
  2 ms later.
- **The mutation that student 5's test catches only sometimes** (known issue 18) was missed by the final
  mutation run and by 7 of 7 repeats on the busy machine. As proposed there, a test-only hook now
  reconnects the client exactly while the link's writer drops a frame
  (`reconnecting_while_a_frame_is_being_dropped_subscribes_again`), and the mutation entry names that
  test. Student 5's racing test stays. No code outside `cfg(test)` changed.
- **A returning server was a candidate before it could work** (found in the timeline of the lab's failover
  runs). In directory mode a server that comes back catches up with the log at once, but bids only when
  its directory copy has settled, one heartbeat (2 s) later (D82). Its `Alive` said "ready" from the
  first moment, so every request of those 2 s waited the whole 20 ms bid window for a bid that could not
  come: the mean rose from 4.7 to 24 ms, and the p95 of every failover run to about 24 ms. `Alive` now
  says whether the server can take work (`Paxos::set_can_work`, set from `can_serve()`); agreement on
  the log is not affected (`set_active` as before). Ten alternating runs on one machine: the mean of
  the 2 s after the return fell from 26.5 ± 2.5 to 5.1 ± 0.9 ms, the run's p95 from 26.2 ± 1.9 to
  10.1 ± 5.7 ms, and the requests of 20 ms or more after the return from 368-442 to 2-7 per run
  (`docs/p2-measurements/returning-server-ab/`). The p99 is unchanged: it comes from the 0.4 s before the
  suspicion. On the six lab PCs (five runs each): the mean of the 2 s after the return 24.3 -> 4.8 ms, the
  run's p95 24.5 -> 5.4 ms, requests of 20 ms or more after it 399-440 -> 2-6
  (`docs/p2-measurements/lab-f68c10d/campaign/failover/`).

**Tests.** Eleven unit tests (`peer::workload`, `peer::msg`, `node::direct`, `client`), one on three real nodes: a peer discovers an
owner, all three servers stop, and it claims from a direct offer
(`a_discovered_peer_claims_from_a_direct_offer_after_the_cloud_stops`, `tests/peer_host.rs`). Eighteen
mutation entries in `p2-integration`, all caught.

**Lab run of the final code** (`f68c10d`, 2026-12-03, `docs/p2-measurements/lab-f68c10d/`): every step
passes but `sheet`, whose FAIL is T6 with 1,000 peers (known issue 19). T8 passes; resource offers between
three PCs: 530 sent, 530 received, 191 claims granted from them; the directory lab measured everything that
needs no `sudo`.

**Limits.**
- A peer that joins a zone hears of its offers when they are next advertised, not at once; until then it
  uses the directory.
- An owner's cost is one envelope per listener and advertisement: n sends for n listeners, with no tree.
- As for every peer message, there is no authentication beyond the checks above.

### D161. Election duration, queues, the periodic faults with peers, and the demonstrations, on the lab PCs (student 6, 2026-12-03)

**Why.** An audit against the project text found four things that were built but not measured or not shown
as asked: the duration of an election (only its frequency and messages were counted), the queue of each
server over time, the final build under the project's own fault model (an agreed random victim every 30 s,
silent up to 20 s) with the Phase 2 traffic on top, and every demonstration scenario on the physical PCs.

**What.** `scripts/election-lab.sh` with three steps.
- `election`: the request trace (`RM_TRACE_DIR`) of the winner gives, on one clock, the time from the
  request's arrival (`ipc.node_dequeued`) to the plan's place in the queue (`ipc.planner_queued`): the bid
  window and the exchange, and `queue_before`, what was ahead of it. `rm-load --sample-ms` gives each
  server's queue, CPU and memory over time. `tools/election_times.py` builds the tables.
- `periodic`: 16 users and 1,000 peers, `--fault-period 30 --fault-max 20`, three runs of 240 s, each
  checked from its raw rows (`tools/p2_check.py`); `tools/periodic_times.py` lists every outage: victim,
  length, p50, p99 and longest request during it, and when the victim works again. Then the three
  replicas, the outcome records and the directory copies are compared.
- `demo`: `scripts/demo-direct.sh` and `scripts/demo-phase2.sh` against the same three PCs.

**Scenarios changed.** `demo-direct.sh` 1b: users from 4 to 64 and a slow server that moves from 1 to 2 to 3,
the changing load conditions of the first required scenario. `demo-phase2.sh` 5 printed zero rows
(nobody was online when it asked); it now registers 2,000 owners and 500 moving peers first, asks every
server, watches a zone, and compares the copies. Student 5 has not reviewed the new scenario 5 yet.

**Limits.** The trace's clock is one process's, so a duration is measured at the winner only; the time
the request needs on the network before it is not part of it. A traced share (5%, or 30% at the light
point) is a sample.

**Found on the PCs, and fixed (2026-12-03).** The demonstrations end with exit code 0 whatever a scenario
prints, and three problems did not show on one machine:
- `rm-load crash` (scenario 6a) bound its owners to 127.0.0.1 whatever `--claims-advertise` said, so the
  servers could not claim from them: the plan held 0 resources and was not given up for good within 30 s
  (known issue 21). It now takes `--claims-listen`, and exits with 1 if the plan is not given up.
- Scenario 1 did not pass `P2P_LISTEN` and `P2P_ADVERTISE` on: the peers' owners were unreachable for the
  servers (reports p99 4.2 s through the cloud, a quarter of the traffic).
- The new scenario 5 compared the three copies once, while 500 peers move: one reading may straddle a
  change. It now reads until all three agree, at most 60 times.
`election-lab.sh demo` now fails if a scenario prints one of these symptoms.

**Also found: the bid window at saturation** (known issue 20).

### D162. Overload: a server with no room says so, and a request nobody has room for is refused (2026-12-03)

**Why.** Offered load beyond capacity was the weakest measured point (known issue 20, and the report's "no
explicit overload rejection"). On an independent schedule (`rm-openloop`), five lab PCs, build `14f264b`:
at 2,000 requests/s for 20 s everything was answered in the end, after 6 s at the median and 40 s at p99,
and the service needed 35 s to recover; at 5,000/s and 10,000/s the throughput fell to 608 and 395/s,
85% and 95% of the requests timed out, and the service did not recover within the minute after the load.
That is congestion collapse: every request a client gives up on is sent again and planned again.

**What was tried.** `scripts/overload-lab.sh`, three modes of a server whose planner queue is full
(`--overload`):
- `silent`: as before. It bids nothing and says nothing; the others wait the 20 ms window for it.
- `decline`: it sends `NoBid`, so nobody waits for it. The request is still bid again later.
- `reject` (the default now): `NoBid`, and a request that no server bids for is answered with `Busy` and a time
  to wait. The middleware asks again after that time, doubled each time, with jitter, until the request's
  deadline (`OnBusy::Retry`, the default), or tells the application at once (`OnBusy::Fail`).

**Rules.**
- A queue is full at 64 plans, as before; for a critical incident (severity 4 and 5) at 128. So the last
  room goes to critical incidents.
- Bids of this server in rounds that are still open count as queued (this server's share of them): a burst is
  bid for before any of it reaches a queue. The first version refused nothing of a burst of 900.
- A peer's word that it is full is believed for 50 ms, for ordinary and for critical incidents separately. With
  every server known to be full, a request is refused without a round. A bid for a critical incident says
  nothing about room for ordinary ones (the first version forgot this, and a refusal took 21 ms).
- A new request that waited more than 400 ms in the event queue is refused: its client is about to ask again.
- A request with a plan under way, a bid known or an outcome is never refused, whatever the queue: its retry
  is answered as before. `Busy` is not an outcome: nothing is recorded, and a plan that comes all the same is
  taken as usual.
- The client gives up waiting once every server it has a connection to has said `Busy`.
- New message variants are appended to their enums, so older peers and traces still decode.

**Result** (five lab PCs, 20 s of load, then 60 s of probes at 100/s; `docs/p2-measurements/lab-hardening-5pc/`):

| Offered | Build, mode | Answered/s | Answered | Refused | Timed out | p50 / p99 (ms) | Probes in 1 s | Recovery |
|---|---|---|---|---|---|---|---|---|
| 1,000/s | before | 1,000 | 100% | - | 0 | 6 / 125 | 6,000 of 6,000 | 0 s |
| 1,000/s | `reject`, told at once | 1,000 | 100% | 0 | 0 | 6 / 128 | 6,000 | 0 s |
| 2,000/s | before | 1,125 | 100% | - | 0 | 6,000 / 42,000 | 2,690 | 35 s |
| 2,000/s | `reject`, told at once | 1,278 | 64% | 36% | 0 | 114 / 526 | 6,000 | 0 s |
| 2,000/s | `reject`, asked again | 1,265 | 100% | 0 | 0 | 1,195 / 27,500 | 5,885 | 10 s |
| 5,000/s | before | 615 | 15% | - | 85% | 3,500 / 57,200 | 0 | never |
| 5,000/s | `reject`, told at once | 1,219 | 25% | 75% | 0 | 122 / 587 | 6,000 | 0 s |
| 5,000/s | `reject`, asked again | 1,219 | 90% | 10% | 0 | 27,000 / 64,500 | 3,246 | never |
| 10,000/s | before | 395 | 5% | - | 95% | 2,650 / 55,800 | 0 | never |
| 10,000/s | `reject`, told at once | 1,170 | 12% | 88% | 0 | 227 / 938 | 5,984 | 5 s |
| 10,000/s | `reject`, asked again | 1,170 | 47% | 53% | 0 | 30,000 / 65,200 | 2,008 | never |

A refusal takes 1 ms at the median and 2 to 22 ms at p99 (the bid window, where a round was opened for it). Incidents of severity 4 and 5 were all answered up to 5,000/s, and 90% at
10,000/s. The two ways tried besides it, with the new accounting of open rounds in both: `decline` answered 53% and 10% at
2,000 and 5,000/s, `silent` 64% and 11%; the rest timed out, neither recovered within the minute, and
the servers' outcome records were still incomplete at the end. So the refusal to the client is what matters, and `reject`
is the default. (The `silent` mode here is not the build before: it counts the open rounds too, and bids for less.)

### D163. Outcomes recorded in the background wait for the majority; only a restart of their server loses them (2026-12-03)

**Why.** Known issue 15 (D145) said that a background record is dropped after 40 tries, 6 s, without a majority.
Before changing it, a test was written for it: `outcomes_that_waited_longer_than_the_retries_are_recorded_when_a_majority_returns`
(`tests/direct.rs`): two servers are silent for 9 s, plans are taken meanwhile, and all three logs must hold
every one of them afterwards. It passes on the unchanged code.

**What is true.** `retry_pending` stops counting tries after 40, but the command is already in the proposer's
queue (`Paxos::propose`), which keeps it until a slot is chosen with it. What loses a record is the restart of the
server that holds it: the queue is in memory. The client's `Take` goes to all three servers; the worker submits the
record at once, and each of the others a little later if the log does not show it by then (`Delayed::Taken`). So a record
is lost only if every server that had the `Take` restarts before the log has it. Issue 15 is corrected
accordingly; nothing was changed in the code.

### D164. A load process can spread its peers over several threads (`rm-load --peer-threads`) (2026-12-03)

**Why.** Known issues 17 and 19: one `rm-load` process runs all its peers on one thread, so at 1,000 peers in four zones
the P2P numbers measured the generator (9.3% of the envelopes received).

**What.** `--peer-threads K` (TCP only, default 1): the peers are divided over K worlds by their ID, each with its
own thread, listener (the port given, and the next K - 1) and `PeerHost`; their rows name their own
listener, so peers of different worlds talk over TCP as peers of different PCs do. The results are merged;
delivery and agreement are computed over all worlds together (`WorldSnapshot`, with a test that cutting one
world into three gives the same numbers).

**Result** (T6's 1,000 peers in four zones, one process on one lab PC, a report every 2 s a peer, three runs each;
`docs/p2-measurements/lab-hardening-5pc/`):

| Threads | Envelopes received | Summaries delivered at the end | Envelopes per listener | Repairs | P2P p50 / p99 (ms) | Frames dropped |
|---|---|---|---|---|---|---|
| 1 | 32 to 41% | 0.4 to 13% | 1.3 to 1.5 | 2.4 to 3.3 million | 2,490 to 3,070 / 10,200 to 11,200 | 11 to 13 million |
| 2 | 100% | 100% | 2.00 | 0 | 11 / 87 to 381 | 0 |
| 4 | 100% | 100% (3.39 million) | 2.00 | 0 | 7 to 8 / 18 to 19 | 0 |
| 8 | 100% | 100% | 2.00 | 0 | 6 / 13 | 0 |

`scripts/lab-all.sh` has it as `t9` (four threads). The default stays one thread: the earlier campaigns used it, and K threads need K
ports. Peers spread over several processes can now be judged together too: `--world-out` writes what each process's peers know at
the end, and `rm-load worlds` merges them.

### D165. The time allowed for an attempt's work doubles with each attempt (2026-12-03)

**Why.** Known issue 21: with owners that nobody can reach and a client that is gone, a plan needs about 4 s to
fail and 2 s more to be given up, and the others open the next attempt after 5 s: the request was planned
again about every 5 s for two minutes.

**Decision.** The other servers call attempt `a` overdue after `assign_timeout << min(a - 1, 3)`: 5, 10, 20 and 40 s. A worker
that died is noticed by suspicion (0.4 s) as before; this time is for one that is alive and slow.

**Measured** (`rm-load crash` with unreachable owners, three local nodes): before, 6 plans were given up in 31 s and it
went on (not released within 30 s); now 2, and the request is released 7.1 s after the first plan.

### D166. Frames that no server of the cluster sends are ignored (2026-12-03)

**Why.** Nothing end to end had tested malformed or forged input. `tests/hostile.rs` (new): four connections send
1,500 frames each to three live servers, in directory and in cloud mode: extreme values in every field, flipped bits,
noise, cut frames, and frames "from" servers 0, 4, 77 and 255, half of them about an honest client's requests. The
honest client must get its plans meanwhile, from servers 1 to 3, and the replicas must agree afterwards.

**Found.** A server believed `AlreadyTaken` from a server that does not exist, and gave the honest client a plan
of "server 0" that nobody had made.

**Decision.** A peer message from a node outside the configuration is ignored before anything else looks at it, so it
does not count as hearing from anyone either; so is a bid in another server's name, and an outcome, `Take` or
`NotTaken` that names a worker outside the cluster. They are counted (`strangers` in the status). Two more tests do the same to a
resource owner's and to the peers' listener (no fault found there).

**Not covered.** Nothing is authenticated: a connection that says it is one of the three servers is believed, as before.
With `RM_HOSTILE_SEEDS=48` (72,000 frames) and in a debug build (which checks arithmetic) the tests pass too.

### D167. Real loss, delay and partitions on one machine without root (`scripts/netem-lab.sh`) (2026-12-03)

**Why.** Packet loss and delay could not be tested on the lab PCs (no administrator rights), and `scripts/sim6.sh` needs
root. A user who can use Docker can run four containers with network stacks of their own and use `tc netem` inside
them: the host's network is not touched.

**What.** Three server machines and a client machine (16 users and 300 peers over TCP); loss and delay on every
link in both directions, faults on one link (a lossy, cut or flapping server, a cut client machine, two servers that
cannot reach each other), a killed and restarted server, and a random mix (`chaos`). Every run is checked from its raw rows,
and the replicas, the outcome records and the directory copies are compared after the link is healed. One
machine, shared, so the latencies are compared only within a campaign.

**Found.** No request failed and no replica differed in any scenario. Two weaknesses: at 10% loss, and with a
round trip of 100 ms or more, the log stood still (D168), and from 20 ms one way on the bid window closed
before any bid arrived, so all three servers planned every request (D169).

### D168. A Paxos phase that is not answered in time is sent again under the same ballot (2026-12-03)

**Why.** A proposer that had no majority of answers after 200 ms started again with a higher ballot, which makes the
answers to the earlier one worthless. With a round trip longer than that (a long link, or a short one whose TCP
retransmits: its shortest timer is 200 ms too) no proposal could ever finish. The simulator shows it: at
150 ms each way nothing is chosen in 20 s; on the emulated network at 50 ms, 12 slots in 33 s.

**Decision.** A timeout says nothing about the ballot; a rejection does. So the same message goes again, under the same
ballot, to the servers that have not answered (the acceptor already answered a repeated `Prepare`), after 200, 400,
800 and then every 1,600 ms, and an answer to any of the copies counts. A ballot is raised only after a rejection;
the random wait before that doubles with each further rejection of the slot. The next phase starts with the time
the last one needed (`patience`), and forgets it as soon as phases are answered quickly again. A peer
heard after half a second of silence is sent at once what it has not answered, so the end of an outage is not waited out.
A copy of an `Accept` that is already stored is answered without writing it again.

**Safety.** A ballot still belongs to one proposer and carries one value; the copies are exact. The simulated churn
(loss, delay, duplication, restarts, slow disks, power loss; 400 seeds) and the 128 partition graphs pass unchanged,
and the new test of long round trips and stalls passes for 60 seeds of each of its four networks.

### D169. The bid window is at least a round trip (2026-12-03)

**Why.** The window is 20 ms. Between servers farther apart than that each way, it closes before a bid can arrive:
each server believes that it has won, all three plan and claim, and the late bids stop two of them (or not).

**Decision.** The window is `max(20 ms, 1.25 x the round trip to the farthest working server + 5 ms)`, at most 200 ms. The
round trip is the shortest of the last 16 pings, so neither a queue nor a lost packet makes the window long. On the lab network
(0.3 ms) nothing changes. A round still ends as soon as every bid is in; the window matters only for a server that does not
answer.

### D170. A proposer that keeps losing goes first next time (2026-12-03)

**Why.** When three servers propose at once, everybody learns the outcome of a slot at the same moment and proposes the next
one together; equal rounds are decided by the node ID (D76), so the same servers can lose many times in a row. In the simulator
with equal delays one server's commands waited up to 15 s.

**What was tried** (`contention_measured` in `src/paxos/tests.rs`: three proposers that never stop, p99 time from a command to its
place in the log, and slots per second):

| one way | 1 to 3 ms | 2 ms | 3 to 6 ms | 6 to 7 ms | 21 to 22 ms |
|---|---|---|---|---|---|
| before | 84 ms, 213/s | 1,988 ms, 103/s | 186 ms, 109/s | 281 ms, 76/s | 1,006 ms, 18/s |
| losers raise their ballots by the number of losses | 34, 214 | 38, 100 | 87, 99 | 146, 59 | 804, 20 |
| losers pause at random | 71, 196 | 72, 201 | 289, 110 | 882, 82 | 1,752, 25 |
| winners pause | 105, 218 | 14,700, 91 | 912, 64 | 970, 52 | 2,034, 17 |
| **both for the losers** (chosen) | 37, 208 | 34, 208 | 84, 109 | 118, 80 | 755, 26 |

**Decision.** A proposer that has lost its last `n` slots starts the next one at `n` rounds above the highest it has seen (at most 16),
and after a loss it waits a random time up to two phases (at most 200 ms) before it proposes a new slot. Winning ends both.

**Result on the lab PCs** (cloud mode, the log in the request path; five PCs, two of them clients, effort 300, 12 s, five runs of each build in turn,
mean ± 95% CI; `docs/p2-measurements/lab-hardening-5pc/`):

| Users | Build | Requests/s | Mean (ms) | p50 | p99 (worse client) | Fairness (worst) |
|---|---|---|---|---|---|---|
| 8 | before | 255 ± 2 | 31.3 | 25.3 | 130 ± 16 | 0.917 |
| 8 | D168 to D171 | 288 ± 2 | 27.7 | 25.7 | 58 ± 1 | 0.950 |
| 32 | before | 656 ± 16 | 48.2 | 25.7 | 546 ± 71 | 0.874 |
| 32 | D168 to D171 | 1,042 ± 7 | 30.6 | 28.2 | 65 ± 2 | 0.994 |
| 96 | before | 1,021 ± 29 | 90.1 | 38.9 | 1,122 ± 246 | 0.857 |
| 96 | D168 to D171 | 1,470 ± 16 | 64.9 | 61.3 | 164 ± 4 | 0.997 |

No request failed. At 96 users the median is longer and the mean shorter: before, the server that won most of the slots answered
quickly and the others' requests waited.

### D171. A ballot is used once, and a lost disk is remembered (2026-12-03)

**Found** by reading the proposer again, after D168 to D170. Two holes in the Paxos core, both in the code before this
branch too (the new tests fail on `13f9af3`):

- **A ballot could carry two values.** A proposer asks the others (`Prepare`) without waiting for its own disk, which is a
  deliberate optimization: the two others are a majority. If it loses power then, its disk may not show that ballot, and
  after the restart it starts with the same one. Two others may have promised and accepted its first value: with the second
  one under the same ballot, two values can be chosen. In the simulator (a slow disk, power loss, loss and delay) a slot was
  chosen with two values.
  The running server is protected by another rule, not by this one: it proposes nothing before it has heard an `Alive` from a
  peer, which carries that peer's highest round, and a peer that promised has seen the ballot. The core alone was not safe.
- **A lost disk could be forgotten.** A node that finds its disk empty in a cluster that has chosen slots does not vote before it has
  caught up with both peers and waited. What it learns meanwhile is on the disk, so a restart in that time found a disk that was not
  empty, and voted at once.

**Decision.** (1) Rounds are reserved on the disk in blocks of 65,536 (`Record::Rounds`, written ahead, one small write for every
32,768 rounds): a node uses no round above what its disk covers, and starts above it after a restart. Nothing is added to a
slot's cost. (2) `Record::Forgot` is the first record of a node that lost its disk, kept in its snapshots, and cleared by the `Floor`
that ends the wait; a node that learns a slot before it has heard any `Alive` knows as much. New enum variants are last, so
older logs still decode; an older build cannot read a log of this one.

**Tests.** `a_ballot_is_not_used_again_after_a_power_loss`, `a_proposer_with_a_slow_disk_that_loses_power_chooses_one_value` (30,000 seeds
passed after the fix; `RM_POWER_SEEDS`), `a_snapshot_keeps_the_reserved_rounds`, `a_lost_disk_is_remembered_over_a_restart`.

**Not covered.** A disk lost in the first moments of a cluster, when the peer heard first has chosen nothing: a node cannot
tell that from a new cluster.

### D172. Bids and the log go on separate connections between two servers (2026-12-03)

**Found** with `scripts/netem-lab.sh loss:10`: after D168 to D171 the median answer at 10% loss on every link was 180 to 210 ms,
against 60 to 105 ms before. The log now reaches its second phase there, and resends its `Accept` batches (up to 512 commands
each); they shared the one TCP connection to a server with the bids. TCP delivers in order, so a lost packet of a large log
message held up every bid behind it until it was sent again (head-of-line blocking).

**What was tried** (10% loss, 16 users, 30 s; three runs of each build in turn, on the shared laptop):

| Build | Requests | p50 (ms) | p99 (ms) | Slots in the log at the end |
|---|---|---|---|---|
| one connection (D171) | 1,569 / 1,655 / 1,823 | 212 / 207 / 194 | 1,179 / 1,055 / 948 | 188 / 76 / 133 |
| **two connections** (chosen) | 2,046 / 2,041 / 1,863 | 103 / 98 / 100 | 1,068 / 1,216 / 1,279 | 293 / 391 / 530 |
| two, and phases wait up to 32 timeouts, not 8 | 2,081 / 1,896 / 1,765 | 84 / 106 / 106 | 1,194 / 1,371 / 1,459 | 553 / 503 / 320 |
| two, and `Chosen` never carries the value | 1,839 / 2,159 / 1,637 | 103 / 75 / 108 | 1,410 / 1,118 / 1,773 | 295 / 498 / 559 |

**Decision.** Each server opens two connections to each other server: one for what a request waits for (bids, refusals,
`AlreadyTaken`, pings) and one for the log, its catch-up and snapshots, and the directory's copies. The two other changes did no
better and change the protocol; they were not kept. Nothing else changes: the receiver does not care on which connection a frame
arrives, and the order that matters (a server's log messages to another) is kept on one connection.

**Test.** `what_a_request_waits_for_overtakes_the_log` (`src/net.rs`): a 32 MB snapshot that the receiver never reads does not hold
up a ping sent after it. Mutation entry in `p2-hardening`.

### D173. A connection that stops working is noticed, and what was owed is sent again at once (2026-12-03)

**Found** with `scripts/netem-lab.sh cutserver:30 cutclient:30` (a server, or the client machine, loses every packet for 30 s):
after the network came back, the client machine got no answer for another 20 s, and the cut server no work for 22 s. TCP resends at
doubling intervals: after a cut of T seconds the next try can come T seconds later, and a request the client sent during the cut
waited for its own retry timer, which had grown to 4 s.

**Decision.** (1) Connections between servers and from clients to servers fail once the other end's TCP has acknowledged nothing
for 3 s (`TCP_USER_TIMEOUT`, and keep-alive probes every second while idle), and a new one is made; connecting gives up after 2 s.
A silent server is not affected: its TCP still acknowledges. (2) On a new connection the client middleware sends at once what that
server may have missed: the requests still waiting for an answer and the `Take`s it has not acknowledged (as it already did with its
subscriptions, D140). The retry timers go on as before; a server that sees a request twice answers it once.

**Measured** (80 s runs, the cut from 8 s to 38 s; two runs each, before and after; no request failed in any):

| | Requests | Longest answer | Longest time with no answer | Back after the cut ends |
|---|---|---|---|---|
| client machine cut, before | 7,433 / 7,443 | 54.6 / 54.7 s | 48.9 / 50.6 s | 20 s |
| client machine cut, after | 12,830 / 12,807 | 34.3 / 34.6 s | 28.1 / 27.8 s | at once |
| server 2 cut, before | 20,611 / 20,505 | 2.3 / 3.0 s | | its share 22 s later |
| server 2 cut, after | 21,054 / 20,940 | 0.42 / 0.42 s | | at once |

**Tests.** `a_connection_to_a_server_gives_up_when_dead` (`src/net.rs`) and `what_is_owed_is_sent_at_once_on_a_new_connection`
(`src/client.rs`); mutation entry in `p2-hardening`. `socket2` (already in the build, through tokio) is now a direct dependency.

### D174. Each request a failure interrupts is followed by its ID; an outcome the log forgot is not listed (2026-12-03)

**Why.** The failover evidence counted requests bid again after a suspicion (11 to 932 a run), but did not name them, so
nothing showed that each one interrupted by a silent server was continued by another and answered. And the demonstration on
the lab PCs (final build, scenario 6) printed `OUTCOMES INCOMPLETE`: server 1 listed 48,922 outcomes and the others about
45,060, none recorded differently.

**Found.** The outcome list of a server is the log's records plus its own cache of outcomes it learned from the clients'
`Take`. A server that was silent learns the outcomes of its silence later, from the log, and its cache keeps them for 60 s
from then; the log and the others forget them 60 s after they happened. For up to a minute after a return the returning
server therefore listed outcomes the others had rightly forgotten. Nothing was lost: in the two local runs that showed it
and did not, the log had recorded exactly as many outcomes as the clients received (69,643 of 69,643; 72,691 of 72,691).
Whether the check saw it depended only on how long before it the last outage ended.

**Decision.** (1) A cached outcome is marked when the log records it, and is not listed once the log has forgotten it
(at the same index on every replica); one the log has not recorded yet is still listed. (2) `rm-load` writes each request's
ID in `requests.csv` (a last column), and a server that bids a request again without a silent server writes a `rebid` event
with the ID. `tools/failover_ids.py` joins them: for each agreed outage, the requests it interrupted, how each was answered and
by which server's plan. `scripts/failover-ids.sh` runs the project's fault model (every 30 s an agreed victim, silent for a
random time up to 20 s) with 32 users and reports it.

**Measured** (one machine, final code): two outages of 16.2 and 4.5 s interrupted 20 requests; all 20 were answered with the
other servers' plans (attempt 2), at a median of 0.5 s; none failed; the outcomes agreed afterwards.

**Tests.** `an_outcome_the_log_recorded_and_forgot_is_not_listed` (`src/node/direct.rs`); two mutation entries in `p2-hardening`.

### D175. Loss and delay on the lab PCs' own network, with a temporary rule for `tc` (2026-12-04)

**Why.** Student 1's loss and delay scenarios, student 5's expiry under loss, tuning and link tests, and loss or delay between
the servers had never run on the lab network: they need `tc`, and `sudo` on the shared account asks for a password, while
the scripts use `sudo -n`.

**What.** With the team's decision and the account's password, a rule in `/etc/sudoers.d` that let the account run
`/usr/sbin/tc` alone without a password was added on the six PCs (checked with `visudo`), and removed after the tests; `sudo -n`
asked for a password again on all six afterwards. A step ran only while the other team had nothing running on the PCs it
shaped, and a watchdog would have removed every `tc` setting had they started (it did not fire). `scripts/link-lab.sh` (new)
is `scripts/netem-lab.sh` on the lab PCs: the fault on the three server PCs' outgoing packets, users and owners on a fourth.

**Result** (final code, one run each; `docs/p2-measurements/lab-final-992db72/tc-de7d01c/`):

- Student 1: 5 and 20% loss, 100 ms and 1 s delay on the client PCs: 12,000 of 12,000 sends delivered in each, no duplicate,
  none out of order (4 of 4 pass).
- Student 5: tuning passes (no live client expired at 1, 5 or 10% loss at 2/6 s); link passes; the expiry sweep confirms
  the 2/6 s choice (at 5% loss: 2 false expiries in 15 server-runs at 2/6 s, 0.67 per server at 0.5/1.5 s, none at 1/3 s;
  at 30%: about 37, 730 and 150 per server in 30 s).
- Between the servers: no failed request, none taken twice, equal replicas in all ten conditions (no fault; 1, 5, 10% loss;
  5, 20, 50 ms; 10 ms with 2% loss; one server at 20% loss or cut off for 10 s). p50 8 to 159 ms, p99 61 to 641 ms.

### D176. The loser of a contest is found another item instead of sending its responder home (2026-12-05)

**Why.** A loser that acted must undo (D131): its responder comes back without the pump, and the peer must ask again by hand.
The trip is wasted while the need is still there. Three other answers were considered and rejected. Letting a more severe
incident take the item from its holder breaks the rule that a grant stands (D89, D93), and the severity a peer reports is
its own judgement. Waiting a few seconds at the owner to rank the claims by severity slows every claim, most of which have no
conflict, and does not reach a conflict found at a reconnection minutes later. Showing the loser the winner's severity tells
it nothing it can act on.

**What.** `src/peer/replace.rs` (new). After `LiveReconciler::undone`, the application may call `replace_lost` while its
responder holds its position: the directory is asked for free items of the same kind, nearest to the incident first by travel
cost on the campus map (`World::travel_costs`, new, in `src/planner.rs`); up to three are claimed with `claim_or_offline`, an
ordinary claim if the owner answers, an offline claim under the same rules as any other if it does not, with the directory's
last answer when it cannot be reached. If none is granted the search waits 1, 2, 4, then 8 s and searches again, so peers that
find nothing free do not flood the servers and the owners, and it stops when the application says the item is no longer
needed. The item lost is a candidate like any other once its holder gives it back. The owner's rule and the Reconciling state
are unchanged, so the earlier measurements stand.

**Tests.** Unit tests of the order (nearest on the map; the incident's zone first without one; ties by owner), of the free
items and their keys, and of the waits. End to end on three nodes (`tests/claims.rs`): a loser withdraws and gets the
nearest of three pumps from its owner at the first search; with none free, a search the application stops claims nothing;
a search still needed waits and gets the lost pump once its holder gives it back. Four mutation-check entries
(`--group p2-claims`).

### D177. The conflict tool can run a saving owner, and shows the replacement (2026-12-05)

**Why.** D137 accepted that an owner that does not save its state forgets its contests on a restart. Saving was built and
tested (`ClientHost::start_persistent`, the randomized test's restarts), but `rm-conflict`, the demonstration and the lab
test, only ran the owner that does not save.

**What.** `rm-conflict --state-dir DIR` runs the saving owner; `--replace` adds pump B in zone 4 and, after the withdrawal,
checks that the loser is granted it (D176), timed as `replaced_ms`. `scripts/p2-conflict-lab.sh` passes `--replace` by
default (`REPLACE=0` turns it off) and `--state-dir` when `STATE_DIR` is set, one folder per run; scenario 4 of
`scripts/demo-phase2.sh` shows the replacement.

**Result** (one laptop, three local nodes, 5 resource conflicts each, median): shown on all three after 268 ms without
saving and 621 ms with it; cleared 93 and 211 ms; the replacement granted after 39 ms, at the first search, in every run.
Saving is a real cost, every grant and contest written before the answer, so the lab default stays the owner that does not
save, which keeps its numbers comparable with the earlier runs; the saving owner is one setting away.

**Lab result** (the six PCs, d1744a2; `docs/p2-measurements/lab-d1744a2/`): 20 resource and 3 task conflicts, each shown and
closed on all three servers, with the owner that does not save and again with the saving owner. Without saving: shown on all
three after a median of 23 ms (at most 26), cleared 26 ms after the withdrawal (at most 28), as in the earlier lab runs; the
loser granted pump B in 20 of 20 runs, in under 1 ms (`replaced_ms=0`: the time is counted in whole milliseconds). With
saving: shown after 28 ms (at most 51), cleared after 35 ms (at most 49), pump B granted in 20 of 20 runs after 5 to 6 ms,
since the owner writes each grant to disk before it answers. On the lab PCs saving costs a few milliseconds, against about
350 on the laptop (its disk syncs are slow), so the cost is the machine's disk, not the rule. Demo scenario 4 ran across
the PCs with every server's view AGREE, and `scripts/test-all.sh ci` passed 10 of 10 steps (615 tests) on PC5.
