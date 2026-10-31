# Design log: the directory and resource claims (draft)

Draft entries for `docs/design-log.md`. They are kept here, numbered DIR-1 onward, because the
shared-log work is adding D73 and later at the same time. At stage C they are merged into
`docs/design-log.md` with numbers after the last entry there. The design itself is in
`docs/directory-design.md`.

---

### DIR-1. The directory: a full copy on each server, kept in step without the log (2026-10-31)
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
update within one period. The table only finds candidates; the resource decides (DIR-2). So a copy
that is briefly behind costs at most one refused claim, never a resource given to two requests.
**Course grounding.** Ch. 2 slide 19 (provider, broker, requester), Ch. 2 slides 10-11 (one service
on several servers, replicated), Ch. 2 slide 46 (discovery service). Details:
`docs/directory-design.md` section 8.

### DIR-2. Claims are decided by the resource (2026-10-31)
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

### DIR-3. Incarnations, the attempt rule, and one listener for many simulated resources (2026-10-31)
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

### DIR-4. Heartbeat 2 s, expiry 6 s (2026-10-31) - values chosen, not yet measured
**Decision.** Defaults of 2,000 ms between heartbeats and 6,000 ms to expiry (three missed
heartbeats). Both become command-line flags at stage C.
**Why these.** Three missed heartbeats before a row is deleted tolerates two lost messages in a row.
At 1,000 clients, 2 s gives 500 updates per second per server.
**To do at stage D.** Measure convergence (update until all three servers hold it, with and without
loss), heartbeat overhead (messages, bytes, CPU per server), and the time a stopped client stays
visible. Then record the values and the numbers behind them here.

### DIR-5. Found while building the cores (2026-10-31)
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
  were each removed in turn, and a test failed every time (`docs/directory-integration.md` section 3).
