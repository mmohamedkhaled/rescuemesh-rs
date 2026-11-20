# The directory and resource claims

Phase 2 adds a directory: who is online, in which zone, what they can do or provide, and where to
reach them. It also adds claims: a resource decides who may use it. Code: `src/directory/`.
Status: the directory runs in the three servers, and a node started with `--resources directory`
plans from it and claims from the resources (section 5, "Directory mode"). The default is still
`--resources cloud`, the Phase 1 path. Measured in quick runs on one laptop:
`docs/directory-measurements.md`; not yet on the physical PCs. Decisions: design log D77-D83. What
changed in which file: `docs/directory-integration.md`.

## 1. Roles

| Who | What they do |
|---|---|
| User client | Reports incidents. May claim a resource directly. Has a row in the directory. |
| Resource client | Owns one or more resources. Has a row in the directory. Decides every claim on its resources. |
| Cloud server (3) | Keeps a full copy of the directory. Answers queries from its copy. Plans incidents and claims resources for the plans. |
| Shared log (Paxos) | Orders what two servers could disagree on: assignments, plans, request records. The directory does **not** go through it. |

There is no separate broker process and no leader. Each server holds the whole table.

## 2. What each server stores

One row per online client:

| Field | Example | Written by |
|---|---|---|
| id | 7 | the client |
| role | Resource | the client |
| zone | 3 | the client |
| capabilities | pump | the client |
| address | 10.0.1.7:7100 | the client |
| resources: item, kind, quantity, free | 1, Pump, 1, free | the client |
| incarnation | 1000 (the client's start time in ms) | the client |
| version | 5 | the client |
| last heard | 41 200 ms on this server's clock | the server |

Only the last field comes from the server. It is measured on that server's own clock.

## 3. How the three copies stay the same

1. Only the client sends updates about its own row. Servers never edit a client's row on their own.
2. Each time the client changes something (zone, availability, capabilities), it adds 1 to its version number.
3. The client sends every update to all 3 servers.
4. A server applies an update only if its version is higher than the one it already has. Otherwise it ignores it.
5. The client re-sends its current full row every 2 seconds (heartbeat). A server that missed an update gets it within 2 seconds.
6. A server deletes a row when it has heard nothing from that client for 6 seconds. The client then counts as offline.

**Result:** the 3 tables can differ for up to about one heartbeat period, then they match. The
servers never coordinate with each other for this table.

**Example.** R7 moves to zone 4 and sends version 6 to S1, S2 and S3. S2 doesn't receive it, so S2
still shows version 5, zone 3. Two seconds later R7 re-sends version 6, and S2 updates. All 3
tables match again.

| Time | Message | S1 | S2 | S3 |
|---|---|---|---|---|
| 0 s | R7 v5, zone 3 | v5, zone 3 | v5, zone 3 | v5, zone 3 |
| 1 s | R7 v6, zone 4 (lost on the way to S2) | v6, zone 4 | v5, zone 3 | v6, zone 4 |
| 3 s | R7 heartbeat: v6, zone 4 | v6 (only "last heard" changes) | v6, zone 4 | v6 (only "last heard" changes) |

`cargo run --release --example directory_in_memory` runs this case and the others below.

**Why the short difference is safe.** The table is only used to find candidates. To use a
resource, a server or a client sends a claim to the resource itself (section 5). The resource
accepts the first claim and refuses others while it is held. A stale table costs at most one
refused claim. A resource is never assigned to two requests at once.

**Why not the shared log for this table.** Every row update would be a Paxos round: two round
trips plus a disk write on each of the three servers. With 1,000 clients re-sending every 2 s,
that would be 500 rounds per second competing with incident traffic.

## 4. Details

**Incarnation.** The version compared in rule 4 is the pair `(incarnation, version)`: incarnation
first, then version. The incarnation is the client's start time in ms. A restarted client starts
again at version 1, but its incarnation is higher, so its row replaces the old one.

| Server holds | Update arrives | Result |
|---|---|---|
| (1000, 7) | (9000, 1): the client restarted | replaced |
| (9000, 1) | (1000, 8): a late message from the old process | ignored |

**Two processes with one ID** (a duplicate registration) show up as two incarnations that
alternate. The server keeps the higher one. It counts every update from the lower one and
reports it in its event log. A late message from a client's earlier run also counts once.

**Leaving.** A client that goes offline sends `Leave` with its version + 1. The server deletes
the row and remembers the key for 30 s, so a delayed older update cannot bring the row back. If
the `Leave` is lost, the row expires by rule 6.

| Server holds | Message | Result |
|---|---|---|
| U1 (1000, 3) | Leave (1000, 4) | row deleted; remembers (1000, 4) |
| nothing; remembers (1000, 4) | U1 heartbeat (1000, 3), sent before the leave | ignored |
| nothing; remembers (1000, 4) | U1 (5000, 1): it started again | row added |

After an expiry the server also remembers the key for 30 s. There it accepts the **same** key:
a client that was cut off for a while still sends the version it had, and that brings its row back.

**Expiry on each server's own clock.** "Last heard" is the time the update arrived, on that
server's clock. No timestamps from other machines are compared (the same rule as design log D44).
Defaults: heartbeat every 2,000 ms, expiry after 6,000 ms (three missed heartbeats); both are
`rm-node` flags (`--dir-heartbeat-ms`, `--dir-expiry-ms`), and the clients must use the same
heartbeat.
- **Measured** (D144, emulated machines): with no false expiry at up to 5% loss on a client's link,
  and the fewest at 15%, this was the most robust of three settings, so it stays.
- **What it costs:** a client that leaves without a word is noticed after about 6 s.

**Memory only.** The directory is soft state. Nothing is written to disk, so the rule "nothing is
revealed before it is on disk" does not apply to it. After any restart, heartbeats rebuild the
table within one heartbeat period.

**A returning server.** A server that was silent copies another server's full table and then waits
one heartbeat period, so every online client has re-sent its row. The copy sends ages ("last heard
4,000 ms ago"), not timestamps. Each row from the peer is applied like an update, so the higher key
wins row by row and no row goes back to an older version.

| | U1 | R7 | R8 |
|---|---|---|---|
| S2 after 10 s of silence | (deleted) | (deleted) | (deleted) |
| S1 sends its table | (1000, 3), heard 400 ms ago | (1000, 4), heard 1,300 ms ago | not there: expired |
| S2 after taking it | (1000, 3) | (1000, 4) | not there |

S2 now matches S1. It counts as current 2 s later.

**A silent server ignores directory traffic too.** The directory will use the transport's silent
switch (design log D22), so fault injection covers it.

**Queries.** Who is online; who is in zone Z; who has capability C, optionally only in zone Z. Any
server answers from its own copy. Clients will use the existing multicast-and-first-reply pattern.

**Zone change.** A user or resource that moves sends a new version of its row. Nothing else.

**Input checks.** Rows come from clients, so a server checks them before storing them (D26, D36):
version and incarnation at least 1, zone below 256, address at most 64 bytes, at most 32
resources, quantity 1 to 1,000, no item number twice.

**Changes inside a server (publish-subscribe).** The directory publishes every row change (added,
changed, expired, left) to subscribers in the same server process. A subscriber chooses a zone, a
capability, or both. It receives a change if the row matches before or after it (so a zone-3
subscriber sees a row leave zone 3). A subscriber that does not read keeps at most 10,000 changes.
It is then told how many it missed, and should read a fresh query. Since 2026-11-17, clients can
subscribe too: see section 9.

## 5. Claims: the resource decides

A claim names the resource, the request, the request's attempt and the claimer's plan number. It
goes to the resource's address from its row, with no server in between.

**Messages.** `Claim` gets one answer, `Granted` or `Refused`. `Release` gets no answer.

**The holder of a resource is a `(request, attempt)` pair.** Rules at the resource:

| Resource state | Claim from | Answer |
|---|---|---|
| free | anyone | Granted, for `lease_ms` (shared configuration, default 1,000 ms) |
| held by (R, 2) | (R, 2) again | the same grant, with the time left |
| held by (R, 1) | (R, 2) | Granted: the newer attempt takes over |
| held by (R, 2), or R's attempt 2 seen before | (R, 1) | Refused, superseded |
| held by (R, 2) | (Q, anything) | Refused, held |

- A `Release` counts only if it names the holder.
- The lease ends after `lease_ms` on the **resource's own clock**, or on `Release`. No server has to expire it.
- After every grant, takeover, release or expiry, the resource publishes its row: availability
  changed, version + 1. The directory shows the change within one heartbeat.

**The invariant every test checks: a resource is never held by two different requests at the same time.**

**Example: two claimers for one resource.** User U1 claims R7's pump directly. Server S1 claims it
for incident 1:9.

| Time | Message | R7's answer | R7's row |
|---|---|---|---|
| 4,001 ms | S1: Claim pump for (1:9, attempt 1) | Granted, 1,000 ms | v3, pump taken |
| 4,001 ms | U1: Claim pump for (1:10, attempt 1) | Refused, held | v3 |
| 4,301 ms | S1: Release pump for (1:9, attempt 1) | (none) | v4, pump free |

**A plan that needs several resources** claims all of them at once. If any claim is refused, the
claimer releases the ones it got and plans again without that resource. Claims never wait. An
unanswered claim is re-sent; after a few tries the round gives up and releases everything,
including the unanswered items, because the claim may have arrived even if the answer did not. A
grant that arrives after the round is over is released at once.

**When the claiming server fails or is overruled.** If it dies or goes silent, its leases simply
run out. If the shared log does not accept the plan of this attempt, the server releases this
attempt's leases at once. It does not release when the outcome is a duplicate of its own accepted
plan.

**Two details found while testing.** Both were found by the randomized claim test. Without either
one, the test finds two different requests counting on one item at the same time.

1. *The plan number.* Plan 1 of request R fails and releases the pump. Plan 2 of the same attempt
   claims the pump again. If plan 2's claim arrives first, the resource answers "the same grant".
   Then plan 1's release arrives and would end plan 2's lease without plan 2 knowing. So a claim
   and a release carry the plan number, and a release counts only if its plan is not older than
   the holder's.
2. *The time left.* A repeated claim gets the remaining time of the lease, not a fresh
   `lease_ms`. The claimer counts its lease from when it first sent the claim, which is never
   later than when the resource granted it. So the claimer's lease always ends no later than the
   resource's.

**Simulation shortcut.** One `rm-load` process may host many resource clients behind one
listener and route claims by client ID. Their rows then share `host:port` and differ in the ID.

### Directory mode: from a plan to the log

A node started with `--resources directory` works an assigned request in this order:

1. **Plan** from its own copy: every resource shown free, minus those this node is claiming or holds,
   minus those refused to this request.
2. **Claim** every resource in the plan from its owner.
3. **Propose** `CompleteClaimed` to the shared log, only when every claim is granted and at least
   500 ms of the leases is left on the node's own count (`--claim-margin-ms`, at most half the lease).
4. **The log checks** only the request: known, not completed, this attempt current. It checks no
   resource and keeps no lease, because the resources hold their own.
5. **Keep or release.** The node keeps the leases only if the log accepted this plan. It releases
   them at once if the attempt was replaced, the request is gone, or another attempt's plan was
   accepted.
6. **A refusal, or too little time left:** release, wait 10-60 ms, plan again without the refused
   resource. After three more plans, commit a plan that claims nothing and escalates.

| Log's answer to `CompleteClaimed` | Means | The node |
|---|---|---|
| Ok | this attempt's plan is accepted | keeps the leases |
| Duplicate, the log's attempt is this one | its own plan, in the log twice after a retry | keeps them |
| Duplicate, another attempt | another attempt's plan was accepted | releases |
| Stale | this attempt was replaced | releases |
| Rejected | the request is no longer known | releases |

A finished request cannot be reassigned, so the log's attempt for it names the plan it accepted.

**Example.** Request R, attempt 1, on server 2. The directory shows a pump (owner 40, item 0) and an
ambulance (owner 41, item 2).

| Time | What happens | Result |
|---|---|---|
| 0 ms | Server 2 claims both | |
| 8 ms | Both grant, 1,000 ms each | held until 1,000 ms; 992 ms left, more than 500 |
| 8 ms | Server 2 proposes `CompleteClaimed { R, 1, plan, [(40,0), (41,2)] }` | |
| 20 ms | The log: R known, not done, attempt 1 current | Ok; server 2 keeps both |
| about 1,000 ms | Each lease ends on its owner's clock | both free again |

The same start, but before the proposal is applied the log reassigns R to server 3 as attempt 2.
Server 3 claims the pump: attempt 2 is higher, so it takes over. Server 2's proposal is Stale, and
server 2 releases both. The pump's release has no effect (its holder is now attempt 2); the
ambulance is free at once.

**Why at least 500 ms.** The lease starts when the owner grants it, not when the log accepts the
plan. If the log took longer than what is left, the plan would be accepted for resources already
free again. If that happens anyway, the node counts a late acceptance. The 500 ms is a starting
value: the right one is set from measurements on the machines of the final tests, together with
the lease length (`rm-ctl config --lease-ms`).

## 6. Limits

- The three tables can differ for up to one heartbeat period (2 s by default).
- A lost `Leave` leaves the row in place until it expires (6 s).
- A resource must be online to be claimed.
- Clock *rates* must agree. Lease times are durations on each side's own clock; their offsets do not matter.
- The simulation shortcut above.
- In directory mode a plan item names its owner (`resource` is the owner's client ID). The item
  number is in the `CompleteClaimed` entry of the log, not in the answer to the client.
- A late acceptance (the log accepts a plan after its leases ended) is counted, not prevented.

## 7. Tests

`cargo test --release --lib directory`: 20 tests, all passing. The two randomized tests run 200
seeds each, under random delay of up to 200 ms (which reorders messages), 10% loss and 5%
duplication. They also include a silent server, and clients that restart, stop or leave.

| Claim | Test |
|---|---|
| No copy's `(incarnation, version)` for a row ever goes down | `copies_never_go_back_lose_stopped_clients_and_match_after_a_heartbeat` (checked after every message) |
| One loss-free heartbeat round after changes stop, every copy holds every online client's current row; once stopped clients have expired, all three hashes are equal | same test |
| A stopped client is gone from every copy within expiry + one heartbeat | same test (checked every 50 ms) |
| Two different requests never count on one item at the same time; a holder changes only by release, expiry or a newer attempt | `claims_never_give_one_item_to_two_requests_and_rounds_end_with_all_or_none` |
| A repeated claim gets the same grant | same test, and `a_repeated_claim_gets_the_same_grant_with_what_is_left_of_it` |
| A superseded attempt cannot release a newer attempt's lease | same test, and `a_higher_attempt_takes_over_and_a_lower_one_is_refused` |
| A plan ends with all of its resources or none | same test |
| Restart, duplicate registration, leave, zone move, restore, expiry, input checks, subscriptions | one focused test each |

On three real nodes (`cargo test --release --test directory`, six tests) and in the node:

| Claim | Test |
|---|---|
| Many clients register; every copy answers zone and capability queries the same | `many_clients_register_and_every_copy_answers_queries_the_same` (500 clients, six queries) |
| A silenced server recovers its table | `a_silenced_server_recovers_its_table` |
| A stopped client expires; a leaving one is gone at once | `a_stopped_client_expires_and_a_leaving_one_is_gone_at_once` |
| A client moves zone | `a_client_moves_zone` |
| Two claimers for one resource: one granted, one refused | `two_claimers_for_one_resource_one_is_granted`, and over TCP without servers `two_claimers_for_one_resource_over_tcp` |
| The planner uses only resources it was granted | `the_planner_uses_only_resources_it_was_granted` |
| A plan not accepted by the log releases its leases; an accepted one keeps them | `a_plan_the_log_does_not_accept_releases_its_leases`, `an_accepted_plan_keeps_its_leases` |
| A grant with too little time left is given back | `a_grant_with_too_little_time_left_is_given_back` |
| Only a settled copy answers | `only_a_settled_copy_answers_queries` |
| The log accepts a claimed plan for the current attempt only | `a_claimed_plan_is_accepted_for_the_current_attempt_only` |

Nineteen rules were removed in turn (12 in the cores, 7 in the node, the log and the transport),
and each one made a test fail: `tools/mutation_check.py`, design log D81-D83.

## 8. Course references

Coulouris, Dollimore, Kindberg and Blair, *Distributed Systems: Concepts and Design*, 5th ed. The
slide numbers are those of the course's lecture slides, which follow the book's chapters. Section
numbers are not on the slides; check them in the book before quoting one.

| Topic | Where | How it is used here |
|---|---|---|
| The web service architectural pattern | Ch. 2, slide 19 | The provider registers with the broker, the requester queries the broker, then requester and provider talk directly. Here the provider is the resource client, the broker is the directory, and the requester is a worker server or a user client. |
| Services provided by multiple servers | Ch. 2, slides 10-11 (Placement) | One service run by several servers, which partition or replicate its data. We replicate. |
| Publish-subscribe is indirect communication | Ch. 2, slide 7; slide 20 points to Ch. 6 | Ch. 6 is not assigned; check it before quoting from it. |
| Discovery service | Ch. 2, slides 44 and 46 | "Catalog services that are available on the network and respond to queries from clients about them." Slide 46 also raises mobile users working while disconnected. |
| A timeout cannot prove a crash in an asynchronous system | Ch. 2, slide 33 | Hence leases and expiry instead of failure detection. |
| Lamport logical clocks | Ch. 2, slide 31 | The per-owner version number is a counter of the owner's own events. |
| Request ID plus sender ID; duplicate filtering; history; at-most-once | Ch. 5, slides 7, 9, 16 | The claim protocol: `(request, attempt)` identifies a claim; a repeat gets the stored grant. |
| Replicas kept synchronized without major performance loss | Ch. 1, slide 30 | Rows are kept the same without a consensus round. |
| Replication, failure and mobility transparency | Ch. 1, slides 33-34 | A client sends to all three servers and uses any answer; a zone move is just a new version. |
| NFS freshness interval; AFS callback promise | Ch. 12 (assigned) | NFS accepts a cached copy that is stale for a bounded time; AFS pushes changes to holders of a copy. The directory has a bounded staleness (one heartbeat) and pushes changes to subscribers. |
| Ordered updates against highly available ("gossip") replication | Ch. 18 (not assigned) | The shared log orders assignments and plans; the directory takes the highly available side. |

## 9. Phase 2: subscriptions, subscribed zones, and "changes since"

Built on 2026-11-17 for the parts of Phase 2 that use the directory (design log D140-D142), and
revised on 2026-11-20 after a review (D145). This section is for whoever builds dissemination
(student 2) or offline support (student 3) on top of it. `tests/directory_roles.rs` shows each other
role's use of it as a test.

### Finding the peers of a zone

A peer puts the zones it wants updates for in its row, `Row::subscribed`. It may name up to 16
zones, none twice. Its address for direct messages is `Row::addr`.

| To find | Use |
|---|---|
| Who listens to zone Z, once | `client.dir_query(Query::Listening(z))` |
| Who is in zone Z | `Query::InZone(z)` |
| Who has a capability, optionally in a zone | `Query::WithCaps { caps, zone }` |
| Any of these, kept current | `client.dir_subscribe(filter)` with a `Filter { zone, caps, listening }` |

### A subscription

```rust,ignore
let mut sub = client.dir_subscribe(Filter { listening: Some(5), ..Filter::default() });
while let Some(ev) = sub.recv().await {
    match ev {
        SubEvent::Up(row) => { /* row.id listens to zone 5 now, at row.addr (new, or changed) */ }
        SubEvent::Down { id, why, .. } => { /* id no longer does: Expired, Left, MovedOut or Gone */ }
    }
}
// sub.rows() is the current view at any time; sub.stats() counts lists, duplicates, ups and downs.
```

How it works:
- **Subscribing.** The client subscribes on all three servers.
- **The first list.** Each server first sends every matching row, once its copy is settled.
- **Then the changes.** After that, each server pushes every change right after the update that
  caused it.
- **Merging.** The client merges the three streams by `(incarnation, version)`, the same rule as the
  copies (section 3), so each change becomes one event, however many servers report it.
- **A row is in the view while at least one server holds it** (D145). The view records which servers
  hold each row. One server's expiry, or a list without the row, only removes that server's hold.
  The row leaves with its last holder. A leave or a move out of the filter is final for that version
  and every older one, whichever server reports it first.
- **A server that cannot vouch** for the changes it sent sends the full list again. That happens
  after the subscriber fell behind (its queue overflowed), or after the server was silent. A list
  replaces what that server holds in the view.
- **A connection that closes** takes that server's holds with it: a row that only it held leaves the
  view. After a reconnect the client subscribes again by itself, and the server's list puts them back.
- **Dropping the subscription** ends it on every server, also when it is dropped while the client is
  cut off (the `Unsubscribe` is sent when it is reconnected).

| Time | Message | Event at the client |
|---|---|---|
| 0 ms | S1, S2, S3: `Subscribed`, empty | none |
| 10 ms | U7 registers in zone 3; S1, S2, S3: `Notify Added(U7 v1)` | `Up(U7 v1)` once, 2 duplicates |
| 500 ms | U7 moves to zone 4; S1, S2, S3: `Notify Changed(v1 to v2)` | `Down(U7, MovedOut)` once |
| 9 s | U7 is cut off; S2 expires it first, S1 and S3 a little later | `Down(U7, Expired)` once, with the last of them |

**Three opinions about one row.** Each server expires a row on its own clock, so the view keeps a row
until the last server that held it lets it go: up to one 250 ms sweep, plus the spread of the last
heartbeat's arrival, after the first. A row that any connected server holds is never missing from the
view. The other side: a server that is silent with its connection still open keeps the rows only it
holds until it lists again or the connection closes (D145).

### What a returning client missed

```rust,ignore
let a = client.changes_since(my_id, &next_seq, last_index_i_knew, &zones).await?;
for ch in a.changes { /* ch.incident, ch.changed_at, ch.outcome (worker, attempt, plan) */ }
let last_index_i_knew = a.upto;
```

This returns every incident in `zones` (every zone if the list is empty) that changed in the shared
log after the index the client knew, with the plan taken for it, if one was.
- **Who answers.** The first server whose applied log has reached that index.
- **What may come back.** An answer may include an incident that did not change (after a server
  installed a snapshot), but never misses one that did.
- **What counts as a change** (D145). A command about the incident that the log's state machine
  accepted; a copy of a record already applied does not count, so `changed_at` does not move while the
  incident does not change. A `Gc` that collects the plan's record, while the incident stays, is a
  change: the incident comes back with no plan.
- **Size.** About 1,000 incidents per answer. Incidents changed at one index are never split, so
  after a snapshot one answer holds every incident. `changes_since` continues by itself.
- **How fresh it is.** In directory mode the log records outcomes in the background, so an answer
  can lag the servers by up to a second or two (D90, D94).
- **Collected incidents.** An incident whose TTL has run out and that was collected is simply no
  longer listed.

### Limits

- **Flow control, server side** (D145). A connection holds at most 10,000 rows and changes pushed
  and not yet written. Past that its changes wait in the copy's queue (10,000 per subscription), which
  overflows into a full list once the client reads again. Lists are paced: about 50,000 rows looked
  at per turn of the server's loop.
- **No flow control, client side.** The subscription's event channel is unbounded.
- **Whole lists.** A list is sent whole.
- **Rebuild together.** The row's encoding changed (`subscribed`), so servers, clients and resource
  hosts must be built from the same commit. Resource-owner checkpoints written before the change
  are still read.
- **Push cost** (D144, emulated machines): p99 is 1.5 ms with 10 subscribers of a zone and 10 ms with
  3,000. The cost is linear, about 3.3 µs of server CPU per push. It has not been measured on the lab
  PCs yet.

### For the other roles: what to rely on, and what is missing

The API above is what the other students build on. The review fixes of 2026-11-20 (D145) did not
rename or reshape any of it, but four behaviours changed:

| Role | Changed behaviour |
|---|---|
| 2 (dissemination) | A row leaves a subscription's view only when the last server that held it lets it go. A `Down(Expired)` can come a fraction of a second later than the first server's expiry. |
| 3 and 6 | A `Gc` that collects an incident's plan shows in `changes_since` as a newer `changed_at` with no plan. |
| 6 (incident view) | A copy of a record already applied no longer moves `changed_at`. It moves only when the incident changes, so it can serve as the incident's version: a higher one wins. A server that installed a snapshot may give a higher `changed_at` for the same content. |
| 4 (claims) | A host cut off with `ClientHost::set_cut` answers no claims. After `reconnect` a client sends its row as it is now. |

Six additions are proposed but not built (`docs/student5-work.md`, section 8). Until the team decides,
work around the gaps like this:

| Need | Today |
|---|---|
| Know when a new subscription's view is complete | Wait until `sub.stats().lists` reaches the number of servers (3) |
| Bound the memory of a slow application | Read `sub.recv()` promptly, or read `sub.rows()` and drain with `try_recv()` |
| Avoid request-ID clashes in `changes_since` | Give it a client ID used for nothing else, with its own counter |
| Know the log's current index | Call `changes_since` from the last `upto` you saved, and keep its `upto` |
| Cut a client off from one server only | Nothing exact: silencing that server (`AdminReq::Silence`) cuts it off from every client, and `sim6.sh link` acts on a whole machine |
| Learn that an incident was collected | Treat it as gone once its TTL (`created_ms + ttl_ms`) has passed; a read from `since = 0` lists every incident still kept |

Each role's use of this API is a test in `tests/directory_roles.rs`.

### Watching it, and cutting clients off (D144)

| To | Use |
|---|---|
| See every change of a filter live, once each | `rm-ctl dir watch [--zone Z] [--kind K] [--listening Z] [--secs S]` |
| See each server's subscriptions, lists, pushes and changes-since reads | `rm-ctl dir subs` |
| Find a zone's subscribers on every copy | `rm-ctl dir query --listening Z` |
| Read what changed in the log after an index | `rm-ctl changes --since N [--zone Z,...]` |
| Cut one client process off (partition, no root needed) | `Client::set_cut(true/false)`; `rm-load --cut-at S --cut-ms MS` |
| Take some simulated clients offline and back | `ClientHost::disconnect/reconnect`; `rm-load --offline-at S --offline-ms MS --offline-share F` |
| Put a fault on one emulated machine's link | `sudo scripts/sim6.sh link u1 cut\|loss PCT\|delay MS\|heal [FOR_MS]` |
| The same on a lab PC (needs passwordless sudo for `tc`) | `scripts/ssh-cluster.sh link client\|cloud N cut\|loss PCT\|delay MS\|heal [FOR_MS]` |
| The dashboard's view | Overview, "Directory: discovery and presence"; directory mode and resource clients are set in Engine configuration and the client-group form |

**What a cut means at each level:**
- **`set_cut`:** the client process's connections stay open, and every frame in both directions is
  dropped, as in a network partition. When the client is reconnected it subscribes again, so each
  server lists it in full; nothing pushed meanwhile is lost to the view. A subscription dropped while
  cut is ended then. `ClientHost::set_cut` also stops the host's answers to claims (D145).
- **`disconnect`:** one simulated client stops its heartbeats and its answers to claims. The servers
  expire it, and on `reconnect` it comes back with the same key (section 4). Leases that ran out
  meanwhile end first, so the row it sends is its row as it is now (D145).
- **`sim6.sh link`:** this acts on packets, so TCP hides short losses as delay. Under heavy loss,
  TCP's backoff can keep a connection quiet for seconds after the link heals (D144).

**A client that disappears.** A server ends a connection's subscriptions within 250 ms of the client's
side closing, even if nothing changes (D144, D145). Answers still owed on that connection are written:
a client may half-close after its last request.

**Timed faults.** `sim6.sh link NS ... FOR_MS` and `ssh-cluster.sh link ... FOR_MS` heal by themselves.
A later `link` command on the same machine cancels a heal still pending (D145).
