# Student 5: discovery, presence and the cloud side

This file explains the work done for student 5 in Phase 2: what was built, how it works, why it was
built this way, what was measured and tested, what a review found still wrong, and what is left. The
code is on the branch `p2-directory`: 9 commits after `a4ed442`, which is the Phase 1 `main`. The
decisions are recorded in the design log as D140-D145. How to use each part is in
`docs/directory-design.md`, section 9.

State on 2026-11-20: built and measured on the emulated machines. The twelve problems found by the
review of 2026-11-17 are fixed (D145, section 7). The fixes are not committed yet, and the branch is
not yet merged into `main`.

## 1. The role

From `docs/phase2-work-distribution.md`, student 5 owns discovery and presence, and the cloud side
that the other students build on:

- **Built:**
  - client subscriptions to the directory;
  - subscribed zones and the `Listening` query;
  - the "changes since" read;
  - client-side fault injection;
  - the `rm-ctl` and dashboard views;
  - the first measurement campaign.
- **Used by:**
  - student 2, dissemination: the subscribed zones and `dir_subscribe`;
  - student 3, offline clients: `changes_since`;
  - students 3, 4 and 6: the fault injection.
- **Still to do:** the measurements on the lab PCs, the tuning test, the option A/B comparison, the
  report sections and the demo (section 8).

## 2. What was built

| Part | Files | Design log |
|---|---|---|
| Subscriptions on all three servers, merged at the client | `src/directory/watch.rs` (new), `src/client.rs` (`dir_subscribe`, `Subscription`), `src/node.rs` (`flush_subs`, `subs_to_list`) | D140 |
| Subscribed zones in the row; the `Listening` query | `src/directory/msg.rs` (`Row::subscribed`, `Filter::listening`, `Query::Listening`), `src/directory/durable.rs` (checkpoint version 2) | D141 |
| "Changes since": what a returning client missed | `src/node/changes.rs` (new, `ChangeIndex`), `src/types.rs` (`ClientOp::ChangesSince`, `OpResult::Changes`), `Client::changes_since` | D142 |
| Fault injection on the client side, at three levels | `Client::set_cut`, `ClientHost::disconnect/reconnect`, `scripts/sim6.sh link`, `scripts/ssh-cluster.sh link`, `rm-load --cut-at/--offline-at` | D144 |
| Two fixes to subscriptions | `src/node.rs` (a repeated `Subscribe`), `src/net.rs` (a subscription ends when its client goes away) | D144 |
| Views | `rm-ctl dir subs`, `dir watch`, `dir query --listening`, `changes`; the dashboard's directory panel | D144 |
| Measurement | `rm-dirbench push` and `expiry`, `tools/p2_dir_measure.sh`, results in `results/p2-dir/campaign1` | D144 |

D143 (presumed abort for D92) was decided by the user in the same block of numbers. It is not built:
it belongs to student 6.

## 3. How it works

### 3.1 Subscriptions (D140)

A client wants to keep a current list of the clients that match a filter, for example "everyone who
listens to zone 5". It should not have to poll for it.

1. **Subscribing.** The client sends `Subscribe { sid, filter }` to all three servers.
2. **The list.** Each server answers with a full list of the matching rows (`Subscribed`), once its
   own copy is settled.
3. **The changes.** After that, each server pushes every change (`Notify`) right after the update
   that caused it.
4. **Merging.** The client merges the three streams in `directory::watch::Watch` with the servers'
   own rule (D77): a row's `(incarnation, version)` only goes up. A copy of a change that does not
   move a row forward is counted as a duplicate and dropped. A row is in the view while at least one
   server holds it, and a leave or a move out is final for its key (D145). So the application sees
   each change once:
   - `Up(row)`: a row came into the view, or changed;
   - `Down { id, why }`: a row left the view, with the reason `Expired`, `Left`, `MovedOut` or `Gone`.
5. **Lists again.** A server sends the full list again when it cannot vouch for what it pushed: after
   it was silent, or after the subscriber's queue overflowed.
6. **Reconnects.** The client subscribes again by itself on every new connection.
7. **Ending.** Dropping the `Subscription`, or closing the connection, ends it on the server.

```
             S1 ──Subscribed / Notify──┐
client ──Subscribe──► S2 ──Subscribed / Notify──┼──► Watch (merge by key) ──► Up / Down, once each
             S3 ──Subscribed / Notify──┘
```

**Why all three servers, merged at the client.** The other options were:
- clients poll: slow, and the load grows with the number of clients;
- subscribe at one server: it becomes a special role, which the instructor ruled out (D73);
- spread presence peer to peer: that is dissemination, not discovery.

Merging three streams needs no agreement between the servers, and it uses the rule the copies
already use.

**One server's expiry is not the view's.** The first version let a list bring back a row that another
server had just expired (a "flap"). A randomized test (seed 188 of 300) had shown that forbidding it
could lose a row for good. Since D145 the view records the servers that hold each row, so the row
stays until the last of them lets it go, and there is no flap.

### 3.2 Subscribed zones and the `Listening` query (D141)

Each row has `subscribed: Vec<ZoneId>`: the zones whose incident updates the client wants. The rules:
- **Limits:** at most 16 zones, each below `ZONES`, and none twice. Every copy checks these.
- **Finding the subscribers:** with the query `Query::Listening(z)`, or the filter
  `Filter { listening: Some(z), .. }`.
- **The endpoint:** a peer's address for direct messages is the existing `Row::addr`.
- **Who carries the updates:** the servers only say who listens. The updates themselves go peer to
  peer (student 2).

Why in the row: a separate subscription table would make the servers write state for clients. That
breaks the one-writer rule that keeps the copies in step without agreement (D77). A list costs 8 bytes
plus 2 per zone. That is smaller than a fixed 256-bit mask for the usual one to three zones.

**Compatibility.** The row's encoding changed, so every binary must be rebuilt from the same commit.
Resource owners' checkpoints moved from `RMOWNR01` to `RMOWNR02`, and version 1 files are still read.

### 3.3 "Changes since" (D142)

A client coming back from being offline asks for every incident that changed after the last log index
it knew:

```rust
let a = client.changes_since(my_id, &next_seq, last_index, &zones).await?;
// a.changes: each incident, the index where it last changed, and the plan taken for it (if any)
// a.upto: the index to ask from next time
```

**How the server answers:**
- **The index.** Each node keeps, for each incident, the index of the last command about it
  (`ChangeIndex`). It builds this from the log as it applies it, so the replicated state machine is
  unchanged.
- **After a snapshot.** Every incident in the snapshot counts as changed at the snapshot's index. An
  answer may therefore include an incident that did not change.
- **Who answers.** Every ready, non-silent node whose applied index is at least `since` answers at
  once. The client takes the first answer.
- **Size.** About 1,000 incidents per answer. `changes_since` continues by itself, and incidents
  changed at the same index are never split between two answers.

**Freshness.** In directory mode the outcomes reach the log in the background, so an answer can lag
by the log's lag (0.5-2 s in D93-D94).

**Why this way.** The other options were:
- a Paxos round per read: costly for data already recorded;
- the whole incident table on each reconnect: it grows with every incident kept;
- a replicated "changed at" field: it changes the snapshot format and the state hash.

### 3.4 Client-side fault injection (D144)

Phase 2 needs offline clients, and one machine hosts many simulated clients. So there are faults at
three levels:

| Level | How | What happens |
|---|---|---|
| One client process | `Client::set_cut(true/false)`, `rm-load --cut-at S --cut-ms MS` | Every frame in both directions is dropped while the connections stay open, as in a partition. No root is needed, so it also works on the lab PCs. On reconnecting, the client subscribes again. |
| One simulated client | `ClientHost::disconnect/reconnect`, `rm-load --offline-at S --offline-ms MS --offline-share F` | The client stops its heartbeats and its answers to claims. The servers expire it, and it comes back with the same key. |
| One machine | `sudo scripts/sim6.sh link NS cut\|loss PCT\|delay MS\|heal [FOR_MS]`; `scripts/ssh-cluster.sh link client\|cloud N ...` | `tc netem` on the machine's link. In the emulation it acts on both directions; on a lab PC on outgoing traffic only, which needs passwordless sudo. The lab PC version has not been run yet. |

### 3.5 Two fixes found while testing (D144)

1. **Each server listed a new subscription twice.** The client queues `Subscribe` and also sends it
   again when its link connects. A repeat with the same `sid` and filter on the same connection now
   changes nothing.
2. **A client that went away kept its subscriptions** until a push to it failed, which was never if
   nothing changed. The server's reply writer now stops when the client's side closes, and the
   250 ms timer ends the subscription. The review found that this fix breaks clients that half-close
   their connection (section 7, problem 1). Since D145 the connection only marks that its read side
   ended, and its answers are still written.

### 3.6 Views

- **`rm-ctl dir subs`:** each server's subscriptions, lists sent, pushes sent and changes-since reads.
- **`rm-ctl dir watch [--zone Z] [--kind K] [--listening Z] [--secs S]`:** subscribes and prints
  each change once.
- **`rm-ctl dir query --listening Z`:** a zone's subscribers, on every copy.
- **`rm-ctl changes --since N [--zone Z,...]`:** what changed in the log after index N.
- **The dashboard:** the panel "Directory: discovery and presence" shows each copy, whether the
  copies agree, and the subscription counters. Directory mode is set in Engine configuration, and
  the resource clients in the client-group form.

## 4. Measurements (D144, `results/p2-dir/campaign1`)

**Setup.** The emulated machines: nodes in `c1`-`c3`, the benchmark in `u1`, so every message crosses
the emulated network. All six machines share one host's CPU and disk. The load average was 1.0-1.4.
Five runs per point; means with 95% intervals.

**Push** (one client changes its row 100 times, 1,000 other clients, all deliveries arrived):

| Subscribers of the zone | p50 ms | p99 ms | Server CPU per change |
|---|---|---|---|
| 10 | 1.18 | 1.48 | 0.55 ms |
| 100 | 1.43 | 1.82 | 0.74 ms |
| 1,000 | 2.94 | 4.93 | 3.8 ms |
| 3,000 | 6.51 | 9.97 | 9.8 ms |

The cost grows linearly, at about 3.3 µs of server CPU per push. Each server pushes exactly once per
subscriber.

**Discovery queries:** about 1 ms (p50) with 1,000 and 5,000 clients.

**Heartbeat and expiry.** 1,000 clients that never stop, so every expiry is a false one. Loss was put
on `u1`'s link for a 30 s window:

| Heartbeat / expiry | 0% | 5% | 15% | 30% | Back after 30% loss |
|---|---|---|---|---|---|
| 500 / 1,500 ms | 0 | 116 | 5,540 | 1,633 | 9.7 s |
| 1,000 / 3,000 ms | 0 | 0 | 2,668 | 1,365 | 16 s |
| 2,000 / 6,000 ms | 0 | 0 | 748 | 1,150 | 22.6 s |

The numbers are false expiries per server.

**Decision: keep 2 s / 6 s.** It has the fewest false expiries at 15% loss. The price is that a client
that leaves without a word is noticed after about 6 s. 1 s / 3 s is the choice if the lab network is
clean.

**What limits these numbers** (from the review):
- **One connection, not 1,000 clients.** The 1,000 clients share one connection per server.
  Expiries come in blocks of about a third of all clients per server, so each count mostly measures
  one TCP connection stalling.
- **5% loss doesn't separate the settings.** 1 s / 3 s and 2 s / 6 s both had zero false expiries,
  so the 15% numbers carry the decision.
- **No trend after 30% loss.** The recovery times overlap too much to say that a slower heartbeat
  recovers more slowly.
- **Shared connections in the push test.** Subscribers shared connections (50 per client), so the
  server cost and latency for real peers, each with its own connection, may differ.
- **Which code was measured.** `log.txt` records commit `449ca36`, which is older than the benchmark
  code it ran.
- **Not the lab PCs.** Nothing has run on the lab PCs yet.

## 5. Tests and checks

**Added tests:**
- **Unit:**
  - `directory::watch::tests`, 16 tests, one of them randomized over 1,000 seeds (with leaves,
    restarts and lost servers since D145);
  - `node::changes::tests`, 8 tests;
  - `node::tests`, 6 tests of the server side of subscriptions and of the change index (D145);
  - `client::tests`, 4 tests (a new connection, a lost server, a push for a dropped subscription, the
    race of `set_cut(false)`);
  - `directory::net::tests`, 2 tests (a cut host, a reconnected client);
  - `directory::tests::a_change_reaches_exactly_the_subscribers_it_matches`;
  - `a_version_1_checkpoint_is_still_read`.
- **End to end, `tests/directory.rs`, 10 tests on three real nodes:**
  - one event per change;
  - finding a zone's subscribers;
  - a list again after a silence;
  - changes since;
  - a client that goes away;
  - a cut client catching up;
  - a disconnected client returning;
  - a client that half-closes;
  - a subscription made during a silence;
  - a subscription dropped while cut.
- **End to end, `tests/directory_roles.rs`, 5 tests:** the API as students 1, 2, 3, 4 and 6 will use
  it (section 6).
- **`tools/mutation_check.py`:** the group `--group p2-directory`, 39 entries, all caught.

**Results on 2026-11-20 (after D145):**
- **Windows:** everything passes except `persistent_owner_restart_preserves_a_grant_even_with_shorter_new_leases`
  (os error 33), which fails the same way on `a4ed442`. Run with `--no-fail-fast`, or cargo stops
  there.
- **Linux:** everything passes. `tests/directory.rs` and `tests/directory_roles.rs` passed 20 times in a
  row.
- **Dashboard:** 17 of 17 on Linux. On Windows 16 of 17; the one failure is the known line-ending
  failure.
- **Phase 1 checks:** latency and failover are unchanged with 300 subscriptions attached; the
  Phase 1 frames and the version 1 checkpoint read across builds (D145).

## 6. How the other students use it

| Student | Uses | Note |
|---|---|---|
| 2 (dissemination) | `Row::subscribed`, `Query::Listening`, `dir_subscribe(Filter { listening: Some(z), .. })` | Forward a zone's updates to the rows in the view, at `row.addr`. |
| 3 (offline) | `changes_since`, `set_cut`, `disconnect/reconnect` | Keep the returned `upto`; ask from it after reconnecting. |
| 4 (claims) | Fault injection to make a disconnected claimant | A cut or disconnected host answers no claims, and returns with its row as it is now (D145). |
| 6 (integration) | `changes_since` for the peer's incident view; the faults in campaigns | `changed_at` can serve as the incident's version: it moves only when the state machine accepts a change, or a `Gc` collects the plan. A server that installed a snapshot reports a higher one for the same content. |

`tests/directory_roles.rs` has one test per role, calling this API as that role will.

## 7. Problems found by the review (2026-11-17), and their fixes (2026-11-20)

The review of 2026-11-17 found these problems before `p2-directory` could be merged into `main`. On
2026-11-20 each one was reproduced by a test that failed on the code before the fix and passes after it,
and then fixed. None of the twelve was wrong. The decisions are in design log D145.

| # | Problem | Where | Found by | Test (failed before the fix) | State |
|---|---|---|---|---|---|
| 1 | A client that half-closes its connection loses its replies (0-9 of 50 answered, against 50 of 50 on `a4ed442`). This affects admin requests in cloud mode too. | `src/net.rs` reply writer | Reproduced | `a_client_that_half_closes_its_connection_still_gets_every_reply` | Fixed |
| 2 | A subscription made while a server is silent never reaches that server. | `src/net.rs` silent switch | Reproduced | `a_subscription_made_while_a_server_is_silent_reaches_it_afterwards` | Fixed |
| 3 | A subscription dropped while the client is cut stays on every server after it reconnects. | `Client::set_cut` | Reproduced | `a_subscription_dropped_while_cut_ends_on_every_server` | Fixed |
| 4 | After one server's expiry and another's leave, a late heartbeat brings a departed client back. | `watch.rs` | Reproduced | `a_leave_is_final_even_after_another_servers_expiry` | Fixed |
| 5 | A row held only by a server that dies stays in the view forever. | `watch.rs`, `client.rs` | Reproduced | `a_row_held_only_by_a_server_that_went_away_leaves_the_view`, `a_row_only_a_lost_server_held_leaves_the_view` | Fixed |
| 6 | One server's expiry hides a row that the other two still hold, until the row changes. | `watch.rs` | Reproduced | `one_servers_expiry_does_not_hide_a_row_the_others_hold` | Fixed |
| 7 | An older version can come back after a newer one moved out of the filter. | `watch.rs` | Reproduced | `an_older_version_does_not_come_back_after_a_newer_one_moved_out` | Fixed |
| 8 | `set_cut(false)` can lose its own re-subscribe in a race with the link writer. | `client.rs` link loop | Reasoned; reproduced: 125 of 300 lost | `reconnecting_after_a_cut_always_subscribes_again` | Fixed |
| 9 | The 10,000-change bound per subscriber does not hold: a stalled subscriber grows the server's memory. | `flush_subs`, `src/net.rs` | Code reading; reproduced: 30,001 messages queued | `a_stalled_subscriber_costs_bounded_memory` | Fixed |
| 10 | `ClientHost::set_cut` still answers claims. | `directory/net.rs` | Reasoned; reproduced | `a_cut_host_answers_no_claims` | Fixed |
| 11 | `reconnect` publishes the row from before its leases ran out. | `ClientHost::reconnect` | Reasoned; reproduced | `a_reconnected_client_publishes_its_row_as_it_is_now` | Fixed |
| 12 | `Gc` can remove a plan while its incident stays, with no new change index. | `node/changes.rs` | Reasoned; reproduced | `a_plan_collected_while_its_incident_stays_is_a_change` | Fixed |

**How the merged view works now (problems 4-7).** A row is in the view while at least one server
holds it. The view records which servers hold each row. A server's expiry, or a list without the row,
or the loss of that server's connection removes only that server's hold. A leave, or a move out of the
filter, is final for that key and every older one. The price, and why this was chosen, are in D145.

**The rules that had no test** now have one each. Each also has a mutation-check entry.

| Rule | Test |
|---|---|
| Lists wait for a settled copy | `a_subscription_is_listed_only_once_the_copy_is_settled` |
| A silent server pushes nothing | `a_silent_server_pushes_nothing_and_lists_again_when_it_returns` |
| `Gc` prunes the index | `a_collected_incident_leaves_the_index` |
| An installed snapshot rebuilds the index | `an_installed_snapshot_rebuilds_the_change_index` |
| The view remembers rows it has not got | `a_leave_for_a_row_the_view_never_got_stops_a_late_copy` |
| A push for a dropped subscription gets `Unsubscribe` | `a_push_for_a_dropped_subscription_is_answered_with_unsubscribe` |
| An overflow gets a full list | `a_subscriber_whose_queue_overflowed_gets_the_full_list` |

**The rest of the review, and what was found on 2026-11-20.**
- **The mutation command.** The p2-directory entries are now one group, run whole with
  `python tools/mutation_check.py --group p2-directory`. It has 39 entries, including the `node.rs` and
  `net.rs` ones, and all of them are caught.
- **Event-loop cost.**
  - Every change visited every subscriber. Subscribers are now indexed by zone.
  - After a silence a server listed every subscription in one turn of its loop. That is about 0.6 s for
    3,000 lists of 5,000 rows. Lists are now paced, at most about 1 ms per turn.
  - `changes_since` scanned and sorted every incident. The index is now also kept in log order.
- **A duplicate record moved `changed_at`.** Up to three servers record each `Started` and `Taken`, and
  each copy moved the incident's index. Now only a command the state machine accepts counts. Without
  this fix `changed_at` could not serve as a version (student 6).
- **The fault scripts.** The heal timer of `sim6.sh link ... FOR_MS` is now cancelled by the next
  `link` command on that machine. This is the likely cause of the unexplained 885 ms heal in D144. The
  same fix is in `ssh-cluster.sh`, but it has not been run.
- **The documentation.** The statements in D140-D144 and `directory-design.md` section 9 that
  contradicted the code or the data are corrected, each marked "Corrected by D145". They include:
  - "only subscribers whose filter matches are visited";
  - "at most 1,000 incidents per answer";
  - "the only setting with no false expiry at 5% loss";
  - "the slower the heartbeat, the longer it took".
- **The campaign log.** `tools/p2_dir_measure.sh` now records the uncommitted changes as well as the
  commit.
- **Found in Phase 1 code, not fixed** (`p2-directory` does not touch it).
  - **The problem.** A node drops a command it cannot get chosen within 40 tries (6 s, `retry_pending`).
    With one server silent and another restarting, a plan's background `Taken` record can be lost for
    good.
  - **Seen where.** On Windows, in `student3_the_reconnect_order_misses_no_change_and_repeats_none`, in
    2 of 3 runs before that test was reordered.
  - **What follows.** `changes_since` then never shows that plan.
  - **Who it matters to.** Students 3 and 6, and the owner of D90.

## 8. What is left for student 5

1. **Merge `p2-directory`** once the fixes of 2026-11-20 are committed.
2. **API proposals, not built (they need the team's agreement).** None of them is needed for the
   merge: the API works as it is, and the other roles can use the workarounds in
   `docs/directory-design.md`, section 9 ("For the other roles"). They are worth deciding early,
   before the others write code around the gaps.
   - **A "view complete" event.** For example `SubEvent::Listed { servers }`, added last, once every
     connected server has listed. Today a caller polls `stats().lists`.
   - **A bounded event channel.** For example `dir_subscribe_bounded(filter, cap)`. When it is full, the
     caller would read `rows()` instead of the missed events.
   - **`changes_since` with its own request IDs.** For example `changes_since_auto(since, zones)`, with
     the IDs taken from the client's own counter, so that a caller cannot reuse one by mistake.
   - **The current index without reading everything.** For example `ChangesSince { limit: 0 }`
     answering only `upto`.
   - **A cut on one server only.** `Client::set_cut_link(i, bool)`.
   - **Collected incidents reported.** A `removed` list in `OpResult::Changes`, and a "full answer"
     flag when `since` is older than what the node can vouch for. Today a client cannot tell a
     collected incident from one that did not change.
3. **The tuning test from the work distribution:** under client-link loss, no online client is expired
   while its heartbeats keep getting through.
4. **Measurements on the lab PCs** (ready to run since 2026-12-02: `scripts/p2-dir-lab.sh all`, the plan in
   `docs/p2-directory-lab-test-plan.md`, D146; the tuning test of item 3 is one of its steps):
   - discovery query latency and presence convergence;
   - push cost with one connection per peer;
   - heartbeat and expiry with independent client connections;
   - the heartbeat tuning run;
   - the option A/B comparison (D94), for the team to decide.
5. **The report** (`docs/report/`, by Dec 2):
   - the discovery and presence design (subscriptions, subscribed zones, "changes since");
   - the consistency model for presence: delayed heartbeats, expired and duplicate registrations,
     server failure, reconstruction, zone moves, and the merged view of D145.
6. **The demo:** peer discovery.
