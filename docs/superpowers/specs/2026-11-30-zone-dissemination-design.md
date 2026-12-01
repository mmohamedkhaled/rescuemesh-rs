# Zone dissemination (Phase 2, student 2): design

Date: 2026-11-30. Branch: `p2-gossip`, from `p2-integration`. Design log block: D110-D119.
Due with Phase 2 on Saturday 5 December 2026, 8 PM.

## 1. What this is for

When an incident happens in a zone, every peer that listens to that zone must hear about it directly
from other peers, not through the servers. A peer listens to a zone when the zone is in the
`subscribed` list of its directory row (student 5, D140-D141).

The project text (Phase 2, "P2P Operation and Offline Support") asks for:
- peers that subscribe to incident updates for one or more zones;
- incident summaries and acknowledgements, spread "without creating uncontrolled broadcast storms";
- "duplicate suppression and a bounded forwarding policy";
- measurements of "P2P delivery latency, duplicate-message rate, and forwarding overhead".

The role (docs/phase2-work-distribution.md, student 2) adds the rule to test:
**the number of messages per delivered summary stays bounded, and every reachable subscriber gets
the summary**, tested with a storm of 1,000 peers on `SimLinks`.

This replaces the one-hop stand-in in `src/peer/workload.rs` (`tell_zone`, D152), which sends to at
most `fanout` listeners and never forwards. The demo script skips scenario 2 until this exists.

## 2. Goals, non-goals, anti-goals

Goals:
1. Every reachable listener of the zone receives each summary (definition of "reachable" in 6.4).
2. The messages spent per delivered summary have a fixed upper bound that does not grow with the
   zone's size beyond a constant (section 6.5).
3. A copy of a message already received is counted as a duplicate and never forwarded again.
4. A newer version of an incident's summary replaces an older one; an older one arriving late is
   not forwarded.
5. Fanout and hop limit are real settings, swept in the measurement.
6. The core runs unchanged on `SimLinks` (tests) and `TcpLinks` (the lab).

Non-goals:
- Choosing who listens: that is student 5's subscription (`Filter { listening: Some(z) }`).
- Holding updates for offline peers: student 3's pending store. This core hands it the envelopes the
  link gave up on.
- Deciding what an incident's state is: student 6's `IncidentView` decides; this core only carries.
- Claims and conflicts: student 4.

Anti-goals (failures even if the code "works"):
- A broadcast storm: message count that grows with the square of the zone, or with time.
- A listener silently missing a summary while it was reachable the whole time.
- Any change to the shared `Envelope` type or to the order of existing `Body` variants (student 1
  owns them; bincode's format depends on variant order).

## 3. Constraints (from the code as it is)

| Constraint | Where | Consequence here |
|---|---|---|
| A core does no I/O: it takes what arrived and the time, and returns `Vec<Outgoing>` | `src/peer/mod.rs` | `GossipCore` has the same shape |
| One `MsgIds` per peer, lent to cores as `&mut MsgIds` | `msg.rs`, `MsgIds` | The core never makes IDs itself |
| A message keeps its `MsgId` when forwarded | `msg.rs`, `MsgId` doc | Forwarders copy `id`, set `from`, `to`, `hops + 1` |
| A sender never sends the same `id` to the same peer twice on purpose; the link treats a second copy as a resend | `msg.rs` module doc | A repair to a peer that was already sent this `id` uses a **new** `MsgId` (see rule 6) |
| `Received` at most once per `(from, to, id)`; the same `id` from two senders arrives twice | `PeerLink` promise 1 | The seen set, keyed by `id`, catches the second |
| `GaveUp` is not "not delivered" | promise 4 | Passing a part on after `GaveUp` can make a duplicate; the seen set absorbs it |
| `Envelope::check` refuses `hops > MAX_HOPS` (32) | `msg.rs` | Our hop limit is far below 32 |
| A P2P frame is at most `MAX_P2P_FRAME` (64 KiB) | `msg.rs` | The part list inside a message is capped (rule 1) |
| New `Body` variants go after the existing two | `msg.rs` | `Body::Disseminate` is added last |
| Each listener's address is `Row::addr` | directory | A part carries `(PeerId, addr)` pairs |

## 4. Approaches considered

| | A. Random gossip (push) | B. Split list with acknowledgements (chosen) |
|---|---|---|
| How it spreads | Each peer that gets a new summary forwards it to F random listeners from its own view, until the hop limit | The origin splits the zone's listener list into F parts and sends each part to one member of it, who splits its part again |
| Messages per listener | Several (duplicates by design) | About 2: one summary, one acknowledgement, plus repairs only for misses |
| Every reachable listener gets it | With high probability only; a randomized test over many seeds will find a miss | Yes: the tree reaches everyone the link can reach, and the acknowledgement repair covers a forwarder that crashed |
| Needs every peer's view to agree | No | No: the list travels inside the message |
| Fanout and hop limit | Change reach and duplicates | Change the tree's width and depth (delivery time) |

Chosen: **B**, by the user on 2026-11-30, because it is the only one that meets the role's test rule
("every reachable subscriber gets the summary") with a fixed message bound. **A is also built, as a
mode of the same core, only for the measurement comparison**, so the report can show the duplicate
rate and message count that B avoids. A is not used by the demo or the workload by default.

Rejected without building: plain flooding (every peer to every listener: n² messages, the storm the
project forbids); origin sends to every listener directly (correct and n messages, but the hop limit
and fanout mean nothing, and the origin's link does all the work; this is the D152 stand-in with an
unlimited fanout).

## 5. The message

A new body variant, added after `IncidentAck`:

```rust
Body::Disseminate(Dissem)

pub struct Dissem {
    /// The summary itself (the same type as Body::Summary).
    pub summary: IncidentChange,
    /// The peer that started this dissemination, and where it listens, so listeners can acknowledge.
    pub origin: PeerId,
    pub origin_addr: String,
    /// The listeners this receiver is responsible for, after itself: it forwards to them.
    /// Empty for a repair or a leaf.
    pub part: Vec<(PeerId, String)>,
}
```

`IncidentAck` (already in the contract) is the acknowledgement: `{ incident, by, version }`, sent in
its own envelope with a fresh `MsgId`, from each listener to `origin`.

## 6. The rules

### 6.1 The origin (a peer that publishes a summary for zone Z)

1. **Split.** Take the listeners of Z from the peer's subscription view, without itself. Sort them
   by `(mix(incident id, listener id), listener id)`, so different incidents use different trees and
   the work spreads. Cut the list into F parts of near-equal size. If one part would make the frame
   larger than a safe share of `MAX_P2P_FRAME`, use more parts. Send each part's first member a
   `Disseminate` with `hops = 0` and the rest of that part in `part`. All these envelopes share one
   fresh `MsgId`.
2. **Wait for acknowledgements.** Remember the set of listeners it expects for this
   `(incident, version)`. Each `IncidentAck` with this incident and a version at least this one
   removes its sender from the set.
3. **Repair.** After `ack_timeout_ms` (proposed 2,000 ms), send every listener still in the set a
   `Disseminate` directly, with an empty `part`, under one new `MsgId` (rule: never resend the same
   `id` to the same peer). Do this once. A listener that still does not acknowledge is recorded as
   unreached. Its envelope's `GaveUp` goes to the pending store (student 3), as the stand-in does
   today.

### 6.2 A receiver of `Disseminate` with id M

4. **Seen set.** If M was seen before, count a duplicate and stop. Otherwise record M.
5. **Version.** Hand the summary to the incident view (`IncidentView::apply`, student 6). If the view
   already holds a newer version of this incident, count it as obsolete and do not forward. Otherwise:
6. **Acknowledge** the origin with an `IncidentAck` (fresh `MsgId`).
7. **Forward.** If `part` is not empty:
   - if `hops + 1 < hop_limit`, split `part` into F parts and send each part's first member the
     message, with the same id M, `hops + 1`, and the rest of that part;
   - if `hops + 1 == hop_limit`, send every member of `part` directly, with an empty `part`.
   So the hop limit bounds the depth but never leaves a listener out.

### 6.3 When the link gives up on a forward

8. If the link reports `GaveUp` for a `Disseminate` this peer sent to member X of a part, pass X's
   job to the next member of X's part: send it the message with the same id M and the rest of the
   part after it. That member has not been sent M by this peer, so the "never resend the same id to
   the same peer" rule holds. If the part has no other member, hand the envelope to the pending
   store.

### 6.4 What "reachable" means (the test's definition)

A listener is reachable for a summary if it is online and its links to the origin and to its
forwarders deliver within the link's retry window, from the time the summary is published until
`ack_timeout_ms` plus one link give-up period. Listeners that are offline for that whole window are
student 3's job (held updates), not a failure here.

### 6.5 The bound

For a zone with n listeners and no loss: n summaries plus n acknowledgements, so 2 messages per
delivered summary. With loss, add the link's own resends (student 1), the passes after `GaveUp`,
and at most one repair per listener: at most 3 envelopes per listener from this core, plus link
resends. The test asserts **envelopes sent by this core ≤ 3n + c** per summary (c a small constant
for the parts' heads), and reports the measured value.

### 6.6 Seen set limits

The seen set is bounded in both size and age, as the role requires: entries older than
`seen_ttl_ms` (proposed 60,000 ms, the same as `retain_ms`) are dropped, and above `seen_max`
(proposed 100,000) the oldest are dropped first. Dropped counts are reported. A message whose ID
fell out of the set and arrives again is caught by the incident view's version check (rule 5).

## 7. Worked example

Zone 5 has 9 listeners. F = 3, hop limit 3. Peer 4 crashes after receiving.

1. The origin sorts the listeners for this incident: 1 2 3 | 4 5 6 | 7 8 9. It sends M with
   `hops 0` to 1 (part 2,3), to 4 (part 5,6) and to 7 (part 8,9).
2. 1 and 7 each apply the summary, acknowledge, and send M with `hops 1` to their two part members.
3. 4 receives M, then crashes before acknowledging or forwarding. 5 and 6 get nothing.
4. The origin has acknowledgements from 1, 2, 3, 7, 8, 9.
5. After `ack_timeout_ms` (7 s, section 15) it sends 4, 5 and 6 a new message M' with an empty part.
   5 and 6 apply it and acknowledge; 4 stays silent and is counted as unreached.
6. Total: 10 summaries (3 first sends, 4 forwards, 3 repairs) and 8 acknowledgements = 18 envelopes
   for 9 listeners. (Corrected 2026-12-01 to match the test
   `a_forwarder_that_crashes_after_receiving_is_repaired_from_the_origin`; the first version counted
   the repairs twice.)

If instead the link had given up on 4 before it received anything, the origin would have sent M to 5
with part (6) at once (rule 8), with no wait for the repair.

## 8. The core and its interface

`src/peer/gossip.rs`, owned by student 2. A plain state machine, like `pending` and `state`:

```rust
pub struct GossipConfig { fanout, hop_limit, ack_timeout_ms, seen_ttl_ms, seen_max, mode: Mode }
pub enum Mode { SplitList /* B, default */, RandomPush /* A, comparison */ }

impl GossipCore {
    pub fn new(me: PeerId, my_addr: String, cfg: GossipConfig) -> Self;
    /// Start disseminating a summary to the zone's listeners (from the caller's subscription view).
    pub fn publish(&mut self, summary: IncidentChange, listeners: &[(PeerId, String)],
                   ids: &mut MsgIds, now_ms: u64) -> Vec<Outgoing>;
    /// An envelope the link delivered. Returns what to send, and the summary to hand to the view.
    pub fn on_received(&mut self, env: &Envelope, view: &mut IncidentView,
                       ids: &mut MsgIds, now_ms: u64) -> Vec<Outgoing>;
    /// The link gave up on an envelope this peer sent. Returns a pass to the next member, or
    /// gives the envelope back for the pending store.
    pub fn on_gave_up(&mut self, env: Envelope, now_ms: u64) -> GaveUpResult;
    /// Repairs that are due.
    pub fn tick(&mut self, ids: &mut MsgIds, now_ms: u64) -> Vec<Outgoing>;
    pub fn stats(&self) -> GossipStats;
}
```

Whether the core calls `IncidentView::apply` itself or returns the summary for the caller to apply
is left to the builder; what matters is that rule 5's "newer version known" check uses the view.

In mode A (`RandomPush`), `publish` sends to F random listeners, and a receiver of a new message
forwards to F random listeners from **its own** listener list (passed by the caller), with
`hops + 1`, until the hop limit. No parts, no acknowledgements, no repair. Same seen set.

`GossipStats`: published, delivered (first copies), duplicates, obsolete, forwarded, acks sent and
received, repairs, passes after `GaveUp`, handed to pending, unreached, seen-set drops; plus
per-summary delivery latency from `created_ms` (measurement only).

## 9. Integration

- **Workload** (`src/peer/workload.rs`, student 6's file): `tell_zone` and its one-hop sends are
  replaced by `GossipCore::publish`; received envelopes go through `on_received`; `GaveUp` goes
  through `on_gave_up` first and then to the existing hold path. A `--gossip split|random` flag (or a
  workload config field) selects the mode for the sweep. Agree the edit with student 6 before
  merging, since it is their file.
- **Listener lists**: in the workload, its existing `listeners` map per zone; in a real peer, the rows
  of a `Filter { listening: Some(z) }` subscription view.
- **Demo**: scenario 2 of `scripts/demo-phase2.sh` (zone dissemination without a broadcast storm).
- **Dashboard**: the P2P panel shows, per run, delivered, duplicates, forwarded, repairs and
  messages per delivered summary.

## 10. Tests and evidence

1. Unit tests on `SimLinks`: the worked example; a duplicate from two senders is counted and not
   forwarded; an older version is not forwarded; the hop limit sends a part directly; `GaveUp`
   passes to the next member; the repair reaches a crashed forwarder's part; the seen set's size and
   age limits.
2. **The storm test**: 1,000 peers in one zone on `SimLinks`, many seeds, with loss, delay,
   duplication, and some forwarders crashing. Assert: every reachable listener got the summary, and
   envelopes sent by the core ≤ 3n + c. Also run mode A for the same seeds and record its numbers.
3. A randomized test with loss, delay and restarts checking the role's invariant (as the role asks).
4. One end-to-end test over `TcpLinks` with three real servers for the listener lists.
5. Mutation-check entries for each rule (remove the seen-set check, the hop-limit direct send, the
   repair, the `GaveUp` pass, the version check), each caught by a test.
6. Cross-test of student 3's pending store (one adversarial test), and review of their PR.

## 11. Measurement

The sweep, on the lab PCs with student 6's campaign tooling, for both modes:
fanout F in {2, 3, 4, 8} × hop limit in {2, 3, 4, 6}, zone sizes 100 and 1,000, with and without 5%
loss. For each point: delivery ratio, duplicate rate, envelopes per delivered summary, and delivery
latency (p50, p95, p99). Expected shape: B has delivery ratio 1 and about 2 envelopes per summary at
every point, with latency set by depth; A trades duplicates for reach as F and the hop limit change.

## 12. Report

1. Bounded dissemination and the sweep (new).
2. The load-balancing and election rationale, updated to direct bidding: Phase 1 report Section 4
   already describes direct bidding, so this is a refresh, not a rewrite.

## 13. Left to the builder

- Exact defaults for `ack_timeout_ms`, `seen_ttl_ms`, `seen_max`, and the frame-size share for a part.
- Whether `on_received` applies the summary to the view itself or returns it.
- The order of work, file layout inside `gossip.rs`, and test names.
- Design-log entry numbering within D110-D119.

## 14. Known limits (to state in the report)

- If the origin crashes before its repair timer, listeners under a crashed forwarder are not repaired
  by this core; they get the incident later from the cloud (`changes_since`) or a held update.
- Acknowledgements all go to the origin: n incoming messages for a zone of n listeners.
- A zone larger than what fits in parts within `MAX_P2P_FRAME` needs more first-level parts, so the
  origin's own fanout grows for very large zones.
- No authentication: a peer can send a summary for any zone.

## 15. Decisions after the review (2026-12-01)

A reviewer read this document as a builder would and found six open points and three contradictions
with the code. Each was settled as follows; these override the sections above where they differ.

| # | Question | Decision |
|---|---|---|
| 1 | Who starts a dissemination? | **Only the incident's reporter** (`spec.reporter`), when its own report (`Source::Local`) or the cloud's plan for its own request (`Source::Cloud`) is news to its view. A peer that learns from the cloud after being offline (`changes_since`), from a held update or from another peer does not start one. So there is one tree per `(incident, version)`, and the bound holds. |
| 2 | What does a receiver do for each `Applied` result? | Forwarding is a duty, not a reaction to news: on the **first copy of an id** a receiver always forwards its `part` and always acknowledges, whatever its view says (`Duplicate`, `Older`, `Expired`, `Refused` included). Its view decides only what it shows. A head that already had the version therefore never starves its part. |
| 3 | One dissemination per change or per incident; what do acks match? | One per `IncidentChange` (one `MsgId` each). An acknowledgement carries the `changed_at` it acknowledges; the origin clears a listener from the wait for `(incident, v)` on any acknowledgement with version ≥ v. A listener that already holds a newer version clears it too, which is correct. |
| 4 | What does the bound count? | Every envelope this core asks the link to send for one dissemination: first sends, forwards, passes after `GaveUp`, repairs and acknowledgements (repair acknowledgements included). The link's own resends are not counted (they are student 1's, and bounded by the link). Asserted: **total ≤ 4n + F**, where n is the number of listeners; measured and reported, about 2n with no loss. |
| 5 | A held `Disseminate` | Never held as is. Before an envelope goes to the pending store its `part` is dropped and it becomes a plain `Body::Summary` with the same id, so a returning peer does not forward to a part long after the fact. |
| 6 | Where do acks go? | To the origin, which is the reporter (decision 1): the same peer the existing code acknowledges to, so the view's acknowledgement tracking is unchanged. |
| T | Timers: `ack_timeout_ms` vs the link's give-up (6,000 ms by default) | `ack_timeout_ms` defaults to **7,000 ms**, longer than the link's give-up, so passes after `GaveUp` (rule 8) happen first and the repair only catches what they could not (a forwarder that crashed after receiving). Tests and the sweep may shorten both together. |
| B | Every `match` on `Body` | Adding the variant needs one arm in `state.rs` (`apply_body`: a `Disseminate` is applied like a `Summary`) and in `workload.rs` (`held_key`, `newer_or_same`, `on_received`). These are student 6's files; the edits are the smallest possible and are listed in the PR. |
| M | Mode A's listener list | `on_received` takes the receiver's own listener list for the zone as an argument; mode B ignores it. |
