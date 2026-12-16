# Offline operation (Phase 2, role 3)

Two report sections, and this role's part of the test plan. Design log D120-D126; the code is
`src/peer/pending.rs` and `src/peer/offline.rs`; the team reference is `docs/offline-design.md`.

## 1. The offline policy and retention rules

A client can lose its connection at any time. RescueMesh then does three things.

1. **Other peers may keep updates for it.** A peer that cannot deliver an incident summary or an
   acknowledgement to a subscriber may keep it in a bounded *pending store* and hand it over when that
   subscriber returns.
2. **The offline client keeps a local log.** It logs the few actions it may take while offline, and
   every update it receives, on its own disk, before it shows them.
3. **It reconciles in a fixed order when it returns.**

### Held updates

A holder keeps, for each recipient, at most one update per key. A key is an incident's summary, or
one peer's acknowledgement of an incident. Every update has a version: the index in the cloud's
shared log where its incident last changed. So a peer's copy and the cloud's copy can be compared
directly.

| Rule | Value | Why |
|---|---|---|
| A newer version replaces the held one | superseded | only the latest state of an incident matters |
| An equal or older version is refused | duplicate / stale | duplicates are expected under retries |
| An update whose incident's TTL has ended | refused or dropped; never handed out | it is obsolete |
| Per recipient | 256 updates, 64 KiB | two minutes of a zone at over two incidents a second; 256 updates of up to 209 bytes (a summary with its plan) |
| In all | 4 MiB | bounds a holder that keeps updates for many peers |
| Age | 2 minutes | after twenty directory expiries, one read from the cloud serves the client better |
| When a limit is passed | lowest priority first (summary: its severity 1-5; acknowledgement: 0), then oldest | an emergency summary outlives a routine acknowledgement |

Handing over takes two steps. The returning client *collects* the held updates; the holder keeps
them until the client *acknowledges* that they are on its disk. A lost answer is therefore only
collected again, and the client drops the duplicate by its version. Each hand-over carries the
holder's epoch, so an acknowledgement meant for a holder that has since restarted cannot remove
anything from its new store. Every update a holder keeps ends in exactly one of: delivered,
superseded, TTL ended, aged, evicted, or still held. The counters are exported and checked by the
tests.

The store is **best effort by design**. A holder keeps it in memory, and an unreachable holder is
given up after 3 s. This is safe because the cloud is the backstop: anything the cloud knows comes
back through `changes_since`, whatever the holders dropped. Only updates that never reached the
cloud can be lost.

### The local log

The offline client's log is an append-only file of checksummed records. Each write is synced to disk
before the client's visible state changes, so **nothing is shown that is not on disk**. If a sync
fails, the log refuses every further write until the client restarts, because after a failed sync
nobody knows what reached the disk. A record torn by a crash is cut off when the log is reopened. The
log compacts itself once it is mostly settled records. A lock file keeps a second process out.

### Reconnection

The client reconnects in five steps, always in this order:

| Step | What | Timeout and retry |
|---|---|---|
| 1 | Register with the directory again | asked again every 500 ms until registered |
| 2 | Collect held updates from every holder, in parallel | a holder silent for 3 s is given up; a late answer still counts |
| 3 | `changes_since` from the log index saved before going offline; save the new index | asked again every 500 ms until answered |
| 4 | Send the logged reports (to the cloud) and acknowledgements (to the zone's peers) | resent every 500 ms; unsettled after 15 s, they stay logged |
| 5 | Hand logged claims to reconciliation | once per reconnection |

Steps 2 and 3 put everything the client missed on disk *before* its own speculative actions go out.
A claim is therefore judged against the newest state the client can know, and an acknowledgement
names a version the client really has. A client that crashes during reconnection reads its log back
and starts again from step 1. Nothing it showed is lost, and nothing is shown twice.

### Measured (one machine; the lab PCs remain)

Twenty peers go offline together while the cloud gets ten incidents a second in their zones. Five
runs per point:

| Time offline | Reconciliation, median | Mean of run means (95% CI) | Held per peer | Dropped as obsolete (TTL) | Updates missed |
|---|---|---|---|---|---|
| 1 s | 128 ms | 130 ms (±31) | 1 | 0 | 0 |
| 5 s | 134 ms | 136 ms (±15) | 11 | 85 | 0 |
| 10 s | 158 ms | 510 ms (±1,026) | 42 | 135 | 0 |
| 20 s | 186 ms | 185 ms (±55) | 95 | 280 | 0 |
| 40 s | 216 ms | 347 ms (±346) | 192 | 490 | 0 |

- **Growth.** The median grows slowly with time offline. The work of a reconnection is bounded by the
  retention limits, not by the time away.
- **Wide intervals.** The wide intervals at 10 s and 40 s come from single runs. In those runs every
  peer stalled about a second at the same moment, which points to the shared machine and disk, not to
  the policy.
- **Correctness.** No update was missed in 500 reconnections, and no obsolete update was delivered.

The raw data is in `docs/offline-measurements/`.

## 2. The consistency model for offline changes

**What an offline client may do.** Only actions that are either idempotent or explicitly reconciled
later:

| Offline action | How it is made safe | Settled as |
|---|---|---|
| Report an incident | It gets its request ID when it is logged. Sending it again, even after a crash, is the same request, and the cloud keeps one incident | `Confirmed` when the cloud answers |
| Acknowledge an incident, at the version it saw | Keyed by (incident, peer); a newer acknowledgement replaces an older one | `Delivered` to the zone's peers |
| Claim a resource, carrying the owner's row version it saw | Not decided by the client: handed to reconciliation (role 4), which grants it, refuses it, or makes the item visibly `Reconciling` | the reconciliation outcome |

**What it may not do.** An offline client never changes what another party owns. It cannot change
someone else's incident, grant a resource, or settle a conflict. This keeps the model easy to state:
every offline action is either harmless to repeat or explicitly decided later by the party that owns
the item.

**Labels.** Every offline action is *speculative* until it is settled, and the client lists it as
such. A summary that only peers know about (version 0, not yet confirmed by the cloud) is labelled
speculative as well, and any confirmed version replaces it. An action whose incident's TTL ends
before it could be sent is settled as `Obsolete` and is not sent.

**Ordering.** Versions are shared-log indexes, so updates from three sources (holders, the cloud, and
peers while online) merge with one rule: the higher version wins and an equal one is a duplicate.
This is a last-writer-wins register per key. It is not a vector clock, because only the cloud orders
incident changes and peers only copy them. The one case without a cloud order, two parties claiming
the same item while partitioned, is exactly the case handed to reconciliation.

**What it guarantees after a reconnection:**
- **Cloud incidents.** For every incident in the client's zones that changed up to the log index the
  client read, the client holds a version at least as new as the cloud's.
- **Held updates.** The client holds every update that a reachable holder still kept, unless it
  became obsolete.
- **The disk.** Everything the client shows is on its disk; everything it showed before a crash is
  still there after it.
- **Its own actions.** Each of its offline reports is in the cloud exactly once, or was obsolete.

**What it does not guarantee:**
- **Lost peer-only updates.** A peer-only update is lost if its holder dropped it (a limit, its age,
  a restart) or if only an unreachable holder kept it.
- **The newest second.** `changes_since` is complete up to the index of the first server that
  answers. In directory mode the log can trail the servers by a second or two, so the last second's
  changes may arrive with the next read instead.

## 3. Test plan (this role)

| Test | Kind | What it checks |
|---|---|---|
| `peer::pending::tests` (9) | unit and randomized | versions, TTL, age, limits and eviction order, two-step hand-over, epoch, counters always add up |
| `peer::offline::tests` (14) | unit | restart, torn tail at every byte, failed sync (nothing shown), compaction, request-ID counter, file lock, the five steps in order, holder timeout, obsolete actions, stale answers, crash during reconnection |
| `after_reconnecting_under_loss_and_crashes_...` | randomized, 150 seeds | the role's rule under up to 30% loss, 15% duplicates, 400 ms delay and three client crashes |
| `tests/offline.rs` (2) | three real nodes | the demo scenario end to end; an unreachable holder, a silent server, a crash after the report reached the cloud |
| `tools/mutation_check.py --group p2-offline` (22) | mutation | each rule broken on purpose; a test must fail |
| Cross-test of role 4's reconciliation rules | adversarial | **not yet written**: role 4's code is not on any branch (2026-11-27) |
