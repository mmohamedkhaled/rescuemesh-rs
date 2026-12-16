# In-flight requests, a plan that is never taken, and the client's incident view

Report section of role 6 (design log D150, D151). Code: `src/node/direct.rs`, `src/sm.rs`
(`Aborted`), `src/client.rs` (`TakeRefused`), `src/peer/state.rs`.

## 1. The life of a request in directory mode

In directory mode nothing in the request path waits for the shared log (D84-D92). A request is
therefore "in flight" in several places at once, and each server holds its own view of it. The table
follows one request through one server.

| State at a server | What the server holds | What moves it on | Timer |
|---|---|---|---|
| **Bidding** | the incident (from the client's multicast), its bid, the bids received | every candidate's bid, or the window | 20 ms |
| **Decided, another server won** | the round, kept open for late bids | a late bid (D85), a suspicion of the winner (D88), the outcome | work timeout 5 s |
| **Planning** (this server won) | a job, queued or running | the plan is done; a cheaper late bid stops it (D91) | — |
| **Claiming** | a claim round: one claim per resource, to its owner | every grant (with 500 ms of lease left), or a refusal: plan again | claim retries 200 ms × 5 |
| **Plan sent** | the plan, its claims, the client's waiting connections | the client's `Take`, a `NotTaken`, a peer's `AlreadyTaken`, the log's `Taken` | **take timeout 2 s (D150)** |
| **Given up** (presumed abort) | the plan and its claims, until the log accepts the abort | the log: `Aborted` accepted → release; `Taken` first → keep | log delay |
| **Confirmed** | which plan was taken (worker, attempt, plan) | — (retries are answered from it) | retain 60 s |
| **Waiting for the retry** | the abort, in the log | the client's retry with the same request ID: a new attempt | collected after `retain_ms` |

The client decides which plan is taken: the first to arrive (D86). It sends `Take` to all three servers
before it hands the plan to the application, and re-sends it to each server until that server
acknowledges.

## 2. The problem: a client that crashes before `Take` (D92)

The worker holds resources for a plan that only the client can confirm. This is the shape of two-phase
commit. The worker has *prepared*: it holds the claims and has sent its plan. The client is the
coordinator, and its `Take` is the commit. If the coordinator disappears, the participant either waits
for ever or decides alone. Before this work the worker waited. The planning server kept its claim
round for 120 s, so the resources looked busy to its planner. The request stayed open in the log. The
other servers bid it again as overdue every 5 s, with new claims each time, for two minutes.

D143 chose **presumed abort**: without the client's word, the plan is not taken. Its resources are
released, and the request waits for the client to ask again.

## 3. The design as built (D150)

```
client        worker (node 3)                 shared log                owners
  │  plan ◀──────┤ claims held                      │                        │
  ✗ crash        │                                 │                        │
                 │ 2 s, no Take: propose Aborted ──▶│ Aborted(R, 1, 3) chosen │
                 │◀── applied: accepted ───────────┤ (no Taken before it)    │
                 │ release every claim ─────────────────────────────────────▶│ free
  │ retry (same ID) ──────────────────────────────▶ all servers: attempt 2   │
  │◀── new plan (attempt 2) ── Take ──▶ taken, recorded as usual             │
```

**The timeout runs at the worker**, the only server that holds the plan's claims, on its own clock
from the moment the plan was sent. It is 2 s by default (`rm-node --take-timeout-ms`). A live client
sends `Take` within one round trip. Two seconds is twice the default lease, so the abort never cuts
short a plan that a client takes in time. It is also well below the 5 s after which the other servers
would bid the request again, so they hear of the abort from the log first.

**The worker does not release at the timeout.** It proposes `Aborted { request, attempt, worker }` and
keeps its claims until the log has applied it. The state machine accepts whichever of `Taken` and
`Aborted` for one plan comes first, and refuses the other. This is the only place where the log
decides anything for a request, and it is on the rare path. In the normal path, nobody waits for it.

**A `Take` that comes late** meets one of three cases:
- **The abort is already applied** at that server: `TakeRefused`. Nothing is confirmed or recorded.
- **The abort is pending** at the worker: the worker proposes `Taken` itself and answers the `Take`
  only after the log has decided. If `Taken` came first, the claims are still held and stay. If
  `Aborted` came first, they are released and the `Take` is refused.
- **The server has not heard of the abort** and acknowledges: it undoes its confirmation when the abort
  is applied, and refuses on the client's connection.

**After an abort** the request is not open and nobody bids it again. The client's retry, with the same
request ID, starts the attempt above every attempt that was given up. Each server reads that attempt
from its own log. The abort is a command about the request, so `changes_since` lists the incident
again at the abort's index, with no plan (D145).

**The client** counts a refusal once, stops re-sending that `Take`, and hands the refusal to the
application (`Client::take_refusals`). The application asks again.

## 4. Why it is safe, and why it ends

**Safety: a resource is never counted on by two plans because of an abort.** A given-up plan's claims
are released only after its `Aborted` is accepted. From then on, its `Taken` is refused by every
replica (`Stale`), so the log never records the plan as taken. No server confirms it, and any server
that had confirmed it undoes that. A `Take` that wins the race in the log finds the claims still held,
because they had not been released. The owners' own rules are unchanged: one holder per item, no
takeover by a later attempt (D89, D93), and leases that run out on their own.

**Liveness: a plan that is never taken frees its resources within the timeout plus one lease.** The
abort is proposed at the timeout. Its release follows the log's delay, a few milliseconds on loopback
and up to about a second under heavy load (D94). If the release is lost, the owner's lease ends by
itself within one lease of the grant. The end-to-end test uses 5 s leases and a 1 s timeout, and every
item is released by the abort in about 1.5 s, well before its lease would have run out.

**What it costs.** A crashed client's request stays open for the timeout plus the log's delay. A
client whose `Take` is more than about 2 s late loses its plan and asks again. Each plan given up adds
one log record.

**What it does not cover.** The application receives the plan before its `Take` is acknowledged (D86),
so a refusal arrives after the application already has the plan. The client's incident view (below)
shows such a plan as speculative until the log records it, and drops it on the refusal. With
`--record off` there is no log to decide the race: the worker releases at the timeout, and another
server may still confirm a late `Take`.

## 5. The client's incident view (D151)

A peer learns about incidents from three sources:
- **the cloud:** the plan for its own request, sent straight to it, and `changes_since` after it was
  offline;
- **other peers:** summaries and acknowledgements;
- **the pending store:** updates held for it while it was away.

These arrive in any order and in any number of copies. Some describe the same incident at different
moments. `IncidentView` merges them so that the result is the same whatever the order and source:

| Rule | Example |
|---|---|
| A higher version wins; an equal one is a duplicate | `changed_at` 9 replaces 5; a second copy of 9 changes nothing |
| Speculative entries are labelled | a plan straight from the worker (version 0) is shown, marked speculative |
| …and shown over a confirmed version with no plan | the log recorded `Started` (v6) before `Taken`: the plan stays visible |
| …until a confirmed version carries a plan | `Taken` (v8) arrives: the confirmed plan is shown, not speculative |
| A refused plan is never shown | `TakeRefused`: the plan disappears, and a peer repeating it is ignored |
| Acknowledgements are kept per peer | the highest version each peer acknowledged, also before the incident |
| Expired incidents are dropped | past `created_ms + ttl_ms`, and a late copy does not bring one back |

**Why order does not matter.** An entry's state is a set of candidates combined only by union and
maximum: the newest confirmed version, the speculative plans by `(attempt, worker)`, the refused plans,
and the acknowledgements. Union and maximum are commutative, associative and idempotent, so any order
and any number of copies give the same state. What the view *shows* is a function of that state, not
of the arrival order. (This is the structure of a state-based CRDT; here it is used inside one peer,
not to replicate the view.)

**What dissemination gets from it.** `apply` says whether an update was news (`New`, `Newer`) or not
(`Duplicate`, `Older`, `Expired`, `Refused`), so forwarding can stop at the first peer that already knew.
`summaries` gives what to tell a peer: the confirmed version, plus any speculative plan as a version-0
change of its own, so that it never looks confirmed.

**Its limit.** A speculative plan that was given up, which a peer heard of only from another peer, is
shown until a confirmed plan arrives or the incident expires. A confirmed version with no plan does not
say which plan was given up, and changing that would mean changing the contract type (`IncidentChange`)
that every role uses.

## 6. How it was checked

| Rule | Test |
|---|---|
| The first of `Taken`/`Aborted` in the log wins | `sm::tests::of_a_take_and_an_abort_of_one_plan_the_first_in_the_log_wins` |
| An abort names one plan | `an_abort_refuses_only_the_plan_it_names` |
| Replicas agree; a repeated command changes nothing (with `Aborted`) | the two randomized state-machine tests |
| Claims released only once the abort is accepted | `node::direct::tests::a_plan_never_taken_is_given_up_and_released_once_the_log_accepts_it` |
| A `Take` racing the abort is decided by the log | `a_take_that_races_the_abort_is_decided_by_the_log` (both orders) |
| A late `Take` is refused and confirms nothing | `a_take_after_the_abort_is_refused_and_confirms_nothing`; end to end `a_take_after_the_abort_is_refused_by_every_server_and_never_recorded` |
| An early confirmation is undone | `an_early_confirmation_is_undone_when_the_abort_is_applied` |
| No re-bid; the retry starts the next attempt | `a_given_up_request_waits_for_the_retry_which_starts_the_next_attempt` |
| Freed within the timeout plus one lease | end to end `a_plan_never_taken_frees_its_resources_within_the_timeout_plus_one_lease` |
| The view is the same in any order, from any source | `peer::state::tests::the_view_is_the_same_whatever_the_order_and_source` (1,000 seeds × 4 orders) |

Each rule also has a mutation-check entry (`python tools/mutation_check.py --group p2-integration`): the
rule is broken on purpose and its test must fail (D157). The measurements, including the time a crashed
client waits for a new plan under load, are in `docs/p2-measurements.md`.
