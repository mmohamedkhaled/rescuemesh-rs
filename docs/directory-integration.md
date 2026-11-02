# How the directory is connected to the servers and clients

The directory and the claims were first built as plain state machines in `src/directory/` (no I/O),
in new files only, while the shared log was being written on another branch. Once that branch was
on `origin`, the branch `pubsub-middleware` was moved onto it (its commit `364d751`) and connected.
This file lists every place that changed. The design is in `docs/directory-design.md`; the
decisions are in the design log, D77-D83.

Before connecting, these parts of the shared-log branch were checked, because the design relies on
them. None had changed from `main`: the silent switch in `net.rs`, the planner input (`job_input`,
`planner.rs`), the `Complete` command, its check in `sm.rs` and the node's handling of its outcome,
and the client middleware.

## 1. What `Complete` carries and checks in directory mode

Approved by the user on 2026-10-31 (design log D82):

1. `Complete` is unchanged, and so is the cloud mode, which stays the default. `OfferResource` stays.
2. A new command, `CompleteClaimed { request, attempt, plan, claimed }`. `claimed[i]` is the owner
   and item number of `plan.items[i]`.
3. The log checks the request (known, not completed, attempt current) and its input (one `claimed`
   entry per plan item, none twice). No resource is checked, and no lease is kept.
4. The worker proposes only after every claim is granted, and only with at least
   `--claim-margin-ms` (500 ms) of the leases left. It is a setting so that it can be set from
   measurements on the machines of the final tests.
5. Counters for late acceptances and for plans given back for lack of time show whether the value
   fits.

## 2. What changed, by file

| File | Change |
|---|---|
| `src/types.rs` | `CmdKind::CompleteClaimed`; `Frame::Claim`, `ClientMsg::Dir`, `NodeReply::Dir`, `PeerMsg::Dir` (all new variants last, so older encodings still read); `NetCounters::dir_in`, `dir_out`, `claim`; `ClaimCounters`; `NodeStatus::dir_rows`, `dir_hash`, `dir_settled`, `dir`, `resource_source`, `claims` |
| `src/sm.rs` | `complete_claimed`, next to the unchanged `complete` |
| `src/net.rs` | `ClientMsg::Dir` is dropped while silent, like client requests (D22); new message classes `DirIn`, `DirOut`, `Claim`; claim frames are not accepted on a server's listener |
| `src/node.rs` | `ResourceSource` and the config fields `resources`, `dir_heartbeat_ms`, `dir_expiry_ms`, `claim_margin_ms`; the node holds a `Directory` (updates applied, queries answered when settled, expiry every 250 ms, duplicate registrations and invalid rows in the event log); a returning node asks both peers for their tables (`end_silence`); in directory mode `can_serve` also needs a settled copy, `job_input` builds the view from the directory, `on_job_done` claims instead of submitting; `settle_claims` on every applied `Complete`, `CompleteClaimed`, `Reassign` and snapshot; claim answers are urgent in `route`; status fields |
| `src/directory/net.rs` (new) | `ClaimNet` (a server's links to resource listeners), `ClientHost` (one listener and heartbeat loop for many simulated clients), `DirectClaim` (a user client claiming directly) |
| `src/client.rs` | `dir_send` (a row to every peer), `dir_query` (every peer, first answer), `dir_query_at` (one node's copy) |
| `src/bin/rm-node.rs` | `--resources cloud\|directory` (default `cloud`), `--dir-heartbeat-ms`, `--dir-expiry-ms`, `--claim-margin-ms` |
| `src/bin/rm-ctl.rs` | `dir status`, `dir query [--zone] [--kind] [--node]`, `dir check` |
| `src/bin/rm-load.rs` | `--resource-clients N` (with `--claims-listen`, `--claims-advertise`, `--dir-heartbeat-ms`): N resource clients with one resource each and a row for every user, behind one listener; no resources are offered to the cloud in that mode; the run summary prints the claim counters |
| `src/bin/rm-audit-log.rs` | `CompleteClaimed` is checked for its current attempt and for naming each resource once |
| `tests/directory.rs` (new) | six end-to-end tests on three real nodes |
| `tools/mutation_check.py` | 19 entries: 12 for the cores, 7 for the node, the log and the transport |
| `src/bin/rm-dirbench.rs` (new), `tools/dir_measure.sh` (new) | The measurements of stage D (D83) |

## 3. Since 2026-11-01: the worker is chosen without the log

On the branch `direct-bidding` (design log D84-D94) directory mode no longer proposes `Assign`,
`Reassign` or `CompleteClaimed`: the winner plans at once, sends its plan to the client, and the
client's `Take` decides; the log records `Started` and `Taken`. Section 1 describes the build before
(tag `log-in-path`). What changed, by file:

| File | Change |
|---|---|
| `src/node/direct.rs` (new) | The directory-mode request flow: rounds per attempt, late bids, `Take`/`NotTaken`/`AlreadyTaken`, own suspicion and re-bids, overdue work, stopping a plan, the records |
| `src/node.rs` | Hooks into it; `can_serve` ignores the log's eligibility in directory mode; `job_input` and `check_round` send the plan to the client; a `Superseded` refusal stops the attempt; `settle_claims` removed; a snapshot no longer touches claims in directory mode; `route` lets the Paxos phases wait in directory mode; `--record`; a cancellation flag per job |
| `src/client.rs` | The first plan is taken; `Take` before the plan is returned, re-sent until acknowledged; `NotTaken` for later plans |
| `src/types.rs` | `Bid.exclude`, `PeerMsg::AlreadyTaken`, `ClientMsg::Take`/`NotTaken`, `NodeReply::TakeAck`, `CmdKind::Started`/`Taken`, `AdminReq::Confirmed`, new `NodeStatus` counters (all at the end) |
| `src/sm.rs` | `Started` and `Taken`, recorded in the existing request records |
| `src/directory/claim.rs`, `msg.rs`, `net.rs` | No takeover by a newer attempt (D89); a hold names its claimer and a `Release` must name it (D93); `ClientHost::hold_log` |
| `src/paxos/mod.rs` | `Alive.ready`; `oldest_queued_ts` for the log-lag counter |
| `src/planner.rs` | `plan_until`: the same algorithm, stopped by a flag |
| `src/bin/rm-ctl.rs`, `rm-audit-log.rs`, `rm-load.rs`, `rm-node.rs` | `rm-ctl direct`, outcome comparison in `check`; the new records; client and node counters in the summary and `runs.csv`; `--record background\|off` |
| `tests/direct.rs` (new), `scripts/demo-direct.sh` (new), `tools/direct_compare.sh`, `tools/direct_summ.py` (new) | End-to-end tests, the six scenarios, the measurement |

## 4. Not done yet

- The measurements on the physical PCs. The quick runs on one laptop are in
  `docs/directory-measurements.md` (D83); `tools/dir_measure.sh` repeats them anywhere.
- The dashboard does not show the directory.
