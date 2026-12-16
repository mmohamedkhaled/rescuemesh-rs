# Contribution of role 4

The name goes in the report itself, not in this repository (`docs/phase2-work-distribution.md`, "Rules
for everyone"). Everything below is on branch `p2-claims`, which starts from `p2-directory`. The work was
done with an AI coding assistant.

## What this role wrote

| Part | Files | Design log |
|---|---|---|
| The problem, four options, and the choice of speculative claims settled by the owner (option B) | `docs/design-log.md` | D130 |
| The owner's rule for claims made offline: granted, `Stale`, past overlap, or a contest; the contest's losers, their leases, `Withdraw`; the per-item changed key; contests saved with the owner (checkpoint version 3) | `src/directory/claim.rs`, `src/directory/msg.rs`, `src/directory/durable.rs` | D131 |
| The owner's reports to the shared log, re-sent until recorded | `src/directory/net.rs`, `src/node.rs` | D132 |
| `Reconciling` in the shared log: `MarkReconciling` and `ResolveReconciling` as conditional commands, `IncidentStatus::Reconciling`, `changes_since`, `rm-ctl reconciling` | `src/sm.rs`, `src/types.rs`, `src/node.rs`, `src/bin/rm-ctl.rs` | D133 |
| Response tasks claimed through the log: `ClaimTask`, `ReleaseTask`, their contests | `src/sm.rs`, `src/types.rs`, `src/node.rs` | D134 |
| The peer's side: the `Reconciler` (claim offline, act, reconnect, answers, undo, leases) and `OwnerLinks` | `src/peer/reconcile.rs` | D131, D136 |
| The claim fields in the shared contract (`request`, `lease_ms`, `acted`; a task names its action), made in role 1's file so that both sides build together | `src/peer/msg.rs` | D138, D139 |
| The hand-off with role 3's offline client: `LiveReconciler` (in place of the `AcceptAll` stub) and `claim_or_offline`, which extends `DirectClaim` with the offline fallback; in role 3's file, the contract's claim, `act`, and the `Acted` and `Handed` records (a first version of these rules was a claim file of role 4's own, removed when role 3's log merged) | `src/peer/reconcile.rs`, `src/peer/offline.rs`, `src/peer/offline/tests.rs` | D139 |
| The lab test of the conflict: `rm-conflict --check` (every server checked and timed) and `scripts/p2-conflict-lab.sh`; the `conflict` and `dir-lab` steps of `scripts/lab-all.sh`; `testing/README.md`, every role's tests in one index | `src/bin/rm-conflict.rs`, `scripts/p2-conflict-lab.sh`, `scripts/lab-all.sh`, `testing/README.md` | D139 |
| The demonstration tool and scenario 4 of the demonstration script; the Reconciling counts on the live wall | `src/bin/rm-conflict.rs`, `scripts/demo-phase2.sh`, `dashboard/live.py`, `dashboard/static/wall.js` | D131-D134, D139 |
| Found by a second review: a claim granted offline is given back before its lease ends (`release`, `release_logged`, `OfflineClient::held`); a `Gc` no longer forgets a task claim refused before its plan; a race fixed in a test of role 3's; a 2,000-seed soak of the randomized test | `src/peer/reconcile.rs`, `src/peer/offline.rs`, `src/sm.rs`, `src/peer/reconcile_sim.rs`, `tests/claims.rs`, `tests/offline.rs` | D139 |
| Tests for the team: student 5's cross-test of student 6, written in that slot at the team's request (presumed abort with a silent worker; the incident view from every server's `changes_since`); role 3's cross-test of this role, written in that slot at the team's request (two peers reconnecting at once, a crash in step 5, a failed write of "acted"); the claims soak as a step of `scripts/test-all.sh` | `tests/cross_abort_and_view.rs`, `tests/cross_offline_reconcile.rs`, `tools/mutation_check.py`, `scripts/test-all.sh` | D139 |
| A loser that restarts before undoing withdraws from its offline log (found by role 3's cross-test): `Reconciler::undone_restored`, `LiveReconciler::undone_logged`, `OfflineClient::reconciling` | `src/peer/reconcile.rs`, `src/peer/offline.rs`, `tests/claims.rs` | D139 |
| A task claimed before its plan is recorded: found by running the demonstration, fixed in the log and in the server | `src/sm.rs`, `src/node.rs` | D139 |
| Merges of `p2-directory`, `p2-peer-tcp`, `p2-integration` and `p2-offline` into `p2-claims`, with their conflicts resolved; a snapshot written by `p2-integration` still restores with its aborted plans | `src/sm.rs`, `src/types.rs`, `src/node.rs`, `src/node/trace.rs`, `src/peer/mod.rs` | D138, D139 |
| Tests: unit tests of the owner, the peer, the shared log and the offline log's claim rules; the randomized invariant test (6 peers, 3 owners, loss, duplication, restarts); 5 end-to-end tests on three nodes (one through role 3's five reconnection steps); the cross-test of role 5's subscriptions under client-link faults; 27 mutation-check entries (`--group p2-claims`), and three earlier entries pointed at the current code again | `src/directory/claim.rs`, `src/peer/reconcile.rs`, `src/peer/reconcile_sim.rs`, `src/peer/offline/tests.rs`, `src/sm.rs`, `tests/claims.rs`, `tests/cross_subscriptions.rs`, `tools/mutation_check.py` | D131-D139 |
| Measurements of conflicts by type and time `Reconciling` against the lease (simulation) | `src/peer/reconcile_sim.rs` (`measure`) | D135 |
| Limits of the claim rule | `docs/design-log.md` | D137 |
| Report section: consistency model for resources, leases and claims; claiming offline; the Reconciling state; the conflict policy and its limits; tests; measurements; demonstration | `docs/report/sections/claims-reconciliation.tex` | — |

## What this role ran

- `cargo test --release` on macOS after every change; the whole suite passes. The runs on Linux (the lab
  PCs) and on Windows are still to do (`docs/phase2-work-distribution.md`, "Tests on both sides").
- The mutation check of this role's group after every change. Two gaps were found by it and closed with
  stronger tests (a sent task claim acted on; a subscription dropped while cut); all 27 are caught.
- The randomized test over 65 seeds, and its measurement run (5 lease ranges, 30 runs of 20 s each). The
  measurement run found the bug of D136, fixed and kept as a test.
- `rm-conflict`, with and without `--task`, and scenario 4 of the demonstration script, against a local
  three-node cluster in directory mode: all three servers showed the same contest and closed it. One run
  showed a volunteer told "no such task" who then held the task; that bug is fixed (D139).
- The live wall during a conflict: every server's screen counted 1 item and 2 incidents Reconciling,
  then 0 after the withdrawal.
- Not run yet:
  - `rm-conflict` and the time `Reconciling` on the lab PCs;
  - the review of role 5's PR (the ring 4 → 5);
  - role 3's cross-test of this role's rules (role 3's to write).
