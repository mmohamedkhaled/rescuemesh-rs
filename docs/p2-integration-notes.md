# Phase 2 integration: what is connected, and what is left

Kept by role 6 (integration, design log D159). State on 2026-12-01, branch `p2-integration`: every
role's Phase 2 branch is merged (students 1 to 5), and everything builds and passes (371 library unit
tests, 16 end-to-end suites; GitHub CI green). The whole tree also type-checks for Windows (`cargo
check --target x86_64-pc-windows-gnu --all-targets`); the Windows test run itself is still to do.

## Connected

| From | To | How | Test |
|---|---|---|---|
| Student 3's reconnection | Student 6's incident view | `impl offline::IncidentSink for IncidentView` (D159) | `tests/p2_integration.rs` |
| Student 3's offline claims | Student 4's reconciliation | the offline log keeps the contract's `OfflineClaim` (row key, lease, `acted`); `reconcile::LiveReconciler` implements `offline::Reconciler`: Held, Refused, Reconciling or Expired per claim (D138-D139, students 3 and 4) | `an_offline_peer_claims_restarts_reconnects_and_reconciles_through_its_offline_log` (`tests/claims.rs`); the demo's scenario 3 |
| The workload's peers | Student 2's dissemination | `PeerWorld` tells a zone through `peer::gossip`: the split list, or random push with `--gossip random` (D113, student 2) | student 2's tests in `peer::gossip` and `peer::workload`; `tests/gossip_cross_pending.rs` |
| The workload's peers | Student 1's `PeerHost`: the TCP link and the rows on one address | `rm-load --peers N --p2p tcp` (D103, D159) | `tests/p2_link_cross.rs`; `rm-load` runs |
| The workload's held updates | Student 3's pending store | one `PendingStore` per sending peer; a hand-over is its `collect`, and its `ack` once the link delivered all of it (D159) | `a_hand_over_that_fails_keeps_its_updates_held` and the workload's store tests |
| Student 4's `rm-conflict`, student 3's `offline_peer` | the demo | scenarios 4 and 3 of `scripts/demo-phase2.sh` | the whole demo, run end to end |

The hand-offs this file proposed are done:

- the owners joined the two `OfflineClaim` types themselves, as proposed (D139);
- student 1 built `PeerHost` (D103), which `rm-load` now uses;
- the workload's held updates are in student 3's store since 2026-12-01 (D159).

Over TCP an offline peer is out of coverage on its row and its link together (`PeerHost::set_online`).
Its process keeps running, as on the fake network.

## Left

1. **Held updates travel on their own protocol (students 1 and 3).** Student 3's held-update store
   talks over a small TCP protocol of its own (`pending::net`), not in the contract's envelopes over
   `PeerLink`. It works and is tested. Moving it onto the contract would let one listener carry
   everything. It is a choice for students 1 and 3, not a defect.
2. **Reviews the owners asked for** (each entry's "Left to the team"):
   - student 5 reviews the `serve_claims` hookup (D103);
   - student 3 reviews the changes to `offline.rs` (D139).
3. **On the lab PCs**, all in `scripts/lab-all.sh`:
   - the campaign (`tools/p2_campaign.sh` with `NODES`);
   - student 2's dissemination tests (`docs/p2-gossip-lab-test-plan.md`);
   - student 1's `rm-p2pbench`, and student 1's own lab tests of the link (`scripts/p2-peer-lab.sh`,
     D105, about 2.5 hours; the step `peer-lab` runs them once student 1's PR #9 is merged, and skips
     them before);
   - student 3's offline measurement.
4. **The Windows test run** (`scripts\test-all.ps1`).
5. **Student 1's two open pull requests, tried on this branch** (2026-12-01, at `9f1a8e0`, a local merge
   that was not pushed): #9, the lab tests of the link (`p2-peer-lab`, D105), and #10, the gossip
   cross-test over TCP (`p2-gossip-cross-tcp`).
   - They merge with one conflict: two lines added side by side to the module list in
     `src/peer/mod.rs` (`check` and `gossip`). Keep both.
   - The whole suite passes on the merge: 546 tests, 387 of them library unit tests.
   - 17 of their 18 new mutation entries are caught. The other one,
     `three_hosts_with_no_fault_deliver_everything_once` (a stale incarnation in `peer/check.rs`), was
     caught in 1 of 3 runs on the merge, and in 0 of 2 on student 1's own branch. So the cause is the
     test, not the merge: on this busy machine it rarely notices the mutation. Why is for student 1 to
     find, as with student 5's test (`docs/known-issues.md`, item 18).
   - Once both are merged into their bases, `p2-integration` takes them with that one resolution.

## Running every test

| Where | Command | What |
|---|---|---|
| Linux, one machine | `scripts/test-all.sh [quick\|ci\|phase2\|full\|everything]` | from the Rust suite (`quick`) to every mutation group and the full local campaign (`everything`); `--list` for the steps |
| Windows | `powershell -ExecutionPolicy Bypass -File scripts\test-all.ps1` | the Rust suite, the build, the sweep reproduced, the examples |
| The six lab PCs, from a laptop | `scripts/lab-all.sh` (`--help`, `--dry-run`) | deploy, the cloud, every role's lab steps, the results fetched and the sheet filled in |

Each prints PASS, FAIL or SKIP for every step and exits with 1 if one failed.

**The last full run** (`scripts/test-all.sh everything`, commit `f835711`, 2026-12-01, 5 h 22 min on the
shared 32-core machine): 18 of 20 steps passed, among them the suite, all of CI, the demo, the bench, the
short campaign and campaign 4 (50 runs, all OK; `docs/p2-measurements.md`). The two mutation steps failed
on one entry, the same in both: student 5's `reconnecting_after_a_cut_always_subscribes_again` catches
its mutation only when two threads race at once, and on the busy machine it did so in 1 of 7 runs
(`docs/known-issues.md`, item 18). Every other entry was caught: 210 of 211 in the Phase 2 groups, and 309
of the whole list's 310 (Phase 1's 99 entries and the Phase 2 ones again). Since then the step
`mutation-phase1` runs only Phase 1's 99 (`--group phase1`), which saves the repeat (about 1.7 hours).
