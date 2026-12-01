# Contribution of role 6

The name goes in the report itself, not in this repository (`docs/phase2-work-distribution.md`, "Rules
for everyone"). Everything below is on branch `p2-integration`, which starts from `p2-directory`; the
commits are its history after `bdeda12`. The work was done with an AI coding assistant.

## What this role wrote

| Part | Files | Design log |
|---|---|---|
| `main` (with `ipc-rpc-tests`) merged into the Phase 2 branch, one conflict resolved | `src/node.rs` | D156 |
| Presumed abort for a plan that is never taken: the timer at the worker, `Aborted` decided by the log, late `Take`s refused, an early confirmation undone, the retry's new attempt, deferral while a `Take` waits in the queue, old snapshots still read | `src/node/direct.rs`, `src/sm.rs`, `src/node.rs`, `src/types.rs`, `src/client.rs`, `src/bin/rm-node.rs` | D150, D157 |
| The peer's incident view | `src/peer/state.rs` | D151 |
| The Phase 2 workload: peers over any `PeerLink`, with stand-ins for dissemination and the pending store; `rm-load --peers N`; `rm-load crash` | `src/peer/workload.rs`, `src/bin/rm-load.rs`, `src/bin/rm-load/peers.rs`, `src/bin/rm-load/crash.rs` | D152 |
| The campaign, the check of each run against its raw data, the report and figures | `tools/p2_campaign.sh`, `tools/p2_check.py`, `tools/p2_summary.py`, `tools/p2_figures.py`, `docs/p2-campaign.md` | D153 |
| The demonstration's frame, with scenario 6 | `scripts/demo-phase2.sh` | D154 |
| Tests: 5 state-machine, 10 node, 2 client, 11 incident-view (one randomized), 8 workload (one randomized), 3 end to end, the cross-test of role 1's link on `SimLinks` and on TCP; 35 mutation-check entries (`--group p2-integration`) | as above, `tests/direct.rs`, `tests/p2_link_cross.rs`, `tests/p2_integration.rs`, `tools/mutation_check.py` | D150-D159 |
| Integration: students 1's, 3's and 4's branches merged into `p2-integration` (conflicts resolved, one order for new variants, the old-snapshot fallback redone); the offline client feeds the incident view; the workload over the TCP link (`--p2p tcp`), with a stopped peer's sends kept; the demo runs the owners' scenarios. On 2026-12-01: `p2-claims` merged (offline claims joined to reconciliation, D139); the workload's TCP peers moved into role 1's `PeerHost`, one listener per process, offline as out of coverage (D103's two questions to this role) | `src/sm.rs`, `src/types.rs`, `src/node.rs`, `src/peer/state.rs`, `src/peer/workload.rs`, `src/bin/rm-load/peers.rs`, `scripts/demo-phase2.sh`, `tests/p2_integration.rs` | D159 |
| The workload's held updates in role 3's pending store: one store per sending peer, hand-overs with its collect and ack, a failed hand-over kept for the next try; checked before and after | `src/peer/workload.rs`, `tools/mutation_check.py` | D159 |
| One command for every test: `scripts/test-all.sh` (Linux, by level, with a summary), `scripts/test-all.ps1` (Windows), `scripts/lab-all.sh` and `tools/lab_sheet.py` (the six lab PCs from a laptop, with the results sheet filled in) | `scripts/`, `tools/lab_sheet.py` | D159 |
| Report sections: in-flight requests, D92 and the incident view; architecture, process model, experimental method and raw data; this role's test plan | `docs/report/role6-*.md` | — |

## What this role ran

- `cargo test --release` on Linux after every change and every merge. The suite passes (340 unit tests
  and 12 end-to-end suites after the merges of D159; 371 library unit tests and 16 end-to-end suites
  after the merges and changes of 2026-12-01). The Windows run is still to do
  (`docs/phase2-work-distribution.md`, "Tests on both sides").
- The mutation check of this role's group. 30 of 32 were caught at first; two gaps were closed with new
  tests, and all 32 are now caught (D157). Two more for D159 and one for the pending store make 35,
  all caught.
- Every mutation group on the merged branch (2026-12-01, commit `f835711`): 210 of the 211 Phase 2
  entries were caught (`p2-peer` 78, `p2-directory` 38 of 39, `p2-integration` 35, `p2-claims` 27,
  `p2-offline` 22, `p2-gossip` 10). The whole list (310 entries: Phase 1's 99 and the 211 above
  again) caught 309, so every Phase 1 entry was caught. The one entry missed was the same both times.
  Student 5's test catches it only when two threads race at the same moment, which the busy machine
  rarely allowed: it caught it in 1 of 7 runs. Proposed to student 5 (`docs/known-issues.md`, item 18).
- Four local campaigns of 50 runs each, a Phase 1 run at equal load (5 runs) and diagnosis runs, all
  on a shared Linux machine (32 cores). Every run was checked against its raw data. Campaign 1's
  findings led to three fixes (D157), campaign 2 measured the fixed build, and campaign 3 repeated it
  over role 1's TCP link. Campaign 4 measured the real gossip, `PeerHost` and pending store in place
  of the stand-ins (D155, `docs/p2-measurements.md`).
- `scripts/test-all.sh everything` on commit `f835711` (5 h 22 min): 18 of 20 steps passed. The two
  steps that failed are the two mutation checks, on the one entry above.
- The cross-test of role 1's TCP link (D158) and the workload over it (three runs, D159, then
  campaign 3); the whole demo frame on a local cluster.
- Not run:
  - the campaign on the lab PCs (planned for Dec 1-3);
  - the Windows test run.
