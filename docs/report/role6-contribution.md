# Contribution of role 6

The name goes in the report itself, not in this repository (`docs/phase2-work-distribution.md`, "Rules
for everyone"). Everything below is on branch `p2-integration`, which starts from `p2-directory`; the
commits are its history after `bdeda12`. The work was done with an AI coding assistant, and each commit
carries its `Co-Authored-By` line.

## What this role wrote

| Part | Files | Design log |
|---|---|---|
| `main` (with `ipc-rpc-tests`) merged into the Phase 2 branch, one conflict resolved | `src/node.rs` | D156 |
| Presumed abort for a plan that is never taken: the timer at the worker, `Aborted` decided by the log, late `Take`s refused, an early confirmation undone, the retry's new attempt, deferral while a `Take` waits in the queue, old snapshots still read | `src/node/direct.rs`, `src/sm.rs`, `src/node.rs`, `src/types.rs`, `src/client.rs`, `src/bin/rm-node.rs` | D150, D157 |
| The peer's incident view | `src/peer/state.rs` | D151 |
| The Phase 2 workload: peers over any `PeerLink`, with stand-ins for dissemination and the pending store; `rm-load --peers N`; `rm-load crash` | `src/peer/workload.rs`, `src/bin/rm-load.rs`, `src/bin/rm-load/peers.rs`, `src/bin/rm-load/crash.rs` | D152 |
| The campaign, the check of each run against its raw data, the report and figures | `tools/p2_campaign.sh`, `tools/p2_check.py`, `tools/p2_summary.py`, `tools/p2_figures.py`, `docs/p2-campaign.md` | D153 |
| The demonstration's frame, with scenario 6 | `scripts/demo-phase2.sh` | D154 |
| Tests: 5 state-machine, 10 node, 2 client, 10 incident-view (one randomized), 6 workload (one randomized), 2 end to end, the cross-test of role 1's link; 32 mutation-check entries (`--group p2-integration`) | as above, `tests/direct.rs`, `tests/p2_link_cross.rs`, `tools/mutation_check.py` | D150-D158 |
| Report sections: in-flight requests, D92 and the incident view; architecture, process model, experimental method and raw data; this role's test plan | `docs/report/role6-*.md` | — |

## What this role ran

- `cargo test --release` on Linux after every change. The suite passes (299 unit tests and every end
  to end suite). The Windows run is still to do (`docs/phase2-work-distribution.md`, "Tests on both
  sides").
- The mutation check of this role's group. 30 of 32 were caught at first; two gaps were closed with new
  tests, and all 32 are now caught (D157).
- Two local campaigns of 50 runs each, a Phase 1 run at equal load (5 runs) and diagnosis runs, all on
  a shared Linux machine (32 cores). Every run was checked against its raw data. Campaign 1's
  findings led to three fixes (D157), and campaign 2 measured the fixed build (D155,
  `docs/p2-measurements.md`).
- Not run:
  - the campaign on the lab PCs (planned for Dec 1-3);
  - the cross-test on role 1's TCP link, which was not merged on 2026-11-28;
  - the review of role 1's PR (the ring 6 → 1).
