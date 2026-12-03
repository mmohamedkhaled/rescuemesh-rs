# Phase 2 testing: every test in one place

Every Phase 2 test of the six roles, where it is, and the two commands that run them. The test files stay
where Cargo and the scripts expect them (`tests/`, `src/**`, `scripts/`, `tools/`); this page is the index.
Branch: `p2-final`, which holds every role's work.

## 1. On one machine: one command

```bash
scripts/test-all.sh quick       # the Rust suite, as CI runs it                       about 6 min
scripts/test-all.sh phase2      # + every Phase 2 check: examples, the whole demo,    about 35 min
                                #   the no-P2P bench, a short campaign, the claims soak,
                                #   Windows type-check
scripts/test-all.sh full        # + the mutation check of every Phase 2 group         about 2 h
scripts/test-all.sh --list      # the steps
```

Results: `results/test-all/<date-time>/summary.txt` (PASS, FAIL or SKIP per step) and one log per step.
On Windows: `scripts/test-all.ps1`.

## 2. On the six lab PCs: one command, from a laptop on the lab network

```bash
git fetch && git checkout p2-final && cargo build --release
export CLOUD_HOSTS=cse1@<S1-IP>,cse1@<S2-IP>,cse1@<S3-IP>        # node 1, 2, 3 in order
export CLIENT_HOSTS=cse1@<PC4-IP>,cse1@<PC5-IP>,cse1@<PC6-IP>
export NODES=<S1-IP>:7001,<S2-IP>:7001,<S3-IP>:7001
export REMOTE_DIR=rescuemesh-p2final                              # a folder of our own on the PCs
scripts/lab-all.sh --dry-run    # first: prints every command, touches nothing
scripts/lab-all.sh              # everything, about 7.5 h; the long steps survive a dropped SSH session
```

- The laptop needs passwordless SSH (keys) to all six PCs. Student 5's loss tests also need passwordless
  `sudo` on PC4; without it they are skipped, not failed.
- Shorter: `--skip peer-lab,dir-lab` (about 2 h), or `--only conflict` for one step (start the cloud
  first: `--only cloud,conflict,stop`). `--list` prints the steps.
- **What to send back:** the whole folder `results/lab/<run>/`. Its `steps.txt` says PASS or FAIL per
  step, and `sheet.md` is the filled-in results sheet.

| Step | Whose | What it checks |
|---|---|---|
| `preflight`, `deploy`, `clocks` | all | every PC answers; this checkout built on all six; clock offsets |
| `suite`, `mutation-gossip` | all, 2 | the Rust suite on PC4; student 2's mutation group |
| `cloud` | all | three fresh nodes in directory mode |
| `t3` .. `t9` | 2 | zone dissemination on real PCs (`docs/p2-gossip-lab-test-plan.md`); `t8` is 1,000 peers over the three client PCs, `t9` the same in one process on four threads |
| `p2pbench` | 1 | the servers carry no P2P payload while peers talk directly (D104) |
| `resource-offers` | all | one peer per client PC: resource offers sent straight between peers, and claims made from them across PCs (D160) |
| `offline` | 3 | reconciliation delay against time offline (`tools/p2_offline_measure.sh`) |
| `campaign` | 6 | scale and stress with every part on (`tools/p2_campaign.sh`) |
| `conflict` | 4 | the deliberate conflict, 20 + 3 runs: shown and closed on all three servers, timed (`scripts/p2-conflict-lab.sh`) |
| `peer-lab` | 1 | the P2P link's promises across the PCs (`docs/p2-peer-lab.md`) |
| `dir-lab` | 5 | discovery latency, presence convergence, push latency, expiry and the tuning test (`docs/p2-directory-lab-test-plan.md`) |
| `fetch`, `sheet` | all | every PC's results to the laptop, and the sheet |

Not part of `lab-all.sh`: `scripts/election-lab.sh [election] [periodic] [demo]` (D161; `LOCAL=1` runs it on
one machine): election duration and queues, the agreed periodic faults with the Phase 2 workload, and both
demonstration scripts, with their tables and checks in `OUT`.

`scripts/overload-lab.sh` (D162; `LOCAL=1` likewise): offered load beyond capacity on an independent schedule, with
probes before and after it; `tools/overload_report.py` recomputes its tables from the raw rows.

`scripts/netem-lab.sh [scenario ...]` (D167; needs Docker, no root): real packet loss, delay, cuts, splits, kills and
a random mix between four containers; `tools/netem_report.py` makes its table. It does not touch the host's network.

`scripts/link-lab.sh` (D175): the same conditions as `netem-lab.sh` on the lab PCs' own network, with `tc` on the three server PCs
(passwordless `sudo` for `tc` needed there); `tools/netem_report.py` makes its table.

`scripts/failover-ids.sh` (D174; `LOCAL=1` likewise): the project's fault model (every 30 s an agreed victim, silent for a
random time of up to 20 s) under load; `tools/failover_ids.py` names each request an outage interrupted, and the plan it was
answered with.

## 3. Each role's tests

| Role | Unit and randomized tests | End to end (three real nodes) | Cross-test (of the next role) | Mutation group | Lab |
|---|---|---|---|---|---|
| 1. P2P link | `src/peer/{msg,link,sim,net,host,bench,check}.rs`; `tests/peer_sim.rs` (randomized delivery invariant) | `tests/peer_tcp.rs`, `peer_host.rs`, `peer_bench.rs`, `peer_check.rs`, `peer_contract.rs` | `tests/gossip_cross_tcp.rs` (of 2) | `p2-peer` (92) | `p2pbench`, `peer-lab` |
| 2. Dissemination | `src/peer/gossip.rs` (storm of 1,000 peers) | through the workload and the demo | `tests/gossip_cross_pending.rs` (of 3) | `p2-gossip` (14) | `t3` .. `t9` |
| 3. Offline clients | `src/peer/{pending,offline}.rs`, `src/peer/offline/tests.rs` (randomized) | `tests/offline.rs` | `tests/cross_offline_reconcile.rs` (of 4; written by student 4 in this slot, at the team's request) | `p2-offline` (22) | `offline` |
| 4. Claims and Reconciling | `src/directory/claim.rs`, `src/peer/reconcile.rs`, `src/peer/reconcile_sim.rs` (randomized invariant; `soak` for thousands of seeds), `src/sm.rs` | `tests/claims.rs` | `tests/cross_subscriptions.rs` (of 5) | `p2-claims` (31) | `conflict` |
| 5. Discovery | `src/directory/` (incl. `watch.rs`), `src/node/changes.rs` | `tests/directory.rs`, `directory_roles.rs` | `tests/cross_abort_and_view.rs` (of 6; written by student 4 in this slot, at the team's request) | `p2-directory` (39) | `dir-lab` |
| 6. Integration | `src/peer/{state,workload}.rs`, `src/node/direct.rs` | `tests/direct.rs`, `p2_integration.rs` | `tests/p2_link_cross.rs` (of 1) | `p2-integration` (53) | `campaign`, `resource-offers` |
| Hardening (D162-D174) | `src/paxos/tests.rs` (resends, contention), `src/node/direct.rs` (overload, bid window), `src/node.rs` | `tests/hostile.rs`, `tests/direct.rs` | — | `p2-hardening` (51) | `overload-lab.sh`; `netem-lab.sh` on one machine; `failover-ids.sh` |

The randomized claim test over many seeds (not in the suite: about 5 minutes per 1,000 seeds):
`RM_SOAK_SEEDS=2000 cargo test --release --lib reconcile_sim::soak -- --ignored --nocapture`.

Mutation check of one group: `python3 tools/mutation_check.py --group p2-claims` (each entry breaks one
rule on purpose; a test must fail). It edits source files while it runs, so run it on a copy of the
checkout, or let `scripts/test-all.sh full` run it.
