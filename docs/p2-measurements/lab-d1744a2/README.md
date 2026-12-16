# D176 and D177 on the six lab PCs (2026-12-05)

Build: `d1744a2` (D176: the loser of a contest is granted the nearest free pump; D177: `rm-conflict --replace` and
`--state-dir`), built on all six PCs in `~/rescuemesh-p2final`. Servers S1 10.7.57.146, S2 10.7.57.18, S3 10.7.57.72;
clients PC4 10.7.57.215, PC5 10.7.57.225, PC6 10.7.57.21. `scripts/lab-all.sh` ran on PC4, the PC that holds the lab
SSH key. Each test ran once and passed the first time. Home-folder paths are replaced by `~`; the colour codes of the
demonstration's output are removed.

| File or folder | What | Result |
|---|---|---|
| `steps.txt`, `lab-all-output.txt`, `conflict/` | `scripts/lab-all.sh --only deploy,cloud,conflict`: the build on six PCs, a fresh cloud, student 4's conflict test from PC4 | PASS: 20 resource and 3 task conflicts; shown on all three servers in 23 ms (median), closed in 26 ms; the loser granted pump B in every run, in under 1 ms (`replaced_ms` 0) |
| `conflict-saving/` | `scripts/p2-conflict-lab.sh` with `STATE_DIR`: the owner saves its claims and contests to disk | PASS: shown in 28 ms, closed in 35 ms; pump B granted in 5 ms (median), 6 ms at most |
| `demo-scenario4.txt` | `scripts/demo-phase2.sh 4` from PC4, as it will be shown | PASS: step 7 grants pump B, the nearest free one; the three servers' views AGREE after both conflicts |
| `test-all-ci/` | `scripts/test-all.sh ci` on PC5 | PASS: 10 of 10 steps; 615 Rust tests passed, 0 failed, 3 ignored. Its header says `git ?`: the copies on the PCs have no git history (their `REVISION` file says `d1744a2`) |
| `stop-steps.txt` | `scripts/lab-all.sh --only stop` | PASS; afterwards none of our programs ran on any PC |

The test levels' raw data (node event logs, client histories, about 9 MB) stay on PC5 and are not in the repository.
