| Test | PC | Ratio | Per listener | Duplicates | Repairs | Unacknowledged | P2P p50 / p99 (ms) | Pass? |
|---|---|---|---|---|---|---|---|---|
| T3 split | CLIENT1 | 302826/302826 (1.0000) | 2.00 | 0 | 0 | 0 | 5 / 10 | PASS |
| T3 random | CLIENT1 | 268218/298254 (0.8993) | 2.22 | 463436 | — | — | 6 / 12 | record |
| T4 split | CLIENT1 | (not judged) 138552/410916 (0.3372) | 2.00 | 0 | 0 | 0 | 6 / 15 | PASS |
| T4 split | CLIENT2 | (not judged) 133645/398826 (0.3351) | 1.99 | 0 | 0 | 0 | 5 / 15 | PASS |
| T4 split | CLIENT3 | (not judged) 138259/402721 (0.3433) | 2.02 | 0 | 0 | 0 | 13 / 23 | PASS |
| T4 random | CLIENT1 | (not judged) 102335/399452 (0.2562) | 1.48 | 423524 | — | — | 6 / 16 | record |
| T4 random | CLIENT2 | (not judged) 105583/402641 (0.2622) | 1.46 | 425897 | — | — | 7 / 17 | record |
| T4 random | CLIENT3 | (not judged) 109568/411587 (0.2662) | 1.44 | 425102 | — | — | 13 / 23 | record |
| T5 crash | CLIENT1 | (not judged) 138305/275232 (0.5025) | 2.02 | 0 | 35995 | 21468 | 5 / 12007 | PASS |
| T5 crash | CLIENT2 | (not judged) 132488/264487 (0.5009) | 2.05 | 0 | 32029 | 19228 | 6 / 12008 | PASS |
| T6 split 100 | CLIENT1 | 33327/33327 (1.0000) | 2.00 | 0 | 0 | 0 | 5 / 7 | PASS |
| T6 random 100 | CLIENT1 | 29945/31152 (0.9613) | 2.92 | 71808 | — | — | 5 / 11 | record |
| T6 split 500 | CLIENT1 | 845428/845428 (1.0000) | 2.00 | 0 | 0 | 0 | 6 / 11 | PASS |
| T6 random 500 | CLIENT1 | 712551/858948 (0.8296) | 1.74 | 909415 | — | — | 8 / 18 | record |
| T6 split 1000 | CLIENT1 | 5490/2344351 (0.0023) | 1.43 | 0 | 3412459 | 2089108 | 3132 / 10275 | FAIL: not every listener, 1.43 per listener, repairs, unacknowledged |
| T6 random 1000 | CLIENT1 | 459431/3238565 (0.1419) | 0.44 | 347363 | — | — | 7738 / 20371 | record |
| T8 1,000 over three PCs | CLIENT1 | (not judged) 379265/1142106 (0.3321) | 2.02 | 0 | 0 | 0 | 6 / 66 | PASS |
| T8 1,000 over three PCs | CLIENT2 | (not judged) 377342/1127903 (0.3346) | 2.00 | 0 | 0 | 0 | 10 / 71 | PASS |
| T8 1,000 over three PCs | CLIENT3 | (not judged) 380520/1141737 (0.3333) | 1.98 | 0 | 0 | 0 | 13 / 71 | PASS |
| T9 1,000 on four threads | CLIENT1 | 3412031/3412031 (1.0000) | 2.00 | 0 | 0 | 0 | 8 / 22 | PASS |

- T1 suite on CLIENT1: test-all, level quick, only rust-tests,gossip-sweep / started 2026-12-03 21:07:34, git ?, Linux x86_64, 24 cpus, load 2.57 0.92 0.53 / STEP                 RESULT     TIME  NOTE / rust-tests           PASS      372s / gossip-sweep         PASS       25s  identical to docs/gossip-measurements/sweep.csv / finished 2026-12-03 21:14:11: 0 failed. Logs: ~/rm-lab-g/results/test-all/20261203-210734
- T1 mutation check (p2-gossip): CAUGHT a_cut_longer_than_the_give_up_is_repaired_and_reaches_every_listener  (src/peer/gossip.rs) / CAUGHT only_the_reporter_starts_a_dissemination  (src/peer/workload.rs)
- T7 demo scenario 2: [36mLook for:[0m Random push: many duplicates, and 'delivered to' falls short of every listener (the split list's is X/X). / Results in results/lab/lab-992db72/t7-demo/
- rm-p2pbench across CLIENT1 and CLIENT2: server bytes, direct window over idle: +5280 B, 0.25% of its P2P bytes (at most 5%) / the servers carried no P2P: yes
- offline measurement: offline_ms  runs  reconcile mean (95% CI)   p50    p95    max   held/peer  delivered  dropped(sup/ttl/age/evict)  missed /       1000     5       40.0 ms (±8.1)     33     77     85        1.2        120  0/0/0/0             0 /       5000     5       53.6 ms (±10.7)     52     91     96       11.2       1040  0/85/0/0             0 /      10000     5       48.9 ms (±9.6)     40     87     93       38.2       3690  0/130/0/0             0 /      20000     5       48.4 ms (±8.6)     42     84     95       95.5       9265  0/280/0/0             0 /      40000     5       55.9 ms (±30.8)     44    101    129      196.4      19155  0/490/0/0             0
- campaign: [22:05:56] figures not drawn (needs matplotlib) / [22:05:56] load average at the end: 1.17 0.62 0.61 1/1148 2535915 / [22:05:56] done: results/lab/lab-992db72/campaign/report.md
- student 4's conflicting claim (time shown and cleared on all three servers): PASS: 20 resource and 3 task conflicts, each shown and closed on all three servers / shown_on_all_ms: 20 runs, median 24 ms, largest 24 ms / cleared_on_all_ms: 20 runs, median 26 ms, largest 28 ms / reconciling_ms: 20 runs, median 1027 ms, largest 1029 ms / pause (the loser's time to undo): 1000 ms; nodes 10.7.57.146:7001,10.7.57.18:7001,10.7.57.72:7001; owner at 10.7.57.215:7403
- student 5's lab tests (D146, in dir-lab/): # Student 5 lab tests, 2026-12-03 22:06 / Build:  on branch . Nodes: 10.7.57.146:7001,10.7.57.18:7001,10.7.57.72:7001. / Clouds: cse1@10.7.57.146,cse1@10.7.57.18,cse1@10.7.57.72. Clients: cse1@10.7.57.215,cse1@10.7.57.225,cse1@10.7.57.21. Runs per point: 5. / | Test | Result | Detail | / |---|---|---| / | check | **PASS** | six PCs reachable | / | sudo on CLIENT1 | **SKIP** | no passwordless sudo for tc: expiry with loss, tuning and link will be skipped | / | deploy | **PASS** | unknown built on 6 machines | / | unit | **PASS** | 126 tests passed | / | mutation | **PASS** | 39 of 39 caught | / | query | **DONE** | query.md (a measurement: compare with D83 and D144) | / | converge | **DONE** | converge.md (a measurement) | / | recover | **DONE** | recover.md (a measurement) | / | push | **DONE** | push.md (a measurement: compare with D144) | / | expiry | **DONE** | expiry.md (a measurement: compare with D144; 100 hosts with their own connections) | / | tuning | **SKIP** | needs passwordless sudo on CLIENT1 | / | link | **SKIP** | needs passwordless sudo on CLIENT1 | / | ab | **DONE** | ab.md (a measurement for the team's option A/B choice, D94) |
- student 1's lab tests of the P2P link (D105, in client1/peer-lab/): (not run)
- clock offsets: cse1@10.7.57.146: 112 ms (round trip 215 ms) / cse1@10.7.57.18: 98 ms (round trip 206 ms) / cse1@10.7.57.72: 97 ms (round trip 208 ms) / cse1@10.7.57.215: 101 ms (round trip 210 ms) / cse1@10.7.57.225: 115 ms (round trip 245 ms) / cse1@10.7.57.21: 116 ms (round trip 229 ms) / The lines should agree with each other to well within a second (on each machine: timedatectl).
