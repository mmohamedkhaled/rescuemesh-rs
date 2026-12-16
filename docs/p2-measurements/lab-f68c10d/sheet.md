| Test | PC | Ratio | Per listener | Duplicates | Repairs | Unacknowledged | P2P p50 / p99 (ms) | Pass? |
|---|---|---|---|---|---|---|---|---|
| T3 split | CLIENT1 | 310691/310691 (1.0000) | 2.00 | 0 | 0 | 0 | 5 / 9 | PASS |
| T3 random | CLIENT1 | 268421/298377 (0.8996) | 2.23 | 462803 | — | — | 6 / 12 | record |
| T4 split | CLIENT1 | (not judged) 135779/404684 (0.3355) | 2.04 | 0 | 0 | 0 | 6 / 16 | PASS |
| T4 split | CLIENT2 | (not judged) 136969/407196 (0.3364) | 1.99 | 0 | 0 | 0 | 5 / 17 | PASS |
| T4 split | CLIENT3 | (not judged) 143075/419496 (0.3411) | 1.98 | 0 | 0 | 0 | 12 / 23 | PASS |
| T4 random | CLIENT1 | (not judged) 106418/412815 (0.2578) | 1.44 | 434494 | — | — | 7 / 16 | record |
| T4 random | CLIENT2 | (not judged) 106565/408328 (0.2610) | 1.47 | 433659 | — | — | 6 / 17 | record |
| T4 random | CLIENT3 | (not judged) 106060/403532 (0.2628) | 1.48 | 434890 | — | — | 13 / 23 | record |
| T5 crash | CLIENT1 | (not judged) 136171/271228 (0.5021) | 2.00 | 0 | 33153 | 20162 | 6 / 12008 | PASS |
| T5 crash | CLIENT2 | (not judged) 132836/264502 (0.5022) | 2.03 | 0 | 32285 | 19146 | 6 / 12007 | PASS |
| T6 split 100 | CLIENT1 | 34746/34746 (1.0000) | 2.00 | 0 | 0 | 0 | 5 / 7 | PASS |
| T6 random 100 | CLIENT1 | 32095/33456 (0.9593) | 2.92 | 77443 | — | — | 5 / 11 | record |
| T6 split 500 | CLIENT1 | 829648/829648 (1.0000) | 2.00 | 0 | 0 | 0 | 6 / 11 | PASS |
| T6 random 500 | CLIENT1 | 711447/858880 (0.8283) | 1.74 | 910009 | — | — | 8 / 19 | record |
| T6 split 1000 | CLIENT1 | 457450/3270060 (0.1399) | 1.25 | 0 | 2392560 | 1408191 | 2834 / 10908 | FAIL: not every listener, 1.25 per listener, repairs, unacknowledged |
| T6 random 1000 | CLIENT1 | 437309/3105575 (0.1408) | 0.46 | 383936 | — | — | 7475 / 20678 | record |
| T8 1,000 over three PCs | CLIENT1 | (not judged) 379162/1139966 (0.3326) | 2.00 | 0 | 0 | 0 | 9 / 99 | PASS |
| T8 1,000 over three PCs | CLIENT2 | (not judged) 382080/1142276 (0.3345) | 1.99 | 0 | 0 | 0 | 8 / 117 | PASS |
| T8 1,000 over three PCs | CLIENT3 | (not judged) 377330/1134056 (0.3327) | 2.02 | 0 | 0 | 0 | 14 / 117 | PASS |

- T1 suite on CLIENT1: test-all, level quick, only rust-tests,gossip-sweep / started 2026-12-03 04:03:43, git ?, Linux x86_64, 24 cpus, load 2.79 0.77 1.20 / STEP                 RESULT     TIME  NOTE / rust-tests           PASS      349s / gossip-sweep         PASS       27s  identical to docs/gossip-measurements/sweep.csv / finished 2026-12-03 04:09:59: 0 failed. Logs: ~/rescuemesh-d160/results/test-all/20261203-040343
- T1 mutation check (p2-gossip): (missing)
- T7 demo scenario 2: [36mLook for:[0m Random push: many duplicates, and 'delivered to' falls short of every listener (the split list's is X/X). / Results in results/lab/d160-f68c10d/t7-demo/
- rm-p2pbench across CLIENT1 and CLIENT2: server bytes, direct window over idle: +4616 B, 0.22% of its P2P bytes (at most 5%) / the servers carried no P2P: yes
- offline measurement: offline_ms  runs  reconcile mean (95% CI)   p50    p95    max   held/peer  delivered  dropped(sup/ttl/age/evict)  missed /       1000     5       37.2 ms (±11.4)     29     78     87        1.2        120  0/0/0/0             0 /       5000     5       53.2 ms (±3.4)     47     90     96       11.2       1035  0/90/0/0             0 /      10000     5       47.5 ms (±7.0)     40     84     90       40.1       3880  0/130/0/0             0 /      20000     5       48.4 ms (±9.8)     42     83     94       98.7       9590  0/280/0/0             0 /      40000     5       59.8 ms (±32.8)     43    113    150      193.6      18870  0/490/0/0             0
- campaign: [04:55:24] figures not drawn (needs matplotlib) / [04:55:24] load average at the end: 1.25 0.74 0.56 1/1143 2349878 / [04:55:24] done: results/lab/d160-f68c10d/campaign/report.md
- student 4's conflicting claim (time shown and cleared on all three servers): PASS: 20 resource and 3 task conflicts, each shown and closed on all three servers / shown_on_all_ms: 20 runs, median 24 ms, largest 75 ms / cleared_on_all_ms: 20 runs, median 27 ms, largest 29 ms / reconciling_ms: 20 runs, median 1027 ms, largest 1078 ms / pause (the loser's time to undo): 1000 ms; nodes 10.7.57.146:7001,10.7.57.18:7001,10.7.57.72:7001; owner at 10.7.57.215:7403
- student 5's lab tests (D146, in dir-lab/): # Student 5 lab tests, 2026-12-03 04:55 / Build:  on branch . Nodes: 10.7.57.146:7001,10.7.57.18:7001,10.7.57.72:7001. / Clouds: cse1@10.7.57.146,cse1@10.7.57.18,cse1@10.7.57.72. Clients: cse1@10.7.57.215,cse1@10.7.57.225,cse1@10.7.57.21. Runs per point: 5. / | Test | Result | Detail | / |---|---|---| / | check | **PASS** | six PCs reachable | / | sudo on CLIENT1 | **SKIP** | no passwordless sudo for tc: expiry with loss, tuning and link will be skipped | / | deploy | **PASS** | unknown built on 6 machines | / | unit | **PASS** | 119 tests passed | / | mutation | **PASS** | 39 of 39 caught | / | query | **DONE** | query.md (a measurement: compare with D83 and D144) | / | converge | **DONE** | converge.md (a measurement) | / | recover | **DONE** | recover.md (a measurement) | / | push | **DONE** | push.md (a measurement: compare with D144) | / | expiry | **DONE** | expiry.md (a measurement: compare with D144; 100 hosts with their own connections) | / | tuning | **SKIP** | needs passwordless sudo on CLIENT1 | / | link | **SKIP** | needs passwordless sudo on CLIENT1 | / | ab | **DONE** | ab.md (a measurement for the team's option A/B choice, D94) |
- student 1's lab tests of the P2P link (D105, in client1/peer-lab/): (not run)
- clock offsets: cse1@10.7.57.146: 104 ms (round trip 221 ms) / cse1@10.7.57.18: 103 ms (round trip 209 ms) / cse1@10.7.57.72: 103 ms (round trip 214 ms) / cse1@10.7.57.215: 97 ms (round trip 201 ms) / cse1@10.7.57.225: 118 ms (round trip 246 ms) / cse1@10.7.57.21: 122 ms (round trip 238 ms) / The lines should agree with each other to well within a second (on each machine: timedatectl).
