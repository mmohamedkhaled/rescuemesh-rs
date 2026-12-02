| Test | PC | Ratio | Per listener | Duplicates | Repairs | Unacknowledged | P2P p50 / p99 (ms) | Pass? |
|---|---|---|---|---|---|---|---|---|
| T3 split | CLIENT1 | 312474/312474 (1.0000) | 2.00 | 0 | 0 | 0 | 5 / 9 | PASS |
| T3 random | CLIENT1 | 274447/305085 (0.8996) | 2.23 | 470819 | — | — | 6 / 12 | record |
| T4 split | CLIENT1 | (not judged) 135316/403781 (0.3351) | 2.00 | 0 | 0 | 0 | 5 / 15 | PASS |
| T4 split | CLIENT2 | (not judged) 132591/396772 (0.3342) | 2.01 | 0 | 0 | 0 | 5 / 16 | PASS |
| T4 split | CLIENT3 | (not judged) 141007/410787 (0.3433) | 1.99 | 0 | 0 | 0 | 13 / 23 | PASS |
| T4 random | CLIENT1 | (not judged) 106828/414556 (0.2577) | 1.43 | 427350 | — | — | 6 / 16 | record |
| T4 random | CLIENT2 | (not judged) 102431/393642 (0.2602) | 1.49 | 425835 | — | — | 6 / 17 | record |
| T4 random | CLIENT3 | (not judged) 106141/402070 (0.2640) | 1.46 | 428240 | — | — | 14 / 24 | record |
| T5 crash | CLIENT1 | (not judged) 132211/263756 (0.5013) | 2.04 | 0 | 36331 | 21398 | 6 / 12008 | PASS |
| T5 crash | CLIENT2 | (not judged) 134147/268609 (0.4994) | 2.02 | 0 | 33189 | 19724 | 6 / 12008 | PASS |
| T6 split 100 | CLIENT1 | 34479/34479 (1.0000) | 2.00 | 0 | 0 | 0 | 5 / 7 | PASS |
| T6 random 100 | CLIENT1 | 34402/35766 (0.9619) | 2.93 | 81132 | — | — | 5 / 11 | record |
| T6 split 500 | CLIENT1 | 842401/842401 (1.0000) | 2.00 | 0 | 0 | 0 | 6 / 11 | PASS |
| T6 random 500 | CLIENT1 | 690265/831883 (0.8298) | 1.74 | 881987 | — | — | 8 / 18 | record |
| T6 split 1000 | CLIENT1 | 294920/3178143 (0.0928) | 1.20 | 0 | 2377748 | 1303990 | 3065 / 10319 | FAIL: not every listener, 1.20 per listener, repairs, unacknowledged |
| T6 random 1000 | CLIENT1 | 486927/3160642 (0.1541) | 0.47 | 394362 | — | — | 7251 / 20323 | record |

- T1 suite on CLIENT1: test-all, level quick, only rust-tests,gossip-sweep / started 2026-12-02 21:36:49, git ?, Linux x86_64, 24 cpus, load 3.19 0.74 0.25 / STEP                 RESULT     TIME  NOTE / rust-tests           PASS      345s / gossip-sweep         PASS       25s  identical to docs/gossip-measurements/sweep.csv / finished 2026-12-02 21:42:59: 0 failed. Logs: ~/rescuemesh-p2final/results/test-all/20261202-213649
- T1 mutation check (p2-gossip): CAUGHT a_cut_longer_than_the_give_up_is_repaired_and_reaches_every_listener  (src/peer/gossip.rs) / CAUGHT only_the_reporter_starts_a_dissemination  (src/peer/workload.rs)
- T7 demo scenario 2: [36mLook for:[0m Random push: many duplicates, and 'delivered to' falls short of every listener (the split list's is X/X). / Results in results/lab/20261202-213620-61b5c37/t7-demo/
- rm-p2pbench across CLIENT1 and CLIENT2: server bytes, direct window over idle: +6580 B, 0.32% of its P2P bytes (at most 5%) / the servers carried no P2P: yes
- offline measurement: offline_ms  runs  reconcile mean (95% CI)   p50    p95    max   held/peer  delivered  dropped(sup/ttl/age/evict)  missed /       1000     5       34.3 ms (±4.2)     28     78     81        1.2        120  0/0/0/0             0 /       5000     5       55.3 ms (±9.4)     54     87     98       11.2       1035  0/90/0/0             0 /      10000     5       51.2 ms (±9.8)     44     88     96       36.5       3520  0/125/0/0             0 /      20000     5       52.3 ms (±12.9)     46     94    101      102.8       9995  0/280/0/0             0 /      40000     5       63.2 ms (±25.4)     52     98    142      190.9      18600  0/490/0/0             0
- campaign: [22:32:27] figures not drawn (needs matplotlib) / [22:32:27] load average at the end: 1.33 0.59 0.55 1/1141 2088763 / [22:32:27] done: results/lab/20261202-213620-61b5c37/campaign/report.md
- student 4's conflicting claim (time shown and cleared on all three servers): PASS: 20 resource and 3 task conflicts, each shown and closed on all three servers / shown_on_all_ms: 20 runs, median 24 ms, largest 25 ms / cleared_on_all_ms: 20 runs, median 27 ms, largest 31 ms / reconciling_ms: 20 runs, median 1027 ms, largest 1029 ms / pause (the loser's time to undo): 1000 ms; nodes 10.7.57.146:7001,10.7.57.18:7001,10.7.57.72:7001; owner at 10.7.57.215:7403
- student 5's lab tests (D146, in dir-lab/): # Student 5 lab tests, 2026-12-03 00:15 / Build: 61b5c37 on branch p2-final. Nodes: 10.7.57.146:7001,10.7.57.18:7001,10.7.57.72:7001. / Clouds: cse1@10.7.57.146,cse1@10.7.57.18,cse1@10.7.57.72. Clients: cse1@10.7.57.215,cse1@10.7.57.225,cse1@10.7.57.21. Runs per point: 5. / | Test | Result | Detail | / |---|---|---| / | check | **PASS** | six PCs reachable | / | sudo on CLIENT1 | **SKIP** | no passwordless sudo for tc: expiry with loss, tuning and link will be skipped | / | deploy | **PASS** | 61b5c37 built on 6 machines | / | unit | **PASS** | 119 tests passed | / | mutation | **PASS** | 39 of 39 caught | / | query | **FAIL** | nodes did not start | / | converge | **FAIL** | nodes did not start | / | recover | **FAIL** | nodes did not start | / | push | **FAIL** | nodes did not start | / | expiry | **FAIL** | nodes did not start (500:1500) | / | tuning | **SKIP** | needs passwordless sudo on CLIENT1 | / | link | **SKIP** | needs passwordless sudo on CLIENT1 | / | ab | **FAIL** | nodes did not start (--record background) |
- student 1's lab tests of the P2P link (D105, in client1/peer-lab/): KNOWN-LIMIT 3, PASS 50, SKIPPED 12
- clock offsets: cse1@10.7.57.146: 97 ms (round trip 207 ms) / cse1@10.7.57.18: 98 ms (round trip 203 ms) / cse1@10.7.57.72: 105 ms (round trip 209 ms) / cse1@10.7.57.215: 98 ms (round trip 208 ms) / cse1@10.7.57.225: 145 ms (round trip 306 ms) / cse1@10.7.57.21: 117 ms (round trip 234 ms) / The lines should agree with each other to well within a second (on each machine: timedatectl).
