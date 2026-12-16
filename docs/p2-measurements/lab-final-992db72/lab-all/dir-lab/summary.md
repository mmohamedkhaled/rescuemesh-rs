# Student 5 lab tests, 2026-12-03 22:06

Build:  on branch . Nodes: 10.7.57.146:7001,10.7.57.18:7001,10.7.57.72:7001.
Clouds: cse1@10.7.57.146,cse1@10.7.57.18,cse1@10.7.57.72. Clients: cse1@10.7.57.215,cse1@10.7.57.225,cse1@10.7.57.21. Runs per point: 5.

| Test | Result | Detail |
|---|---|---|
| check | **PASS** | six PCs reachable |
| sudo on CLIENT1 | **SKIP** | no passwordless sudo for tc: expiry with loss, tuning and link will be skipped |
| deploy | **PASS** | unknown built on 6 machines |
| unit | **PASS** | 126 tests passed |
| mutation | **PASS** | 39 of 39 caught |
| query | **DONE** | query.md (a measurement: compare with D83 and D144) |
| converge | **DONE** | converge.md (a measurement) |
| recover | **DONE** | recover.md (a measurement) |
| push | **DONE** | push.md (a measurement: compare with D144) |
| expiry | **DONE** | expiry.md (a measurement: compare with D144; 100 hosts with their own connections) |
| tuning | **SKIP** | needs passwordless sudo on CLIENT1 |
| link | **SKIP** | needs passwordless sudo on CLIENT1 |
| ab | **DONE** | ab.md (a measurement for the team's option A/B choice, D94) |
