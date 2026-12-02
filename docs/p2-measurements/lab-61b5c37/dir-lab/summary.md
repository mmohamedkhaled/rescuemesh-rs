# Student 5 lab tests, 2026-12-03 00:15

Build: 61b5c37 on branch p2-final. Nodes: 10.7.57.146:7001,10.7.57.18:7001,10.7.57.72:7001.
Clouds: cse1@10.7.57.146,cse1@10.7.57.18,cse1@10.7.57.72. Clients: cse1@10.7.57.215,cse1@10.7.57.225,cse1@10.7.57.21. Runs per point: 5.

| Test | Result | Detail |
|---|---|---|
| check | **PASS** | six PCs reachable |
| sudo on CLIENT1 | **SKIP** | no passwordless sudo for tc: expiry with loss, tuning and link will be skipped |
| deploy | **PASS** | 61b5c37 built on 6 machines |
| unit | **PASS** | 119 tests passed |
| mutation | **PASS** | 39 of 39 caught |
| query | **FAIL** | nodes did not start |
| converge | **FAIL** | nodes did not start |
| recover | **FAIL** | nodes did not start |
| push | **FAIL** | nodes did not start |
| expiry | **FAIL** | nodes did not start (500:1500) |
| tuning | **SKIP** | needs passwordless sudo on CLIENT1 |
| link | **SKIP** | needs passwordless sudo on CLIENT1 |
| ab | **FAIL** | nodes did not start (--record background) |
