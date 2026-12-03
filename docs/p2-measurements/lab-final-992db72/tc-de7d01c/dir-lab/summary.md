# Student 5 lab tests, 2026-12-04 00:43

Build:  on branch . Nodes: 10.7.57.146:7001,10.7.57.18:7001,10.7.57.72:7001.
Clouds: cse1@10.7.57.146,cse1@10.7.57.18,cse1@10.7.57.72. Clients: cse1@10.7.57.215,cse1@10.7.57.225,cse1@10.7.57.21. Runs per point: 5.

| Test | Result | Detail |
|---|---|---|
| check | **PASS** | six PCs reachable |
| sudo on CLIENT1 | **PASS** | passwordless sudo for tc: expiry, tuning and link will run |
| deploy | **PASS** | unknown built on 6 machines |
| expiry | **DONE** | expiry.md (a measurement: compare with D144; 100 hosts with their own connections) |
| tuning | **PASS** | no false expiry at 1% and 5% loss (10% recorded in tuning.md) |
| link | **PASS** | a timed cut healed by itself; a later loss outlived the earlier cut's timer; heal cleared it |
