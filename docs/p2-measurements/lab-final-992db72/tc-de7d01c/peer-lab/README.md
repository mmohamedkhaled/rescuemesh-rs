# Student 1's lab tests: the P2P link on the six PCs
Results folder `peer-lab-tc`. Client-side faults: **tc** (tc netem on the client PC's interface).
Machines:

```
10.7.57.146: 24 cpus, 15676 MB, kernel 6.11.0-29-generic, load 0.00 0.00 0.00
10.7.57.18: 24 cpus, 15673 MB, kernel 7.0.0-42-generic, load 0.01 0.02 0.01
10.7.57.72: 24 cpus, 15677 MB, kernel 6.8.0-47-generic, load 0.08 0.24 0.24
10.7.57.215: 24 cpus, 15676 MB, kernel 6.11.0-29-generic, load 0.09 0.03 0.01
10.7.57.225: 24 cpus, 15677 MB, kernel 6.8.0-47-generic, load 0.26 0.27 0.29
10.7.57.21: 24 cpus, 15673 MB, kernel 7.0.0-38-generic, load 0.40 0.34 0.29
```
## Overview

| Scenario | What it shows | Runs | Results |
|---|---|---|---|
| 4.4 | 5% and 20% packet loss on a client PC | 2 | PASS 2 |
| 4.5 | 100 ms and 1 s delay on a client PC | 2 | PASS 2 |

**P2P frames that reached a server:** 0 over 4 runs whose servers were read afterwards (the servers count every P2P frame they read, `p2p_in`, D104).

## 4, 5 and 6 The link's promises under faults

`Required` are the sends rule 3 applies to: no cut, stop or kill touched either host from just before the send until the 6 s give-up after it, and the receiver was running. Latency is send to `Delivered` on the sender's clock.

| Run | Result | Sends | Delivered | Gave up | Required delivered | Duplicates / out of order | Latency p50 / p99 ms | p99 in faults | Restart: first delivered | Stalls |
|---|---|---|---|---|---|---|---|---|---|---|
| 4.4-loss5-r1 | PASS | 12,000 | 12,000 | 0 | 12,000/12,000 | 0 / 0 | 1.0 / 38.0 | 152.0 | - | 0 |
| 4.4-loss20-r1 | PASS | 12,000 | 12,000 | 0 | 12,000/12,000 | 0 / 0 | 1.0 / 769.0 | 1,099.0 | - | 0 |
| 4.5-delay100-r1 | PASS | 12,000 | 12,000 | 0 | 12,000/12,000 | 0 / 0 | 1.0 / 101.0 | 101.0 | - | 0 |
| 4.5-delay1000-r1 | PASS | 12,000 | 12,000 | 0 | 12,000/12,000 | 0 / 0 | 1.0 / 1,581.0 | 1,643.1 | - | 0 |

A stall is a process whose loop did not run for over 0.5 s (the PC stood still); it counts as a freeze of its host.

## 3.3 Link overhead and duplicates

Summed over the hosts' links (a restarted process's counters start again). `Transmitted` counts every `Deliver` frame, resends included; duplicates are copies the link received and dropped (acknowledged, not passed on).

| Run | Sends | Deliver frames | Resends | Frames per delivered | Acks | Duplicates dropped | Highest memory |
|---|---|---|---|---|---|---|---|
| 4.4-loss5-r1 | 12,000 | 12,035 | 35 | 1.003 | 12,035 | 35 | 5 MB |
| 4.4-loss20-r1 | 12,000 | 13,021 | 1,021 | 1.085 | 13,021 | 1,021 | 5 MB |
| 4.5-delay100-r1 | 12,000 | 12,000 | 0 | 1.000 | 12,000 | 0 | 5 MB |
| 4.5-delay1000-r1 | 12,000 | 20,120 | 8,120 | 1.677 | 20,120 | 8,120 | 6 MB |
