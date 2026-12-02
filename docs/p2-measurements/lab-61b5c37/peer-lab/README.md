# Student 1's lab tests: the P2P link on the six PCs
Results folder `peer-lab`. Client-side faults: **app** (the process cuts itself off; loss and delay skipped).
Machines:

```
10.7.57.146: 24 cpus, 15676 MB, kernel 6.11.0-29-generic, load 1.30 1.83 1.67
10.7.57.18: 24 cpus, 15673 MB, kernel 7.0.0-42-generic, load 1.34 1.89 1.74
10.7.57.72: 24 cpus, 15677 MB, kernel 6.8.0-47-generic, load 1.32 1.85 1.81
10.7.57.215: 24 cpus, 15676 MB, kernel 6.11.0-29-generic, load 0.86 0.55 0.54
10.7.57.225: 24 cpus, 15677 MB, kernel 6.8.0-47-generic, load 0.31 0.29 0.28
10.7.57.21: 24 cpus, 15673 MB, kernel 7.0.0-38-generic, load 0.24 0.28 0.29
```
## Overview

| Scenario | What it shows | Runs | Results |
|---|---|---|---|
| 0.1 | the link's tests on every PC | 1 | PASS 1 |
| 2.1 | the servers carry no P2P, per client-PC pair (bench) | 9 | PASS 9 |
| 2.2 | server bytes stay flat as the P2P rate grows 16x (bench) | 9 | PASS 9 |
| 4.1 | no fault: discovery, then every message delivered once | 3 | PASS 3 |
| 4.2 | client PC cut off 3 s (under the 6 s give-up) | 3 | PASS 3 |
| 4.3 | client PC cut off 15 s (over the give-up) | 3 | PASS 3 |
| 4.4 | 5% and 20% packet loss on a client PC | 6 | SKIPPED 6 |
| 4.5 | 100 ms and 1 s delay on a client PC | 6 | SKIPPED 6 |
| 4.6 | peer process killed and restarted on another port | 3 | PASS 3 |
| 4.7 | no traffic for 40 s (past the 30 s idle close), then traffic again | 3 | PASS 3 |
| 4.8 | peer process frozen 5 s (known limit of the TCP link) | 3 | KNOWN-LIMIT 3 |
| 5.1 | one server silent 20 s while peers talk | 3 | PASS 3 |
| 5.2 | one server's process stopped and restarted while peers talk | 3 | PASS 3 |
| 5.3 | all three servers stopped while peers talk | 3 | PASS 3 |
| 5.4 | a peer restarts while a server is silent | 3 | PASS 3 |
| 6.1 | 300 peers on each client PC | 3 | PASS 3 |
| 6.2 | soak with a random fault every minute | 1 | PASS 1 |

**P2P frames that reached a server:** 0 over 52 runs whose servers were read afterwards (the servers count every P2P frame they read, `p2p_in`, D104).

## 1.1 Discovery, then a direct exchange

From the no-fault runs (4.1): every host knew every other host's peers 1-1,005 ms after its peers were listening (pass: under 5,000 ms: **yes**). Their exchange is in 4.1 below.

## 2.1 The servers carry no P2P, per client-PC pair

Means over the repeats. Server bytes are summed over the three servers.

| Pair | Server B/s idle | Server B/s direct | Server B/s via servers | P2P B/s direct | Growth, % of P2P | Verdict yes |
|---|---|---|---|---|---|---|
| client 1 to client 2 | 16,223.2 | 16,504.6 | 358,970.1 | 69,734.5 | 0.40% | 3/3 |
| client 2 to client 3 | 16,213.0 | 16,454.4 | 358,098.5 | 69,677.8 | 0.35% | 3/3 |
| client 3 to client 1 | 16,224.0 | 16,471.3 | 358,384.2 | 69,912.7 | 0.35% | 3/3 |

Pass: no P2P frame at a server, and growth at most 5% of the P2P bytes (`rm-p2pbench`'s verdict).

## 3.1 Latency, direct against through the servers

Round trips on the pinger's clock, ms, p50 / p95 / p99, means over the repeats.

| Pair | Direct | Through the servers |
|---|---|---|
| client 1 to client 2 | 0.79 / 0.98 / 1.11 | 1.11 / 1.37 / 1.53 |
| client 2 to client 3 | 0.81 / 0.98 / 1.12 | 1.14 / 1.42 / 1.53 |
| client 3 to client 1 | 0.77 / 0.94 / 1.06 | 1.06 / 1.31 / 1.45 |

## 2.2 and 3.2 The P2P rate grows, the servers' bytes do not

Pings a second per pair at most (each waits for its answer); 10 pairs between client 1 and client 2.

| Rate | Server B/s idle | Server B/s direct | P2P B/s | Pings answered/s | Direct RTT p50 / p99 ms | Verdict yes |
|---|---|---|---|---|---|---|
| 20 | 16,290.1 | 16,472.0 | 69,735.7 | 197.0 | 0.75 / 1.13 | 3/3 |
| 80 | 16,240.6 | 16,469.8 | 263,594.6 | 744.5 | 0.79 / 1.08 | 3/3 |
| 320 | 16,243.2 | 16,461.8 | 748,461.5 | 2,114.3 | 0.58 / 0.81 | 3/3 |

## 4, 5 and 6 The link's promises under faults

`Required` are the sends rule 3 applies to: no cut, stop or kill touched either host from just before the send until the 6 s give-up after it, and the receiver was running. Latency is send to `Delivered` on the sender's clock.

| Run | Result | Sends | Delivered | Gave up | Required delivered | Duplicates / out of order | Latency p50 / p99 ms | p99 in faults | Restart: first delivered | Stalls |
|---|---|---|---|---|---|---|---|---|---|---|
| 4.1-nofault-r1 | PASS | 12,000 | 12,000 | 0 | 12,000/12,000 | 0 / 0 | 1.0 / 1.0 | - | - | 0 |
| 4.2-cut3s-r1 | PASS | 12,000 | 12,000 | 0 | 9,798/9,798 | 0 / 0 | 1.0 / 3,003.0 | 3,005.0 | - | 0 |
| 4.3-cut15s-r1 | PASS | 12,000 | 9,920 | 2,080 | 7,400/7,400 | 0 / 0 | 1.0 / 4,604.0 | 4,605.0 | - | 0 |
| 4.6-kill-r1 | PASS | 11,659 | 11,311 | 347 | 9,412/9,412 | 0 / 0 | 1.0 / 1.0 | 1.0 | after 203 ms | 0 |
| 4.7-idle-r1 | PASS | 6,000 | 6,000 | 0 | 6,000/6,000 | 0 / 0 | 1.0 / 1.0 | - | - | 0 |
| 4.8-freeze-r1 | KNOWN-LIMIT | 11,484 | 11,420 | 64 | 9,321/9,321 | 0 / 0 | 1.0 / 4,602.0 | 4,606.0 | - | 1 (5,234 ms) |
| 5.1-silence-r1 | PASS | 12,000 | 12,000 | 0 | 12,000/12,000 | 0 / 0 | 1.0 / 1.0 | 1.0 | - | 0 |
| 5.2-srvkill-r1 | PASS | 12,000 | 12,000 | 0 | 12,000/12,000 | 0 / 0 | 1.0 / 1.0 | 1.0 | - | 0 |
| 5.3-srvstop-r1 | PASS | 12,000 | 12,000 | 0 | 12,000/12,000 | 0 / 0 | 1.0 / 1.0 | 1.0 | - | 0 |
| 5.4-silence-restart-r1 | PASS | 11,758 | 11,521 | 236 | 9,418/9,418 | 0 / 0 | 1.0 / 1.0 | 1.0 | after 203 ms | 0 |
| 6.1-many-r1 | PASS | 36,000 | 36,000 | 0 | 36,000/36,000 | 0 / 0 | 0.0 / 1.0 | - | - | 0 |
| 4.1-nofault-r2 | PASS | 12,000 | 12,000 | 0 | 12,000/12,000 | 0 / 0 | 1.0 / 1.0 | - | - | 0 |
| 4.2-cut3s-r2 | PASS | 12,000 | 12,000 | 0 | 9,798/9,798 | 0 / 0 | 1.0 / 3,003.0 | 3,005.0 | - | 0 |
| 4.3-cut15s-r2 | PASS | 12,000 | 9,920 | 2,080 | 7,399/7,399 | 0 / 0 | 1.0 / 4,604.0 | 4,605.0 | - | 0 |
| 4.6-kill-r2 | PASS | 11,655 | 11,309 | 346 | 9,412/9,412 | 0 / 0 | 1.0 / 1.0 | 1.0 | after 204 ms | 0 |
| 4.7-idle-r2 | PASS | 6,000 | 6,000 | 0 | 6,000/6,000 | 0 / 0 | 1.0 / 1.0 | - | - | 0 |
| 4.8-freeze-r2 | KNOWN-LIMIT | 11,486 | 11,421 | 65 | 9,319/9,319 | 0 / 0 | 1.0 / 4,602.0 | 4,606.0 | - | 1 (5,242 ms) |
| 5.1-silence-r2 | PASS | 12,000 | 12,000 | 0 | 12,000/12,000 | 0 / 0 | 1.0 / 1.0 | 1.0 | - | 0 |
| 5.2-srvkill-r2 | PASS | 12,000 | 12,000 | 0 | 12,000/12,000 | 0 / 0 | 1.0 / 1.0 | 1.0 | - | 0 |
| 5.3-srvstop-r2 | PASS | 12,000 | 12,000 | 0 | 12,000/12,000 | 0 / 0 | 1.0 / 1.0 | 1.0 | - | 0 |
| 5.4-silence-restart-r2 | PASS | 11,756 | 11,519 | 237 | 9,418/9,418 | 0 / 0 | 1.0 / 1.0 | 1.0 | after 202 ms | 0 |
| 6.1-many-r2 | PASS | 36,000 | 36,000 | 0 | 36,000/36,000 | 0 / 0 | 0.0 / 1.0 | - | - | 0 |
| 4.1-nofault-r3 | PASS | 12,000 | 12,000 | 0 | 12,000/12,000 | 0 / 0 | 1.0 / 1.0 | - | - | 0 |
| 4.2-cut3s-r3 | PASS | 12,000 | 12,000 | 0 | 9,798/9,798 | 0 / 0 | 1.0 / 3,003.0 | 3,005.0 | - | 0 |
| 4.3-cut15s-r3 | PASS | 12,000 | 9,920 | 2,080 | 7,399/7,399 | 0 / 0 | 1.0 / 4,604.0 | 4,605.0 | - | 0 |
| 4.6-kill-r3 | PASS | 11,661 | 11,315 | 346 | 9,412/9,412 | 0 / 0 | 1.0 / 1.0 | 1.0 | after 202 ms | 0 |
| 4.7-idle-r3 | PASS | 6,000 | 6,000 | 0 | 6,000/6,000 | 0 / 0 | 1.0 / 1.0 | - | - | 0 |
| 4.8-freeze-r3 | KNOWN-LIMIT | 11,484 | 11,420 | 64 | 9,321/9,321 | 0 / 0 | 1.0 / 4,602.0 | 4,606.0 | - | 1 (5,230 ms) |
| 5.1-silence-r3 | PASS | 12,000 | 12,000 | 0 | 12,000/12,000 | 0 / 0 | 1.0 / 1.0 | 1.0 | - | 0 |
| 5.2-srvkill-r3 | PASS | 12,000 | 12,000 | 0 | 12,000/12,000 | 0 / 0 | 1.0 / 1.0 | 1.0 | - | 0 |
| 5.3-srvstop-r3 | PASS | 12,000 | 12,000 | 0 | 12,000/12,000 | 0 / 0 | 1.0 / 1.0 | 1.0 | - | 0 |
| 5.4-silence-restart-r3 | PASS | 11,757 | 11,519 | 238 | 9,418/9,418 | 0 / 0 | 1.0 / 1.0 | 1.0 | after 203 ms | 0 |
| 6.1-many-r3 | PASS | 36,000 | 36,000 | 0 | 36,000/36,000 | 0 / 0 | 0.0 / 1.0 | - | - | 0 |
| 6.2-soak-30min | PASS | 540,000 | 502,448 | 37,552 | 429,781/429,781 | 0 / 0 | 1.0 / 4,602.0 | 4,605.0 | - | 0 |

A stall is a process whose loop did not run for over 0.5 s (the PC stood still); it counts as a freeze of its host.

**P2P while the cloud fails.** p99 delivery latency against the no-fault runs (4.1, mean p99 1.0 ms). Pass: within 10% (or within 1 ms, below what the clocks resolve).

| Run | p99 ms | 4.1 p99 ms | Ratio | Within 10% |
|---|---|---|---|---|
| 5.1-silence-r1 | 1.0 | 1.0 | 1.00 | yes |
| 5.1-silence-r2 | 1.0 | 1.0 | 1.00 | yes |
| 5.1-silence-r3 | 1.0 | 1.0 | 1.00 | yes |
| 5.2-srvkill-r1 | 1.0 | 1.0 | 1.00 | yes |
| 5.2-srvkill-r2 | 1.0 | 1.0 | 1.00 | yes |
| 5.2-srvkill-r3 | 1.0 | 1.0 | 1.00 | yes |
| 5.3-srvstop-r1 | 1.0 | 1.0 | 1.00 | yes |
| 5.3-srvstop-r2 | 1.0 | 1.0 | 1.00 | yes |
| 5.3-srvstop-r3 | 1.0 | 1.0 | 1.00 | yes |
| 5.4-silence-restart-r1 | 1.0 | 1.0 | 1.00 | yes |
| 5.4-silence-restart-r2 | 1.0 | 1.0 | 1.00 | yes |
| 5.4-silence-restart-r3 | 1.0 | 1.0 | 1.00 | yes |

## 3.3 Link overhead and duplicates

Summed over the hosts' links (a restarted process's counters start again). `Transmitted` counts every `Deliver` frame, resends included; duplicates are copies the link received and dropped (acknowledged, not passed on).

| Run | Sends | Deliver frames | Resends | Frames per delivered | Acks | Duplicates dropped | Highest memory |
|---|---|---|---|---|---|---|---|
| 4.1-nofault-r1 | 12,000 | 12,000 | 0 | 1.000 | 12,000 | 0 | 5 MB |
| 4.2-cut3s-r1 | 12,000 | 13,960 | 1,960 | 1.163 | 12,000 | 0 | 5 MB |
| 4.3-cut15s-r1 | 12,000 | 25,960 | 13,960 | 2.617 | 9,920 | 0 | 5 MB |
| 4.6-kill-r1 | 10,640 | 12,375 | 1,735 | 1.202 | 10,299 | 0 | 5 MB |
| 4.7-idle-r1 | 6,000 | 6,000 | 0 | 1.000 | 6,000 | 0 | 5 MB |
| 4.8-freeze-r1 | 11,484 | 13,598 | 2,114 | 1.191 | 11,424 | 64 | 5 MB |
| 5.1-silence-r1 | 12,000 | 12,000 | 0 | 1.000 | 12,000 | 0 | 5 MB |
| 5.2-srvkill-r1 | 12,000 | 12,000 | 0 | 1.000 | 12,000 | 0 | 5 MB |
| 5.3-srvstop-r1 | 12,000 | 12,000 | 0 | 1.000 | 12,000 | 0 | 5 MB |
| 5.4-silence-restart-r1 | 10,540 | 11,720 | 1,180 | 1.137 | 10,300 | 0 | 5 MB |
| 6.1-many-r1 | 36,000 | 36,000 | 0 | 1.000 | 36,000 | 0 | 8 MB |
| 4.1-nofault-r2 | 12,000 | 12,000 | 0 | 1.000 | 12,000 | 0 | 5 MB |
| 4.2-cut3s-r2 | 12,000 | 13,960 | 1,960 | 1.163 | 12,000 | 0 | 5 MB |
| 4.3-cut15s-r2 | 12,000 | 25,957 | 13,957 | 2.617 | 9,920 | 0 | 5 MB |
| 4.6-kill-r2 | 10,640 | 12,370 | 1,730 | 1.202 | 10,297 | 0 | 5 MB |
| 4.7-idle-r2 | 6,000 | 6,000 | 0 | 1.000 | 6,000 | 0 | 5 MB |
| 4.8-freeze-r2 | 11,486 | 13,593 | 2,107 | 1.190 | 11,437 | 63 | 5 MB |
| 5.1-silence-r2 | 12,000 | 12,000 | 0 | 1.000 | 12,000 | 0 | 5 MB |
| 5.2-srvkill-r2 | 12,000 | 12,000 | 0 | 1.000 | 12,000 | 0 | 5 MB |
| 5.3-srvstop-r2 | 12,000 | 12,000 | 0 | 1.000 | 12,000 | 0 | 5 MB |
| 5.4-silence-restart-r2 | 10,540 | 11,725 | 1,185 | 1.138 | 10,299 | 0 | 5 MB |
| 6.1-many-r2 | 36,000 | 36,000 | 0 | 1.000 | 36,000 | 0 | 8 MB |
| 4.1-nofault-r3 | 12,000 | 12,000 | 0 | 1.000 | 12,000 | 0 | 5 MB |
| 4.2-cut3s-r3 | 12,000 | 13,960 | 1,960 | 1.163 | 12,000 | 0 | 5 MB |
| 4.3-cut15s-r3 | 12,000 | 25,960 | 13,960 | 2.617 | 9,920 | 0 | 5 MB |
| 4.6-kill-r3 | 10,640 | 12,370 | 1,730 | 1.202 | 10,297 | 0 | 5 MB |
| 4.7-idle-r3 | 6,000 | 6,000 | 0 | 1.000 | 6,000 | 0 | 5 MB |
| 4.8-freeze-r3 | 11,484 | 13,598 | 2,114 | 1.191 | 11,426 | 64 | 5 MB |
| 5.1-silence-r3 | 12,000 | 12,000 | 0 | 1.000 | 12,000 | 0 | 5 MB |
| 5.2-srvkill-r3 | 12,000 | 12,000 | 0 | 1.000 | 12,000 | 0 | 5 MB |
| 5.3-srvstop-r3 | 12,000 | 12,000 | 0 | 1.000 | 12,000 | 0 | 5 MB |
| 5.4-silence-restart-r3 | 10,540 | 11,730 | 1,190 | 1.139 | 10,299 | 0 | 5 MB |
| 6.1-many-r3 | 36,000 | 36,000 | 0 | 1.000 | 36,000 | 0 | 8 MB |
| 6.2-soak-30min | 540,000 | 820,387 | 280,387 | 1.633 | 502,448 | 0 | 7 MB |
