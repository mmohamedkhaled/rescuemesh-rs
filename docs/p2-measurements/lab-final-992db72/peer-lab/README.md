# Student 1's lab tests: the P2P link on the six PCs
Results folder `peer-lab`. Client-side faults: **app** (the process cuts itself off; loss and delay skipped).
Machines:

```
10.7.57.146: 24 cpus, 15676 MB, kernel 6.11.0-29-generic, load 0.24 0.19 0.43
10.7.57.18: 24 cpus, 15673 MB, kernel 7.0.0-42-generic, load 0.01 0.10 0.50
10.7.57.72: 24 cpus, 15677 MB, kernel 6.8.0-47-generic, load 0.20 0.39 0.70
10.7.57.215: 24 cpus, 15676 MB, kernel 6.11.0-29-generic, load 1.49 0.52 0.22
10.7.57.225: 24 cpus, 15677 MB, kernel 6.8.0-47-generic, load 0.43 0.32 0.43
10.7.57.21: 24 cpus, 15673 MB, kernel 7.0.0-38-generic, load 0.49 0.35 0.29
```
## Overview

| Scenario | What it shows | Runs | Results |
|---|---|---|---|
| 0.1 | the link's tests on every PC | 1 | PASS 1 |
| 2.1 | the servers carry no P2P, per client-PC pair (bench) | 3 | PASS 3 |
| 2.2 | server bytes stay flat as the P2P rate grows 16x (bench) | 3 | PASS 3 |
| 4.1 | no fault: discovery, then every message delivered once | 1 | PASS 1 |
| 4.2 | client PC cut off 3 s (under the 6 s give-up) | 1 | PASS 1 |
| 4.3 | client PC cut off 15 s (over the give-up) | 1 | PASS 1 |
| 4.4 | 5% and 20% packet loss on a client PC | 2 | SKIPPED 2 |
| 4.5 | 100 ms and 1 s delay on a client PC | 2 | SKIPPED 2 |
| 4.6 | peer process killed and restarted on another port | 1 | PASS 1 |
| 4.7 | no traffic for 40 s (past the 30 s idle close), then traffic again | 1 | PASS 1 |
| 4.8 | peer process frozen 5 s (known limit of the TCP link) | 1 | KNOWN-LIMIT 1 |
| 5.1 | one server silent 20 s while peers talk | 1 | PASS 1 |
| 5.2 | one server's process stopped and restarted while peers talk | 1 | PASS 1 |
| 5.3 | all three servers stopped while peers talk | 1 | PASS 1 |
| 5.4 | a peer restarts while a server is silent | 1 | PASS 1 |
| 6.1 | 300 peers on each client PC | 1 | PASS 1 |
| 6.2 | soak with a random fault every minute | 1 | PASS 1 |

**P2P frames that reached a server:** 0 over 18 runs whose servers were read afterwards (the servers count every P2P frame they read, `p2p_in`, D104).

## 1.1 Discovery, then a direct exchange

From the no-fault runs (4.1): every host knew every other host's peers 2-1,005 ms after its peers were listening (pass: under 5,000 ms: **yes**). Their exchange is in 4.1 below.

## 2.1 The servers carry no P2P, per client-PC pair

Means over the repeats. Server bytes are summed over the three servers.

| Pair | Server B/s idle | Server B/s direct | Server B/s via servers | P2P B/s direct | Growth, % of P2P | Verdict yes |
|---|---|---|---|---|---|---|
| client 1 to client 2 | 16,268.5 | 16,496.2 | 359,328.5 | 69,557.5 | 0.33% | 1/1 |
| client 2 to client 3 | 16,192.2 | 16,502.5 | 358,420.4 | 69,734.5 | 0.44% | 1/1 |
| client 3 to client 1 | 16,219.5 | 16,448.7 | 357,514.5 | 69,911.5 | 0.33% | 1/1 |

Pass: no P2P frame at a server, and growth at most 5% of the P2P bytes (`rm-p2pbench`'s verdict).

## 3.1 Latency, direct against through the servers

Round trips on the pinger's clock, ms, p50 / p95 / p99, means over the repeats.

| Pair | Direct | Through the servers |
|---|---|---|
| client 1 to client 2 | 0.76 / 0.94 / 1.02 | 1.13 / 1.45 / 1.54 |
| client 2 to client 3 | 0.82 / 1.03 / 1.21 | 1.11 / 1.38 / 1.48 |
| client 3 to client 1 | 0.79 / 0.97 / 1.08 | 1.11 / 1.39 / 1.58 |

## 2.2 and 3.2 The P2P rate grows, the servers' bytes do not

Pings a second per pair at most (each waits for its answer); 10 pairs between client 1 and client 2.

| Rate | Server B/s idle | Server B/s direct | P2P B/s | Pings answered/s | Direct RTT p50 / p99 ms | Verdict yes |
|---|---|---|---|---|---|---|
| 20 | 16,186.8 | 16,474.5 | 69,738.0 | 197.0 | 0.74 / 1.01 | 1/1 |
| 80 | 16,236.5 | 16,487.4 | 264,424.8 | 747.0 | 0.78 / 1.06 | 1/1 |
| 320 | 16,247.7 | 16,490.8 | 751,719.0 | 2,123.5 | 0.54 / 0.80 | 1/1 |

## 4, 5 and 6 The link's promises under faults

`Required` are the sends rule 3 applies to: no cut, stop or kill touched either host from just before the send until the 6 s give-up after it, and the receiver was running. Latency is send to `Delivered` on the sender's clock.

| Run | Result | Sends | Delivered | Gave up | Required delivered | Duplicates / out of order | Latency p50 / p99 ms | p99 in faults | Restart: first delivered | Stalls |
|---|---|---|---|---|---|---|---|---|---|---|
| 4.1-nofault-r1 | PASS | 36,000 | 36,000 | 0 | 36,000/36,000 | 0 / 0 | 1.0 / 1.0 | - | after 14805 ms; after 14791 ms; after 14537 ms; after 14475 ms; after 14336 ms; after 14274 ms | 0 |
| 4.2-cut3s-r1 | PASS | 36,000 | 36,000 | 0 | 29,396/29,396 | 0 / 0 | 1.0 / 3,003.0 | 3,005.0 | after 14812 ms; after 14798 ms; after 14559 ms; after 14538 ms; after 14331 ms; after 14319 ms | 0 |
| 4.3-cut15s-r1 | PASS | 36,000 | 29,759 | 6,241 | 22,200/22,200 | 0 / 0 | 1.0 / 4,604.0 | 4,605.0 | after 14810 ms; after 14799 ms; after 14555 ms; after 14539 ms; after 14321 ms; after 14298 ms | 0 |
| 4.6-kill-r1 | PASS | 34,972 | 33,930 | 1,041 | 28,598/28,598 | 0 / 0 | 1.0 / 1.0 | 1.0 | after 14792 ms; after 14789 ms; after 14523 ms; after 14527 ms; after 203 ms; after 14303 ms; after 203 ms; after 14280 ms; after 202 ms | 0 |
| 4.7-idle-r1 | PASS | 18,000 | 18,000 | 0 | 18,000/18,000 | 0 / 0 | 1.0 / 1.0 | - | after 14800 ms; after 14789 ms; after 14541 ms; after 14509 ms; after 14309 ms; after 14285 ms | 0 |
| 4.8-freeze-r1 | KNOWN-LIMIT | 34,452 | 34,260 | 192 | 28,054/28,054 | 0 / 0 | 1.0 / 4,602.0 | 4,606.0 | after 14798 ms; after 14790 ms; after 14551 ms; after 14520 ms; after 14316 ms; after 14286 ms | 3 (15,710 ms) |
| 5.1-silence-r1 | PASS | 36,000 | 36,000 | 0 | 36,000/36,000 | 0 / 0 | 1.0 / 1.0 | 1.0 | after 14797 ms; after 14799 ms; after 14546 ms; after 14526 ms; after 14320 ms; after 14287 ms | 0 |
| 5.2-srvkill-r1 | PASS | 36,000 | 36,000 | 0 | 36,000/36,000 | 0 / 0 | 1.0 / 1.0 | 1.0 | after 14797 ms; after 14794 ms; after 14542 ms; after 14518 ms; after 14316 ms; after 14281 ms | 0 |
| 5.3-srvstop-r1 | PASS | 36,000 | 36,000 | 0 | 36,000/36,000 | 0 / 0 | 1.0 / 1.0 | 1.0 | after 14805 ms; after 14793 ms; after 14554 ms; after 14537 ms; after 14318 ms; after 14310 ms | 0 |
| 5.4-silence-restart-r1 | PASS | 35,280 | 34,567 | 711 | 28,611/28,611 | 0 / 0 | 1.0 / 1.0 | 1.0 | after 14806 ms; after 14793 ms; after 14569 ms; after 14536 ms; after 203 ms; after 14343 ms; after 202 ms; after 14304 ms; after 203 ms | 0 |
| 6.1-many-r1 | PASS | 108,000 | 108,000 | 0 | 108,000/108,000 | 0 / 0 | 0.0 / 1.0 | - | after 14798 ms; after 14800 ms; after 14542 ms; after 14532 ms; after 14316 ms; after 14295 ms | 0 |
| 6.2-soak-10min | PASS | 180,000 | 168,723 | 11,277 | 145,397/145,397 | 0 / 0 | 1.0 / 4,601.0 | 4,605.0 | - | 0 |

A stall is a process whose loop did not run for over 0.5 s (the PC stood still); it counts as a freeze of its host.

**P2P while the cloud fails.** p99 delivery latency against the no-fault runs (4.1, mean p99 1.0 ms). Pass: within 10% (or within 1 ms, below what the clocks resolve).

| Run | p99 ms | 4.1 p99 ms | Ratio | Within 10% |
|---|---|---|---|---|
| 5.1-silence-r1 | 1.0 | 1.0 | 1.00 | yes |
| 5.2-srvkill-r1 | 1.0 | 1.0 | 1.00 | yes |
| 5.3-srvstop-r1 | 1.0 | 1.0 | 1.00 | yes |
| 5.4-silence-restart-r1 | 1.0 | 1.0 | 1.00 | yes |

## 3.3 Link overhead and duplicates

Summed over the hosts' links (a restarted process's counters start again). `Transmitted` counts every `Deliver` frame, resends included; duplicates are copies the link received and dropped (acknowledged, not passed on).

| Run | Sends | Deliver frames | Resends | Frames per delivered | Acks | Duplicates dropped | Highest memory |
|---|---|---|---|---|---|---|---|
| 4.1-nofault-r1 | 36,000 | 36,000 | 0 | 1.000 | 36,000 | 0 | 5 MB |
| 4.2-cut3s-r1 | 36,000 | 41,883 | 5,883 | 1.163 | 36,000 | 0 | 5 MB |
| 4.3-cut15s-r1 | 36,000 | 77,878 | 41,878 | 2.617 | 29,759 | 0 | 5 MB |
| 4.6-kill-r1 | 31,920 | 37,125 | 5,205 | 1.202 | 30,892 | 0 | 5 MB |
| 4.7-idle-r1 | 18,000 | 18,000 | 0 | 1.000 | 18,000 | 0 | 5 MB |
| 4.8-freeze-r1 | 34,452 | 40,808 | 6,356 | 1.191 | 34,328 | 321 | 5 MB |
| 5.1-silence-r1 | 36,000 | 36,000 | 0 | 1.000 | 36,000 | 0 | 5 MB |
| 5.2-srvkill-r1 | 36,000 | 36,000 | 0 | 1.000 | 36,000 | 0 | 5 MB |
| 5.3-srvstop-r1 | 36,000 | 36,000 | 0 | 1.000 | 36,000 | 0 | 5 MB |
| 5.4-silence-restart-r1 | 31,620 | 35,175 | 3,555 | 1.138 | 30,900 | 0 | 5 MB |
| 6.1-many-r1 | 108,000 | 108,000 | 0 | 1.000 | 108,000 | 0 | 8 MB |
| 6.2-soak-10min | 180,000 | 263,197 | 83,197 | 1.560 | 168,723 | 0 | 6 MB |
