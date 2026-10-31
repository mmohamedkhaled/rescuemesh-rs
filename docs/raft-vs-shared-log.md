# Raft against the leaderless shared log

Measured on 2026-10-31 (design log D73-D76). **All numbers are quick runs: 5 runs per configuration on
one laptop.** They show the direction and the size of the differences; the full 30-run campaign and the
physical machines are still to do.

## Why this comparison exists

The instructor requires that the cloud have no coordinator, so Raft (tag `raft-final`) was replaced by a
shared log in which every log position (slot) is decided by Paxos among the three peers and any peer
proposes (D73). This document measures what that change costs and what it buys. It is the evidence for
the report's "changes in decisions and why".

## Method

- **Same machine, same harness, same settings.** Both builds were run by this branch's
  `scripts/experiments.sh` (`quick` mode), with `RM_BIN` pointing at each build's binaries, driven by
  `tools/compare.sh`. The experiments alternated between the builds (scale for the shared log, scale for
  Raft, imbalance for the shared log, ...), so a change in the machine's load affects both alike. Tables
  come from `tools/compare_summ.py`; the full output is in `raft-vs-shared-log-tables.md`.
- **Runs:** 5 per configuration, each run one sample; mean ± 95% confidence interval (t distribution).
  Each experiment starts from an empty cluster. Metric policy, planner effort 300, `fsync` on.
- **Experiments:** `scale` (1, 8, 32, 64 users, 1,000 requests per run), `imbalance` (node 3 made 60 ms
  slower per plan, 16 users, 20 s), `cpuload` (four busy threads on node 3), `failure` (one peer silent
  for 8 s under 16 users; Raft: the busiest worker and the coordinator, its worst case; shared log: the
  busiest worker and a random peer), `recovery` (the busiest worker silent for 10 s), `periodic` (the
  peers agree on a victim every 30 s, silent up to 20 s, 60 s runs).
- **Environment:** a laptop with a 12th-gen Intel Core i7-12700H, Windows 11, WSL2 Ubuntu (kernel
  6.18, 20 logical cores and 7.6 GB given to WSL), all three peers and the load generator on that one
  machine, data on the WSL virtual disk (Linux file system, not `/mnt`). Median log sync time 10.4 ms
  (Raft runs) and 11.9 ms (shared-log runs): slower than the 2-8 ms of the machine used for the earlier
  campaigns, and occasionally much slower (below). No other job was running; load average 3-8 during the
  runs (the experiment itself).
- 100 measured runs (50 per build), no failed run, no failed request, every run ended with consistent replicas.

## Results

### Healthy cluster (`scale`)

| Users | Raft req/s | Shared req/s | Raft p50 ms | Shared p50 ms | Raft p99 ms | Shared p99 ms |
|---|---|---|---|---|---|---|
| 1 | 27 ± 1 | 11 ± 0 | 33 ± 2 | 84 ± 2 | 73 ± 4 | 187 ± 6 |
| 8 | 155 ± 23 | 37 ± 6 | 48 ± 7 | 187 ± 11 | 100 ± 26 | 751 ± 499 |
| 32 | 558 ± 106 | 145 ± 26 | 53 ± 10 | 177 ± 16 | 101 ± 29 | 991 ± 1482 |
| 64 | 784 ± 145 | 279 ± 94 | 72 ± 16 | 191 ± 56 | 146 ± 40 | 645 ± 525 |

| Users | Raft agreement msgs/request | Shared agreement msgs/request | Shared slots lost to another proposer, per request |
|---|---|---|---|
| 1 | 27.9 ± 0.2 | 30.7 ± 0.3 | 0.03 |
| 8 | 11.7 ± 0.4 | 15.0 ± 0.5 | 0.14 |
| 32 | 8.0 ± 0.2 | 4.3 ± 0.3 | 0.06 |
| 64 | 7.5 ± 0.3 | 2.3 ± 0.4 | 0.03 |

"Agreement messages" are Raft's vote, append (including heartbeats), forward and snapshot messages, and
the shared log's phase-1, phase-2, `Chosen`, catch-up and snapshot messages. Not included: bids (about
5.7-6.0 per request in both) and the shared log's `Alive` (120 messages per second for the cluster, its
equivalent of heartbeats, counted with pings). Work was shared evenly by both (about 0.33 per peer).

### One slow peer, one loaded peer (`imbalance`, `cpuload`; 16 users)

| Test | Build | req/s | p50 ms | p99 ms | Work share of the affected peer |
|---|---|---|---|---|---|
| Slow peer | Raft | 280 ± 49 | 53 ± 10 | 122 ± 17 | 0.01 |
| Slow peer | Shared log | 90 ± 3 | 171 ± 5 | 370 ± 58 | 0.01 |
| CPU-loaded peer | Raft | 310 ± 19 | 47 ± 3 | 106 ± 11 | 0.16 |
| CPU-loaded peer | Shared log | 91 ± 3 | 155 ± 7 | 436 ± 58 | 0.08 |

Both move work away from the slow or loaded peer: the worker election is the same in both builds.

### A peer fails and returns (`failure`, `recovery`; 16 users)

| Test | Build, peer silenced | req/s | p99 during the fault ms | Longest gap ms | Ready after return ms | Caught up |
|---|---|---|---|---|---|---|
| Silent 8 s | Raft, the coordinator | 310 ± 27 | 114 ± 42 | 392 ± 416 | 622 ± 812 | 5,459 entries |
| Silent 8 s | Raft, the busiest worker | 319 ± 33 | 105 ± 34 | 254 ± 546 | 98 ± 35 | 5,194 entries |
| Silent 8 s | Shared log, a random peer | 93 ± 4 | 423 ± 52 | 288 ± 33 | 13 ± 8 | 376 slots |
| Silent 8 s | Shared log, the busiest worker | 93 ± 7 | 373 ± 72 | 251 ± 78 | 14 ± 7 | 380 slots |
| Silent 10 s | Raft, the busiest worker | 306 ± 26 | 110 ± 21 | 77 ± 19 | 452 ± 943 | 6,644 entries |
| Silent 10 s | Shared log, the busiest worker | 83 ± 12 | 432 ± 32 | 272 ± 74 | 15 ± 10 | 395 slots |

Raft started one election when its coordinator was silenced and none when a worker was. The shared log
never elects anything; it filled about one gap per fault (a slot the silenced peer had started).

### Periodic agreed faults (`periodic`; 16 users, 60 s, about two faults per run)

| Build | req/s | p99 ms | Longest gap ms |
|---|---|---|---|
| Raft | 289 ± 25 | 123 ± 16 | 779 ± 1,269 |
| Shared log | 84 ± 7 | 509 ± 94 | 1,069 ± 2,110 |

### Long pauses and the disk

Both builds had a few runs with a pause of seconds: Raft at most 2.6 s (periodic run 2), the shared log
4.1 s (periodic run 2) and 3.0 s (healthy cluster at 32 users, run 1, with no fault injected). **Every
pause longer than about 1 s happened in a run that also recorded slow log syncs** (100 ms or more), and
none of the runs without slow syncs had one. Slow syncs occurred in 4 of the 50 Raft runs and 12 of the 50
shared-log runs. The shared log syncs before every promise and every acceptance, on every peer, so it
meets a slow disk more often and waits for it more often. This is a correlation, not yet a proven cause;
the wide intervals of the p99 and longest-gap columns at 8 and 32 users come from these runs.

## What the numbers say

**Raft is faster in every test, by about 2.5x for one user and 3-4x under load.** The shared log
does as well as Raft on correctness (no failed request, consistent replicas everywhere) and on load
balancing, and better on rejoining.

| Expected cost or benefit (D73) | Result |
|---|---|
| Higher latency: two round trips and two disk syncs per slot | **Confirmed.** One user: 84 against 33 ms median. With about 11 ms per sync on this disk, two syncs in a row cost about 25 ms per slot, and a request needs two slots (assignment, completion) plus its plan |
| Collisions under load | **Confirmed, but smaller than feared:** 0.03-0.14 lost slots per request. The larger effect under load is that each peer has only one proposal in flight, so commands queue behind it (8 users: 187 against 48 ms median) |
| More messages | **Refuted under load:** a slot carries every command waiting at that peer, so at 32 and 64 users the shared log needs half or a third of Raft's agreement messages per request. At 1 and 8 users it needs slightly more |
| No "nothing commits until a new coordinator is elected" phase | **Confirmed:** no election ever; the longest gap when any peer fails is 251-288 ms with narrow intervals, against 392 ± 416 ms when Raft's coordinator fails. With 5 runs the difference in means is not significant |
| Agreement work spread over all three peers | **Not measured directly:** the run records the CPU of the three nodes together. The bidding spreads the planning work evenly in both builds |
| Rejoining after a silence | **Better:** ready 13-15 ms after the silence ends, against 98-622 ms for Raft. Partly because the shared log had fewer positions to catch up on (about 380 slots, each a batch, against 5,000-6,600 entries) |

**Plain conclusion.** Removing the coordinator costs speed on this laptop: about a third of Raft's
throughput and three to four times its latency, mostly from the second disk sync per decision and from
each peer proposing one slot at a time. It costs nothing in correctness, and failover no longer depends
on an election. Two things are still open before the numbers are final: letting each peer have a few
proposals in flight (the design allows about 4; not measured yet), and checking the long pauses on a
machine with a better disk.

## Reproducing

```bash
git worktree add ../rescuemesh-raft raft-final        # the Raft build
bash tools/compare.sh ../rescuemesh-raft results/compare   # on Linux; about an hour
python3 tools/compare_summ.py results/compare            # the tables
```
