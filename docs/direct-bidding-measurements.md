# The worker chosen without the log: measurements (design log D94)

What it costs to keep the shared log in the request path, and what recording in the background costs
instead. Three builds, the same machine, the same harness, directory mode throughout:

| Build | What it does | Why |
|---|---|---|
| **Today** | The tag `log-in-path` (worktree `../rescuemesh-log-in-path`). The winner proposes `Assign` and starts planning when the log applies it; the plan goes to the log (`CompleteClaimed`) and every server answers when it is applied | The baseline |
| **A** | The branch `direct-bidding`, `rm-node --record background`. Nobody waits for the log; it records `Started` and `Taken` | The option being measured (option A) |
| **Off** | The same build, `rm-node --record off`: no `Started`, no `Taken` | The floor: close to what option B would cost |

**The cost of option A is the gap between A and Off. The gap between Today and A is what removing
the waits saved.**

## Method

- `tools/direct_compare.sh ../rescuemesh-log-in-path OUT`, then `python3 tools/direct_summ.py OUT`.
- Three nodes on one machine (127.0.0.1), each build with its own `rm-node` and `rm-load` (the
  client middleware is part of the build), data on the Linux disk with fsync on.
- Directory mode: `rm-node --resources directory`, `rm-load --resource-clients 2000` (2,000 resource
  clients, one resource each, behind one listener, plus a row for every user).
- 1, 8, 32, 64 and 128 closed-loop users (128 is past saturation); 10 s measured after 2 s of
  warm-up; planner effort 300 (the default) in every build; workload seed = run number, so the three
  builds see the same requests.
- 5 runs per build and level. The builds alternate run by run (run 1 of every level and build, then
  run 2, ...), so that a change in the machine's load affects all three alike. Every run starts
  from a fresh cluster.
- Measured: request delay at p50 and p99 and throughput (`rm-load`); messages per request by class
  (the nodes' counters at the end of the run divided by every request issued, warm-up included);
  `slow_loop`, `backlog`, `slow_events` and `slow_fsync` events in the nodes' event logs; the shared
  log's proposals, lost slots and rejections; how far the log falls behind (the age of the oldest
  command a node is waiting for, the most seen in samples every 200 ms; A only); and the new counters.
- Raw results were checked with `tools/verify_run.py --all OUT` (every number recomputed from
  `requests.csv`).
- Mean ± 95% confidence interval over the 5 runs (Student's t).

## Environment

One laptop: Intel Core i7-12700H, 20 logical cores and 8 GB given to WSL2 (Linux 6.18, Windows 11
host), data on WSL's ext4 disk. All three nodes, the 2,000 resource clients and the users ran on it
and shared its CPU and disk. Load average 4.5 when the measurement started (the build had just
finished); no other job was running. 2026-11-02, 00:18-00:40, 75 runs, none failed. Build A and Off:
the working tree of `direct-bidding` before Stage 5 (commit `c41835e` plus the uncommitted changes
of Stages 1-4); Today: the tag `log-in-path` (`c41835e`).

## Results

### Request delay and throughput

| Users | Build | req/s | p50 ms | p99 ms | failed | answered late |
|---:|---|---:|---:|---:|---:|---:|
| 1 | Today (log in the path) (5) | 15 ± 4 | 62.1 ± 11.0 | 205.9 ± 228.5 | 0 ± 0 | 1 ± 0 |
| 1 | A (records in the background) (5) | 122 ± 7 | 8.1 ± 0.4 | 10.8 ± 0.7 | 0 ± 0 | 1 ± 0 |
| 1 | Off (no records) (5) | 134 ± 6 | 7.3 ± 0.4 | 9.8 ± 0.3 | 0 ± 0 | 1 ± 0 |
| 8 | Today (log in the path) (5) | 38 ± 3 | 195.3 ± 17.0 | 420.5 ± 49.7 | 0 ± 0 | 8 ± 1 |
| 8 | A (records in the background) (5) | 491 ± 40 | 13.0 ± 1.6 | 80.2 ± 2.6 | 0 ± 0 | 7 ± 1 |
| 8 | Off (no records) (5) | 492 ± 49 | 13.0 ± 2.0 | 81.0 ± 2.6 | 0 ± 0 | 7 ± 1 |
| 32 | Today (log in the path) (5) | 137 ± 21 | 215.6 ± 39.0 | 485.8 ± 129.3 | 0 ± 0 | 32 ± 0 |
| 32 | A (records in the background) (5) | 512 ± 64 | 56.3 ± 8.2 | 173.6 ± 6.9 | 0 ± 0 | 32 ± 1 |
| 32 | Off (no records) (5) | 533 ± 64 | 53.5 ± 8.1 | 173.3 ± 7.1 | 0 ± 0 | 31 ± 1 |
| 64 | Today (log in the path) (5) | 250 ± 34 | 223.6 ± 33.5 | 573.5 ± 165.1 | 0 ± 0 | 64 ± 0 |
| 64 | A (records in the background) (5) | 503 ± 69 | 115.8 ± 17.8 | 328.7 ± 25.0 | 0 ± 0 | 63 ± 1 |
| 64 | Off (no records) (5) | 550 ± 70 | 99.1 ± 10.9 | 334.7 ± 49.5 | 0 ± 0 | 64 ± 1 |
| 128 | Today (log in the path) (5) | 417 ± 72 | 280.3 ± 45.5 | 665.8 ± 140.1 | 0 ± 0 | 126 ± 4 |
| 128 | A (records in the background) (5) | 515 ± 86 | 235.7 ± 44.8 | 656.3 ± 90.8 | 0 ± 0 | 127 ± 1 |
| 128 | Off (no records) (5) | 518 ± 70 | 229.1 ± 30.0 | 662.7 ± 104.0 | 0 ± 0 | 127 ± 1 |

### Messages per request (sent, all three servers, warm-up included)

| Users | Build | log (Paxos) | bid | client in | client out | claim |
|---:|---|---:|---:|---:|---:|---:|
| 1 | Today (log in the path) (5) | 21.88 ± 0.60 | 6.05 ± 0.13 | 3.00 ± 0.01 | 3.00 ± 0.00 | 2.23 ± 0.05 |
| 1 | A (records in the background) (5) | 4.57 ± 0.69 | 6.00 ± 0.00 | 6.00 ± 0.00 | 4.00 ± 0.00 | 2.20 ± 0.02 |
| 1 | Off (no records) (5) | 0.01 ± 0.00 | 6.00 ± 0.00 | 6.00 ± 0.00 | 4.00 ± 0.00 | 2.21 ± 0.02 |
| 8 | Today (log in the path) (5) | 14.63 ± 0.47 | 6.11 ± 0.07 | 3.00 ± 0.00 | 3.00 ± 0.00 | 2.20 ± 0.04 |
| 8 | A (records in the background) (5) | 0.98 ± 0.09 | 6.00 ± 0.00 | 6.00 ± 0.00 | 4.00 ± 0.00 | 2.42 ± 0.03 |
| 8 | Off (no records) (5) | 0.00 ± 0.00 | 6.00 ± 0.00 | 6.00 ± 0.00 | 4.00 ± 0.00 | 2.43 ± 0.05 |
| 32 | Today (log in the path) (5) | 4.03 ± 0.27 | 6.16 ± 0.09 | 3.00 ± 0.00 | 3.00 ± 0.00 | 2.25 ± 0.02 |
| 32 | A (records in the background) (5) | 1.08 ± 0.06 | 6.00 ± 0.00 | 6.00 ± 0.00 | 4.00 ± 0.00 | 2.50 ± 0.08 |
| 32 | Off (no records) (5) | 0.00 ± 0.00 | 6.00 ± 0.00 | 6.00 ± 0.00 | 4.00 ± 0.00 | 2.54 ± 0.13 |
| 64 | Today (log in the path) (5) | 2.18 ± 0.09 | 6.25 ± 0.15 | 3.00 ± 0.00 | 3.00 ± 0.00 | 2.30 ± 0.02 |
| 64 | A (records in the background) (5) | 1.05 ± 0.09 | 6.00 ± 0.00 | 6.00 ± 0.00 | 4.00 ± 0.00 | 2.50 ± 0.09 |
| 64 | Off (no records) (5) | 0.00 ± 0.00 | 6.00 ± 0.00 | 6.00 ± 0.00 | 4.00 ± 0.00 | 2.56 ± 0.11 |
| 128 | Today (log in the path) (5) | 1.32 ± 0.20 | 6.38 ± 0.29 | 3.00 ± 0.00 | 3.00 ± 0.00 | 2.39 ± 0.07 |
| 128 | A (records in the background) (5) | 1.04 ± 0.05 | 5.95 ± 0.03 | 6.00 ± 0.00 | 4.00 ± 0.00 | 2.53 ± 0.14 |
| 128 | Off (no records) (5) | 0.00 ± 0.00 | 5.84 ± 0.29 | 6.00 ± 0.00 | 4.00 ± 0.00 | 2.53 ± 0.12 |

### Event loop and disk (events per run, all three servers)

| Users | Build | slow_loop | backlog | slow_events | slow fsyncs | fsync ms | CPU cores |
|---:|---|---:|---:|---:|---:|---:|---:|
| 1 | Today (log in the path) (5) | 0.0 ± 0.0 | 0.0 ± 0.0 | 0.0 ± 0.0 | 2.8 ± 6.5 | 10.8 ± 3.7 | 0.28 ± 0.05 |
| 1 | A (records in the background) (5) | 0.0 ± 0.0 | 0.0 ± 0.0 | 0.0 ± 0.0 | 0.0 ± 0.0 | 15.9 ± 6.3 | 1.25 ± 0.02 |
| 1 | Off (no records) (5) | 0.0 ± 0.0 | 0.0 ± 0.0 | 0.0 ± 0.0 | 0.0 ± 0.0 | 8.4 ± 2.8 | 1.12 ± 0.01 |
| 8 | Today (log in the path) (5) | 0.0 ± 0.0 | 0.0 ± 0.0 | 0.0 ± 0.0 | 0.0 ± 0.0 | 15.0 ± 3.4 | 0.46 ± 0.03 |
| 8 | A (records in the background) (5) | 0.0 ± 0.0 | 0.0 ± 0.0 | 0.0 ± 0.0 | 0.0 ± 0.0 | 17.5 ± 8.9 | 6.42 ± 0.20 |
| 8 | Off (no records) (5) | 0.0 ± 0.0 | 0.0 ± 0.0 | 0.0 ± 0.0 | 0.0 ± 0.0 | 11.2 ± 3.3 | 5.90 ± 0.15 |
| 32 | Today (log in the path) (5) | 0.0 ± 0.0 | 0.0 ± 0.0 | 0.0 ± 0.0 | 0.0 ± 0.0 | 13.9 ± 5.1 | 1.41 ± 0.33 |
| 32 | A (records in the background) (5) | 0.0 ± 0.0 | 0.0 ± 0.0 | 0.0 ± 0.0 | 0.0 ± 0.0 | 15.6 ± 3.2 | 7.08 ± 0.05 |
| 32 | Off (no records) (5) | 0.0 ± 0.0 | 0.0 ± 0.0 | 0.0 ± 0.0 | 0.0 ± 0.0 | 10.3 ± 1.7 | 6.85 ± 0.02 |
| 64 | Today (log in the path) (5) | 0.0 ± 0.0 | 0.0 ± 0.0 | 0.0 ± 0.0 | 0.6 ± 1.7 | 16.4 ± 7.3 | 2.74 ± 0.55 |
| 64 | A (records in the background) (5) | 0.0 ± 0.0 | 0.0 ± 0.0 | 0.0 ± 0.0 | 0.0 ± 0.0 | 13.1 ± 1.8 | 7.14 ± 0.03 |
| 64 | Off (no records) (5) | 0.0 ± 0.0 | 0.0 ± 0.0 | 0.0 ± 0.0 | 0.0 ± 0.0 | 7.8 ± 2.0 | 6.90 ± 0.03 |
| 128 | Today (log in the path) (5) | 0.0 ± 0.0 | 0.0 ± 0.0 | 0.0 ± 0.0 | 0.4 ± 1.1 | 14.1 ± 5.0 | 4.64 ± 0.29 |
| 128 | A (records in the background) (5) | 0.0 ± 0.0 | 0.0 ± 0.0 | 0.0 ± 0.0 | 0.0 ± 0.0 | 14.1 ± 5.6 | 7.23 ± 0.08 |
| 128 | Off (no records) (5) | 0.0 ± 0.0 | 0.0 ± 0.0 | 0.0 ± 0.0 | 0.0 ± 0.0 | 10.2 ± 2.9 | 6.99 ± 0.03 |

### The shared log (Paxos) and how far it falls behind

| Users | Build | proposals | slots lost | rejects | log lag ms (max) |
|---:|---|---:|---:|---:|---:|
| 1 | Today (log in the path) (5) | 324 ± 73 | 0 ± 1 | 0 ± 1 | – |
| 1 | A (records in the background) (5) | 689 ± 140 | 88 ± 62 | 186 ± 103 | 490 ± 181 |
| 1 | Off (no records) (5) | 1 ± 0 | 0 ± 0 | 0 ± 0 | 1 ± 2 |
| 8 | Today (log in the path) (5) | 649 ± 41 | 55 ± 4 | 116 ± 13 | – |
| 8 | A (records in the background) (5) | 591 ± 109 | 75 ± 68 | 188 ± 145 | 738 ± 277 |
| 8 | Off (no records) (5) | 1 ± 0 | 0 ± 0 | 0 ± 0 | 0 ± 1 |
| 32 | Today (log in the path) (5) | 613 ± 76 | 38 ± 34 | 95 ± 65 | – |
| 32 | A (records in the background) (5) | 722 ± 66 | 123 ± 62 | 274 ± 107 | 685 ± 457 |
| 32 | Off (no records) (5) | 1 ± 0 | 0 ± 0 | 0 ± 0 | 0 ± 0 |
| 64 | Today (log in the path) (5) | 638 ± 115 | 59 ± 36 | 132 ± 45 | – |
| 64 | A (records in the background) (5) | 670 ± 42 | 84 ± 23 | 218 ± 61 | 473 ± 184 |
| 64 | Off (no records) (5) | 1 ± 0 | 0 ± 0 | 0 ± 0 | 3 ± 8 |
| 128 | Today (log in the path) (5) | 679 ± 101 | 81 ± 39 | 177 ± 85 | – |
| 128 | A (records in the background) (5) | 722 ± 95 | 106 ± 37 | 260 ± 41 | 646 ± 116 |
| 128 | Off (no records) (5) | 1 ± 0 | 0 ± 0 | 0 ± 0 | 2 ± 4 |

### Directory mode without the log: new counters

| Users | Build | late bids | late-bid stops | already taken | cancelled | not taken | Take re-sent | unacked | conflicts |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | Today (log in the path) (5) | – | – | – | – | – | – | – | – |
| 1 | A (records in the background) (5) | 0 ± 0 | 0.0 ± 0.0 | 0.0 ± 0.0 | 0.0 ± 0.0 | 0.0 ± 0.0 | 0.0 ± 0.0 | 0.0 ± 0.0 | 0 ± 0 |
| 1 | Off (no records) (5) | 0 ± 0 | 0.0 ± 0.0 | 0.0 ± 0.0 | 0.0 ± 0.0 | 0.0 ± 0.0 | 0.0 ± 0.0 | 0.0 ± 0.0 | 0 ± 0 |
| 8 | Today (log in the path) (5) | – | – | – | – | – | – | – | – |
| 8 | A (records in the background) (5) | 0 ± 0 | 0.0 ± 0.0 | 0.0 ± 0.0 | 0.0 ± 0.0 | 0.0 ± 0.0 | 0.0 ± 0.0 | 0.0 ± 0.0 | 0 ± 0 |
| 8 | Off (no records) (5) | 0 ± 0 | 0.0 ± 0.0 | 0.0 ± 0.0 | 0.0 ± 0.0 | 0.0 ± 0.0 | 0.0 ± 0.0 | 0.0 ± 0.0 | 0 ± 0 |
| 32 | Today (log in the path) (5) | – | – | – | – | – | – | – | – |
| 32 | A (records in the background) (5) | 0 ± 0 | 0.0 ± 0.0 | 0.0 ± 0.0 | 0.0 ± 0.0 | 0.0 ± 0.0 | 0.0 ± 0.0 | 0.0 ± 0.0 | 0 ± 0 |
| 32 | Off (no records) (5) | 0 ± 0 | 0.0 ± 0.0 | 0.0 ± 0.0 | 0.0 ± 0.0 | 0.0 ± 0.0 | 0.0 ± 0.0 | 0.0 ± 0.0 | 0 ± 0 |
| 64 | Today (log in the path) (5) | – | – | – | – | – | – | – | – |
| 64 | A (records in the background) (5) | 0 ± 0 | 0.0 ± 0.0 | 0.0 ± 0.0 | 0.0 ± 0.0 | 0.0 ± 0.0 | 0.0 ± 0.0 | 0.0 ± 0.0 | 0 ± 0 |
| 64 | Off (no records) (5) | 0 ± 0 | 0.0 ± 0.0 | 0.0 ± 0.0 | 0.0 ± 0.0 | 0.0 ± 0.0 | 0.0 ± 0.0 | 0.0 ± 0.0 | 0 ± 0 |
| 128 | Today (log in the path) (5) | – | – | – | – | – | – | – | – |
| 128 | A (records in the background) (5) | 0 ± 0 | 0.0 ± 0.0 | 0.0 ± 0.0 | 0.0 ± 0.0 | 0.0 ± 0.0 | 0.0 ± 0.0 | 0.0 ± 0.0 | 0 ± 0 |
| 128 | Off (no records) (5) | 0 ± 0 | 0.0 ± 0.0 | 0.0 ± 0.0 | 0.0 ± 0.0 | 0.0 ± 0.0 | 0.0 ± 0.0 | 0.0 ± 0.0 | 0 ± 0 |

### Reading: the cost of recording in the background (A against Off) and of the waits (Today against A)

| Users | p99 A / Off | A within 10% of Off | p99 Today / A | req/s A / Off | req/s Today / A |
|---:|---:|---|---:|---:|---:|
| 1 | 1.10 | no | 19.12 | 0.91 | 0.12 |
| 8 | 0.99 | yes | 5.25 | 1.00 | 0.08 |
| 32 | 1.00 | yes | 2.80 | 0.96 | 0.27 |
| 64 | 0.98 | yes | 1.74 | 0.91 | 0.50 |
| 128 | 0.99 | yes | 1.01 | 0.99 | 0.81 |

## Reading

**What removing the waits saved (Today against A).** At light load a request is about 8 times
faster: one user waits 8.1 ms at p50 instead of 62 ms, and gets 122 instead of 15 req/s. Today's
request needs two rounds through the log before and after planning (two disk syncs each, D76); A
needs none. With 8 users Today reaches 38 req/s at p50 195 ms while A reaches 491 req/s at p50 13 ms.
The gap closes as the load grows, because Today's log carries more commands per slot (log messages
per request fall from 22 at one user to 1.3 at 128) and both builds end up limited by the planners
(two threads per node): at 128 users, past saturation, both deliver about 420-520 req/s and their
p99 is the same (666 and 656 ms).

**The highest load before the delay climbs.** A and Off: about 490-530 req/s, reached at 8 users
(p99 80 ms); from there each doubling of the users roughly doubles the delay (p99 174, 330, 660 ms)
while the throughput stays. Today has no such knee in this range: its delay is already about 200 ms
at 8 users, and its throughput keeps rising with the users (38, 137, 250, 417 req/s) as batching
fills each slot.

**What recording in the background costs (A against Off).** By the rule set beforehand (A's p99
within 10% of Off's at every level), the cost is negligible at 8, 32, 64 and 128 users (p99 ratio
0.98-1.00) and just over the line at one user: 10.8 against 9.8 ms (+1 ms, ratio 1.10). Throughput
is within the confidence intervals at every level (A/Off 0.91-1.00). The cost shows elsewhere:
- **Work.** A spends 3-12% more CPU (1.25 against 1.12 cores at one user, 7.23 against 6.99 at 128)
  and more disk syncs (its smoothed sync time is 13-18 ms against 8-11 ms), and its servers send
  about one Paxos message per request (4.6 at one user, where nothing is batched) where Off sends
  none.
- **Collisions.** All three servers now propose records continuously, so their proposals collide:
  75-123 slots lost and 186-274 rejections per run, against 38-81 and 95-177 for Today at 8 users
  and more (none at one user), whose commands come only from the winner of each request.
- **The log runs behind.** In A the oldest record waited 470-740 ms at most (mean over runs of the
  largest value seen in samples every 200 ms), at every load. Nothing waits for it; it is how stale
  a returning server's view of recent outcomes can be.
- At 64 users A's p50 was 17% higher than Off's (116 against 99 ms) while their p99 was the same;
  the intervals overlap (±18 and ±11 ms).

**Messages.** The client sends twice as many messages (6 per request: the multicast and `Take` to
all three) and receives one more (4: one plan and three acknowledgements; Today every server
answered once, 3). Bids are unchanged (6 per request). Claims are 2.2-2.6 per request in all three.

**The new counters stayed at 0** on this healthy cluster: no late bid (on loopback every bid arrives
within the 20 ms window), no plan refused (`not_taken`), no `Take` re-sent, no conflict in the log.
They move when a server is slow, late or failing: in the end-to-end tests (`tests/direct.rs`) and
the demonstration (`scripts/demo-direct.sh`, scenarios 3 and 4: re-bids, late bids and their stops,
`Take` re-sent to a silent server).

**No event loop fell behind**: no `slow_loop`, `backlog` or `slow_events` event in any of the 75
runs. A few slow disk syncs (100 ms or more) appeared in Today runs only.

## Limits

- **One machine.** All three nodes shared one CPU and one disk, which makes A look worse than it
  would on separate machines: its extra Paxos rounds, disk syncs and CPU are paid from the same pool
  as the planners. On the lab PCs each server pays only for its own share.
- **No network delay.** Loopback has none, so no bid was late and the 20 ms window was never the
  limit. On the lab PCs (wired: 0.67 ms average ping between PCs; Wi-Fi: 86-126 ms, which would make
  the 20 ms window and the 400 ms suspicion timeout far too short) late bids and their stops will
  appear; the counters are there to show them.
- **Healthy cluster only.** No failure was injected here; failures are covered by the tests and the
  demonstration.
- 5 runs per point; the intervals at 64 and 128 users are wide (±14-17% of the throughput).
- The baseline (Today) answers with every server, so its client receives 3 answers per request; A's
  client receives one plan. This is part of the difference being measured.

## Option A or option B

Option B (each server keeps its own list of facts, and a returning server copies what it missed from
a peer, with no Paxos) would cost about what Off costs plus the copying on return. On this machine
A's p99 is within 10% of Off's except at one user (+1 ms), and its throughput is within the
confidence intervals at every load; the price of A is about 3-12% more CPU, more disk syncs, Paxos
collisions, and a record log that runs up to about 0.7 s behind. The choice is the user's; a run on
the lab PCs, where each server has its own CPU and disk, would show A's cost without the shared
machine.

## Reproduce

```bash
git worktree add ../rescuemesh-log-in-path log-in-path
tools/direct_compare.sh ../rescuemesh-log-in-path results/direct-compare    # about 21 minutes
python3 tools/direct_summ.py results/direct-compare
python3 tools/verify_run.py --all results/direct-compare
```
