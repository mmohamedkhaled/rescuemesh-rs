# The directory: first measurements (quick runs, one laptop)

**These are quick runs on one laptop, not the report's numbers.** All three nodes and every client
ran on one machine and talked over loopback TCP, so there is no real network delay in any number
below. On the physical PCs, add the round-trip time between machines to every query, update and
claim time. The settings that depend on timing (the claim margin and the lease) must be chosen
from the run on the PCs (design log D82).

| | |
|---|---|
| Machine | Apple M4, 10 cores, macOS 15.7; other programs running (load average 2.5 to 2.9 before the runs) |
| Build | `pubsub-middleware` at 9cc0c86 plus the stage D changes; nodes with `--resources directory` and fsync on (the default) |
| Runs | 5 per configuration (heartbeat cost: 3). Each run is one sample; every "±" is the 95% confidence interval across runs |
| Timers | heartbeat 2 s, expiry 6 s, lease 1 s, claim margin 500 ms (the defaults) |
| Repeat | `BASE_BIN=<directory with rm-node and rm-load of the build to compare with> bash tools/dir_measure.sh`; results in `results/dir-quick/` (not in git) |

Clients are simulated in one process behind one listener (design log D79): nine in ten own one
resource (every kind equally, any zone), one in ten is a user.

## 1. Query time

From a client sending a query to all three servers until the first answer arrives, by the number
of clients in the directory. 200 queries of each kind per run, one after another.

| Clients | Query | Rows returned | p50 ms | p99 ms |
|---|---|---|---|---|
| 100 | who is online | 100 | 0.06 ± 0.03 | 0.10 ± 0.08 |
| 100 | in a zone | 0-1 | 0.03 ± 0.02 | 0.07 ± 0.06 |
| 100 | with a capability (a resource kind) | 9 | 0.03 ± 0.01 | 0.06 ± 0.02 |
| 1,000 | who is online | 1,000 | 0.17 ± 0.02 | 0.25 ± 0.05 |
| 1,000 | in a zone | 4 | 0.04 ± 0.02 | 0.06 ± 0.02 |
| 1,000 | with a capability | 90 | 0.05 ± 0.00 | 0.08 ± 0.02 |
| 5,000 | who is online | 5,000 | 0.68 ± 0.03 | 1.00 ± 0.08 |
| 5,000 | in a zone | 20 | 0.08 ± 0.01 | 0.11 ± 0.03 |
| 5,000 | with a capability | 450 | 0.11 ± 0.00 | 0.15 ± 0.02 |
| 5,000 | with a capability in a zone | 2 | 0.04 ± 0.00 | 0.08 ± 0.02 |

The time grows with the number of rows *returned*, not with the size of the table: "who is online"
at 5,000 clients copies 5,000 rows (about 400 KB), a zone query at 5,000 clients copies 20.

## 2. Convergence

From a client's update (a zone move, version + 1) until all three servers hold that version. The
client sends to each server on its own link; for the lossy case it drops each message to each server
with probability 20%. Loss is injected at the client because directory updates travel from clients
to servers; `rm-ctl chaos` drops messages between servers only. 40 updates per run.

| Loss | All three within 50 ms | p50 ms | p95 ms | p99 ms | max ms |
|---|---|---|---|---|---|
| none | 100% | 0.38 ± 0.05 | 0.52 ± 0.04 | 0.59 ± 0.05 | 0.62 ± 0.07 |
| 20% | 49 ± 7% | 1,001 ± 1,243 | 3,686 ± 1,089 | 4,833 ± 1,369 | 4,836 ± 1,370 |

With 20% loss, over all 200 updates: 98 (49%) reached all three at once, 78 (39%) were repaired by
the next heartbeat 2 s later, and 24 (12%) needed a later heartbeat because the first one was lost
too (4 or 6 s). This is what rules 3-5 predict: all three get a message with probability
0.8 x 0.8 x 0.8 = 51%, and a server misses both the update and the next heartbeat with probability
0.2 x 0.2 = 4%, which is 11.5% for at least one of three.

## 3. Recovery after a silence

Server 2 silenced for 20 s (`AdminReq::Silence`, as `rm-ctl silence` does) with 1,000 clients
online. During the silence it hears nothing, so its copy expires every row. Times are from the end
of the silence.

| Rows left in its copy at the end | Its hash matches its peers' after | Counts as settled after | Its log caught up after |
|---|---|---|---|
| 0 of 1,000 | 11.1 ± 2.3 ms | 2,008 ± 3 ms | 135 ± 13 ms |

The table is back almost at once: the returning server asks both peers for their tables and merges
them. It then waits one heartbeat before it answers queries or takes work, because a client could
have changed its row in the moment between the peer's table and its return.

**A bug this measurement found.** In the first campaign, two of five runs showed the copy settled
4-5 ms after the silence: before a peer's table had arrived, the empty copy still counted as
settled and would have answered queries. A returning copy is now marked behind at once, for one
heartbeat (`Directory::mark_behind`), with a test that fails without it (design log D83).

## 4. Heartbeat cost

The directory traffic each server receives from idle clients (heartbeats only), over 20 s per run.
CPU is the server process's own, read with `ps` (this laptop's kernel has no `/proc`), so its
resolution is 10 ms over 20 s; the row with 0 clients is the servers' cost without the directory.

| Clients | Messages per second per server | Bytes per second per server | Bytes per message | CPU per server (% of one core) |
|---|---|---|---|---|
| 0 | 0 | 0 | | 0.63 ± 0.29 |
| 100 | 49.5 ± 1.1 | 4,982 ± 107 | 101 | 0.81 ± 0.19 |
| 1,000 | 490 ± 19 | 49,307 ± 1,877 | 101 | 1.08 ± 0.05 |
| 5,000 | 2,444 ± 140 | 246,102 ± 14,071 | 101 | 1.82 ± 0.33 |

Per client: 0.49 messages per second to each server (one row every 2 s), about 50 bytes per second
per server, 150 for all three. At 5,000 clients each server receives about 0.25 MB/s, and its CPU
goes up by about 1.2% of one core.

## 5. Claims

**A user client claiming one free resource directly** (found with a query, then claimed from its
owner, then released), 1,000 clients, 200 claims per run: every claim granted, p50 0.07 ± 0.02 ms,
p99 0.11 ± 0.08 ms. That includes opening the TCP connection to the resource's listener.

**The servers' claims during incident service** (section 6, directory mode; per run of 3,000
requests):

| Users | Rounds | Mean time to hold every item | Rounds refused | ... stale directory | ... two claimers at once | Plans again per request | Too late | Late acceptances |
|---|---|---|---|---|---|---|---|---|
| 16 | 3,020 | 0.14 ± 0.08 ms | 11.2 ± 3.7 | 0.2 ± 0.6 | 11.0 ± 3.9 | 0.4% | 0 | 1.0 ± 2.8 |
| 64 | 3,074 | 0.20 ± 0.16 ms | 40.4 ± 11.8 | 1.6 ± 1.4 | 38.8 ± 10.9 | 1.3% | 0 | 0 |

- A refusal counts as **stale directory** if the holder already had the resource when the server
  read its copy (the copy still showed it free), and as **two claimers at once** if the holder got
  it afterwards. Almost all refusals are the second kind: the copies are rarely behind.
- No round was too late for the 500 ms margin, and none escalated.
- **The 5 late acceptances** all came from one run (16 users, run 2). It had a pause of 3.7 s with
  no completed request and three disk syncs of 100 ms or more. Plans claimed just before the pause
  were accepted after their 1 s leases had ended. No margin within a 1 s lease can cover a pause
  that long; the counter shows it, as intended. The shared log saw such pauses on the other laptop
  too, always with slow disk syncs (design log D76).

## 6. Incident service before and after

5 runs of 3,000 requests at each setting, the three configurations alternating, a fresh cluster
for every run. "Before" is the shared-log build without the directory (`364d751`), in cloud mode.

| Users | Build and mode | Requests per second | p50 ms | p99 ms | Plans rejected by the log per run |
|---|---|---|---|---|---|
| 16 | before (cloud) | 115.8 ± 3.8 | 132.0 ± 4.6 | 342 ± 62 | 57 |
| 16 | this build, cloud | 112.7 ± 7.0 | 135.2 ± 4.5 | 350 ± 92 | 52 |
| 16 | this build, directory | 111.9 ± 11.0 | 133.1 ± 6.6 | 318 ± 67 | 0 |
| 64 | before (cloud) | 396 ± 48 | 139 ± 16 | 451 ± 128 | 212 |
| 64 | this build, cloud | 373 ± 83 | 144 ± 24 | 541 ± 129 | 226 |
| 64 | this build, directory | 436 ± 106 | 131 ± 29 | 380 ± 136 | 0 |

No request failed. Within these intervals the three configurations do not differ: adding the
directory did not slow the existing path, and directory mode costs nothing measurable here. One
difference is clear: in cloud mode the log rejects 52-226 plans per run, because two servers picked
the same resource and the second plan is found out only when the log applies it. In directory mode
the resource refuses at once (11-40 refusals per run, in under a millisecond) and the row shows the
resource taken right away, so fewer plans clash and a clash costs less. The log does the same work
per request in all three (0.23-0.77 proposals and 1.1-4.1 phase-2 messages per request).

## 7. What this says about the settings

- **Heartbeat 2 s, expiry 6 s (D80): kept.** The cost is small (about 50 bytes per second per client
  per server). With 20% loss, 88% of updates reached all three within one heartbeat. A row is
  deleted only after three heartbeats in a row are lost to one server: at 20% loss that is
  0.2 x 0.2 x 0.2 = 0.8% per 6 s window (computed, not measured).
- **Claim margin 500 ms and lease 1 s (D82): kept for now.** Here a server held every item within
  0.1-0.4 ms, so the margin never mattered; the only late acceptances came from a disk pause longer
  than the lease. On the PCs, claims and log rounds include the network: measure `claim_ms` and the
  log's p99 there, then set `--claim-margin-ms` and `rm-ctl config --lease-ms`.

## 8. Not measured

- Anything over a real network: query, convergence and claim times here have no network delay.
- The servers' CPU per message on Linux (where the process counter works) and larger tables than
  5,000 clients.
- A run with incident load and clients changing zones at the same time (the copies' hashes then
  match only between changes; `rm-ctl dir check` waits for such a moment).
