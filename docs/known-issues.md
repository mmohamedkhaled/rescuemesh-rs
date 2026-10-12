# Known issues and open work

Current as of 2026-10-12, after the third audit. This file says what is open now. How each thing was found and
decided is in `docs/design-log.md` (D1-D62); what is tested is in `docs/verification.md`; how to
work on this machine is in `docs/HANDOVER.md`.

Earlier versions of this file listed eleven issues (B1-B11) seen on the first development laptop.
All are closed or explained; section 5 says how, so that the old labels in the design log still
resolve.

---

## 1. In progress

**The full measurement campaign** was started again on 2026-10-12 at 20:08 on the emulated six machines
(`tools/campaign.sh`, log `results/campaign.log`, results `results/sim-final2`, in WSL under `~/rm`),
on the current code. The first attempt (16:45, `results/sim-final`, code before D47) was ended by a
machine crash at 19:32 with `imbalance`, `failure` and `periodic` finished and `prevote` half done (D58).
When it ends, `tools/after_campaign.sh` runs six more studies into `results/study2`: bucket width,
election timeouts, leadership transfer, lossy links, a 10-minute growth run, and cold starts (D57, D59-D61).
30 runs of about 10,000 requests for every configuration:

| Experiment | Configurations |
|---|---|
| `imbalance` | 3 policies, one slow peer, 16 users |
| `failure` | coordinator silent for 2-20 s, at 8, 32 and 64 users |
| `periodic` | the peers agree on a victim every 30 s, at 16 and 64 users, 60 s runs |
| `prevote` | default; no pre-vote; no pre-vote and no check-quorum |
| `scale` | 3 policies at 1, 4, 8, 16, 32, 64 and 128 users |
| `durability` | fsync on and off at the same seven loads |
| weights | default and service-heavy cost weights, one slow peer (`results/study30`) |

The first run of the new campaign gave 366 req/s for `imbalance` with the metric policy, against
about 480 in the first attempt. That is one run, minutes after a reboot, with a different load on
the host; compare `fsync_ms` and the load average in the log before reading anything into it, and
compare `imbalance` in `sim-final` and `sim-final2` when both are complete.

It takes most of a day. When it has finished: check the log for "RUN FAILED", run
`tools/summ.py`, `tools/verify_run.py --all`, `scripts/plot.py` and `tools/study_summ.py` on the
results, and replace section 4 below with the new numbers.

## 2. Open

| # | Item | Notes |
|---|---|---|
| 1 | **Default cost weights** | With one slow peer, weights 250/100/50/500/50/50 (service time first) gave 580 req/s and p95 45 ms against 461 req/s and 132 ms for the default, with no loss on a healthy cluster (8 runs each, D42). The default was not changed: it is the team's decision, and only one kind of imbalance was tried. If adopted, change `SharedConfig::default` and rerun `imbalance`. |
| 2 | **Real separate machines** | Nothing has run on more than one physical machine. The emulation gives each node its own network stack, address, cores and data directory, but one disk and one memory, and no per-machine `/proc/stat`, so nodes ran without `--system-cpu`. |
| 3 | **Another job on the test host** | A mutation-testing run uses 6-8 of the 20 cores throughout (load average 7-13). Tail latencies are therefore pessimistic. Each campaign logs the load average. **After the reboot of Oct 12 that job restarted by itself (`pmu-heavy2.service`) and is heavier: load average about 22 on 20 cores at 20:11, against 7-13 before, and the first `imbalance` runs of `sim-final2` gave 340-366 req/s against about 480. The whole of `sim-final2` is measured under that load unless the job is paused; it is the user's job and was not touched.** |
| 4 | **CPU and memory over time** | Recorded since D60 (`cpu_cores`, `rss_mb` per run; `--sample-ms` for a timeline). Memory is read on Linux only. Not yet looked at for any campaign. |
| 5 | **Planner effort for the demo machines** | 300 was chosen on the laptop. Pick a value that makes the peers CPU-bound at the intended load (`rm-ctl config --effort N`). |
| 6 | **Untested settings** | Suspicion timeout at 64 users (a short timeout is more likely to fire wrongly when the loop is busy); imbalance caused by CPU shortage or a slow disk instead of slow plans. |
| 7 | **A burst can herd** | A burst of simultaneous requests can still all go to one peer (D35). The test that asserted otherwise was changed (D52); the end-to-end suite then passed 40 release and 20 debug runs in a row. The behaviour itself is unchanged. |
| 11 | **One fix without a test** | A completion that is in the log twice now starts one new plan, not two (D50). No test forces that case. |
| 12 | **The machine crashed once under this load** | Oct 12, 19:32, cause unknown (D58). If it happens again, `tools/restart_campaign.sh` starts the campaign over; results already written are kept. |
| 8 | **The Phase 1 report**, and each member's contribution section | Material: `README.md`, the design log, this file, `verification.md`, figures in `results/*/figures`. |
| 9 | **Version control** | Nothing is committed yet. The tree is ready to commit and push (69 files); the repository will be public, so the course's project description, the survey PDF (student IDs on its cover) and the work-distribution file (members' names) are not in it. The course requires a clear history. |
| 13 | **What is still missing from the survey** | Six studies are queued but not run or read. Three things were judged not worth doing and must be stated in the report: delay to the client in the bid, Bully and ring in the running cloud, a reconciliation state (Phase 2). Listed in `docs/phase1-status.md`, section 3. |
| 10 | **Phase 2** | Not started. Requirements and first design questions are in `docs/HANDOVER.md`, section 7. |

## 3. Limits accepted by decision (state them in the report)

- Three fixed peers, no membership change; progress needs two.
- The coordinator orders every command and its event loop is the throughput ceiling (about one
  core per node).
- A replaced worker may still finish its plan; the result is rejected. The cost is wasted CPU.
- The control channel (`rm-ctl`) has no authentication, and peer messages are not authenticated.
- Bully and the ring are compared with Raft in simulation only; they are not part of the running cloud (D56).
- A recovering node's `bid_retries` counter is inflated by rounds it opens while replaying (D52).
- The delay term in a bid is round-trip time between peers, not to the originating client.
- A snapshot is sent as one message.
- `--no-fsync` plus an operating-system crash can lose acknowledged entries. The coordinator
  repairs such a node so it rejoins (D24), but a committed entry may then exist on fewer than a
  majority.
- How long completed requests are kept for duplicate detection, and when incidents and offers
  expire, still compare clocks of different machines. Those times are 60 s to an hour, so a skew of
  seconds does not matter. Work timeouts, lease expiry and fault duration no longer depend on
  clock agreement (D25, D44).
- Latency is measured with closed-loop users: during a stall a user waits instead of sending more,
  so a stall delays requests rather than piling them up.
- `p99_during_fault_ms` in results produced before 2026-10-12 is too low (D39).

## 4. Results so far

These come from `results/sim-full` (emulated machines, **code before D31-D46**, 30 runs for
imbalance, failure and pre-vote, 10 for scale and durability). All 460 runs ended with identical
replicas and no failed request, and every reported number was recomputed from the raw data (D37).
They will be replaced by the campaign in section 1.

| Question | Result |
|---|---|
| One slow peer, 16 users | metric 486 req/s, random 95, static 31; the slow peer gets 6% / 33% / 100% of the work |
| Healthy cluster | 4 users: metric 231, random 205 req/s. 16: 640 vs 474. 64: 819 vs 591. 128: 754 vs 540 |
| Cost of fsync | 613 vs 894 req/s at 16 users; 943 vs 966 at 64 (log sync 2-3 ms) |
| Pre-vote | 0 elections with it, 38 without, 37 without pre-vote and check-quorum; longest gap 26 ms vs 481 ms |
| Silent coordinator | 8 users: longest gap 248 ms, recovery 218 ms. 32 users: 301 ms (worst 991), recovery 830 ms. 64 users: 907 ms (worst 16,381) |

Measured since, on the current code (smaller samples):

| Question | Result |
|---|---|
| Silent coordinator at 64 users, 40 runs | longest gap 178-335 ms (the 16 s case is gone, D34) |
| 63 users, healthy | about 1150 req/s, from one client machine or from three (D45) |
| Clocks 6 s apart, silent coordinator | 4 reassignments per run, as with no skew (was 862 before D44) |
| Bid window 5 / 20 / 50 / 100 ms, silent worker | p99 43 / 54 / 80 / 130 ms; mean unchanged (D43) |
| Suspicion timeout 150-2000 ms, silent worker | no measurable difference, no false suspicion (D43) |
| Periodic agreed faults, one 60 s run at 16 users | 2 faults, longest gap 314 ms, no failed request |

Log sync time bounds throughput and drifted between 2 ms and 8 ms on this disk between
experiments. Compare runs only at similar `fsync_ms` (a column in `runs.csv`).

## 5. What became of B1-B11

| Old label | Outcome |
|---|---|
| B1 disk stalls caused false elections | Rare on this machine, and harmless now: the 90 imbalance runs of `results/sim-full` contain 4 log syncs of 100 ms or more and no election. The protection (D9) is also tested in simulation. |
| B2 vote written on the event loop | Fixed (D23). |
| B3 noisy tail latency | Not a protocol effect. p99 is stable between identical runs on the new machine. |
| B4 throughput differed between cluster instances | Explained: log sync time, 2-8 ms (see above). Within one instance the spread is about 3%. |
| B5 metric slower than random on a healthy cluster | No longer true: metric was faster at every load on the emulated machines. |
| B6 weights, bid window, suspicion timeout were guesses | Measured (D42, D43). One decision open: section 2, item 1. |
| B7 a returning node is not elected for a few seconds | About 1 s now, with or without the reliability term (D43). |
| B8 CPU load injection affects every peer on one machine | Environmental. Use `rm-ctl slow` on one machine, `burn` only on separate machines. |
| B9 recovery time varies | It is the time to replay missed entries. `runs.csv` has `recovery_entries` and `recovered`. |
| B10 `--no-fsync` plus a crash strands a node | The node is repaired (D24). Still unsafe in principle: section 3. |
| B11 a test hung under a deliberate bug | It was a real protocol loop, not the harness. Fixed (D24). |
