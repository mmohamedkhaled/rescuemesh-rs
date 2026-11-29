# Phase 2 measurements (role 6: scale, stress, and Phase 1 with Phase 2 traffic)

Design log D155 (the results), D157 (what they led to). How the campaign runs and what each column
means: `docs/p2-campaign.md`. Everything here was measured on **one shared Linux machine** (32 cores;
other people's jobs kept its load average at 30-40 during every run). The three nodes, the users,
the resource clients and the peers all ran on it. The lab PCs are still to do.

## Campaign 1: a saturating workload (2026-11-28, commit `73ba308`)

Evidence: `docs/p2-measurements/campaign1-saturating/` (`report.md`, every `runs.csv`, `checks.txt`,
`log.txt`, `figures/`).

**Settings.**
- 5 runs × 20 s per label, 3 s warm-up, a fresh local cluster per run, fsync on.
- 16 users in a closed loop with **no think time**, which saturates the cloud.
- 2,000 resource clients.
- Peers with a 500 ms think time, 70% of their operations reports, living in 16 zones.

**Check.** All 50 runs agree with their raw data (`tools/p2_check.py`: 0 DIFF), and no invariant broke
in any of them (0 findings). In particular:
- the replicas agreed after every run;
- no request had two taken plans;
- every peer a summary was sent to held it (delivery ratio 1.0000 in all 45 runs with peers);
- every crashed client's retry got a plan.

| Label | users' req/s | users' p99 ms | peers' req/s | total req/s | crashes / aborts | refused `Take`s (servers) |
|---|---|---|---|---|---|---|
| baseline | 679 ± 8 | 125 ± 2 | — | 679 | — | — |
| phase2-noreport (1,000 peers, no reports) | 640 ± 6 | 124 ± 4 | 0 | 640 | — | — |
| peers100 | 589 ± 9 | 139 ± 5 | 81 | 670 | 35 / 32 | 0 |
| peers500 | 145 ± 12 | 456 ± 45 | 331 | 476 | 164 / 143 | 0 |
| phase2 = peers1000 | 10.7 ± 1.2 | 5,663 ± 1,248 | 260 | 271 | 159 / 134 | 1 ± 2 |
| peers2000 | 1.8 ± 0.3 | 10,327 ± 690 | 155 | 157 | 161 / 173 | 94 ± 103 |
| stress (32 users, 1,000 peers at 300 ms, 10% crashes, 5% loss) | 26 ± 4 | 6,183 ± 1,106 | 133 | 159 | 442 / 504 | 178 ± 160 |

(mean ± 95% half-width over 5 runs)

**What this shows.**
- **The control traffic of Phase 2 costs little.** The noreport run has 1,000 peers subscribing,
  moving, going offline and back with `changes_since`, and claiming directly. The users lose 6% of
  their throughput, and their p99 does not change (124 against 125 ms).
- **The peers' own reports are load, and this workload offered too much of it.** 1,000 peers acting
  every 0.5 s offer about 1,400 reports per second, twice what the cloud served at baseline. In a
  saturated closed loop each requester gets a share: 16 users against 1,000 peers get very little.
  This answers "how does the cloud behave past saturation", not "does Phase 2 make Phase 1 worse".
  Campaign 2 asks the second question at a load below saturation.
- **Past saturation the total throughput fell**, from about 680 req/s to 271 (1,000 peers) and 157
  (2,000 peers). The diagnosis below finds two causes, one in the system and one in the load
  generator.
- **Presumed abort worked as designed.** Every client that crashed before `Take` got a plan on its
  retry: 4.1 s after the plan it never took with 100 peers, which is its 4 s retry wait plus the
  answer, and up to 21 s at 2,000 peers, where every request queues for seconds. Every abort was
  released once the log accepted it, and no request had two plans.
- **Under overload live clients lost plans.** Hundreds of `Take`s were refused in stress and at 2,000
  peers. That led to the first fix of D157.

### Diagnosis of the throughput loss (single 12 s runs, 16 users, 1,000 peers)

Evidence: `docs/p2-measurements/diagnosis/*-summary.json`.

| Run | build | users' req/s | peers' req/s | total | claim round (ms) | claim rounds failed |
|---|---|---|---|---|---|---|
| as in the campaign: 16 zones, P2P on | `73ba308` | 11.6 | ~260 | ~270 | 56 | — |
| P2P off (`--fanout 0`) | `73ba308` | 18 | 416 | 434 | 1.2 | 36% |
| peers over 256 zones | `73ba308` | 39 | 572 | 611 | 1.2 | 13% |
| 16 zones, P2P on, the world on its own thread | D157 | 17 | 404 | 421 | 1.1 | 35% |

- **The load generator stalled itself (a measurement bug, fixed).** In `73ba308`, 1,000 peer tasks
  shared the P2P world behind a mutex. A task waiting for it blocked a runtime thread, and the
  resource owners hosted in the same process then answered claims 47 times slower (1.2 to 56 ms).
  Their rows also reached the servers late, so refusals because of a stale copy rose from about 100
  to about 1,400 per run. With the world on a thread of its own (D157), the claim round is back to
  1.1 ms and the total to the P2P-off figure. The servers' CPU was the same throughout (4.8-5.4 cores).
- **Incidents in few zones make claims contend (a property of the system).** Peers in 16 of the 256
  zones send plans after the same nearby resources: 36% of claim rounds are refused against 13% when
  the same peers are spread over all zones. Each refusal is a plan made for nothing and another one
  made, so the same planners finish 30% fewer requests. The planners are the bottleneck at baseline
  too (6 planner threads, about 4.8 cores).

## Campaign 2: Phase 1 below saturation, with and without Phase 2 traffic (2026-11-29, commit `cc6061c`)

Evidence: `docs/p2-measurements/campaign2/` (`report.md`, every `runs.csv`, `checks.txt`, `log.txt`,
`figures/`) and `docs/p2-measurements/campaign2-equalload/`.

**What changed from campaign 1.**
- **The build has D157's fixes:** queued `Take`s defer an abort, the P2P world runs on its own
  thread, and a peer's think time ends with the run.
- **The workload.**
  - The 16 users have a 50 ms think time. Phase 1 offers a fixed load of about 270 req/s, below the
    cloud's capacity (about 680 req/s here).
  - Each peer acts every 5 s on average, so 1,000 peers report about 130 incidents per second.
  - `stress` still overloads the cloud on purpose: 32 users with no think time, and 1,000 peers acting
    every 300 ms with 10% crashes, 5% P2P loss and 30% offline periods.

A first start of this campaign was stopped after 27 runs, when its end-of-run delivery ratios read 0/0
(the third fix of D157). It is kept, unused, in `results/p2/campaign2-aborted-20261129`.

**Check.** All 50 runs agree with their raw data, and no invariant broke. Four stress runs carry a
NOTE: their delivery ratio could not be measured (see "stress" below).

### Does Phase 2 traffic make Phase 1 worse?

The rule was set before the campaign: "not worse" if the mean is within 10%, or the 95% intervals
overlap, or it is better. Mean ± 95% half-width over 5 runs.

| Case | Phase 1 alone | with Phase 2 traffic | verdict |
|---|---|---|---|
| **control traffic only** (1,000 peers subscribe, move, go offline and back with `changes_since`, claim; no reports): throughput | 272.3 ± 4.4 req/s | 271.0 ± 4.1 | not worse |
| control traffic only: p50 | 6.89 ± 0.12 ms | 7.16 ± 0.13 | not worse |
| control traffic only: p99 | 22.3 ± 5.2 ms | 23.9 ± 3.9 | not worse |
| **full Phase 2** (the same peers also report, +127 req/s of cloud load): throughput | 272.3 ± 4.4 | 258.5 ± 4.3 | not worse |
| full Phase 2: p50 | 6.89 ± 0.12 | 8.98 ± 0.23 | worse |
| full Phase 2: p99 | 22.3 ± 5.2 | 63.5 ± 5.6 | worse |
| **full Phase 2 against Phase 1 alone at the same total load** (23 users, 370 req/s): p50 | 9.50 ± 0.52 | 8.98 ± 0.23 | not worse |
| same total load: p99 | 55.2 ± 3.2 | 63.5 ± 5.6 | not worse (intervals overlap) |
| **a worker silenced for 5 s**: longest gap | 32.6 ± 3.8 ms | 32.1 ± 3.5 | not worse |
| worker silenced: recovery | 19 ± 11 ms | 42 ± 19 | not worse |
| worker silenced: p99 during the fault | 34.7 ± 4.7 ms | 61.9 ± 11.2 | worse |
| worker silenced: p99 over the run | 33.8 ± 2.4 ms | 65.9 ± 4.6 | worse |

**What this shows.**
- **Phase 2's machinery does not slow Phase 1.** Discovery, subscriptions, presence churn,
  `changes_since` and direct claims from 1,000 peers leave the users' throughput and latency within
  their intervals.
- **The peers' reports are cloud requests like any other.** They add 47% to the cloud's load, and the
  users' p99 rises from 22 to 64 ms. Phase 1 alone at the same total load has a p99 of 55 ± 3 ms, which
  overlaps: the rise is the load, not Phase 2.
- **Failover and recovery are not worse.** With a worker silenced for 5 s, the longest gap in service
  stays 32 ms and recovery stays tens of milliseconds. The p99 during the fault rises with the same
  extra load.

### Scale (16 users, 100 to 2,000 peers)

| Peers | users' req/s | users' p99 ms | peers' req/s | peers' report p99 ms | P2P p50 ms | delivery | duplicates | frames per news | server CPU (cores) | `changes_since` p99 ms | crashes → aborts, refused `Take`s |
|---|---|---|---|---|---|---|---|---|---|---|---|
| 100 | 271.7 ± 5.1 | 28 ± 12 | 13 | 29 | 5.0 | 1.0000 | 0.22 | 4.0 | 1.80 | 1.2 | 5 → 5, 0 |
| 500 | 266.8 ± 3.6 | 44 ± 7 | 64 | 67 | 3.0 | 1.0000 | 0.73 | 9.7 | 2.14 | 2.9 | 33 → 28, 0 |
| 1,000 | 257.6 ± 3.3 | 66 ± 2 | 127 | 87 | 2.0 | 1.0000 | 0.85 | 16.5 | 2.60 | 4.4 | 60 → 53, 0 |
| 2,000 | 223.1 ± 4.2 | 118 ± 6 | 256 | 180 | 10.6 | 1.0000 | 0.93 | 31.0 | 3.93 | 5.7 | 112 → 98, 0 |

(`figures/scale.png`)
- **Every peer a summary was sent to held it, at every scale.**
- **The users' p99 and the servers' CPU grow with the peers' reports** (the cloud's load), roughly
  linearly.
- **The fake network's P2P p50 stays at a few milliseconds.** Its p99 is about 3 s at every scale:
  that is the resend to a peer coming back from a 3 s offline period.
- **Duplicates and frames per news grow with the zone size.** With one hop and no seen set, every peer
  that learns of an incident tells up to 8 others. Bounding that is dissemination's job (role 2), and
  the stand-in does not try.
- **Every client that crashed before `Take` got a new plan on its retry,** 4.0-4.2 s after the plan it
  never took: its own 4 s retry wait, plus the plan. The servers count aborts only inside the measured
  window, and the peers count every crash, warm-up included, hence fewer aborts than crashes.
- **No `Take` was refused.** Campaign 1, before D157's fix, had up to 178 per stress run.

### Stress (32 users, no think time; 1,000 peers every 300 ms; 10% crashes; 5% P2P loss)

| users' req/s | users' p99 | peers' req/s | peers' report p99 | crashes → aborts | refused `Take`s | delivery |
|---|---|---|---|---|---|---|
| 162 ± 11 | 705 ± 37 ms | 285 | 1,119 ms | 799 → 693 | 0 | measured in 1 run of 5: 70,904 of 70,904 |

- **The cloud carries the overload** (about 450 req/s, its planners busy) with no failed request and
  every check passing.
- **Presumed abort holds under overload.** About 700 plans are given up per run and released once the
  log accepts the abort. No `Take` is refused: with the fix, a `Take` waiting in a server's queue
  defers the abort (`aborts_deferred`).
- **The fake network is the limit here, not the cloud.** One thread simulates 1,000 peers losing 5% of
  their frames and going offline a third of the time, with 0.7-2.9 million envelopes given up and held
  per run. Its P2P p50 reaches 3-5 s. In 4 runs of 5, the end-of-run collection waited behind that
  backlog until every incident had expired, so their delivery ratio could not be measured
  (`tools/p2_check.py` marks them NOTE). The one run measured delivered every summary.
- **For a P2P stress figure,** use role 1's TCP link (peers in several processes), or a faster
  simulator.

## What is still to do

- **The lab PCs.** Run `tools/p2_campaign.sh` with `NODES` and `CLAIMS_ADVERTISE` set. Separate
  machines remove the shared CPU, which is the largest threat to these numbers.
- **The real P2P link.** Once role 1's TCP link and `PeerHost` are in, P2P latency, duplicates and
  delivery should be measured on it rather than on `SimLinks`.
- **The stand-ins** for dissemination and the pending store are to be replaced by roles 2 and 3.
