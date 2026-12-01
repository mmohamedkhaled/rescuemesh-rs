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

## Campaign 3: the same workload over student 1's TCP link (2026-11-29, commit `aa681cb`)

Evidence: `docs/p2-measurements/campaign3-tcp/` (`report.md`, every `runs.csv`, `checks.txt`,
`log.txt`, `figures/`, `machine-load.txt`, and `diagnosis-drops/` for the stress finding).

**What changed from campaign 2: only the P2P transport.**
- **The link.** With `P2P=tcp`, the peers' summaries and acknowledgements go over student 1's TCP link
  (D102) on loopback, not over `SimLinks`.
- **Everything else is the same:** the build, the workload and the settings (5 runs of 20 s; 16 users
  with a 50 ms think time; 1,000 peers acting every 5 s).
- **The peers' process.** All the peers of a run live in one `rm-load` process, behind one listener
  whose address is their directory rows' address (D159).
- **The machine** was as busy as during campaign 2: load average 32-43, and other users' jobs used about
  25 of the 32 cores throughout (`machine-load.txt`).

**Two differences of the link matter for reading the numbers.**
- **No injected loss over TCP.** `--p2p-loss` acts on `SimLinks` only, so the stress runs lose no
  P2P frames on purpose.
- **An offline peer is no longer served** (D159). Frames to it go unacknowledged, and the link sends
  them again until the peer is back or the link gives up. That is what `SimLinks` does with a peer set
  offline.

**Check.** All 50 runs agree with their raw data, and no invariant broke. The 5 stress runs carry a
FINDING: their delivery ratio is below 1 (see "Stress over TCP" below).

### Does Phase 2 traffic make Phase 1 worse? (over TCP)

Same rule as campaign 2. Mean ± 95% half-width over 5 runs.

| Case | Phase 1 alone | with Phase 2 traffic | verdict |
|---|---|---|---|
| **control traffic only** (no reports): throughput | 272.7 ± 3.9 req/s | 271.6 ± 3.0 | not worse |
| control traffic only: p50 | 6.86 ± 0.20 ms | 7.09 ± 0.32 | not worse |
| control traffic only: p99 | 22.9 ± 5.0 ms | 20.8 ± 2.0 | not worse |
| **full Phase 2** (+126 req/s of cloud load): throughput | 272.7 ± 3.9 | 263.0 ± 2.6 | not worse |
| full Phase 2: p50 | 6.86 ± 0.20 | 8.04 ± 0.54 | worse |
| full Phase 2: p99 | 22.9 ± 5.0 | 61.7 ± 4.9 | worse |
| **a worker silenced for 5 s**: longest gap | 34.6 ± 6.0 ms | 33.5 ± 2.7 | not worse |
| worker silenced: recovery | 30 ± 21 ms | 22 ± 9 | not worse |
| worker silenced: p99 during the fault | 32.9 ± 3.0 ms | 64.6 ± 6.5 | worse |
| worker silenced: p99 over the run | 35.2 ± 5.2 ms | 63.4 ± 4.4 | worse |

**Same verdicts as campaign 2, with numbers within a few percent.**
- **Each verdict is the same.** For example, the full Phase 2 p99 is 61.7 ± 4.9 ms here and was
  63.5 ± 5.6 ms there.
- **Phase 2's control traffic still costs Phase 1 nothing visible.**
- **The rise with full Phase 2 is the peers' reports.** The cloud's load is the same as in campaign 2,
  so its equal-load comparison applies. Phase 1 alone at 370 req/s had p99 55.2 ± 3.2 ms, and that
  interval overlaps this one. It was not run again.

### P2P over TCP, against the fake network and against the cloud

P2P p50: from a peer's send to the receiving peer's view. Mean over 5 runs.

| Peers | P2P p50, TCP | P2P p50, `SimLinks` (campaign 2) | delivery, TCP | the peer's report to the cloud, p50 / p99 | duplicates, TCP / `SimLinks` | frames per news, TCP / `SimLinks` | held by the stand-in store, TCP / `SimLinks` |
|---|---|---|---|---|---|---|---|
| 100 | 1.6 ms | 5.0 ms | 1.0000 | 6.7 / 26 ms | 0.26 / 0.22 | 4.2 / 4.0 | 33 / 5 |
| 500 | 2.0 | 3.0 | 1.0000 | 7.1 / 66 | 0.73 / 0.73 | 9.8 / 9.7 | 762 / 78 |
| 1,000 | 3.6 | 2.0 | 1.0000 | 8.1 / 79 | 0.86 / 0.85 | 17.0 / 16.5 | 2,143 / 397 |
| 2,000 | 22.2 | 10.6 | 1.0000 | 15.3 / 168 | 0.84 / 0.93 | 26.1 / 31.0 | 953,205 / 1,578 |

**What this shows.**
- **Over real sockets, every peer a summary was sent to held it, at every scale.** That covers 3,500
  to 70,700 summaries per run.
- **Up to 1,000 peers, a peer hears of a neighbour's incident directly in 1.6-3.6 ms (p50).** That
  is less than half the reporter's own round trip to the cloud (6.7-8.1 ms p50). The real link is in
  the same range as the fake one at these sizes.
- **The P2P p99 is about 3 s at every scale, on both links.** It is the resend to a peer that comes
  back from a 3 s offline period, not the link's speed.
- **Up to 1,000 peers, duplicates and frames per news are the same on both links.** They come from the
  one-hop stand-in (D152), not from the transport.
- **The TCP runs hold more** (2,143 against 397 at 1,000 peers). Over TCP, an offline peer's own
  unfinished sends are kept too (D159's fix); on `SimLinks` they were never lost.
- **At 2,000 peers in one process, the world thread falls behind.** The receiving side's inbox fills,
  and the TCP link drops what arrives while it is full: 857,000 of 1,019,000 dropped frames in the
  diagnosis run. The senders give up, the stand-in store holds and resends (953,000 held), and every
  summary still arrives, but the P2P p50 rises to 22 ms (p95 1.3 s). See the stress section for why.

### Stress over TCP (32 users, no think time; 1,000 peers every 300 ms; 10% crashes)

| users' req/s | users' p99 | peers' req/s | peers' report p99 | crashes → aborts | refused `Take`s | delivery | P2P p50 of what arrived |
|---|---|---|---|---|---|---|---|
| 171 ± 16 | 696 ± 74 ms | 291 | 1,075 ms | 785 → 670 | 0 | 0.48 ± 0.05 (5 FINDINGs) | 1.6 ms |

- **The cloud side is campaign 2's.**
  - The users' throughput and p99 overlap campaign 2's intervals (162 ± 11 req/s, 705 ± 37 ms).
  - About 670 plans are given up per run and released.
  - No `Take` is refused.
  - Every client that crashed before `Take` got a plan on its retry.
- **About half the summaries sent near the end had not arrived** when the run ended (delivered to
  32-271 of 72-510 pairs).
- **Diagnosis.** One more run of `stress` and of `peers2000` was made with the summary recording
  each dropped frame's reason (`p2p_drops`, added for this; `diagnosis-drops/`).
  - In the stress run, 3.21 million frames were dropped.
  - 3.00 million of them arrived while the receiver's inbox (65,536 frames) was full.
  - 108,000 found the sender's queue full, 66,000 waited too long in the inbox, and 37,000 were
    dropped with a connection that failed.
- **The cause is the harness, not the link.**
  - One thread runs every peer of the process (D157), and it empties the link's inbox at each poll.
  - At the stress rate, on a machine whose other jobs take 25 of its 32 cores, that thread does not
    keep up.
  - On `SimLinks` the same backlog grew without bound: P2P p50 4 s, and 4 of 5 runs could not measure
    delivery (campaign 2).
  - The TCP link's inbox is bounded and drops instead, by design: readers never stop reading (D102).
  - The senders give up, and the stand-in store holds and resends what they gave up (3.2 million per
    run), which adds to the load.
  - What does arrive arrives in 1.6 ms (p50).
- **For a P2P stress figure,** put the peers in several `rm-load` processes (for example one per lab
  PC, with `P2P_LISTEN` and `P2P_ADVERTISE`), or spread the world over threads. One process and one
  thread carry about 1,000 peers at a 5 s think time on this machine.

## The workload's TCP peers in `PeerHost` (2026-12-01)

Not a campaign: one change, checked before and after. Since 2026-12-01, `rm-load --p2p tcp` puts its
peers in role 1's `PeerHost`, and an offline peer is out of coverage rather than removed (D159,
addendum). Three runs of the Phase 2 experiment on each side, all OK against their raw data:

- every summary was delivered on both sides;
- P2P p50 is 4 ms after and 5 ms before;
- Phase 1's latency is the same within the runs' spread;
- fewer updates go through the store, and each takes at least the link's 6 s give-up.

Numbers and the reasons: `docs/p2-measurements/peerhost-check/README.md`.

## The workload's held updates in role 3's pending store (2026-12-01)

Also one change, checked before and after (D159, addendum): the sender of what the link gave up on
keeps it in role 3's `PendingStore`, and hands it over with its `collect` and `ack`. Three runs on each
side, all OK. Every summary is delivered on both sides, at the same P2P times, and nothing is left held.
Numbers: `docs/p2-measurements/pending-store-check/README.md`.

## Campaign 4: the real parts in place of the stand-ins (2026-12-01, commit `f835711`)

Evidence: `docs/p2-measurements/campaign4-real-parts/` (`report.md`, every `runs.csv`, `checks.txt`,
`log.txt`, `figures/`). It was the last step of `scripts/test-all.sh everything`.

**What changed from campaign 3: the three stand-ins are gone.**
- **Dissemination** is student 2's split-list gossip (D113), not the one-hop stand-in (D152).
- **The peers live in student 1's `PeerHost`** (D103), one listener for their claims and P2P, and an
  offline peer is out of coverage.
- **What the link gives up on** is kept by the sending peer in student 3's `PendingStore` (D121), with
  its limits.
- **Everything else is the same:** 5 runs of 20 s; 16 users with a 50 ms think time; 1,000 peers acting
  every 5 s; TCP on loopback; the same machine. The load average was 31-36 at the start and at the end.
  Other users' CPU was not sampled this time.

**Check.** All 50 runs agree with their raw data, and no invariant broke. As in campaign 3, the 5
stress runs carry a FINDING: their delivery ratio is below 1 (see "Stress" below).

### Does Phase 2 traffic make Phase 1 worse? (campaign 4)

Same rule as campaign 2. Mean ± 95% half-width over 5 runs.

| Case | Phase 1 alone | with Phase 2 traffic | verdict | campaign 3's verdict |
|---|---|---|---|---|
| **control traffic only** (no reports): throughput | 276.7 ± 5.2 req/s | 276.7 ± 4.8 | not worse | not worse |
| control traffic only: p50 | 6.54 ± 0.04 ms | 6.59 ± 0.03 | not worse | not worse |
| control traffic only: p99 | 21.3 ± 10.5 ms | 18.0 ± 5.5 | not worse | not worse |
| **full Phase 2** (+127 req/s of cloud load): throughput | 276.7 ± 5.2 | 270.5 ± 4.5 | not worse | not worse |
| full Phase 2: p50 | 6.54 ± 0.04 | 6.89 ± 0.09 | **not worse** (+5%) | worse (+17%) |
| full Phase 2: p99 | 21.3 ± 10.5 | 56.8 ± 3.8 | worse | worse |
| **a worker silenced for 5 s**: longest gap | 30 ± 3 ms | 32 ± 3 | not worse | not worse |
| worker silenced: recovery | 25 ± 13 ms | 20 ± 11 | not worse | not worse |
| worker silenced: p99 during the fault | 30.8 ± 1.6 ms | 56.6 ± 8.1 | worse | worse |
| worker silenced: p99 over the run | 32.1 ± 1.5 ms | 58.7 ± 5.1 | worse | worse |

- **One verdict changed.** With full Phase 2 traffic, Phase 1's p50 now rises by 5%, inside the rule's
  10%. In campaign 3 it rose by 17%.
- **The p99 verdicts did not change, and neither did their reason.** The peers' reports add 127 req/s to
  the cloud, and campaign 2's equal-load comparison covers that.
- **A likely reason for the smaller p50 rise** is the P2P traffic, about a quarter of campaign 3's (next
  table). The users, the resource clients and the peers share one `rm-load` process on a busy machine.

### P2P at each scale (campaign 4 against campaign 3)

Mean over 5 runs. Delivery was 1.0000 at every scale in both campaigns.

| Peers | P2P p50 | duplicates | frames per news | held a run | Phase 1 req/s / p99 |
|---|---|---|---|---|---|
| 100 | 2.0 / 1.6 ms | 0.08 / 0.26 | 4.5 / 4.2 | 3 / 33 | 277 / 272; 23 / 25 ms |
| 500 | 3.0 / 2.0 | 0.08 / 0.73 | 4.5 / 9.8 | 89 / 762 | 274 / 270; 43 / 43 |
| 1,000 | 3.0 / 3.6 | 0.07 / 0.86 | 4.5 / 17.0 | 222 / 2,143 | 270 / 263; 59 / 61 |
| 2,000 | 8.6 / 22.2 | 0.08 / 0.84 | 4.5 / 26.1 | 962 / 953,205 | 247 / 227; 95 / 115 |

- **Every summary still arrives, at every scale.**
- **The cost of a news item no longer grows with the number of peers.** It is 4.5 frames at every
  scale, against 4.2 to 26.1 with the stand-in. The duplicate rate is 0.07-0.08 at every scale, against
  up to 0.86. The split list sends each listener about two messages (D113).
- **At 2,000 peers the one world thread now keeps up.** 962 updates are held a run, against 953,205.
  The P2P p50 is 8.6 ms, against 22.2 ms. Phase 1 does better at that scale too: 247 against 227 req/s,
  and a p99 of 95 against 115 ms.
- **The P2P p99 is still about 3 s at every scale.** It is still the resend to a peer that comes back
  from a 3 s offline period.
- **Without reports, nothing goes peer to peer.** Campaign 3 had about 5,500 summaries a run here. Only
  the reporter starts a dissemination (D113); the stand-in forwarded what the cloud told a peer.

### Stress (32 users, no think time; 1,000 peers every 300 ms; 10% crashes)

| | campaign 4 | campaign 3 |
|---|---|---|
| users' req/s | 260.0 ± 4.7 | 170.6 ± 15.5 |
| users' p50 / p99 | 98 / 471 ms | 163 / 696 ms |
| peers' req/s; their report p99 | 300; 935 ms | 291; 1,075 ms |
| crashes → aborts; refused `Take`s | 817 → 698; 0 | 785 → 670; 0 |
| delivery | 0.88 ± 0.01 (5 FINDINGs) | 0.48 ± 0.05 (5 FINDINGs) |
| P2P p50 / p99 of what arrived | 2.9 s / 19.9 s | 1.6 ms / 5 ms |
| frames per news | 34.9 | 687.6 |
| held a run; dropped by the store | 799,000; 102,000 | 3.17 million; 5 |

- **The cloud side is still correct.** About 700 plans are given up per run and released, and no `Take`
  is refused.
- **More summaries arrive, later.**
  - 88% of the summaries reach the peer they were sent to, against 48%.
  - The P2P p50 is 2.9 s, because much of what arrives comes after the link's resends, gossip's
    repairs or a hand-over from the store.
  - Campaign 3's 1.6 ms was the p50 of the half that arrived quickly.
- **The users do much better: 260 against 171 req/s, with a p99 of 471 against 696 ms.**
  - The likely reason: the peers send 20 times fewer frames per news item (35 against 688). That
    leaves more of the shared process and machine to the users.
  - The servers used more CPU (6.0 against 5.1 cores) because they answered more requests.
- **The store's limits now act.**
  - About 102,000 updates a run were dropped, by a limit (256 or 64 KiB per receiver, 4 MiB in all),
    by age (two minutes at most) or by the incident's TTL.
  - In run 1, 548,000 were still held when the run ended.
  - The stand-in kept everything.
- **The world thread still does not keep up at this rate.** In run 1 the link dropped:
  - 2.5 million frames at an offline peer (counted since `PeerHost`);
  - 2.2 million while the inbox was full;
  - 1.3 million while the sender's queue was full.

  The cause is the harness, as in campaign 3: one thread runs every peer of the process. For a P2P
  stress figure, the peers still need several processes.

## What is still to do

- **The lab PCs.** Run `tools/p2_campaign.sh` with `NODES` and `CLAIMS_ADVERTISE` set. Separate
  machines remove the shared CPU, which is the largest threat to these numbers.
- **The real P2P link across machines.** Campaign 3 measured it on one machine. On the lab PCs, set
  `P2P_LISTEN` and `P2P_ADVERTISE` on each machine. Since 2026-12-01 the peers live in role 1's
  `PeerHost`, so that one port per machine takes their claims and P2P.
- **The stand-ins** are gone since 2026-12-01: role 2's dissemination (D113) and role 3's pending store
  (D159) replaced them. Campaigns 1 to 3 measured the stand-ins; campaign 4 measured the real parts on
  this machine. A campaign on the lab PCs measures them on separate machines (`scripts/lab-all.sh`).
