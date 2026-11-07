# Tests and published results

The [20-second outage runs](physical-audit-2026-11-05/outage-20s/README.md)
**completed at 05:04 Cairo on 5 November** in Direct mode on the six PCs: **12 runs,
32 server outages** (9 fixed 20-second outages of the busiest server, 23 of 2.0–18.8
seconds with victim and length chosen by the servers), **zero failed requests** in
1,863,403 measured completions, and identical final state and taken-plan records on
all three servers after every run. No client PC waited more than 34 ms for an answer
during an outage; 30 of 32 returning servers caught up within 0.9 s, two in 2.4 and
3.1 s. A first random-outage attempt injected no outage (a runner configuration race)
and is preserved separately. All loads ran at full planning capacity.
[Raw request download](https://github.com/mmohamedkhaled/rescuemesh-rs/releases/tag/physical-evidence-20261105-outage20s01).

The [independently paced overload sweep](physical-audit-2026-11-04/openloop/README.md)
**completed all 45 physical trials** at 19:45 Cairo on 4 November: **9 passes and
36 performance findings**. All rates qualified as application RPC starts; the
target cohorts contain 6,840,000 planned arrivals, 6,839,998 dispatched starts,
6,031,134 timeouts and two recorded generator misses. This does not establish
10k/20k service capacity. All 135 stopped stores were audited: six full-replay
refusals have separately verified applied prefixes, with zero unresolved failures.
[Verified raw request download](https://github.com/mmohamedkhaled/rescuemesh-rs/releases/tag/physical-evidence-20261104-openloop01).

The first [sustained follow-up](physical-audit-2026-11-04/sustained/README.md)
**aborted during deployment at 19:49 Cairo on 4 November, before any rate or
physical semantic/owner trial**. A queued report optimization differed from the
frozen harness checksum. The failed attempt is preserved; a separately named
[replacement](physical-audit-2026-11-05/sustained/README.md) froze the optimized
report before launch and started at **01:12 Cairo on 5 November**. Its six-host
deployment and all six physical owner/storage preflights passed. It then
**stopped at 01:16 Cairo on 5 November**: 17 histories passed and one Direct
status-read history violated the strict completion-register model. All 54
collected stores pass a supplemental audit. **Zero sustained-rate trials ran**;
[the original trace and contract context](physical-audit-2026-11-05/sustained/direct-status-finding.json)
are preserved. Both earlier finish estimates are withdrawn.

**Eight-hour campaign completed: 08:16:48–16:16:48 Cairo on 4 November.**
[Final evidence](physical-audit-2026-11-04/autonomous-8h/README.md) records
**163/163 passing trials, 14,273,762 measured completions and zero failed
requests**. All 163 independent analyses and 507 stopped-store audits pass.
Four one-hour soaks completed; 483 monitor checks recorded no alerts. The run
also records 85,317 late successful replies and 17,816 unmet plans separately.
The independently paced follow-up has completed; its failed performance
conditions remain in the final report.

The previous [12-hour attempt](physical-audit-2026-11-04/autonomous-12h/README.md)
aborted at 01:10:44 Cairo after **42 passes and one failed Paxos stress case
with three failed requests**. Its 3,272,928 measured completions, 43 independent
analyses and 136 clean retained-store audits remain published separately; no
one-hour soaks completed in that attempt.

Test source and reports are on branch
[`physical-testing-flow-20261103`](https://github.com/mmohamedkhaled/rescuemesh-rs/tree/physical-testing-flow-20261103).
The measurements below are separate campaigns; corrected retests and preliminary
duplicates are not silently pooled into extra independent repetitions.

**Earlier completed regression campaign: 3 November 2026, 23:39 Africa/Cairo.** The snapshot
status mismatch is repaired. The [focused replacement](physical-audit-2026-11-03/focused-30m/README.md)
passed all 30 physical trials in **24m 15.7s**, within its 30-minute workload limit.
Independent analysis covered all 30 with no findings; all 90 stopped stores
passed replay; all six scoped process probes are empty. The 41 harness checks
also pass in GitHub CI. The original 24-hour attempt remains preserved as an
aborted run with 29 passes and one harness error.

| Campaign | Published result | Evidence |
|---|---|---|
| 20-second outages, 5 November | **Completed:** 12 Direct runs, 32 outages of up to 20 s at 48–384 users; 0 failed requests; all servers agree after every run; longest wait for an answer 34 ms; first random-outage attempt injected none (runner race), preserved | [Results, per-outage table and raw download](physical-audit-2026-11-05/outage-20s/README.md) |
| Sustained follow-up, 5 November | **Stopped before load:** six-host owner/storage preflights pass; 17 histories pass, one strict Direct-model finding; 54 stores pass replay; zero sustained cases | [Live status and evidence](physical-audit-2026-11-05/sustained/README.md) |
| First sustained attempt, 4 November | **Aborted before trials:** frozen reporter checksum mismatch during deployment; preserved separately | [Original evidence and diagnosis](physical-audit-2026-11-04/sustained/README.md) |
| Independently paced overload follow-up | **45/45 executed:** 9 passes, 36 performance findings; all input rates qualified; 135 stopped-store audits, zero unresolved failures | [Status, qualifications and raw evidence](physical-audit-2026-11-04/openloop/README.md), [method](physical-openloop.md) |
| Autonomous 8-hour campaign | **Completed:** 163/163 passing trials, 14,273,762 completions, 163 independent analyses and 507 stopped-store audits; four one-hour soaks | [Launch, plan and monitoring proof](physical-audit-2026-11-04/autonomous-8h/README.md) |
| Autonomous 12-hour attempt | **Aborted:** 43 trials, 42 passed, one Paxos stress finding with 3 failed requests; 3,272,928 measured completions; 136 stopped stores verified | [Final report and failed request records](physical-audit-2026-11-04/autonomous-12h/README.md) |
| Focused replacement: snapshots, scale, stress and recovery | **30/30 passed**, 926,235 completions, 24m 15.7s; 30 independently analysed; 90 storage copies verified | [Report and 265 MB raw download](physical-audit-2026-11-03/focused-30m/README.md), [quantitative verification](physical-audit-2026-11-03/focused-30m/verification.md) |
| Initial six-PC comparison | 204 verified trials, plus separately scoped snapshot probes | [Report](physical-audit-2026-11-03/report.md), [verification](physical-audit-2026-11-03/verification.md) |
| Directed resilience extension | 108 original/retest executions; qualifying 81-case matrix; original findings retained | [Report](physical-audit-2026-11-03/resilience/report.md), [verification](physical-audit-2026-11-03/resilience/verification.md) |
| Scale, stress, recovery, membership | 171 executions; 5,578,317 in-window completions; historical diagnostic findings and all six corrected Raft retests retained | [Verification](physical-audit-2026-11-03/performance/verification.md), [analysis](physical-audit-2026-11-03/performance/report.md) |
| Autonomous 24-hour attempt | **Aborted early:** 30 trials, 29 passed, one harness error; 2,228,398 native measured completions; planned long soaks did not run | [Final report and raw download](physical-audit-2026-11-03/autonomous-24h/README.md), [independent analysis](physical-audit-2026-11-03/autonomous-24h/report/analysis/report.md) |
| Flow Studio / execution explanations | 189 scenes, 1,323 sampled frames, 54 deterministic close-ups, 180 layout checks; separate runtime, keyboard, reduced-motion and authoring checks | [Review evidence](animation-review-2026-11-03/iterations.md), [browser results](animation-review-2026-11-03/studio-browser-check.json) |

The [testing rigor record](testing-rigor.md) distinguishes completed evidence from
the queued [sustained-load and physical recovery checks](physical-audit-2026-11-04/sustained/README.md).
The [correctness foundation](testing-rigor-2026-11-04/README.md) publishes independent
client histories, owner crash recovery, storage-error injections and regression outputs.

## Test source

- Protocol and component tests live alongside the Rust code in [src](../src/).
  TCP/cluster/direct/directory integration tests are in [tests](../tests/).
- Physical runners, frame proxies, arithmetic checks, storage auditors and
  controller guards are in [tools](../tools/), including
  [the autonomous supervisor](../tools/physical_24h.py),
  [independent analysis](../tools/physical_24h_analysis.py), and
  [supervisor tests](../tools/test_physical_24h.py).
- [Dashboard tests](../dashboard/test_server.py),
  [worked arithmetic tests](../dashboard/flow_math.test.cjs),
  [scene browser checks](../dashboard/flow_studio_browser_check.py), and
  [director review checks](../dashboard/flow_director_review.py) retain their
  commands and evidence separately from physical load results.

The earlier corrected Rust suite passed 239 tests on each of the six physical
PCs (1,434 executions), as recorded in the resilience verification. These are
component/integration test executions, not 1,434 distributed load trials.

## Latest raw evidence

[Focused replacement release](https://github.com/mmohamedkhaled/rescuemesh-rs/releases/tag/physical-evidence-20261103-focused01)
contains 1,614 original files in three parts totaling 265,193,560 bytes. All
downloaded parts and original file hashes were independently verified. It
retains raw requests, all stopped WALs, fault records, exact frozen harness
sources, native timing sources and final analyses. The README includes download
and reconstruction commands. This short campaign does not replace endurance
testing or overwrite the earlier failed attempt.

[GitHub release: physical-evidence-20261103-autonomous24h01](https://github.com/mmohamedkhaled/rescuemesh-rs/releases/tag/physical-evidence-20261103-autonomous24h01)
contains the full retained evidence from the autonomous attempt: raw native
request CSVs, client summaries, commands, proxy events, node stores/WALs,
preflight records, exact harness sources and input identities. Six archive parts
total 515,210,004 bytes and unpack to 1,633 original files (1.86 GB). Each part
and original file has a SHA-256 manifest. See the campaign README for reconstruction.

The failed Raft trial expected a Paxos-only status field. It is published as a
harness failure, not relabeled as a successful forced-snapshot test or a proven
Raft protocol failure. All 96 stopped stores passed retained-history replay;
the failed trial has no final convergence check. Original full-trial analysis
therefore lists 29 analysed cases and one unanalysed case.

Zero failed requests in native summaries does not imply zero late replies,
unmet plans or failed trials. Planned runs and unexecuted one-hour soaks are not
reported as completed endurance testing.
