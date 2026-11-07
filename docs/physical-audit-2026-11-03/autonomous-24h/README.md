# Autonomous 24-hour campaign: stopped early; results published

The harness was subsequently repaired; the [focused replacement](../focused-30m/README.md)
passed 30/30 physical trials in 24m 15.7s. This original attempt remains aborted
and its failed result is preserved.

[Latest status check: 3 November 2026, 22:59 Africa/Cairo](current-status.md):
all six PCs reachable, no active campaign processes, and no new trials.
The [probe JSON](current-status.json) records the read-only host and release checks.

**Final status: aborted after 30 scheduled trials — 29 passed, one harness error.**
The campaign started on **3 November 2026 at 15:35:10 Africa/Cairo** and finished
cleanup/storage auditing at **16:16:48** the same day (41m 37.7s wall time).
Its planned 4 November deadline was not reached. This is **not** a completed
24-hour endurance run; the planned one-hour soaks and remaining matrix did not run.

Native summaries report **2,228,398 measured completions**, **0 failed requests**,
**12,305 successful late replies**, and **3,946 plans with unmet needs**. A zero
request-failure count does not mean every trial passed. Independent full-trial
analysis completed for 29 cases. The failed case's 52,075 completions remain in
the native totals but lack a final convergence check.

Trial `0030-raft-forced-snapshot-metric-r1` failed with `KeyError('max_slot_seen')`:
the shared snapshot harness reads a Paxos status field that the historical Raft
status does not expose. Raft reports `last_index` instead. No replacement field
or successful forced-snapshot result is fabricated. The original
[failed result](failed-trial/result.json), [status before the fault](failed-trial/nodes-before.json),
[recorded crash](failed-trial/crash.json), and raw client summaries are preserved.
This failure alone does not establish a Raft safety violation.

All **96 stopped-storage copies passed native retained-history replay**, with
zero replay refusals or unresolved storage findings. Final binary hashes match
on all six PCs, and scoped cleanup confirms no campaign-owned native/proxy
process remains. There is no automatic restart of this aborted campaign.

- [Native summary](report/summary.json) and [execution report](report/report.md).
- [Independent report](report/analysis/report.md), [condition CSV](report/analysis/conditions.csv),
  [audit findings](report/analysis/audit.json), and [report figures](report/analysis/index.html).
- [Retained-storage audit](report/storage-audit.json), [publication verification](publication-verification.json),
  and [archive sizes/checksums](archive.json).
- [Raw evidence release](https://github.com/mmohamedkhaled/rescuemesh-rs/releases/tag/physical-evidence-20261103-autonomous24h01):
  1,633 original files (1.86 GB uncompressed) in six checksummed parts, 515,210,004
  compressed bytes. This includes all 30 trial stores/requests/logs, preflight,
  exact frozen harnesses and timing-instrumented load sources. Build caches,
  executables, SSH credentials and unrelated campaigns are excluded.

The sections below retain the original planned design. Coverage marked planned
must not be counted as executed coverage; consult the manifest and results.

Controller: PC-04, `cse1@10.7.57.215`. Dedicated root:

```text
/home/cse1/rescuemesh-rs-campaign-20261103-autonomous24h01
```

The detached supervisor (PID 565629), guard (PID 565881) and analysis waiter
(PID 584180) survived SSH disconnection and have finished. The retained
`scheduler-proof.json` is an earlier running-state capture; `status.json` and
`publication-verification.json` record the final aborted state.

## Coverage

Each reproducibly shuffled round has **78 fresh-cluster trials**, including a
one-hour uninterrupted soak for each engine. Rounds repeat while they fit within
the 24-hour wall-clock budget; startup, warm-up, collection and cooling count
toward the window. The final round can be partial and is reported as such.

| Dimension | Planned physical cases per round |
|---|---|
| Methods | Historical Raft with corrected status index; current pinned Paxos and Direct |
| Selection policies | Metric, request-hash random, static highest eligible ID |
| Load scale | 4, 128, 512 users per client; three physical client PCs |
| Stress | 1,024 users per client, 3,072 total; 180 measured seconds per method |
| Membership scale | Static 3, 4, 5 server PCs; one fixed client PC and 1,024 users |
| Measured recovery | Actual Raft leader / rotating peer SIGKILL; total peer isolation; 8-second faults |
| Link faults | Minority partitions, one-way cuts, asymmetric cuts, 40ms delay, frame loss and duplication |
| Process recovery | Rolling restart, full restart, stopped-WAL restart |
| Snapshot recovery | Fenced highest-seen frontier; healthy compaction must cross it |
| Workload variation | Slow worker, CPU pressure, native retry/duplication injection |
| Endurance | One hour per method, 24 total users, effort 3,000, equal 100ms mean think time |

Ordinary trials use two planner threads per server, effort 300, 3,000 resources,
500ms leases and 90-minute retained outcomes. Membership trials retain the
previous controlled 25-second design and 30-minute retention. Long soaks use
bounded load and retention exceeding the run, allowing strict final inventory
comparison without intentionally exhausting the hosts.

The original protocol binaries are copied from the corrected Raft-status
campaign. Only native load timing instrumentation is rebuilt: the marker now
records elapsed setup time so wall alignment can subtract that offset. Actual
binary and source hashes were recorded on all six PCs. Source trees and binaries
from earlier campaigns remain unchanged.

## Autonomous behavior

The supervisor admits a case only if its duration, warm-up and collection reserve
fit before the deadline. Each child trial has its own timeout. The independent
guard samples all six hosts every ten seconds, including owned process RSS/CPU,
available memory and disk space. It stops at less than **1.5 GiB available RAM**
or **30 GiB free disk**, three consecutive failed host probes, an operator STOP,
an abnormal supervisor exit, or the deadline. Guard reaction includes sampling
and SSH latency; normal admission leaves time for orderly collection.

Cleanup matches native executables and proxy scripts beneath this exact root.
It sends TERM, checks again, then uses a guarded KILL if needed. It never matches
an unrelated campaign. A safety/convergence finding ends the workload and retains
the failed case. An early stop is reported as aborted, not a successful 24 hours.
PC power loss, reboot or suspend can interrupt the run; there is no hidden restart
that silently resets the clock or drops an interrupted trial.

The retained preflight crash trial completed **49,588 measured requests**, zero
failed requests, p99 **956.07ms**. It passed final convergence and independent raw
arithmetic checks. The service-plus-latency criterion was confirmed **3.762s
after restore**, in this short preflight only. Those requests are excluded from
the scheduled campaign totals.

A separate expired-deadline integration check used real local native processes
and a deliberately hung supervisor. It stopped the owned node and supervisor,
while an unrelated native node survived. Its local probe adapter is explicit in
[guard-proof.json](guard-proof.json); it does not claim to be a six-host fault
test. A detached lab deadline smoke and all-six-host preflight also passed.

## Inspect the retained run

From the controller:

```bash
cat /home/cse1/rescuemesh-rs-campaign-20261103-autonomous24h01/status.json
tail -f /home/cse1/rescuemesh-rs-campaign-20261103-autonomous24h01/controller.log
```

For reference, the supervisor’s cancellation mechanism was:

```bash
touch /home/cse1/rescuemesh-rs-campaign-20261103-autonomous24h01/STOP
```

## Automatically retained results

- `evidence/`: exact case parameters, commands, raw request CSVs, native summaries,
  convergence/inventory checks, host samples, proxy fault events and stopped WALs.
- `report/summary.json` and `report/report.md`: incremental native execution totals.
- `report/storage-audit.json`: post-load retained-history replay, with full-tail
  refusals and independently verified applied prefixes kept distinct.
- `report/analysis/index.html`, `report.md`, `conditions.csv`, and per-trial JSON:
  independent raw latency/throughput/retry arithmetic, reliability outcomes,
  recovery windows and readiness bounds, soak memory/throughput trends,
  load/membership scaling charts, condition means and 95% t intervals.
- `report/analysis/binary-verification.json`: actual final binary hashes on all
  six PCs, compared with the immutable preparation identities.
- `report/analysis/clock-final.json`: final sampled clock-offset intervals;
  `clock-midcampaign-01.json` is an earlier sampled audit, not continuous drift proof.

Three client streams are pooled within one trial, not counted as independent
repetitions. Late replies, unmet plans and failed requests remain separate.
Recovery requires three consecutive complete one-second bins at ≥90% of baseline
throughput; latency additionally requires p95 ≤2× baseline. A null recovery value
means it was not demonstrated within the observation window.

The native resource sampler covers only the first three nodes in 4/5-member runs;
the final report marks aggregate process-resource comparisons unavailable there.
Static membership scaling adds physical compute and changes placement. SIGKILL
does not establish power-loss durability. Direct owner claims remain volatile
across owner restart. Byzantine behavior, adversarial clock changes, real disk
failure and dynamic membership are outside this campaign.

## Download and verify the raw evidence

The GitHub repository retains the reports and tests; release assets retain the
large original requests and stopped WALs. In a fresh directory:

```bash
gh release download physical-evidence-20261103-autonomous24h01 --repo mmohamedkhaled/rescuemesh-rs
sha256sum -c SHA256SUMS
cat rescuemesh-autonomous24h01-evidence.tar.gz.part??? > rescuemesh-autonomous24h01-evidence.tar.gz
sha256sum rescuemesh-autonomous24h01-evidence.tar.gz
```

The reconstructed archive SHA-256 must equal
`a85876c69ac4853780bca19733c74f0e978a20586aa67be2aa89dbe8fe77a714`.
`raw-files.json` inside the archive records each original file’s size and SHA-256.
The final run reports and original failed trial are preserved without replacing
missing measurements with inferred results.
