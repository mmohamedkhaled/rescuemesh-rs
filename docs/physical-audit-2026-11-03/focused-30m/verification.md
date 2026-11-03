# Focused campaign verification

All **30 physical trials / 90 client streams** passed. Independent analysis
covered every trial with zero findings; native retained-history replay passed
all **90 stopped stores**. Final scoped process probes are empty on all six PCs.
The [publication check](publication-verification.json), [full-trial audit](report/analysis/audit.json),
[storage audit](report/storage-audit.json), and [native final checks](final-checks.json)
record those distinct claims.

The campaign completed in **24m 15.7s**, from 23:15:31 to 23:39:47 Africa/Cairo
on 3 November 2026, within its 30-minute workload limit. Its original
[30 results](trial-results.json) retain **926,235 in-window completions**, zero
failed requests, **16,743 successful late replies**, and **1,469 plans with unmet
needs**. Client streams are pooled within a trial, not counted as repetitions.

## Scale and stress

| Method | 12 users, req/s | 1,536 users, req/s | 3,072 users, req/s | Stress p99 |
|---|---:|---:|---:|---:|
| Raft | 865.44 | 1,404.78 | 1,312.09 | 8.22s |
| Paxos | 329.53 | 992.72 | 850.09 | 13.22s |
| Direct | 1,464.33 | 1,398.28 | 1,322.44 | 7.07s |

These are single-trial point estimates, with 20-second scale and 40-second stress
windows. They are not confidence intervals or a general ranking. Each client PC
runs one third of the users. The closed-loop workload has effort 300 and metric
selection; Direct uses owner resources while Raft/Paxos use the cloud resource
path. Zero failed requests does not mean low latency or complete resource
fulfillment. See [raw-derived conditions](report/analysis/conditions.csv),
[scale figure](report/analysis/scale.svg), and [stress figure](report/analysis/stress.svg).

## Recovery

| Method | SIGKILL/restart: service + latency confirmation after restore | Total peer isolation: service + latency confirmation after restore |
|---|---:|---:|
| Raft | 3.769s | 3.279s |
| Paxos | 3.795s | 4.239s |
| Direct | 5.793s | 3.229s |

Confirmation requires three consecutive complete one-second bins with throughput
at least 90% of baseline and p95 latency at most twice baseline. These are finite
confirmation delays after recorded restore, not exact recovery instants or
maximum guarantees. Command timing ranges, sampled readiness bounds and native
completion bins remain in each [per-trial analysis](report/analysis/). The Raft
crash case killed its actual leader; the other methods killed peer 3. Full-cluster
restart and minority-partition trials independently verify physical fault
delivery, retained-WAL identity, minority log stalling, majority progress and
final convergence. Link-fault cases verify delayed/dropped/duplicated frame
counters on all six directed peer links.

## Regression against the original snapshot-harness failure

| Method | Fenced highest position | Healthy compaction positions before restart | Newest installed snapshot |
|---|---:|---|---:|
| Raft (`last_index`) | 3,002 | 3,556 / 3,593 | 6,160 |
| Paxos (`max_slot_seen`) | 968 | 1,000 / 1,080 | 3,200 |
| Direct (`max_slot_seen`) | 1 | 201 / 200 | 2,201 |

The [original snapshot proofs](snapshot-proofs.json) include fenced status,
pre-load status validation, SIGKILL and restart identities. Each
[independent trial analysis](report/analysis/) checks both healthy frontiers and
a native snapshot-installation event beyond the offline frontier. All three
then pass final state agreement and, for Direct, complete outcome-inventory
agreement. The lower applied index is never used as a replacement frontier.

The exact formerly failing Raft status is a regression fixture. **41 harness
checks passed locally, on the controller and in GitHub CI**; the
[CI verification](ci-verification.json) confirms that the CI tool tree matches
the deployed frozen harness. The automatic workflow checks schema and lifecycle
regressions on later harness changes. The [original failed campaign](../autonomous-24h/README.md)
and raw release remain preserved.

The three 90-second steady runs are short observations; they do not replace
endurance testing. This campaign does not establish power-loss durability,
Byzantine tolerance, general linearizability, dynamic membership or Direct owner
restart fencing. Compacted history is outside retained-log replay. Sampled
clock offsets and resource counters are observations, not continuous bounds.
