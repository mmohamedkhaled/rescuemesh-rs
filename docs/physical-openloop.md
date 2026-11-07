# Independently paced physical overload tests

This suite fills the fixed-arrival-rate gap in the earlier closed-loop campaigns.
It measures **1k, 2k, 5k, 10k and 20k aggregate application RPC starts per second**
on three physical client PCs against three physical server PCs, for **Raft,
Paxos and Direct**, with three repetitions: **45 fresh-cluster trials**.
Selection is metric, with two workers per server, effort 300, 3,000 resources,
500ms leases, 15-minute outcome retention and snapshots every 2,000 entries.
The resource-kind weights match the existing native load generator.

| Phase | Aggregate input | Duration | Purpose |
|---|---:|---:|---|
| Baseline | 100 RPC/s | 15 seconds | Establish latency/backlog; exclude the first 5 seconds from the recovery baseline |
| Target | 1k / 2k / 5k / 10k / 20k RPC/s | 20 seconds | Measure a fixed-rate overload pulse |
| Recovery | 100 RPC/s | 120 seconds | Observe recovery while low-rate probes continue |
| Drain | No new arrivals | At least 70 seconds | Retain late replies, native timeouts and Take acknowledgement outcomes |

These are short pulses, not sustained multi-hour 10k/20k capacity tests. Each rate
uses a fresh cluster; the sweep does not accumulate one condition's state into
the next. Method order rotates across repetitions. All outcomes remain visible.

## Arrival and outcome accounting

[`rm-openloop`](../src/bin/rm-openloop.rs) uses a common start gate and an exact
strided schedule: client `i` owns global arrival slots `i, i+3, i+6, ...`.
Each arrival spawns its request independently. A response never gates the next
arrival. The CSV has one row per planned arrival, including arrivals not sent
because the scheduler was more than 20ms late or the in-flight cap was full.
The default 150,000-per-client cap exceeds every client's entire planned arrival
count at 20k, even if no request ever completes.

A separate continuously flushed `dispatches.csv` journals starts before their
responses arrive. An interrupted trial retains observed starts and per-second
counters; missing outcomes stay unknown, and partial rates remain lower bounds.

The independent [reporter](../tools/physical_openloop_report.py) recomputes each
slot, timestamp, client allocation and outcome from CSV, checks native summary
counts, and hashes the inputs. It separately reports planned arrivals, actual
RPC starts within the target window, generator misses, successful completions,
late responses, native request timeouts, observer deadline overruns, retries,
unmet plans and latency from both dispatch and scheduled arrival. A rate qualifies
only with complete evidence and at least 99% of planned arrivals dispatched
within the target window. Generator limitations never become server rejections.

Input rate means **application RPC starts**, rather than server acceptance or
wire delivery. Native middleware multicasts to three peers and retries. Sampled
server ClientIn frame/byte counters provide transport context and include
additional protocol traffic. The public protocol has **no explicit overload
rejection response**: that metric is unobservable (`null`). Internal replicated
rejected-command counters are reported separately.

Successful-response percentiles are conditional on success. Failed and unsent
arrivals remain explicit; timeouts are not dropped to improve latency figures.
The existing native 60-second request deadline is unchanged. A separate
70-second observer bound identifies abnormal client/runtime overruns.

## Backlog, recovery and safety

The native sampler uses `AdminReq::Sample` to avoid computing a full state hash
during load. Missing replies remain missing. It records queues, log/apply gaps,
CPU/RSS counters and rejected-command/conflict counters. A separate exact-root
guard samples all six hosts and enforces available memory, disk, host reachability,
worker time bounds and the campaign's hard deadline.

The sampled queue is the native outstanding planning-job counter, including
waiting and executing jobs. It does not measure client TCP sender queues or
every node ingress/event queue. Combined queue/log gaps and memory provide
backlog evidence; a small planning queue alone does not establish spare capacity.
The current middleware and node event paths include unbounded channels, so a
qualified application-arrival rate must not be presented as a measured wire rate
or an admission-control guarantee.

Recovery requires **three consecutive five-second windows** with:

- At least 99% of scheduled low-rate probes completed by window end.
- Probe p95 at most `max(2 × baseline p95, 20ms)`.
- No outstanding target-phase client RPCs.
- Complete server samples whose queues and log gaps return within recorded
  baseline bounds.

The report records the first qualifying window and the later confirmation time.
Missing control-plane samples cannot establish recovery. A client timeout alone
is not server recovery. No recovery within 120 seconds remains a censored finding.
Final live convergence and stopped retained-store replay are separate checks.

Performance findings, generator-limited cases and recorded capacity stops remain
results while subsequent fresh conditions can run. Invalid accounting, a failed
cleanup, repeated unreachable hosts or demonstrated conflicting replica state
stop the suite. No failed trial is silently retried or relabeled as passing.
SIGKILL/controlled termination does not prove power-loss safety, Byzantine safety
or general history linearizability. Direct owner restart fencing remains outside
this suite's guarantees.

## Run and reproduce

The local [stager](../tools/physical_openloop_stage.py) packages immutable sources,
compiled clients, hashes and validation evidence, then starts a detached
[supervisor and independent guard](../tools/physical_openloop.py). Only a small
archive and Python harness are staged on the controller while the preceding
campaign runs. [Six-host deployment](../tools/physical_openloop_prepare.py),
physical generator calibration and all rate tests wait until the preceding
workload, storage audit and analysis have stopped. Its original deadline is
preserved. The new workload has a five-hour budget, plus a bounded final replay.

Build the same `src/bin/rm-openloop.rs` against each frozen library snapshot.
Historical Raft requires `RUSTFLAGS='--cfg legacy_raft'`; Paxos/Direct use the
unmodified default build. Preserve their `Cargo.lock` files. Protocol/node
binaries remain copied byte-for-byte from the preceding verified campaign;
only the separately named paced generator is new. The staged archive retains
both complete build-input source trees and the binary hashes.

```bash
PYTHONPATH=tools python3 tools/verify_openloop_generator.py \
  --binary target/release/rm-openloop --out results/pacing-validation
PYTHONPATH=tools python3 tools/verify_openloop_controller.py \
  --build-root results/openloop-build --out results/controller-validation
PYTHONPATH=tools python3 -m unittest discover -s tools -p 'test_physical*.py'
```

The first validation uses real native scheduling with one-second synthetic
responses at all five rates, plus a deliberately tiny in-flight cap. The second
runs complete loopback trial workers, including bootstrap, native requests,
start gates, rsync collection, arithmetic verification and convergence. Neither
is a six-PC server-capacity result. The physical job separately calibrates all
three lab generators at 20k aggregate RPC/s before starting its server trials.

```bash
python3 tools/physical_openloop_stage.py \
  --binary-root results/openloop-build --validation results/openloop-validation.json \
  --root /home/cse1/rescuemesh-rs-campaign-20261104-openloop01 \
  --origin /home/cse1/rescuemesh-rs-campaign-20261104-autonomous8h01 \
  --out results/openloop-stage
```

The immutable schedule refuses duplicate launches. Inspect `status.json`,
`guard-heartbeat.json`, `evidence/`, `report/summary.json` and `report/report.md`
in the dedicated root. Its own `STOP` file cancels only this new suite.

[`physical_openloop_publish.py`](../tools/physical_openloop_publish.py) publishes
checkpoints from a separate local clone using existing SSH/GitHub authentication.
It records running status hourly and publishes the final request archive with
SHA-256 verification. Node WALs/events remain on the controller, outside that
request archive. No GitHub token or private SSH key is copied to the lab.
Large archives use ordered, individually verified parts with a complete-archive
SHA-256 manifest. The publisher enforces local disk headroom, preserves interrupted
exports and refuses to release a successor before final evidence publication.

The [sustained follow-up](physical-audit-2026-11-04/sustained/README.md) is a separate
18-condition plan: three methods × two rates × three repetitions, with 30 minutes
at 1k RPC/s and five minutes at 10k. It includes physical owner/storage and client
history preflights, predefined service targets and a 180-second recovery window.
It waits for this sweep's final audits and verified publication. Queued conditions
do not count as executed measurements.
