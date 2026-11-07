# Independently paced six-PC overload tests

**Status: completed-with-findings**, captured **2026-11-04T19:49:34.980210+02:00**. Recorded trial results: **45/45**.

Current phase: `finished`. See [native controller state](status.json) and [per-trial report](report/report.md).

The plan covers **1,000, 2,000, 5,000, 10,000 and 20,000 aggregate RPC starts per second**, across **Raft, Paxos and Direct**, with **three repetitions** per condition: **45 fresh-cluster trials**. Each uses a **15s/100-rps baseline**, **20s target pulse**, **120s/100-rps recovery probes**, and **70s final drain**. This tests short independently paced overload pulses, not sustained multi-hour 10k/20k capacity.

A slow response never delays the next scheduled arrival. The three generators split one strided schedule exactly. Every planned arrival is accounted for as dispatched, late-generator miss or in-flight-cap miss. Actual application RPC starts are measured from raw timestamps. Middleware multicast and retries produce additional wire traffic; these rates do not imply server acceptance. Every physical condition is independently checked for >=99% of target arrivals starting within its target window. A synthetic slow-response calibration on the physical generators must first sustain the highest rate.

Recorded metrics include actual starts, successful completions, native request timeouts, generator misses, retries, p50/p95/p99 and scheduled-to-response delay, server queue/log backlog, process memory, internal rejected-command events and post-load recovery. **The protocol exposes no explicit overload-rejection response**; server rejection counts are **unobservable**, rather than reported as zero or inferred from internal rejected commands. Successful-response percentiles are conditional on success; failed/timed-out requests remain explicit.

Recovery requires three consecutive 5s windows with >=99% low-rate probes completing by window end, p95 <= max(2x baseline p95,20ms), no outstanding target RPCs, and sampled server queues/log gaps back within baseline bounds. Missing samples cannot establish recovery. A client timeout alone is not server recovery. An unrecovered case is reported as not recovered within 120 seconds. Final convergence and stopped-store replay are recorded separately.

A [recorded worker correction](queued-worker-upgrade.json) was applied while queued, before any physical rate trial. Original supervisor/guard behavior and the preceding eight-hour schedule are preserved. Post-overload admin timeouts remain recorded availability findings.

The new suite has its own exact-root guard, a five-hour maximum workload budget and scoped cleanup. It preserves all performance findings, generator-limited cases and controlled capacity stops. Demonstrated conflicting replica state, invalid accounting, unreachable hosts or failed cleanup stop the sweep. Protocol binaries and existing request deadlines are unchanged. The preceding eight-hour schedule is not restarted or extended.

Controller: `cse1@10.7.57.215`. Root: `/home/cse1/rescuemesh-rs-campaign-20261104-openloop01`. GitHub checkpoints are published from a separate clone using existing local authentication; no lab password or GitHub token is copied to the lab. Source/binary hashes, the complete plan and launch proof are retained in [schedule](schedule.json), [preparation](preparation.json), [frozen source and generator hashes](harness-identities.json) and [scheduler proof](scheduler-proof.json).

[Download raw request evidence](https://github.com/mmohamedkhaled/rescuemesh-rs/releases/tag/physical-evidence-20261104-openloop01). The release contains original client CSVs/timelines, trial metadata and staged source/build artifacts in a SHA-256-verified archive. Follow archive-manifest.json to concatenate parts in order when multipart. Node WALs/events remain on the controller and are outside this downloadable archive.

[Pre-deployment validation](local-validation.json) records the native 1k→20k slow-response scheduler check, explicit generator-cap accounting and local protocol compatibility smoke. These checks are separate from physical server-capacity results.
