# Physical performance campaign

The [performance report](physical-audit-2026-11-03/performance/report.md) is generated
from retained native requests, rather than from unit-test counts. Read its status:
an interim report includes completed cases only. Earlier correctness and resilience
evidence remains separate.

## Experimental design

The primary matrix has 138 fresh-cluster trials on three server PCs and three
client PCs. Each engine—historical Raft cloud, current Paxos cloud, and direct
bidding with resource owners—uses two planner threads per server and fsync.

| Experiment | Conditions | Independent repetitions | Measured window |
|---|---|---:|---:|
| User scaling | Three engines × metric/random/static × 12/96/384/1536 concurrent users | 3 | 20 s after 5 s warm-up |
| Stress | Three engines × 3072 concurrent users | 3 | 90 s after 10 s warm-up |
| Recovery | Each engine × SIGKILL/restart or full directed peer isolation | 3 | 50 s; fault after 12 s, held at least 6 s |
| Soak | Each engine × 48 concurrent users | 1 | 10 min after 10 s warm-up |

The separate 27-trial membership matrix holds one dedicated client PC at 1024
users while changing physical server membership through three, four and five.
Each engine/membership pair has three repetitions, a five-second warm-up and
25-second measurement window. Servers have two workers each, so adding machines
also adds compute capacity. PC-04 hosts server four in the larger configurations;
the sixth PC remains the load generator. This matrix runs after the primary
matrix, with no overlapping workloads.

Scale, stress, recovery and membership trials use planner effort 300. Soaks use
effort 3000 to exercise sustained computation in a separate workload regime.
All cases use a finite pool of 3000 resources, 500 ms leases, 30-minute retention
and compaction every 2000 slots. Repetition seeds are paired and condition order
is shuffled in each repetition. They are comparable synthetic workloads, not
bit-for-bit deterministic protocol schedules.

## What is measured

- Completed requests/s, fully fulfilled incident plans/s, pooled per-trial p50,
  p95 and p99 latency, retries, failed and successful late answers.
- Boundary-censored requests, unmet needs and per-worker shares/Jain fairness.
- Process CPU cores, sampled RSS, retained log size, queues and soak trends.
- Recovery of throughput and latency, service interruption, node readiness,
  eligibility, a captured catch-up frontier and final replica convergence.
- Complete direct outcome inventories and read-only replay of stopped retained
  WALs, with full-tail refusals kept separate from bounded-prefix audits.

Requests are closed-loop: a user waits for its response before sending another.
The report does not infer open-loop capacity or remove coordinated omission.
Three native client streams form one trial, not three independent repetitions.
Confidence intervals use trial-level Student-t estimates; single soaks have no
interval. Different efforts, membership counts and fault regimes stay separate.

The additive `rm-load` timing marker is written after cluster/directory bootstrap
and before user tasks start. This aligns fault scheduling with actual warm-up
completion, with marker-capture and filesystem setup uncertainty in the measured
client variant. The newer source records an elapsed-at-marker correction for
future runs; the measured binaries and original files remain unchanged.
Established SSH-stream clock exchanges retain raw interval bounds
at sampled instants. They do not prove a continuous drift bound. One-second
recovery bins and controller/admin sampling add their own timing uncertainty.

## Isolation, provenance and retained evidence

The campaign uses dedicated `rescuemesh-rs-campaign-*` directories, guarded owned
PIDs and separate ports. It does not install packages, change host networking or
modify another checkout. The watchdog records host capacity and owned process
CPU/RSS, aborting on less than 1 GiB of available host memory. Peer-fault proxies
forward only fixed destinations; ordinary scale/stress/soak trials use direct
TCP. Clients, admin and owner links remain reachable during peer isolation.

Node binaries are pinned to Raft `09c328a2ab3f842f3c4a012ccea4804a463f6686`
and Paxos/direct `60e1a26ba763796314a6731cfeb410b213971be7`. Only the native
load client adds timing-marker output. Each host retains binary/source SHA-256
identities. Current dashboard/source revisions are recorded separately from
these protocol revisions.

Primary evidence lives on PC-04 under
`/home/cse1/rescuemesh-rs-campaign-20261103-performance02`; membership evidence
uses `rescuemesh-rs-campaign-20261103-performance-topology01`. Each server also
keeps its own original node directory. The local ignored evidence mirror omits
large binary WAL directories; complete stopped storage remains on the lab PCs
and controller. Published audits retain hashes and replay results.

The first preparation attempt, `rescuemesh-rs-campaign-20261103-performance01`,
retains nine completed preliminary trials and its tenth case's deployment
failure: proxy scripts were missing from server PCs, before any fault workload
ran. The corrected primary campaign starts afresh and does not count these
duplicated preliminary seeds as extra independent repetitions.

## Tools

Run physical tools from the control PC with the existing SSH key and prepared
pinned sources. Preserve the root and logs of any failed attempt.

```sh
python3 tools/physical_performance_prepare.py --root /home/cse1/rescuemesh-rs-campaign-NEW
python3 tools/physical_performance.py --root /home/cse1/rescuemesh-rs-campaign-NEW --port 17601
python3 tools/physical_topology_after.py --root /home/cse1/rescuemesh-rs-campaign-TOPOLOGY \
  --after /home/cse1/rescuemesh-rs-campaign-NEW --port 17701
```

The preparation helper expects the earlier pinned campaign sources at its
documented paths. It builds the timing-instrumented load client on every PC.
`physical_performance_copy.py` can instead copy those pinned prepared binaries
into a fresh root and deploy proxy tools to all six hosts. The runner preflights
proxy deployment before starting measurements. Use `physical_watchdog.py` with
the recorded controller PID; it terminates only native/proxy processes under
that exact campaign root. Run clock exchanges before/after the measured batch
with `physical_clock_audit.py`.

After workloads stop, replay complete collected node storage with
`physical_storage_audit.py --applied-prefix-on-gap`. Generate the independent
quantitative report locally:

```sh
python3 tools/physical_performance_report.py \
  --evidence results/lab-20261103/performance-evidence02 \
  --provenance results/lab-20261103/performance-evidence02/source-identities.json \
  --topology results/lab-20261103/topology-evidence \
  --out docs/physical-audit-2026-11-03/performance --allow-findings
```

Use `--interim` only for a clearly labeled checkpoint. Without `--allow-findings`,
the final command requires passing independent audits. That explicit flag permits
a completed report with retained trial findings; missing evidence and source
problems still fail.

The original batch found four historical Raft live status pairs whose reported
index did not identify the hashed state machine. `physical_raft_status_prepare.py`
reproduces the queued/consumed frontier mismatch, corrects only that status field
in an isolated source copy, and runs the regression on all six PCs.
`physical_raft_status_retest.py` repeats all six Raft recovery conditions under
`rescuemesh-rs-campaign-20261103-raftstatus01`. The original 165 cases and six
corrected cases remain separate. See the [retest report](physical-audit-2026-11-03/performance/raft-status-retest/report.md)
and combined verification. Current Paxos/direct source already reports its
state-machine frontier correctly.

Direct acceptance can precede background replicated durability. Owner grants
remain volatile and unfenced across owner restart. SIGKILL preserves kernel and
disk caches; it does not test power loss. This campaign measures these finite
deployments and does not establish Byzantine tolerance, history linearizability,
crash-safe owner leases or unbounded endurance.
