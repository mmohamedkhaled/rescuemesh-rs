# Sustained independently paced six-PC campaign

Status: **aborted**, phase finished, completed **0/18**. Captured 2026-11-04T17:51:40.970692+00:00.

The plan is three methods × two rates × three repetitions: **18 fresh clusters**. Each 1k-RPC/s condition lasts **30 minutes**; each 10k-RPC/s overload condition lasts **5 minutes**. Each includes a 15s/100-rps baseline, 180s/100-rps recovery period and 70s drain. The nine-hour workload budget is a maximum, not a completed endurance claim.

It waits for the preceding sweep, final storage audit and verified GitHub evidence publication. Protocol binaries and native request deadlines are preserved; the generator cap is 250,000 outstanding RPCs per client PC. Every planned arrival is accounted for. Actual RPC starts differ from completions and server acceptance; explicit rejection is unobservable.

Before sustained load it runs owner process-crash/storage-error checks on all six PCs, then 36 client histories against the three physical cloud servers, including full-cluster WAL restart. Those semantic trials have their own recorded preflight results and stopped-store audit; they are not counted as rate trials.

A [recorded report-only optimization](queued-report-upgrade.json) was applied while queued. It assigns arrivals to time bins in one pass, preserving every measured field and the original frozen source; no protocol, load schedule, request deadline, service target or supervisor behavior changes.

Predefined RPC targets: at least 99.9% eventual successful target arrivals, at most 0.1% timeouts, conditional successful-response p99 at most 1s, and recovery confirmed within 120s. Generator qualification, full accounting, convergence, resource-plan fulfillment, queue growth and memory are reported separately. Missed targets remain findings; an active or stopped case is never presented as sustained-capacity proof.

See [per-trial measurements](report/report.md), [controller state](status.json), [immutable schedule](schedule.json) and [plan](evidence/manifest.json). Retained-history storage replay runs after load. Safety or invalid evidence stops the suite; performance findings continue as failed conditions.

[Download verified raw request evidence](https://github.com/mmohamedkhaled/rescuemesh-rs/releases/tag/physical-evidence-20261104-sustained01). Reconstruct multipart archives in archive-manifest.json order and verify the complete SHA-256. Node WALs/events remain on the controller.

Controller: cse1@10.7.57.215. Dedicated root: /home/cse1/rescuemesh-rs-campaign-20261104-sustained01. These tests do not establish physical power-cut safety, external actuator fencing or general service linearizability.

## Deployment failure and separately recorded replacement

This attempt aborted at **19:49 Cairo on 4 November, before any trial**. The
queued reporter optimization differed from its original frozen checksum.
[Diagnosis](deployment-diagnosis.json) records both hashes and the correction.
No sustained load or physical semantic/owner preflight ran in this attempt.
The original schedule and evidence remain preserved. The
[replacement](../../physical-audit-2026-11-05/sustained/README.md)
uses a fresh frozen archive and a new bounded window.
