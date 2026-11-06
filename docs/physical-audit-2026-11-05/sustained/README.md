# Sustained independently paced six-PC campaign

Status: **aborted**, phase finished, completed **0/18**. Captured 2026-11-04T23:17:41.296216+00:00.

The plan is three methods × two rates × three repetitions: **18 fresh clusters**. Each 1k-RPC/s condition lasts **30 minutes**; each 10k-RPC/s overload condition lasts **5 minutes**. Each includes a 15s/100-rps baseline, 180s/100-rps recovery period and 70s drain. The nine-hour workload budget is a maximum, not a completed endurance claim.

It waits for the preceding sweep, final storage audit and verified GitHub evidence publication. Protocol binaries and native request deadlines are preserved; the generator cap is 250,000 outstanding RPCs per client PC. Every planned arrival is accounted for. Actual RPC starts differ from completions and server acceptance; explicit rejection is unobservable.

Before sustained load it runs owner process-crash/storage-error checks on all six PCs, then 36 client histories against the three physical cloud servers, including full-cluster WAL restart. Those semantic trials have their own recorded preflight results and stopped-store audit; they are not counted as rate trials.

Predefined RPC targets: at least 99.9% eventual successful target arrivals, at most 0.1% timeouts, conditional successful-response p99 at most 1s, and recovery confirmed within 120s. Generator qualification, full accounting, convergence, resource-plan fulfillment, queue growth and memory are reported separately. Missed targets remain findings; an active or stopped case is never presented as sustained-capacity proof.

See [per-trial measurements](report/report.md), [controller state](status.json), [immutable schedule](schedule.json) and [plan](evidence/manifest.json). Retained-history storage replay runs after load. Safety or invalid evidence stops the suite; performance findings continue as failed conditions.

[Download verified raw request evidence](https://github.com/mmohamedkhaled/rescuemesh-rs/releases/tag/physical-evidence-20261105-sustained02). Reconstruct multipart archives in archive-manifest.json order and verify the complete SHA-256. Node WALs/events remain on the controller.

Controller: cse1@10.7.57.215. Dedicated root: /home/cse1/rescuemesh-rs-campaign-20261105-sustained02. These tests do not establish physical power-cut safety, external actuator fencing or general service linearizability.

## Physical preflight stopped before sustained load

At **01:16 Cairo on 5 November**, this replacement stopped on its 18th physical
history: **17 pass and one Direct silence case violates the strict completion-register
model**. All six physical owner/storage preflights passed; **zero sustained-rate
trials ran**. The earlier 8–10 AM estimate is withdrawn.

The [finding and exact failing operations](direct-status-finding.json),
[original history](history-preflight/0018-direct-silence-r2/client/history.jsonl) and
[independent checker result](history-preflight/0018-direct-silence-r2/client/history-check.json)
are preserved. The client received its plan, then one peer returned Assigned while
the next two returned matching Completed results. Direct sends Take before
returning the plan and retries its acknowledgments in the background (design
log D86/D90); immediate globally consistent read-after-reply behavior is not
established by this contract. The strong-model failure remains explicit. No
conflicting taken plan or consensus-safety violation is inferred from this trace.

A [separate post-stop storage audit](history-preflight/storage-audit-supplement.json)
passes all 54 collected stores with no full-replay refusal. This supplemental
audit was created after the immutable raw release, so it is provided here
separately. Contract-aware Direct visibility qualification and the full sustained
load campaign remain incomplete; no reliable new completion estimate is assigned.
