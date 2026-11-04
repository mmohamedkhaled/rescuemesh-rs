# Eight-hour physical campaign, 4 November 2026

**Completed: 08:16:48–16:16:48 Africa/Cairo on 4 November 2026.** The full
28,800-second window finished; final storage audit and independent analysis also
completed. This is separate from the earlier aborted 12-hour attempt. Startup,
warm-up, collection and cooling count toward the window.

**163/163 executed physical trials passed**, with **14,273,762 measured
completions and zero failed requests**. Independent analysis covers **all 163**,
with zero unanalysed cases and zero findings. All **507 stopped storage copies**
pass retained-history replay, with zero full-replay refusals or unresolved failures.
The monitor recorded **483 checks and all eight hourly checkpoints**, with no
alerts. Its campaign-specific cron entry retired after final verification.

Four uninterrupted one-hour soaks completed: Raft twice, Paxos once and Direct
once. This was not eight uninterrupted hours at a fixed request rate. The native
closed-loop workload also records **85,317 late successful replies** and **17,816
plans with unmet needs**, separately from failed requests. Passing does not imply
that every request met a latency target or every plan fulfilled its resource needs.

See [final state](status.json), [native summary](report/summary.json),
[independent report](report/analysis/report.md), [analysis audit](report/analysis/audit.json),
[storage audit](report/storage-audit.json), and [final monitor record](monitor/final.json).
Raw requests and stopped WALs remain under the dedicated controller root. These
metadata reports do not claim a complete raw-data download.

The [independently paced rate sweep](../openloop/README.md) started after this
campaign and its audits stopped. The earlier monitor policy and launch evidence
below describe how this completed run was supervised.

## Independent scheduled checks

The control PC's active `cron` service invokes a **fresh monitoring process every
minute**, independently of SSH, this chat and the workload supervisor. It records
hour 0 and hours 1–8 relative to the immutable start time. The first hourly check
is due at **09:16:48 Cairo**; checks run on the next minute tick, with their actual
execution delay recorded. The eighth checkpoint is due at **16:16:48**.

[Scheduler installation](monitor/scheduler.json), [startup checkpoint](monitor/hourly/00.json),
[monitor samples](monitor/checks.jsonl) and [verification after SSH disconnected](detached-verification.json)
are retained. The latter confirms that the scheduler has already invoked another
check without this chat launching it. On the controller, subsequent hourly files
are saved as `monitor/hourly/01.json` through `08.json`, with immediate findings
in `monitor/alerts.jsonl` and the terminal check in `monitor/final.json`.

Each check inspects all six hosts, available memory/disk, scoped processes,
supervisor and guard presence, the current worker's time bound, completed trials,
failed requests and continuation decisions. A missing guard is restarted for
this exact root. A stalled supervisor triggers a recorded scoped stop. The
monitor removes only its own cron entry after the final check, preserving any
other jobs. A separate guard checks approximately every 10 seconds and enforces
1.5 GiB available RAM, 30 GiB free disk, repeated host failures and the deadline.
Alerts are recorded files; no chat notification service is configured.

## Preventing the previous early stop

The former controller stopped after any failed trial, including valid stress
measurements with failed requests. This launch explicitly enables
`--continue-performance-findings`. A failed **load-only scale, stress or soak**
case can continue only when all of the following are independently established:

- Every client's raw CSV agrees with its reported arithmetic and failure count.
- All three peers are ready, unfenced, fully eligible and converged; Direct also
  requires the complete outcome inventory to agree.
- Outcome conflicts and unacknowledged takes are zero.
- There is no runner error, collection error or unrecognized verification failure.
- All six hosts are reachable and the previous trial's processes are stopped.

The trial stays **failed**, with its original failed requests, raw evidence and a
separate `continuation-decision.json`. No request deadline is increased and no
failed case is silently retried. The CSV does not identify the client error enum;
a request failure is not automatically labeled a timeout. Other failures stop
the campaign and remain explicit. A complete eight-hour window containing failed
trials is `completed-with-findings`, never a clean pass.

The [retained failure regression](previous-failure-regression.json) rechecks the
previous run's actual CSVs: its three failed Paxos requests are preserved while
its arithmetic, convergence and acknowledgement checks permit continuation.
**50 harness regressions pass locally, on the controller and in
[GitHub CI](https://github.com/mmohamedkhaled/rescuemesh-rs/actions/runs/41784420278).**
They cover continuation, unsafe/invalid evidence rejection, the full-window
requirement, a deadline-guard race, hourly alignment and preservation of other
scheduled jobs. See [controller test output](harness-tests.txt) and [CI proof](github-ci-verification.json).

## Physical workload plan

[The 78-case round](planned-round.json) starts with the repaired Raft, Paxos and
Direct snapshot checks. Three one-hour soaks are spread through the round rather
than all being postponed until after the entire stress/fault matrix. Rounds
repeat with fresh clusters and distinct IDs while cases fit before the deadline.
Unexecuted cases are not counted as coverage.

| Dimension | Planned conditions per round |
|---|---|
| Methods | Corrected-status historical Raft, Paxos cloud path, Direct directory bidding |
| Selection/load scaling | Metric, random, static; 4, 128, 512 users per client on three clients |
| Stress | 1,024 users/client, 3,072 total; 180 measured seconds per method |
| Sustained operation | One uninterrupted hour per method; bounded request rate, 90-minute outcome retention |
| Static server scaling | 3, 4, 5 physical server PCs with a fixed client |
| Recovery | Actual Raft leader / rotating peer SIGKILL, restart, quorum isolation and healing |
| Networks | Minority, asymmetric, one-way partitions; frame delay, loss, duplication |
| Storage/processes | Forced newer snapshot installation; rolling and full-cluster WAL restart |
| Load variation | Slow worker, CPU pressure, native retry/duplication injection |

Every trial retains raw requests, client summaries, exact commands, native fault
events, resource samples, convergence/inventory checks and stopped WALs. The
postprocessor recomputes throughput, latency, recovery and scale comparisons;
failed cases remain findings. Final storage audits replay retained histories.
Static placement is not dynamic membership, SIGKILL is not power loss, and these
measurements do not establish Byzantine safety or disk-full behavior. Direct
resource-owner restart fencing remains an open limitation.

## Location and provenance

Controller: `cse1@10.7.57.215`; root:
`/home/cse1/rescuemesh-rs-campaign-20261104-autonomous8h01`; main port `18101`.
[Six-host preparation](preparation.json), [binary hashes](source-identities.json),
[frozen harness hashes](harness-identities.json), [clock samples](clock-before.json),
[exact schedule](schedule.json) and [launch command/PIDs](scheduler-proof.json)
are retained. The frozen harness revision is
`096ecfa08b649c43d27ebd80819baf4392b3054d`. Protocol and workload binaries are
unchanged from the corrected, verified preceding campaign.

```bash
python3 -u /home/cse1/rescuemesh-rs-campaign-20261104-autonomous8h01/tools/physical_24h.py \
  --root /home/cse1/rescuemesh-rs-campaign-20261104-autonomous8h01 \
  --port 18101 --profile autonomous --hours 8 --continue-performance-findings
```

That command is **already running**; the immutable schedule refuses duplicate
launches. To inspect or stop this run on the controller:

```bash
cat /home/cse1/rescuemesh-rs-campaign-20261104-autonomous8h01/status.json
cat /home/cse1/rescuemesh-rs-campaign-20261104-autonomous8h01/monitor/status.json
# Operator stop, only when wanted:
touch /home/cse1/rescuemesh-rs-campaign-20261104-autonomous8h01/STOP
```
