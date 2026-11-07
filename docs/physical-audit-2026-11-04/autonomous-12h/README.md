# Autonomous 12-hour physical campaign

A separate [eight-hour campaign](../autonomous-8h/README.md) launched at 08:16:48
Cairo on 4 November, with independent scheduled checks and verified load-finding
continuation. The aborted attempt described below remains unchanged.

This is the requested **12-hour replacement**, separate from the completed
30-minute-limit regression campaign and the original aborted 24-hour attempt.
**Final status: aborted at 01:10:44 Africa/Cairo on 4 November 2026**, after
starting at 00:07:52: approximately **1h 2m 52s**, rather than the requested
12 hours. Of **43 executions, 42 passed and one failed**. The planned 12:07:52
deadline was not reached; **no one-hour soaks completed**. No replacement or
automatic restart was launched.

Trial `0043-paxos-stress-metric-r1` used **3,072 total users for 180 measured
seconds** and recorded **three failed client operations**, taking 61.66–61.84s.
Raw request counts agree with all client summaries; no arithmetic mismatch was
found. This is a workload stress finding, separate from the corrected snapshot
status-field error. The CSV does not retain the client error enum, so its exact
cause is not established. The failed trial's final three-peer fingerprints
agree at applied index 40,808; this finding alone does not establish a Paxos
safety violation.

Campaign totals: **3,272,928 measured completions**, **3 failed requests**,
**21,240 successful late replies**, and **5,709 plans with unmet needs**.
All **43 trials were independently analysed**; the stress trial remains a finding.
All **136 stopped stores passed retained-history replay**, with zero full-replay
refusals or unresolved failures. Final scoped probes confirm all six hosts are
reachable with no campaign-owned native/proxy processes. The supervisor and final
analysis have finished.

- [Final controller status](status.json), [native summary](report/summary.json),
  and [fresh host/publication check](publication-verification.json).
- [Independent report](report/analysis/report.md), [audit findings](report/analysis/audit.json),
  and [retained-storage replay](report/storage-audit.json).
- [Original failed result](failed-trial/result.json), [raw arithmetic verification](failed-trial/verification.txt),
  [failed request rows and client summaries](failed-trial/request-diagnostics.json),
  and [final convergence check](failed-trial/check.txt).

Full original request CSVs, node events and stopped WALs remain under the dedicated
controller root below. The following launch captures and matrix describe the
original plan; remaining planned cases are not counted as completed coverage.

[Launch proof](scheduler-proof.json), [exact 43,200-second schedule](schedule.json),
[detached process verification](detached-verification.json),
[six-PC preparation](preparation.json), [binary identities](source-identities.json),
[frozen harness hashes](harness-identities.json), [44 passing checks](harness-tests.txt)
and [initial clock samples](clock-before.json) are retained here. The frozen
physical harness revision is `494511ada0311ce36fa6c4f3036dc92043d18c37`.

At **00:13:00 Cairo**, four trials had passed, including all three initial
forced-snapshot checks. Native events confirm newer snapshot installation beyond
each fenced frontier. The guard saw all six hosts reachable, at least 10.3 GiB
available RAM on every host, and no stop condition. See the
[timestamped launch check](launch-status-check.json). This is an early checkpoint,
not a completed 12-hour result.

Controller: `cse1@10.7.57.215`. Fresh root:
`/home/cse1/rescuemesh-rs-campaign-20261104-autonomous12h01`. Main port: `18001`.
The pinned protocol/load binaries are copied from the verified focused campaign;
old roots, results and published releases are preserved.

The detached supervisor uses `--profile autonomous --hours 12`. It repeats
78-case rounds with fresh clusters and distinct case IDs while trials fit before
the deadline. Each round starts with Raft, Paxos and Direct forced-snapshot
recovery, followed by the shuffled broad matrix and one-hour uninterrupted soaks.
A partial final round remains explicit; no unexecuted case becomes a pass.

| Dimension | Planned coverage per round |
|---|---|
| Methods | Historical corrected-status Raft, current Paxos cloud, Direct directory |
| Policies | Metric, random and static selection |
| Load scaling | 4, 128 and 512 users per client on three client PCs |
| Stress | 1,024 users/client, 3,072 total; 180 measured seconds/method |
| Membership scaling | Static 3, 4 and 5 server PCs, one fixed client |
| Recovery | Actual Raft leader / rotating peer SIGKILL and restart; total peer isolation and healing |
| Network | Minority, asymmetric and one-way partitions; 40ms frame delay, loss and duplication |
| Process/storage | Rolling and full-cluster restart from original WAL; forced newer snapshot installation |
| Variation | Slow worker, CPU pressure, native retry/duplication injection |
| Sustained operation | One-hour uninterrupted soak per method per full round, bounded load and 90-minute retained outcomes |

The 12-hour wall-clock workload window includes startup, warm-up, fault control,
collection and cooling. It is not 12 hours of uninterrupted load on every method.
Heavy retained-storage replay and independent raw-request analysis run after
physical load stops. Each trial retains commands, native CSVs, client summaries,
fault events, state/inventory checks, sampled resources and stopped WALs.

The repaired snapshot harness validates the protocol-specific status field before
load and before killing a fenced peer: Raft `last_index`, Paxos/Direct
`max_slot_seen`. Independent proof requires both healthy peers to compact beyond
the offline frontier and the returning peer to install a newer snapshot.

An independent guard checks every host's reachability, memory, disk and scoped
processes. Capacity floors, repeated unreachable hosts, a failed trial, operator
STOP or the deadline stop the workload and preserve evidence. A stopped run is
not silently restarted or relabeled as 12 successful hours. All cleanup targets
only this root's native executables and proxy scripts. The supervisor, guard and
final analysis waiter run detached from SSH.

**44 physical-harness regression tests passed before deployment.** GitHub CI
automatically runs schema and lifecycle regressions. Duration-sensitive reports
use the actual configured 12-hour schedule; interrupted cooling is marked
cancelled/aborted rather than completed.
[The successful GitHub CI run](https://github.com/mmohamedkhaled/rescuemesh-rs/actions/runs/41728219497)
tested the same tool tree as the frozen physical harness; see
[CI verification](ci-verification.json).

The GitHub status files are timestamped launch captures. The controller commands
below show live progress and, after shutdown, the actual final outcome.

Inspect on the controller:

```bash
cat /home/cse1/rescuemesh-rs-campaign-20261104-autonomous12h01/status.json
tail -f /home/cse1/rescuemesh-rs-campaign-20261104-autonomous12h01/controller.log
```

Operator cancellation:

```bash
touch /home/cse1/rescuemesh-rs-campaign-20261104-autonomous12h01/STOP
```

The final reports are retained under the campaign root's `report/` and
`report/analysis/`. Native failures, late replies and unmet plans remain separate;
three client streams are not independent repetitions. This finite campaign does
not establish power-loss durability, Byzantine tolerance, dynamic membership or
Direct owner restart fencing. Compacted history is outside retained-log replay.
