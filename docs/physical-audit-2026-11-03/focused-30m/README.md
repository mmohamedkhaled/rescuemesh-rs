# Focused physical campaign: 30-minute workload limit

The replacement campaign uses a new root,
`/home/cse1/rescuemesh-rs-campaign-20261103-focused01`, and port `17941`.
The original aborted attempt and its release remain unchanged.

Status: **running**, started 3 November 2026 at **23:15:31 Africa/Cairo**
(21:15:31 UTC). Workload deadline: **23:45:31 Africa/Cairo**. The detached
supervisor and independent guard run on the controller; independent analysis
waits for finalization. See [launch proof](scheduler-proof.json),
[schedule](schedule.json), [deployment verification](preparation.json), and
[41 passing harness checks](harness-tests.txt). Planned coverage below must not
be counted as completed until the final evidence is collected.

The finite matrix has 30 fresh-cluster trials, one per condition and method:
historical corrected-status Raft, current Paxos cloud, and Direct directory.

| Condition per method | Measured time | Purpose |
|---|---:|---|
| Forced snapshot recovery, run first | 30s | Fence the offline peer; capture its highest log/accepted position; require both healthy peers to compact past it; verify a newer snapshot installation and final convergence |
| Scale: 4 and 512 users/client | 20s each | Compare low load with 1,536 concurrent users across three clients |
| Stress: 1,024 users/client | 40s | Exercise 3,072 concurrent users |
| Actual leader/peer SIGKILL and retained-WAL recovery | 40s | Inject at 10s, restore after 5s; measure service and latency recovery |
| Total peer isolation and healing | 40s | Stop peer agreement while keeping clients reachable; measure recovery after healing |
| Minority partition | 25s | Observe stationary minority log and advancing majority, then convergence |
| Link delay/loss/duplication | 25s | Verify actual frame counters on all directed peer links and healing |
| All-peer SIGKILL and original-WAL restart | 25s | Verify concurrent outage, restart identities and final agreement |
| Brief steady load | 90s | Sample throughput and memory trends; this is not long-term endurance |

The measured windows total 17m 45s, plus 90s of warm-up and variable setup,
collection and cleanup. Workload has a 30-minute deadline; storage replay has
a separate five-minute timeout. Independent analysis runs after physical load
stops. A complete finite matrix exits immediately, without waiting out the
deadline. Missing cases or an exhausted budget are not successful completion.

The previous crash was a status-schema mismatch: Raft exposes `last_index`;
Paxos/Direct expose `max_slot_seen`. The repaired harness validates the actual
status before starting snapshot load and again before killing the fenced peer.
It records the selected field and full status in the proof. The independent
auditor checks that field, both healthy compaction frontiers, and native
snapshot-installation events. It never replaces the offline frontier with the
lower applied position.

Regression checks include the exact retained failed Raft status, unapplied work,
missing/wrong fields, unfenced peers, incomplete budget handling, preflight
failure cleanup, and finite completion without deadline cooling. The physical
harness suite passed **41 tests** before deployment:

```bash
PYTHONPATH=tools python3 -m unittest discover -s tools -p 'test_physical*.py'
```

The [GitHub CI workflow](../../../.github/workflows/physical-harness.yml) runs
these regressions when harness code or the retained status fixture changes.
CI uses no lab credentials and does not launch physical workloads.

On the controller, after deploying a fresh isolated root and matching binaries:

```bash
python3 tools/physical_24h.py \
  --root /home/cse1/rescuemesh-rs-campaign-20261103-focused01 \
  --port 17941 --profile focused --hours 0.5
```

The supervisor and independent guard retain every result and stop on a failed
trial, capacity floor, repeated unreachable hosts, operator STOP, or deadline.
No failed trial is silently retried or removed. Tests exercise known failure
modes; they cannot guarantee that future faults or harness defects are impossible.

The website animations are in the dashboard at `http://127.0.0.1:8765/#flow`
(**How it works / Flow Studio**), served by `python3 dashboard/launcher.py`.
The website loads the authored director and Studio scripts directly; the movie
is review evidence captured from that page. These are adjustable worked
illustrations, separate from live protocol measurements.
