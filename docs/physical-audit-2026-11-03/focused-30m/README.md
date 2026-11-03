# Focused physical campaign: 30-minute workload limit

The replacement campaign uses a new root,
`/home/cse1/rescuemesh-rs-campaign-20261103-focused01`, and port `17941`.
The original aborted attempt and its release remain unchanged.

**Completed: 30/30 physical trials passed in 24m 15.7s**, including cleanup and
storage replay. Started 3 November 2026 at **23:15:31 Africa/Cairo** (21:15:31
UTC); finalized at **23:39:47**, before the 23:45:31 workload deadline. The finite
matrix exited immediately after completion. No case was retried or dropped.

Native measured completions: **926,235**; failed requests: **0**; successful late
replies: **16,743**; plans with unmet needs: **1,469**. Independent analysis
completed for all 30 trials with **zero findings and no unanalysed cases**.
All **90 stopped-storage copies passed retained-history replay**, with no
full-replay refusals or unresolved failures. Final binary hashes match the
preparation identities on every host; all six scoped native/proxy process probes
are empty. The supervisor, guard and analysis waiter have finished.

- [Quantitative verification and snapshot proofs](verification.md).
- [Native summary](report/summary.json), [all original trial results](trial-results.json),
  and [all final state/inventory checks](final-checks.json).
- [Independent report](report/analysis/report.md), [condition CSV](report/analysis/conditions.csv),
  [audit outcome](report/analysis/audit.json), and [storage replay](report/storage-audit.json).
- [Publication host checks](publication-verification.json), [launch proof](scheduler-proof.json),
  [schedule](schedule.json), [deployment identities](preparation.json), and
  [41 passing harness checks](harness-tests.txt).
- [Full raw evidence release](https://github.com/mmohamedkhaled/rescuemesh-rs/releases/tag/physical-evidence-20261103-focused01):
  1,614 original files, 1,087,536,799 uncompressed bytes, in three archive parts
  totaling 265,193,560 bytes. [Archive manifest](archive.json),
  [part checksums](SHA256SUMS), [all-file reconstruction verification](archive-verification.json).

The completed finite matrix has 30 fresh-cluster trials, one per condition and method:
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
The [successful CI run](https://github.com/mmohamedkhaled/rescuemesh-rs/actions/runs/41721335550)
tested the same tool tree as the deployed frozen harness; see
[CI verification](ci-verification.json). Frozen physical harness revision:
`8ac181696cfa955f703f1bc272c1119a9dc19d6a`. Exact deployed script hashes and
source files are retained in [harness-identities.json](harness-identities.json)
and the raw archive. A later checkout can audit older snapshot-proof formats
without rewriting their original evidence.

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

To download the raw evidence, authenticate to the private repository and run:

```bash
gh release download physical-evidence-20261103-focused01 \
  --repo mmohamedkhaled/rescuemesh-rs \
  --pattern 'rescuemesh-focused01-evidence.tar.gz.part*' \
  --pattern SHA256SUMS --pattern archive.json --pattern raw-files.json
sha256sum -c SHA256SUMS
cat rescuemesh-focused01-evidence.tar.gz.part000 \
    rescuemesh-focused01-evidence.tar.gz.part001 \
    rescuemesh-focused01-evidence.tar.gz.part002 > rescuemesh-focused01-evidence.tar.gz
echo '37c70beb216531580e1bb30833ae3ee8a5fc16058c59e80b62dcd03b09f13849  rescuemesh-focused01-evidence.tar.gz' | sha256sum -c -
```

Extract into a fresh directory. The release's `raw-files.json` lists the size
and SHA-256 of every original file. This publication reconstructed the downloaded
archive and independently checked all 1,614 original files against that manifest.
