# Correctness and automation foundation, 4 November 2026

This evidence improves the [testing rigor acceptance record](../testing-rigor.md).
It does not assign 9/10 while physical endurance, overload and sustained-load
gates are pending. These are **local TCP and process/filesystem-boundary tests**,
separate from the six-PC performance campaigns.

- **249 Rust tests** pass across all targets; [full output](rust-tests.txt).
  The [foundation GitHub CI](github-ci-foundation.json) also passes the native
  history, owner/storage-fault and independent-arrival gates.
- **77 physical-harness regressions** pass; [output](harness-tests.txt).
- **17 adversarial client-history checks** pass; [output](checker-tests.txt).
- **36 native histories, 2,304 operations**, three methods × four conditions ×
  three repetitions. All pass the independent completion-register model. Every
  history's stale-read negative control is caught. Paxos/Direct histories probe
  individual peers; historical Raft reads use its intended multicast middleware.
- The [persistent owner](../persistent-resource-owners.md) survives actual abrupt
  child-process termination, preserves an old valid lease despite a smaller new
  setting, refuses a competing claim and recovers availability after expiry.
- A 200-seed model checks 10,000 durable owner restarts amid message loss,
  duplication, reordering and monotonic-clock resets; discarding saved grants
  is caught by its negative control.
- Eight Raft/Paxos WAL-error cases preserve acknowledged results and return no
  new incident completion during all-node write/sync EIO/ENOSPC injection.
- Four owner write/sync EIO/ENOSPC cases return no grant on persistence failure.
  Actual intercepted storage operations are retained in the fault event journals.

The independent model checks incident completion visibility and identical full
results for duplicate request IDs, including real-time precedence and uncertain
timed-out writes. Native request targets and responses are independently checked
against their normalized observations. Search bounds yield **inconclusive**,
never success. All events use one recorder's monotonic clock. This model does
not cover every resource-allocation invariant or general service linearizability.

The initial historical-Raft attempt incorrectly sent authoritative reads only to
followers. Those followers do not implement read forwarding; that finite attempt
timed out. Its [original trace](initial-raft-harness-finding/history.jsonl),
[parameters](initial-raft-harness-finding/params.json) and
[runner failure](initial-raft-harness-finding/runner-error.txt) are preserved. It
is a harness mismatch, not counted as a successful trial or relabeled as a
consensus safety violation. Corrected histories use the public middleware's
multicast route and are recorded separately under `raft-client-history/`.

Direct's WAL-restart histories wait until all outcomes have reached background
recording before termination. They do not establish durability of its immediate
reply before recording. Historical ephemeral owners are not retroactively made
persistent by the new constructor. Injected I/O failures and process kill do not
establish physical power-cut safety or external actuator fencing.

[Summary and tested source hashes](verification.json), [artifact hashes](manifest.json),
and [historical Raft build input identities](raft-build-inputs.json) identify the
evidence. Raw local node data remains under the matching `results/` roots.

Reproduce current native cases:

```bash
cargo test --locked --release --all-targets -- --test-threads=1
cargo build --locked --release --bins
PYTHONPATH=tools python3 -m unittest discover -s tools -p 'test_client_history.py' -v
PYTHONPATH=tools python3 tools/verify_client_history.py --out results/client-history-check --keys 8 --seeds 3
target/release/rm-owner-check --out results/owner-crash-check
python3 tools/verify_storage_faults.py --out results/owner-storage-check
PYTHONPATH=tools python3 tools/verify_protocol_storage_faults.py --out results/protocol-storage-check
```

The [report computation check](sustained-analysis-validation.json) verifies exact
output equivalence to the frozen reporter and a full 1.8-million-arrival synthetic
case. This is local report computation evidence, not server-capacity evidence.
