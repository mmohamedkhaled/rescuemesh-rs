# Testing rigor acceptance record

Scope: the documented research prototype, its Raft/Paxos comparisons and Direct
directory mode on a trusted lab network. This is not a production certification.
The assessment on 4 November 2026 started at **7/10**. A planned test, a passing
generator calibration, or an active campaign cannot satisfy a completed-evidence
gate. A safety limitation cannot be closed merely by documenting it.

The six dimensions have equal weight. Scores are reviewer judgments, supported
by the following acceptance gates. Reaching 9/10 requires a mean of at least 9,
no unresolved critical safety finding within the claimed contract, and completed
physical measurements. A failing performance target remains a result; it cannot
be renamed a pass to raise the score.

| Dimension | Starting score | Evidence required for 9 |
|---|---:|---|
| Protocol and component tests | 8 | Both consensus cores, middleware and TCP integrations gated in CI; seeded schedules and mutation evidence retained; new failure cases have regressions |
| Physical fault coverage | 8 | Repeatable network/process faults plus storage fault cases, client/resource-owner recovery, and recorded delivery/containment checks |
| Measurement and reproducibility | 8 | Every planned arrival reconciled; input and completed rates distinguished; failures and missing observations explicit; independent analysis and identities retained |
| Client-visible correctness and durability | 6 | Independent operation-history checks under faults; acknowledged-result survival checked against the promised contract; restart ownership cannot silently overlap |
| Performance, scale and endurance | 6 | Completed monitored endurance window and final audits; qualified fixed-rate sweep; sustained saturation/recovery measurements with explicit targets and repetitions |
| Automation and regression prevention | 6 | Core and harness CI pass; autonomous monitors/publication verified; known findings retain diagnoses or explicit unresolved status; future runs need no chat session |

Current assessment after the completed eight-hour campaign: **8/10**.
Current dimension scores are 9, 8, 8, 8, 7 and 8, in table order. The remaining
physical-history, per-rate and sustained-load evidence is still required for 9.

## Work and evidence

- **Core foundation validated in GitHub:** CI gates all Rust targets,
  faulted native histories, owner process recovery and scoped storage-error cases.
  The complete Rust suite passes **249 tests**; the local harness passes 77 regressions.
  [Successful foundation CI](https://github.com/mmohamedkhaled/rescuemesh-rs/actions/runs/41864956251)
  covers the protocol/storage/history changes and 73 harness checks; the later
  publisher-only additions have separate pending CI runs.
- **Completed locally:** the independent completion-register history checker has
  17 adversarial regressions. **36 native TCP histories / 2,304 operations** cover
  Raft, Paxos and Direct, four conditions and three repetitions, with 36 injected
  stale-read histories rejected. It checks a specific client contract, not general
  linearizability of every service operation. The initial Raft harness mismatch
  is preserved separately. [Evidence](testing-rigor-2026-11-04/verification.json).
- **Implemented and locally checked:** the [persistent resource-owner API](persistent-resource-owners.md)
  preserves valid grants across abrupt process restart. Nine new regressions cover
  checkpoint corruption, missing state, exclusive ownership, replacement errors,
  recovered leases and failed grant persistence. Historical ephemeral load hosts
  retain their original limits; external actuator fencing is not claimed.
- **Completed locally:** four owner write/sync EIO/ENOSPC injections prove actual
  fault delivery and no grant response. Eight Raft/Paxos WAL-error/restart cases retain
  acknowledged completions while refusing new completions during all-node storage
  failure. A 200-seed recovery model exercises 10,000 owner restarts with lost,
  duplicated and delayed messages and real monotonic-clock resets; discarding
  saved grants is caught as a negative control.
- **Completed:** the eight-hour campaign, 163/163 trials passing, all 163 independently
  analysed and all 507 stopped stores audited; four uninterrupted one-hour soaks.
  [Final evidence](physical-audit-2026-11-04/autonomous-8h/README.md).
- **Running:** 45 planned fixed-rate trials, three methods × five rates × three repetitions.
  These are 20-second pulses, not sustained capacity measurements.
- **Queued autonomously; not yet executed:** physical owner/storage checks on all six PCs,
  36 physical-server client histories and 18 sustained-load conditions. The plan
  uses 30min at 1k RPC/s and 5min at 10k, three repetitions per method, with
  predefined service targets. The supervisor and guard are detached; the run waits
  for the pulse campaign, its final audits and verified evidence publication.
  [Schedule and live checkpoints](physical-audit-2026-11-04/sustained/README.md).
  These do not count as executed evidence.

Physical power cuts, Byzantine tolerance, dynamic membership and deployments
larger than the available lab are not established by this scope. Simulated power
loss and torn-WAL checks must be labeled separately from actual hardware power
loss. Direct's immediate reply/background-log contract must remain distinct from
the consensus-backed completion contract.

Every update to this record must link the actual passing or failing evidence and
state which version was tested. Code changes do not retroactively change the
version or results of an already frozen physical campaign.
