# Resilience extension: verification and limits

Completed **108 additional physical trials / 324 native client streams**, with **2,149,948 measured completions and zero failed requests**. This is 81 original trials plus 27 complete direct-mode retests. The original independent audits found 6 incomplete diagnostic inventories; those findings remain visible. This is not a claim that all 108 original/retest audits passed.

The qualifying matrix contains **81 independently checked trials**: 54 original Raft/Paxos cases plus all 27 corrected direct cases. It covers every planned engine/fault/repetition combination, 1,411,823 measured completions, and full three-peer retained outcome inventories in direct mode. Direct retests keep the same seeds, users, planner effort, workers, fault rules and snapshot interval; diagnostics include snapshot-restored outcomes and retention is raised to 300000 ms. The request/agreement/claim protocols are unchanged by the diagnostic correction.

The corrected source's **239 Rust tests passed on every one of the six physical PCs: 1,434 test executions**. This includes 640 bounded directed-graph protocol configurations per suite, concurrent duplicate calls, each cloud minority's read barrier, malformed/fragmented/coalesced TCP sessions, byte-boundary WAL recovery, local clock offsets and explicit owner-restart characterization. These are model/component/integration checks executed on real PCs, distinct from the 108 native distributed load trials. Source commits and binary SHA-256 identities are in source-identities.json and verification.json. Full per-host logs are retained under test-logs/ and their digests are verified.

Chromium checked 21 walkthroughs, 152 outer steps and 108 component stages across three explanations, with editable decisions, keyboard/mobile/reduced-motion handling, playback, SVG export and actual local-engine state. There were no browser errors or walkthrough engine mutations. Other local checks: 15 dashboard tests, 15 harness tests, and four arithmetic tests.

All **324 stopped storage copies** received native retained-history replay audits. Full replay refusals: 2; additionally verified observed applied prefixes: 2; unresolved replay findings: 0. Compacted history and whether every retained Raft tail entry was committed remain outside this audit. The full audit JSON keeps file digests, errors and any bounded-prefix scope separately.

All owned native clients, nodes, frame proxies and controllers were checked stopped on all six hosts; campaign ports were free. The initial overlong-socket setup attempt (`resilience01`) was preserved and ran no engine trial. The original full matrix is `resilience02`; the corrected source and retest are `inventory03`. Previous campaigns and other teams' directories were preserved. No OS/package upgrades, root networking changes or stored credentials were used.

## Original inventory findings (preserved)

- `0001-direct-mixed-soak-v2-r1`
- `0012-direct-rolling-restart-v2-r1`
- `0041-direct-mixed-soak-v3-r2`
- `0052-direct-rolling-restart-v3-r2`
- `0060-direct-mixed-soak-v1-r3`
- `0072-direct-rolling-restart-v1-r3`

The old API exposed only the volatile confirmation cache. After a snapshot/restart, retained state-machine outcomes could still be returned to clients but were missing from this inventory. In the 60 s runs the 60 s retention horizon also intersected the observation boundary. Common cache entries agreed and replicated fingerprints matched; completeness was not established. The new API includes both sources, the CLI and runner reject incomplete inventories, and the longer retention keeps observations within one retained horizon. Every direct condition was repeated, including earlier passing cases.

## Practical limits

This is finite fault coverage. Peer partitions use complete-frame TCP proxies, leaving client/admin/resource-owner links reachable; they are not switch or NIC failures. SIGKILL is not physical power loss. Runs last 22–60 s, with three repetitions per main condition; one-way victim subgroups have one repetition each. No multi-day soak, dynamic membership, Byzantine tolerance, authenticated transport, disk-full failure, physical power cut, or arbitrary clock-drift qualification is claimed.

Resource shortages are visible: 1,781,006 measured plans had unmet needs. 1,196 answers arrived outside their measured windows. Raw CSVs from pinned loads omit request IDs, so they alone cannot prove per-ID history linearizability or at-most-once behavior. Targeted tests and retained direct inventories establish narrower properties. Direct acceptance precedes background durability; successful whole-cluster recovery does not prove that every returned direct plan was durably recorded.

**Open safety boundary:** resource-owner claim tables are volatile. A resource-owner restart changes incarnation but does not fence an old external consumer. The new test characterizes that limitation; cloud-peer crash recovery must not be presented as durable owner leases. See [the coverage ledger](../../distributed-system-coverage.md).

The earlier [204 verified trials](../verification.md) remain a separate dataset. Throughput from different effort, retention, source and policy-changing variants is not pooled.
