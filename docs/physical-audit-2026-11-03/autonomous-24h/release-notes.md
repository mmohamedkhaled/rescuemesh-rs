# Physical test evidence — 3 November 2026

The test code and human-readable results are on branch
`physical-testing-flow-20261103`. Start with
[the results index](https://github.com/mmohamedkhaled/rescuemesh-rs/blob/physical-testing-flow-20261103/docs/testing-results.md)
for the earlier completed six-PC, resilience and performance campaigns.

This release preserves the **autonomous 24-hour attempt that stopped early**:

- 30 scheduled executions: **29 passed, one harness error**.
- 2,228,398 native in-window completions, 0 failed requests, 12,305 successful
  late replies, and 3,946 plans with unmet needs.
- All 96 stopped-store retained-history replay audits passed. Final binary
  hashes match the recorded identities on all six PCs; scoped cleanup is clean.
- The failed historical Raft forced-snapshot case looked up `max_slot_seen`,
  which its status response does not expose. Its data is preserved; no passing
  snapshot or final convergence result is invented.
- The planned 24 hours and one-hour soaks **did not complete**. Final controller
  status is aborted after about 41m 38s including cleanup and auditing.

The raw archive contains 1,633 original files (1,864,767,988 bytes), including
all retained scheduled trial requests, logs, stopped WALs, preflight, exact
harnesses and instrumented load sources. Executables, build caches, credentials
and unrelated campaigns are excluded. The six compressed parts total
515,210,004 bytes; each part and original file has a SHA-256 manifest.

Download all assets to an empty directory, then:

```bash
sha256sum -c SHA256SUMS
cat rescuemesh-autonomous24h01-evidence.tar.gz.part??? > rescuemesh-autonomous24h01-evidence.tar.gz
sha256sum rescuemesh-autonomous24h01-evidence.tar.gz
tar -xzf rescuemesh-autonomous24h01-evidence.tar.gz
```

Expected reconstructed archive SHA-256:
`a85876c69ac4853780bca19733c74f0e978a20586aa67be2aa89dbe8fe77a714`.
`raw-files.json` inside the archive records every original file's size and hash.

[Reports and failed-trial evidence](https://github.com/mmohamedkhaled/rescuemesh-rs/tree/physical-testing-flow-20261103/docs/physical-audit-2026-11-03/autonomous-24h)
are available directly in the repository. The run's frozen harness inputs come
from commit `143d993`; this release's target commit also adds the final reports
and publication checks. Original failures and unanalysed cases remain explicit.
