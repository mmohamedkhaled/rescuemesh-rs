# The final code on the six lab PCs (D160)

`scripts/lab-all.sh` with `REMOTE_DIR=rescuemesh-d160` and `--skip mutation-gossip,peer-lab`, 2026-12-03
04:03-05:33. The sources in the driver and on the PCs are those of `f68c10d` (checked by hashing `src`; the
driver is a copy without `.git`, so the logs show no commit). `49de71b`, the final code, differs from it
only in documents, one test with its `cfg(test)` hook, and one mutation entry. The baseline's run of the
same steps is `../lab-61b5c37/`; `peer-lab` was run there only, so the link's numbers in the report are the
baseline's.

| File | What |
|---|---|
| `steps.txt`, `sheet.md` | every step with its result. `sheet` fails on purpose: T6 with 1,000 peers in one process, a known limit (known issue 19) |
| `dissemination/` | T3-T6 as before, and T8: the same 1,000 peers as three processes |
| `resource-offers/` | one peer per client PC: 530 offers sent, 530 received; 230 claims granted of 262 made (30 refused, 2 without a candidate), 191 of them from a peer's offer |
| `campaign/` | `checks.txt`: 50 runs whose numbers the raw data give; 4 findings, all stress runs (5 to 136 of about 440,000 summaries missing at the end) |
| `campaign/failover/before-after.txt` | the 5 s silences, baseline against final |
| `dir-lab/` | directory lab: unit 119 passed, mutation 39 of 39, all six measurements run. Skipped for lack of `sudo`: expiry with loss, tuning, link |
| `conflict/`, `offline/`, `p2pbench.txt` | as in the baseline; all pass |
