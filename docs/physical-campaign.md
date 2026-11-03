# Reproducing the isolated six-PC campaign

The [2026-11-03 report](physical-audit-2026-11-03/report.md) records the completed evidence.
The interactive dashboard explains the request paths under **How it works** (`/#flow`), and
links to the physical report. Selecting a walkthrough does not change a cluster's protocol.

Three separate deployments are tested: the Raft node from `main`, and both cloud/Paxos and
directory/direct modes from `direct-bidding`. Metric, random and highest-ID worker selection
are tested within each deployment. Bully and ring remain simulation-only comparison algorithms.

The machines are shared. Use the existing account and SSH arrangements from the lab guide;
check that the allocated session and CPU load are appropriate. Never change the other team's
folders, kill their processes, install packages, upgrade the OS, or store passwords/tokens.

## Layout and ownership

The controller is `cse1@10.7.57.215`. Cloud hosts are `10.7.57.146`, `10.7.57.18`, `10.7.57.72`;
clients are `10.7.57.215`, `10.7.57.225`, `10.7.57.21`. The scripts use the controller's existing
`~/.ssh/rescuemesh_rs` key, with batch authentication and strict host-key verification.

Use a **new** `~/rescuemesh-rs-campaign-*` root for each campaign. The scripts reject the older
shared folders and never erase existing trial data. Port 17401 is the isolated cloud port;
17402–17404 are resource claim listeners on the client PCs. Preflight rejects occupied cloud
ports and records hardware, kernel, NTP and listening sockets on all six PCs.

The 2026-11-03 run uses `~/rescuemesh-rs-campaign-20261103-01/` on all six PCs:

| Location | Contents |
|---|---|
| `direct/`, `raft/` | Pinned sources, release binaries and dependencies built on that PC |
| `deploy-logs/` on controller | Both full Rust test suites on each of the six PCs |
| `evidence/` on controller | Main plan, progress, verified raw client runs and stopped node data |
| `supplement-evidence/` on controller | Focused process-crash, Raft, stress and directory evidence |
| `snapshot-fenced-evidence/` on controller | Three physical forced-snapshot repetitions per Paxos mode |
| `snapshot-evidence/` on controller | Preserved preliminary attempts; one did not install a snapshot |
| `client-data/`, `node-data/` on each PC | Original run data, preserved after collection |
| `campaign.txt`, `supplement.txt` | Detached runner output |

All started server PIDs are recorded with their exact campaign data directory. Cleanup verifies
the command line before signaling that PID. It does not use global `pkill`, the old node PID
files, or port-owner termination. SIGKILL trials target only an owned node, then restart that
node from the same durable data. Other trials use the engine's bounded fault controls.

## Prepare the sources on the controller

From a checkout with both branch histories fetched, choose a fresh root:

```bash
campaign_root="$HOME/rescuemesh-rs-campaign-NEW-UNIQUE-NAME"
test ! -e "$campaign_root" || exit 1
mkdir -p "$campaign_root/direct" "$campaign_root/raft"
git archive 7cb854bbcef06042712eaf8fdcb4e74ab5fdebbd | tar -x -C "$campaign_root/direct"
git archive 09c328a2ab3f842f3c4a012ccea4804a463f6686 | tar -x -C "$campaign_root/raft"
cp tools/physical_campaign.py tools/physical_supplement.py tools/physical_snapshot_probe.py tools/physical_deploy.sh "$campaign_root/"
bash "$campaign_root/physical_deploy.sh" "$campaign_root"
```

The deploy script copies into the new root on the other five PCs, builds both revisions with
`--locked`, and runs both complete Rust suites on every PC. It stops if a build or test fails.
This requires the lab's existing Rust, Python, SSH and rsync installations; it installs nothing.

## Run and observe

```bash
nohup python3 -u "$campaign_root/physical_campaign.py" --root "$campaign_root" --repeats 3 \
  >"$campaign_root/campaign.txt" 2>&1 </dev/null &
tail -f "$campaign_root/campaign.txt"
```

Once `evidence/progress.json` appears, the optional focused campaign can be queued:

```bash
nohup python3 -u "$campaign_root/physical_supplement.py" --root "$campaign_root" \
  >"$campaign_root/supplement.txt" 2>&1 </dev/null &
```

It waits on the primary campaign's exclusive lock and refuses to proceed if that campaign did
not complete. The workloads never overlap. A disconnected terminal does not stop the runners.
The main runner stops at the first failed workload or verification so evidence can be diagnosed.
Repeating the same command skips already recorded trials; it retains failed results. Use a new
root for a fresh attempt rather than deleting evidence or treating a failed trial as passing.

Three repetitions produce 171 main trials / 513 native client runs. Each trial starts fresh,
drives all three client PCs concurrently, then checks convergence, collects raw data and stops
its servers. Conditions are shuffled within each repetition; workload seeds are paired across
policies. The default duration is 6–12 measured seconds plus one second warm-up. Larger repeat
counts are supported, but the saved report's Student-t CI table currently covers 2–10 samples;
other counts are reported without a CI. The three clients in one trial are not independent samples.

The supplement adds 27 three-client trials: actual process crash/restart on each engine,
Raft transfer, separate no-pre-vote/no-check-quorum variants, periodic agreed faults, 1,000 users
per client and 8-worker/effort-30 runs. The two stress configurations have one trial each and
are exploratory rather than repeated performance estimates. Directory query, update convergence
with client-message loss, and silent-copy recovery then run three repetitions through `rm-dirbench`.

After those complete, run the snapshot follow-up:

```bash
nohup python3 -u "$campaign_root/physical_snapshot_probe.py" --root "$campaign_root" \
  >"$campaign_root/snapshot-fenced.txt" 2>&1 </dev/null &
```

It adds six trials / 18 native client runs. It fences peer 3 using the silence control, records
`max_slot_seen` and the applied index while traffic is disabled, then kills the process. Only
when both healthy replicas compact beyond that highest known slot does it restart the peer.
The audit requires a later snapshot-installation event and three-peer convergence. This avoids
using a stale status read before SSH connects to deliver a kill. Six preliminary attempts are
retained separately in the original evidence; one failed the intended snapshot-installation
criterion, despite having no failed request or replica divergence. The fenced trials replace
those preliminary attempts for snapshot coverage. The verified campaign total is 204 trials /
612 native client runs; the six preliminary attempts are additional preserved evidence.

## Verify and retain

Copy the evidence, deployment logs and runner output to an analysis machine with Python and
Matplotlib. Raw data can be large; it stays outside Git under `results/`.

```bash
python3 tools/physical_report.py --evidence results/lab-20261103/evidence \
  --out docs/physical-audit-2026-11-03
```

`--interim` produces an explicitly marked checkpoint without claiming the campaign is finished.
The independent auditor recomputes every client result, checks seeds and policy, verifies the
intended injected conditions in node logs, checks all three state hashes at a common applied
index, and distinguishes snapshot creation from installation. It returns nonzero on any issue.
Charts and CSVs aggregate complete trial totals; requests finishing after the measured window
and plans with unmet resource needs stay explicit.

`rm-audit-log` can audit a **stopped**, retained node's `paxos/` directory (direct build) or
`raft/` directory (matching Raft build). It cannot recheck compacted history or prove that every
retained Raft tail entry was committed. Never run the wrong revision's tool against a log format.

The updated Paxos audit tool accepts `--through APPLIED_INDEX` to replay only a separately recorded
applied prefix. A full audit remains the default. The limit is explicit in its output; later chosen
slots are counted as excluded. It still rejects record corruption, conflicting chosen values anywhere
in the file, a gap within the requested prefix, an unavailable prefix, or a snapshot newer than the
requested boundary. `physical_storage_audit.py --applied-prefix-on-gap` first attempts a full replay;
if a later tail gap prevents that, it additionally audits through the captured three-peer check index
and requires the resulting state hash to match. It retains the original replay refusal and file hashes.
This does not declare an incomplete retained tail safe or recheck compacted history.

This is a finite campaign, not exhaustive proof of every failure schedule. Application-level
message faults do not test switch disconnection, kernel packet reordering or physical power loss.
The full suites additionally cover randomized protocol schedules, conflicting claims, duplicate
commands, torn writes, lost disks, late results and resource expiry. The separate mutation check
confirms that removing each of 99 critical rules causes its corresponding test to fail.

## Directional-fault extension and diagnostic retest

The follow-up is retained separately under `rescuemesh-rs-campaign-20261103-resilience02`
and `rescuemesh-rs-campaign-20261103-inventory03` on all six hosts. It uses main
port 17501, client-owner ports 17502–17504 and loopback proxy ports 17512–17514.
The original 81 trials used the same previously pinned binaries. The 27 direct
retests used source `60e1a26ba763796314a6731cfeb410b213971be7`, after all 239 tests
passed on each PC. Six original diagnostic inventory findings are preserved;
the qualifying matrix substitutes every direct condition with its corrected
retest. No original evidence is overwritten or silently relabeled as passing.

See [resilience verification](physical-audit-2026-11-03/resilience/verification.md)
for the 108 executions, 324 storage audits, exact source/binary identities,
cleanup evidence, two explicit tail replay refusals and their verified applied
prefixes. [The coverage ledger](distributed-system-coverage.md) gives the fault
model, bounded graph enumeration, reproduction commands, and remaining limits.
