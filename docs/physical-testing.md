# Testing on six physical machines

This is the procedure for the demo and for repeating the key experiments on real hardware. It is
also section 9 of the overview PDF (`python tools/overview/build.py`).

The [2026-11-03 six-PC campaign](physical-audit-2026-11-03/report.md) now supplies physical evidence
for Raft, the Paxos cloud path and direct directory bidding. On the shared lab PCs, use the
[isolated campaign procedure](physical-campaign.md), which preserves other teams’ folders and uses
dedicated ports. The generic procedure below uses example addresses and must be configured for its
actual deployment. Larger repeat counts, long soaks and physical power loss are separate work.

Machines 1-3 are the cloud and machines 4-6 the clients. The commands assume Linux with bash on all
six; the last part covers Windows lab machines.

## 1. Before you start

- **Network.** Put all six on one switched LAN and give the cloud machines fixed addresses (below:
  10.0.0.1-3). Open TCP port 7001 on the cloud machines for the other five; on Ubuntu:
  `sudo ufw allow 7001/tcp`.
- **Clocks.** Run chrony or NTP on all six. Timeouts do not depend on clocks agreeing (D44), but
  retention and lifetimes assume they agree to within seconds, and comparing logs across machines
  needs it.
- **Software.**
  - Rust 1.75 or newer on every machine that builds: `curl https://sh.rustup.rs -sSf | sh`.
  - git and rsync.
  - Python 3 with matplotlib on the machine that analyses results.
- **Control machine.** Use client machine 4. It needs password-less SSH to the three cloud machines:
  `ssh-keygen`, then `ssh-copy-id you@10.0.0.1`, and the same for .2 and .3.
- **Isolation.** Anyone who can reach port 7001 can silence a node or change the configuration.
  Keep the lab network closed.

## 2. Deploy and start the cloud (on machine 4)

```bash
git clone https://github.com/mmohamedkhaled/rescuemesh-rs && cd rescuemesh-rs
cargo build --release
# SSH targets of node 1, 2, 3 (in that order), and where the nodes listen
export CLOUD_HOSTS=you@10.0.0.1,you@10.0.0.2,you@10.0.0.3
export NODES=10.0.0.1:7001,10.0.0.2:7001,10.0.0.3:7001
# lets the demo and the experiments start and restart the nodes
export CLUSTER=scripts/ssh-cluster.sh MANAGED=1
export REMOTE_DIR=rescuemesh-rs

scripts/ssh-cluster.sh deploy     # copy the sources to each cloud machine, build there
scripts/ssh-cluster.sh clocks     # offsets should be a few ms
scripts/ssh-cluster.sh start      # rm-node on all three, with --system-cpu
target/release/rm-ctl --nodes $NODES status    # three "ready", one "leader"
target/release/rm-ctl --nodes $NODES check     # CONSISTENT
```

`scripts/ssh-cluster.sh` starts, stops and restarts the nodes over SSH. It has the same commands as
`scripts/cluster.sh` and `scripts/sim6.sh`, so `scripts/demo.sh` and `scripts/experiments.sh` run
unchanged. If the cloud machines have no Rust but run the same Linux as machine 4,
`scripts/ssh-cluster.sh deploy-bin` copies ready-made binaries instead.

## 3. Choose the planner effort for this hardware

The effort setting is how much CPU each plan costs. It was chosen on a laptop. On the lab machines,
pick the value at which the peers are busy, but not saturated, at the intended load. Try a few and
compare the `throughput` and `cpu_cores` columns:

```bash
for e in 300 1000 3000; do
  target/release/rm-load --nodes $NODES run --effort $e --users 32 --duration 20 \
      --label effort$e --out results/real/effort/e$e
done
cut -d, -f1,3,7,11 results/real/effort/runs.csv    # label, effort, throughput, p99
target/release/rm-ctl --nodes $NODES config --effort 1000    # keep the chosen value
```

## 4. The demonstration

```bash
scripts/demo.sh    # restarts the cluster; normal, imbalance, failure, recovery, agreed fault
scripts/ssh-cluster.sh collect results/demo-events    # the nodes' event logs
grep -h -E '"ev":"(silent_start|silent_end|recovered|eligible|became_leader)"' \
    results/demo-events/node*/events.jsonl
```

Step 4 of `demo.sh` looks for event logs on the local disk. On real machines they are on the cloud
machines, so collect them first, as above.

Individual steps, while load is running from any client machine:

```bash
alias ctl="target/release/rm-ctl --nodes $NODES"
target/release/rm-load --nodes $NODES run --users 32 --duration 120 --label live &
ctl slow --node 3 --delay-ms 60 --ms 20000     # imbalance: node 3 slower per plan
ctl burn --node 3 --threads 4 --ms 20000       # imbalance: real CPU load on node 3
ctl silence --node 2 --ms 8000                 # failure: node 2 silent for 8 s
ctl watch                                      # recovery: syncing -> ready, eligible
ctl fault --ms 5000                            # the peers agree on a victim
ctl config --fault-period 30000                # ... every 30 s (0 turns it off)
ctl transfer --to 1                            # planned change of coordinator
ctl chaos --drop 5 --dup 5 --ms 20000          # lossy peer links for 20 s
```

`burn` needs the peer to have cores of its own: separate machines, or the emulated machines, where each node is pinned to four cores (D69). On one host without pinning it loads every peer. `scripts/experiments.sh full cpuload` measures it for all three policies.

## 5. Load from three client machines

Build on machines 5 and 6 as well (`cargo build --release`). Start the same command on all three
client machines at the same time, with different seeds and labels, and add their throughputs:

```bash
# machine 4; on machine 5 use --seed 2 and clientB, on machine 6 --seed 3 and clientC
target/release/rm-load --nodes $NODES run --users 64 --duration 60 --warmup 5 --seed 1 \
    --label clientA --out results/real/three/clientA_r1
```

On the emulated machines, one client machine and three gave the same result (D45), so the
experiments below drive one.

## 6. The experiments

```bash
scripts/experiments.sh quick                   # a few minutes: checks the whole pipeline
RUNS=30 scripts/experiments.sh full imbalance   # then each experiment in turn: imbalance,
RUNS=30 scripts/experiments.sh full failure     #   failure, periodic, prevote, scale,
RUNS=30 scripts/experiments.sh full scale       #   durability (results/full/<name>)
python3 tools/verify_run.py --all results/full  # every number recomputed from raw data
python3 tools/summ.py results/full              # one line per configuration
python3 scripts/plot.py results/full            # figures in results/full/figures
```

Record the environment with the results:

- CPU model and number of cores;
- memory;
- disk type;
- kernel version;
- the clock offsets: `scripts/ssh-cluster.sh clocks > results/full/clocks.txt`.

Compare throughput only between runs with similar `fsync_ms`: log sync time bounds it. On the
emulated machines the full set took about 14 hours.

Also re-check the election timeout (D65): run `failure` once with the default and once with
`--election-min 100 --election-max 200 --heartbeat 33`. Pass these node flags through
`NODE_FLAGS="--system-cpu --election-min 100 --election-max 200 --heartbeat 33"`.

## 7. If the lab machines run Windows

Everything builds and passes its tests on Windows, but the scripts are bash, and a node inside WSL
is not reachable from other machines by default. Run the native programs instead, one node per
cloud machine, in PowerShell:

```powershell
cargo build --release
# allow the port once, in an administrator PowerShell
New-NetFirewallRule -DisplayName rescuemesh -Direction Inbound -Protocol TCP `
    -LocalPort 7001 -Action Allow
# cloud machine 1 (on machines 2 and 3: --id 2 / --id 3, the same --cluster string)
$C = "1=10.0.0.1:7001,2=10.0.0.2:7001,3=10.0.0.3:7001"
target\release\rm-node.exe --id 1 --cluster $C --data data\node1 --system-cpu
# any client machine
$N = "10.0.0.1:7001,10.0.0.2:7001,10.0.0.3:7001"
target\release\rm-ctl.exe --nodes $N status
target\release\rm-load.exe --nodes $N run --users 32 --duration 60 --label run1
```

The demo steps of section 4 then work with `rm-ctl.exe`. The experiment scripts and the analysis
need a Linux shell. WSL is fine on the client side, since it only connects out.

## 8. When something goes wrong

- **"Address already in use".** A node from an earlier run is still alive. Run
  `scripts/ssh-cluster.sh stop`.
- **A node stays "syncing".** It cannot reach the coordinator. Check the firewall and
  `data/nodeN/stderr.log` on that machine.
- **Elections keep happening.** Before suspecting the protocol, look for slow disk syncs
  (`slow_fsync` in the event log) and for packet loss between the machines (D27, D66).
- **The numbers look wrong.** `tools/verify_run.py` recomputes them from the raw data.
  `tools/inspect_runs.py` shows the longest gaps of a run and the requests that were open across
  them.
