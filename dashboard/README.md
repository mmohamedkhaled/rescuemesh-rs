# RescueMesh local simulation dashboard

This website runs the actual Rust three-peer cloud, workload generator, and client middleware. The Python server manages its own local processes and serves HTML/CSS/JavaScript without a frontend build step. The JSON adapter uses existing Rust operations; election, replication, planning, lease, and recovery rules are unchanged.

## Start and stop

Double-click `dashboard/start.cmd`, or run:

```powershell
cd C:\Users\AUC\AppData\Local\rescuemesh-rs-main
python dashboard\launcher.py
```

The launcher builds changed executables, starts **http://127.0.0.1:8765**, and opens the browser. It reuses an already running dashboard. **Start cluster** launches three cloud peers on free loopback ports, avoiding any existing manually started cluster.

**Stop cluster** stops dashboard-owned cloud peers and workloads while retaining results. To stop the website as well, run `dashboard/stop.cmd`. Closing a browser tab leaves the local server running.

Other options:

```powershell
python dashboard\launcher.py --no-browser
python dashboard\launcher.py --port 8766
python dashboard\launcher.py --stop
```

For foreground output, run `python dashboard/server.py`. Logs and results stay in ignored `dashboard/runtime/`. No Python web packages, Node build, or remote account are required. Rust/MSVC tools and Python 3.10+ are prerequisites on Windows.

## Use the workspace

1. **Overview:** inspect each peer (ready, syncing, silent; there is no coordinator), eligibility, chosen/applied slots, costs, queues, and live accepted-plan throughput. Inject slow-worker delay, silence, CPU load, agreed faults, or loss/duplication. **Check replicas** compares full fingerprints after work settles.
2. **Simulated clients:** configure named groups with independent concurrency, think time, request mix, resources, duration, and workload seed. Multiple groups can run together. **Adjust load** cancels the previous run and restarts that group; cancelled runs stay recorded but are excluded from numerical comparisons.
3. **Interactive client:** choose a synthetic client, offer resources, submit category/zone/severity, and inspect the worker, actions, resource versions, and campus route. **Retry same request** preserves its ID and operation. This inspector is cleared when fresh cluster state starts.
4. **Experiments:** choose scenarios, policies, user levels, repetitions, duration/request budget, planner effort, and fault conditions. Each run starts from fresh cloud state. Repetition seeds start at the requested seed and are reused across compared policies. Conditions are shuffled within each repetition to reduce run-order bias. Scheduled faults and slowdowns require timed runs, because a request budget could end before the injection or outlast the condition. Periodic runs must leave time for a fault and recovery. Campaigns lock manual interventions and can be cancelled.
5. **Results:** compare completed runs; inspect latency distributions, worker timelines, queues, fairness, message overhead, failures, recovery, CPU, and conflicts. Download SVG figures, summary CSV, or a ZIP of each native run's raw data and settings.
6. **PDF requirements:** review the mapping to the supplied brief, survey, algorithm slides, and overview. Discovery, P2P, and offline reconciliation are identified as unimplemented Phase 2 engine features.

## Measurement semantics

**How it works** (`/#flow`) is an interactive architecture page. It covers the direct directory path,
the current Paxos cloud path, and the separate historical Raft build. Seven examples trace normal
requests, slow workers, silence, recovery, quorum loss, retries and competing resource claims.
Use Back/Next, Play, numbered steps or keyboard-accessible component inspection; download the selected
message flow as SVG. The page explains task/thread channels separately from the dashboard bridge's
stdin/stdout process IPC. The IPC service (Incident Processing and Coordination) is identified in the diagram separately from process IPC. Selecting a walkthrough does not reconfigure the running cluster.
The live evidence panel polls the actual local engine, independently of the selected explanation.
The **Six-PC report** link opens the retained physical campaign report and condition CSV.

`dashboard/flow_browser_check.py` checks all 21 walkthroughs (152 steps), keyboard use, playback,
SVG export and the mobile layout. With optional Playwright/Chromium installed, run it against the
dashboard; `--live` additionally starts and stops a dashboard-owned local cluster and checks that a
Raft explanation never relabels the observed Paxos engine. `FLOW_BROWSER_EXECUTABLE` selects an
already installed Chromium. Artifacts go to ignored `dashboard/test-artifacts/flow/`.

- Live throughput counts **accepted incident plans**, derived from replicated counters. Completed-run throughput also counts resource offers. These have different denominators.
- Authoritative summaries and CSV files come from `rm-load`. Charts do not invent missing measurements.
- Histograms exclude warm-up, failed requests, and answers outside the native measured-window allowance. Negative-zero start times count as warm-up.
- Confidence intervals use Student-t critical values across independent completed repetitions, not individual requests. A single repetition has no interval. Different campaigns, scenarios, startup settings, effort, weights, and traffic conditions are separated. Exploratory client runs are not pooled into independent campaign statistics.
- Concurrent exploratory groups have their own request logs, throughput and latency. Native node counters (CPU, elections, messages and queues) describe the shared cluster over that group's window; they include overlapping groups. Controlled campaigns run one workload at a time.
- Native node sampling runs every 500 ms. The dashboard additionally polls `AdminReq::Sample` about once a second to avoid serializing full fingerprints. Monitoring has overhead and belongs in the methodology description.
- Windows RSS is unavailable from the engine and is displayed as unavailable. Live CPU is normalized process use relative to the peer's worker pool, rather than a separate machine's CPU counter.
- Consistency results include how many ready replicas were compared at the same applied index; a two-peer check is not presented as a three-peer result.
- Recovery counters come from the native post-drain timing sample. The later replica check may wait for additional catch-up, so a false recovery flag and a later three-peer match can both be correct. The extensive report retains censored recovery outcomes and compares them with saved event logs. An accepted transfer request is also distinct from an observed takeover; bounded transfer attempts can be abandoned.
- CPU burn affects this shared host. Slow-worker delay is useful for isolated local imbalance tests. Loss/duplication is injected at the peer-message layer; packet reordering and physical disk isolation are outside these controls.
- Workloads are synthetic and closed-loop. Three peers on this PC do not establish six-physical-machine validation.
- The native generator records workload seeds, but resource seeding and protocol timers also use time/randomness. Runs are comparable experiments, not bit-for-bit deterministic replays. Preserve settings and logs when interpreting results.

## Checks

```powershell
cargo test --release
python -m unittest discover -s dashboard -p test_server.py -v
node --check dashboard/static/app.js
```

With Playwright and Chromium available in a test environment, start the server and run `python dashboard/browser_check.py`. It drives actual local nodes and leaves small real test runs in the result library. Those runs exercise the application; they do not replace large-scale experiments. Screenshots and exports go to ignored `dashboard/test-artifacts/`.

The HTTP server binds only to localhost. Process-control requests require same-origin JSON. Arguments are validated and passed as executable argument lists without a shell. Shutdown stops only the processes this dashboard created. The application has no cloud publication or connection to other local projects.

## Reproduce the extensive evaluation

`evaluation-plan.json` contains the saved synthetic conditions: randomized policy comparisons,
scale, slow workers, 20-second coordinator silence, periodic agreed faults, loss/duplication,
leadership transfer, pre-vote/durability variants, and ten-minute retention observations. It is
a long sequential campaign on this PC. Start the dashboard and run:

```powershell
python -B dashboard/audit_campaigns.py --plan dashboard/evaluation-plan.json --out dashboard/runtime/my-evaluation
```

The runner uses the dashboard HTTP API and independently recomputes every run with
`tools/verify_run.py`. It stops on failed requests, divergent replicas, numeric disagreement,
or a scheduled condition that was not observed. The server retains every raw result.
The optional installed `psutil` module adds separate OS working-set and host-load samples;
the dashboard itself still requires only Python's standard library.

If verification is interrupted while its recorded campaign continues, repeat the same command
with `--resume-active`. It verifies already completed runs and continues observing that campaign;
it does not restart the native workloads. Configuration mismatches are rejected. Keep the original
audit index when diagnosing an interrupted run.

Run `audit_protocol.py` separately after performance experiments, with no active workloads,
for 30 cold starts, 30 quorum-loss trials, and 30 delayed-old-worker trials. It changes the local cluster:

```powershell
python -B dashboard/audit_protocol.py --out dashboard/runtime/my-protocol-check
```

`rm-audit-log` is a read-only audit tool for a **stopped** node's `raft` directory. It replays
the retained log from its snapshot and checks completion preconditions. It does not recheck
compacted history or prove that every persisted tail entry was committed. Keep those limits
when interpreting its counts.

The evaluation report is available from **Results → Evaluation report** once generated.
Native engine metrics remain distinct from OS measurements and from the local report's
statistical summaries. The report and its figures are standalone artifacts under
`docs/dashboard-audit-2026-10-20/`.

An interim publication includes only completed, verified conditions and labels remaining work.
Use `audit_report.py --interim` for such a checkpoint; it must not be presented as a completed
evaluation. Current source includes the ballot-deadline fix and its deterministic regression;
the broad original measurements retain their original native-binary revision.

The report generator additionally requires matplotlib. After the evidence and protocol audits
are complete, generate its tables and figures with `audit_report.py --evidence EVIDENCE_ROOT --out OUTPUT`.
The evidence root contains subdirectories with the campaign runner's `audit.json` indexes.
With the updated dashboard running, `python -B dashboard/audit_browser_check.py` checks the
actual 30-repeat durability variants, condition-preserving CSV export, chart colors, report
assets and mobile layout, then prints `report.pdf` using optional Playwright/Chromium.
