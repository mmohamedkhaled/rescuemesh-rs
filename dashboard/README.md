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

1. **Overview:** inspect coordinator/follower roles, eligibility, committed/applied state, costs, queues, and live accepted-plan throughput. Inject slow-worker delay, silence, CPU load, agreed faults, loss/duplication, or leadership transfer. **Check replicas** compares full fingerprints after work settles.
2. **Simulated clients:** configure named groups with independent concurrency, think time, request mix, resources, duration, and workload seed. Multiple groups can run together. **Adjust load** cancels the previous run and restarts that group; cancelled runs stay recorded but are excluded from numerical comparisons.
3. **Interactive client:** choose a synthetic client, offer resources, submit category/zone/severity, and inspect the worker, actions, resource versions, and campus route. **Retry same request** preserves its ID and operation. This inspector is cleared when fresh cluster state starts.
4. **Experiments:** choose scenarios, policies, user levels, repetitions, duration/request budget, planner effort, and fault conditions. Each run starts from fresh cloud state. Repetition seeds are reused across compared policies. Campaigns lock manual interventions and can be cancelled.
5. **Results:** compare completed runs; inspect latency distributions, worker timelines, queues, fairness, message overhead, failures, recovery, CPU, and conflicts. Download SVG figures, summary CSV, or a ZIP of each native run's raw data and settings.
6. **PDF requirements:** review the mapping to the supplied brief, survey, algorithm slides, and overview. Discovery, P2P, and offline reconciliation are identified as unimplemented Phase 2 engine features.

## Measurement semantics

- Live throughput counts **accepted incident plans**, derived from replicated counters. Completed-run throughput also counts resource offers. These have different denominators.
- Authoritative summaries and CSV files come from `rm-load`. Charts do not invent missing measurements.
- Histograms exclude warm-up, failed requests, and answers outside the native measured-window allowance. Negative-zero start times count as warm-up.
- Confidence intervals use Student-t critical values across independent completed repetitions, not individual requests. A single repetition has no interval. Different campaigns, scenarios, startup settings, effort, weights, and traffic conditions are separated. Exploratory client runs are not pooled into independent campaign statistics.
- Native node sampling runs every 500 ms. The dashboard additionally polls `AdminReq::Sample` about once a second to avoid serializing full fingerprints. Monitoring has overhead and belongs in the methodology description.
- Windows RSS is unavailable from the engine and is displayed as unavailable. Live CPU is normalized process use relative to the peer's worker pool, rather than a separate machine's CPU counter.
- Consistency results include how many ready replicas were compared at the same applied index; a two-peer check is not presented as a three-peer result.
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
