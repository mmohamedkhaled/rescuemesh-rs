# Independently paced physical overload sweep

Status: **aborted**. Recorded trial results: **0**. Missing analysis remains explicit through failed full-arrival accounting.

Each fresh cluster receives a 15s/100-rps baseline, 30min at 1k RPC/s or 5min at 10k RPC/s, then 180s/100-rps recovery probes and a 70s drain. RPC targets are >=99.9% eventual successful target arrivals, <=0.1% timeouts, conditional response p99 <=1s and recovery confirmed <=120s. Service target checks are retained per trial. This is finite sustained-load coverage, not multi-day capacity proof.

| Method | Target RPC/s | Rep | Actual RPC starts/s | Completions/s during pulse | Target timeouts | Generator misses | p99 response ms | Recovery confirmed s | Status |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---|

Actual input is application RPC starts, not a server-acceptance count. Middleware multicasts to three peers and retries. Server received-frame counters include retried requests and direct Take/NotTaken messages. Explicit server overload rejection is unobservable; internal rejected-command events are reported separately. Successful-response percentiles exclude failures, whose counts and raw records remain explicit. Recovery requires low-rate probes and sampled server backlog to return to baseline bounds for three consecutive 5s windows; a client timeout alone is not recovery.

Full arrival accounting and pacing qualification are separate from performance success. Raw CSVs, source/binary identities, sample times, missed observations, faults/guard stops, final convergence checks and stopped stores remain on the controller. Only completed conditions qualify their recorded duration; no physical power-loss, Byzantine or general history-linearizability claim is made.
