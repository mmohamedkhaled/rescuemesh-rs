# RescueMesh dashboard evaluation - 20 October 2026


702 completed controlled runs and 9,978,139 measured completed operations. 0 failed requests; 21,632 successful answers outside their measured windows. Every included run was independently recomputed from requests.csv. Replica-check counts: {2: 2, 3: 700}.

## Findings

The two ten-minute observations returned answers without request failures, but 57.2% of incident plans had unmet needs with a fixed resource pool, compared with 1.5% while resources were continually offered. Request success does not mean every resource need was fulfilled. These single-run observations are consistent with resource contention; they are not a replicated causal estimate.

The metric load sweep measured 1 users: 63.5 +/- 3.1 ops/s, p99 100.4 +/- 24.6 ms (n=30); 16 users: 475.8 +/- 24.3 ops/s, p99 218.1 +/- 33.3 ms (n=30); 128 users: 1,204.0 +/- 69.7 ops/s, p99 455.4 +/- 59.6 ms (n=30); 256 users: 1,300.9 +/- 65.4 ops/s, p99 672.4 +/- 96.6 ms (n=30). Each point uses fresh-state timed runs; the lowest load has fewer requests per run.

Across 30 paired seeds, raising concurrency from 128 to 256 changed throughput by 97.0 +/- 89.7 ops/s and p99 by 217.1 +/- 98.0 ms; throughput increased. More concurrent users increase outstanding work; these shared-host observations are not a universal capacity limit.

At 8 healthy-load users, metric throughput was 262.4 +/- 15.1 ops/s and random throughput 307.8 +/- 25.6 ops/s; metric is slower in this comparison. Queue balance and throughput answer different questions, so neither policy should be declared universally best.

At 64 healthy-load users, metric throughput was 1,110.4 +/- 110.4 ops/s and random throughput 1,224.7 +/- 182.9 ops/s; the paired interval overlaps zero. Queue balance and throughput answer different questions, so neither policy should be declared universally best.

After the slow-worker injection, measured all-operation throughput was Metric: 786.6 +/- 47.2 ops/s, slow-peer incident share 1.4 +/- 0.1%; Random: 99.4 +/- 1.5 ops/s, slow-peer incident share 32.2 +/- 0.4%; StaticId: 34.4 +/- 0.2 ops/s, slow-peer incident share 100.0 +/- 0.0%. The healthy lead-in is excluded from these figures; exact control-delivery jitter is not recorded.

Of 30 delivered planned-transfer attempts, 23 were followed by the target becoming coordinator in the saved observation; 7 had no observed target takeover. Unsuccessful attempts were retained rather than repeated until successful.

In 60 coordinator-silence runs, 60 victims completed catch-up within observation; 0 requests failed. The longest observed service gap was 1,448.4 ms. The table reports the run means and uncertainty rather than replacing them with this worst case.

Pre-vote, post-fix-pre-vote-return, across 30 paired seeds: enabled throughput 1,285.3 +/- 51.1 ops/s, disabled 1,237.2 +/- 63.8 ops/s; enabled minus disabled 48.0 +/- 37.6 ops/s. Election attempts per run: enabled 1.13 +/- 0.19, disabled 38.97 +/- 1.83.

Pre-vote, pre-vote-return, across 30 paired seeds: enabled throughput 635.6 +/- 87.4 ops/s, disabled 577.4 +/- 67.3 ops/s; enabled minus disabled 58.2 +/- 90.3 ops/s. Election attempts per run: enabled 1.83 +/- 0.60, disabled 49.27 +/- 11.73.

Log sync, durability, across 30 paired seeds: enabled throughput 726.6 +/- 69.8 ops/s, disabled 1,239.6 +/- 139.8 ops/s; enabled minus disabled -513.0 +/- 125.8 ops/s. The sync-off measurement is a performance comparison; it does not establish power-loss durability.

A deterministic regression confirmed that delayed pre-vote grants could consume the actual candidate's election timeout. The deadline is reset when the real ballot starts. The focused post-fix pre-vote campaign is reported separately from the original diagnostic matrix.

The remaining validation includes six physical machines, real network and disk isolation, and the unimplemented Phase 2 discovery/P2P/offline behaviors. The local experiment results do not complete those requirements.

## Method and scope


The evaluation follows the algorithm slides, page 15, and the term-project measurement list, pages 5-7. Three real Rust peer processes and the native client/load generator run on one Windows Dell Latitude 5420 (four physical cores, eight logical CPUs, approximately 8 GB RAM). The local Python dashboard supervises them. This is one physical host; it does not replace the required six-machine demonstration. All data is synthetic. Discovery, direct P2P and offline reconciliation are still Phase 2 work.

Fresh state is used for every repetition. The primary comparisons use planner effort 30, two planner threads per peer, 1,000 initial resources, a 2-second warm-up, zero think time, and 5% resource-offer traffic unless stated otherwise. Defaults include a 20 ms bid window, 150-300 ms election timeout, 400 ms suspicion timeout, 1-second resource leases and 60-second request retention. Policies and variants are shuffled within each seed block; the same seed is reused across compared conditions. Resource IDs, resource seeding and protocol timing also use randomness, so this is not deterministic replay. The effort-100 calibration and cancelled campaigns are retained but excluded from primary tables.

Each rm-load process simulates users as asynchronous tasks sharing the native default of eight transport connection sets. These are concurrent closed-loop simulated users, not one OS process or physical machine per user. Connection pooling and batching are part of the measured implementation.

The broad original matrix uses the original Rust binaries. The separately labelled post-fix-pre-vote-return campaign uses rebuilt binaries with the candidate deadline correction described below. These revisions are not pooled into one configuration. Binary/source fingerprints and before/after regression output are retained with the local evidence. Fresh focused repetitions test the affected condition.

The original binaries precede upstream commit 084b62f. The rebuilt source also includes that commit's node assembly and periodic coordinator-gap measurement changes. Before/after performance is descriptive and cannot isolate the deadline change from source revision and host-time effects; the deterministic regression isolates the deadline defect.

Native executable SHA-256 fingerprints: original rm-node cdd8ed24b58660e362485b78fce3b85db555c08bd6e4e403b8a6250bc8356c9a; rebuilt rm-node d75ce97ddb5ec018e60943dc9568c695a59dd3a8fc1023a760fe2f0a9dca8294. The changed engine source timestamps were refreshed before rebuilding to avoid stale Cargo artifacts after source copies. Full executable and source fingerprints remain in the local evidence index.

Intervals are nominal 95% Student-t confidence intervals across completed fresh-state repetitions. A mean p99 is the mean of the per-run p99 values, not a percentile pooled over all requests. Closed-loop throughput multiplied by mean response time should approximately equal concurrency when think time is zero. End-of-run fsync_ms is a smoothed terminal sample, not the average of every disk write. Slow-fsync counts and event logs are used to interpret disk stalls. Native Windows RSS is unavailable; any external OS working-set samples are identified separately. Other desktop applications were left running.

## Completed campaign coverage


| Campaign | Runs | Request count / duration | Requested repetitions | Effort | Coverage |
|---|---|---|---|---|---|
| balanced-8-64-effort30 | 180 | 10,000 / 15 s | 30 | 30 | Completed |
| slow-worker-60ms | 90 | 0 / 16 s | 30 | 30 | Completed |
| coordinator-silence-20s | 60 | 0 / 30 s | 30 | 30 | Completed |
| peer-loss-dup-10pct | 30 | 10,000 / 20 s | 30 | 30 | Completed |
| planned-transfer | 12 | 0 / 12 s | 30 | 30 | Verified completed subset; continued separately |
| planned-transfer-continuation | 18 | 0 / 12 s | 18 | 30 | Completed |
| pre-vote-return | 30 | 0 / 15 s | 30 | 30 | Verified completed subset; continued separately |
| pre-vote-return-continuation | 30 | 0 / 15 s | 15 | 30 | Completed |
| durability | 60 | 10,000 / 20 s | 30 | 30 | Completed |
| periodic-agreed-faults | 10 | 0 / 40 s | 10 | 30 | Completed |
| scale-low-high | 120 | 0 / 20 s | 30 | 30 | Completed |
| growth-no-new-resources | 1 | 0 / 600 s | 1 | 30 | Completed |
| growth-with-resource-offers | 1 | 0 / 600 s | 1 | 30 | Completed |
| post-fix-pre-vote-return | 60 | 0 / 15 s | 30 | 30 | Completed |

Completed main conditions use thirty repetitions to meet the slide repetition target; any partial conditions are labelled above. Fixed request-count comparisons use 10,000 measured requests per run. Scheduled conditions use timed runs to guarantee that injections occur; the number of requests is lower for slow or low-concurrency conditions and is retained in the raw tables. Ten periodic-fault runs and single long-retention runs are mechanism checks with less statistical power.

## Throughput, latency and worker distribution


| Campaign | Policy / variant | Users | n | Ops/s +/- CI | Mean ms +/- CI | p50 ms +/- CI | p95 ms +/- CI | p99 ms +/- CI | Worker 3 share | Jain fairness |
|---|---|---|---|---|---|---|---|---|---|---|
| balanced-8-64-effort30 | Metric | 8 | 30 | 262.4 +/- 15.1 | 31.1 +/- 1.8 | 20.6 +/- 0.6 | 54.0 +/- 6.2 | 237.8 +/- 37.4 | 33.1% | 0.985 |
| balanced-8-64-effort30 | Metric | 64 | 30 | 1,110.4 +/- 110.4 | 60.4 +/- 5.4 | 45.7 +/- 2.9 | 146.5 +/- 23.0 | 359.9 +/- 83.0 | 33.8% | 0.994 |
| balanced-8-64-effort30 | Random | 8 | 30 | 307.8 +/- 25.6 | 27.2 +/- 2.2 | 19.2 +/- 0.6 | 46.5 +/- 8.3 | 247.3 +/- 48.9 | 33.2% | 1.000 |
| balanced-8-64-effort30 | Random | 64 | 30 | 1,224.7 +/- 182.9 | 58.3 +/- 7.5 | 38.9 +/- 4.7 | 167.4 +/- 29.0 | 346.7 +/- 71.1 | 33.3% | 1.000 |
| balanced-8-64-effort30 | StaticId | 8 | 30 | 315.4 +/- 21.0 | 26.1 +/- 1.8 | 19.1 +/- 0.6 | 45.0 +/- 11.7 | 220.4 +/- 43.4 | 100.0% | 0.333 |
| balanced-8-64-effort30 | StaticId | 64 | 30 | 882.5 +/- 111.0 | 78.9 +/- 9.0 | 56.6 +/- 5.5 | 209.0 +/- 39.4 | 423.1 +/- 87.5 | 100.0% | 0.333 |
| coordinator-silence-20s | Metric | 8 | 30 | 325.9 +/- 13.5 | 24.8 +/- 1.0 | 17.9 +/- 0.2 | 42.9 +/- 1.1 | 181.7 +/- 29.8 | 26.5% | 0.776 |
| coordinator-silence-20s | Metric | 64 | 30 | 1,450.8 +/- 80.0 | 44.9 +/- 2.5 | 31.4 +/- 1.4 | 114.4 +/- 16.0 | 259.4 +/- 33.2 | 29.4% | 0.782 |
| durability | Metric / sync off | 32 | 30 | 1,239.6 +/- 139.8 | 27.8 +/- 3.0 | 21.5 +/- 2.6 | 68.3 +/- 8.1 | 106.8 +/- 15.9 | 34.2% | 0.978 |
| durability | Metric / sync on | 32 | 30 | 726.6 +/- 69.8 | 46.6 +/- 4.9 | 32.2 +/- 1.6 | 135.1 +/- 34.2 | 337.2 +/- 86.3 | 33.8% | 0.998 |
| growth-no-new-resources | Metric | 32 | 1 | 844.0 (n=1) | 37.9 (n=1) | 27.9 (n=1) | 72.8 (n=1) | 264.5 (n=1) | 31.7% | 0.999 |
| growth-with-resource-offers | Metric | 32 | 1 | 824.3 (n=1) | 38.8 (n=1) | 29.6 (n=1) | 68.8 (n=1) | 275.7 (n=1) | 33.0% | 1.000 |
| peer-loss-dup-10pct | Metric | 32 | 30 | 356.3 +/- 25.7 | 92.1 +/- 7.1 | 39.4 +/- 1.9 | 328.4 +/- 24.8 | 633.0 +/- 78.9 | 34.3% | 0.915 |
| periodic-agreed-faults | Metric | 32 | 10 | 874.8 +/- 127.1 | 37.7 +/- 5.0 | 24.3 +/- 3.1 | 92.3 +/- 34.1 | 282.8 +/- 80.9 | 28.5% | 0.916 |
| planned-transfer | Metric | 32 | 30 | 481.8 +/- 54.1 | 71.0 +/- 8.3 | 41.2 +/- 2.9 | 234.5 +/- 45.6 | 609.5 +/- 131.6 | 34.0% | 0.997 |
| post-fix-pre-vote-return | Metric / pre-vote off | 32 | 30 | 1,237.2 +/- 63.8 | 26.5 +/- 2.2 | 17.0 +/- 0.7 | 56.4 +/- 14.8 | 131.7 +/- 34.6 | 33.7% | 0.838 |
| post-fix-pre-vote-return | Metric / pre-vote on | 32 | 30 | 1,285.3 +/- 51.1 | 25.0 +/- 1.1 | 16.9 +/- 0.6 | 51.2 +/- 2.6 | 126.1 +/- 30.8 | 31.1% | 0.827 |
| pre-vote-return | Metric / pre-vote off | 32 | 30 | 577.4 +/- 67.3 | 61.0 +/- 8.9 | 33.5 +/- 2.7 | 202.4 +/- 46.8 | 565.9 +/- 140.7 | 32.8% | 0.829 |
| pre-vote-return | Metric / pre-vote on | 32 | 30 | 635.6 +/- 87.4 | 57.5 +/- 8.8 | 32.4 +/- 2.7 | 176.7 +/- 46.6 | 483.7 +/- 111.6 | 33.8% | 0.833 |
| scale-low-high | Metric | 1 | 30 | 63.5 +/- 3.1 | 16.0 +/- 0.9 | 11.4 +/- 0.1 | 41.7 +/- 4.8 | 100.4 +/- 24.6 | 33.2% | 0.998 |
| scale-low-high | Metric | 16 | 30 | 475.8 +/- 24.3 | 34.2 +/- 1.9 | 23.8 +/- 0.3 | 82.1 +/- 21.5 | 218.1 +/- 33.3 | 34.3% | 0.994 |
| scale-low-high | Metric | 128 | 30 | 1,204.0 +/- 69.7 | 108.0 +/- 6.9 | 77.0 +/- 3.2 | 291.1 +/- 29.1 | 455.4 +/- 59.6 | 33.8% | 0.999 |
| scale-low-high | Metric | 256 | 30 | 1,300.9 +/- 65.4 | 199.3 +/- 14.3 | 150.3 +/- 8.8 | 457.8 +/- 52.5 | 672.4 +/- 96.6 | 33.7% | 0.999 |
| slow-worker-60ms | Metric | 32 | 30 | 803.6 +/- 50.2 | 40.7 +/- 2.9 | 27.8 +/- 1.1 | 112.5 +/- 28.0 | 300.0 +/- 50.9 | 7.8% | 0.773 |
| slow-worker-60ms | Random | 32 | 30 | 295.6 +/- 24.6 | 111.9 +/- 12.8 | 19.9 +/- 0.9 | 945.6 +/- 19.7 | 1,048.1 +/- 25.5 | 33.0% | 0.999 |
| slow-worker-60ms | StaticId | 32 | 30 | 246.5 +/- 33.6 | 161.4 +/- 46.0 | 58.2 +/- 60.0 | 998.3 +/- 3.1 | 1,044.4 +/- 19.2 | 100.0% | 0.333 |

Fairness is descriptive. Avoiding an intentionally slow peer should reduce its share; equal shares are not the objective under imbalance. Static ID deliberately concentrates work on the highest eligible ID.

## Incident-plan fulfillment


| Campaign | Policy | Users | Variant | n | Fully provisioned incident plans/s +/- CI | Incident plans with unmet needs +/- CI |
|---|---|---|---|---|---|---|
| balanced-8-64-effort30 | Metric | 8 |  | 30 | 249.0 +/- 14.3 | 0.0 +/- 0.0% |
| balanced-8-64-effort30 | Metric | 64 |  | 30 | 539.4 +/- 26.2 | 46.9 +/- 3.4% |
| balanced-8-64-effort30 | Random | 8 |  | 30 | 290.9 +/- 23.6 | 0.4 +/- 0.2% |
| balanced-8-64-effort30 | Random | 64 |  | 30 | 551.6 +/- 33.1 | 47.9 +/- 5.6% |
| balanced-8-64-effort30 | StaticId | 8 |  | 30 | 297.7 +/- 19.4 | 0.5 +/- 0.3% |
| balanced-8-64-effort30 | StaticId | 64 |  | 30 | 477.9 +/- 28.7 | 39.6 +/- 4.5% |
| coordinator-silence-20s | Metric | 8 |  | 30 | 308.7 +/- 12.9 | 0.3 +/- 0.1% |
| coordinator-silence-20s | Metric | 64 |  | 30 | 849.7 +/- 45.1 | 38.2 +/- 1.5% |
| durability | Metric | 32 | sync off | 30 | 603.3 +/- 15.1 | 45.1 +/- 4.9% |
| durability | Metric | 32 | sync on | 30 | 450.3 +/- 32.6 | 33.4 +/- 2.6% |
| growth-no-new-resources | Metric | 32 |  | 1 | 361.0 (n=1) | 57.2 (n=1)% |
| growth-with-resource-offers | Metric | 32 |  | 1 | 771.3 (n=1) | 1.5 (n=1)% |
| peer-loss-dup-10pct | Metric | 32 |  | 30 | 331.4 +/- 23.2 | 1.9 +/- 0.4% |
| periodic-agreed-faults | Metric | 32 |  | 10 | 637.5 +/- 92.2 | 23.1 +/- 3.9% |
| planned-transfer | Metric | 32 |  | 30 | 339.7 +/- 37.0 | 24.9 +/- 3.7% |
| post-fix-pre-vote-return | Metric | 32 | pre-vote off | 30 | 615.2 +/- 32.5 | 47.6 +/- 0.9% |
| post-fix-pre-vote-return | Metric | 32 | pre-vote on | 30 | 638.4 +/- 28.5 | 47.8 +/- 1.0% |
| pre-vote-return | Metric | 32 | pre-vote off | 30 | 371.5 +/- 38.1 | 30.8 +/- 3.1% |
| pre-vote-return | Metric | 32 | pre-vote on | 30 | 401.5 +/- 48.6 | 32.2 +/- 3.0% |
| scale-low-high | Metric | 1 |  | 30 | 60.3 +/- 2.9 | 0.0 +/- 0.0% |
| scale-low-high | Metric | 16 |  | 30 | 422.7 +/- 22.0 | 6.5 +/- 0.5% |
| scale-low-high | Metric | 128 |  | 30 | 714.5 +/- 52.6 | 37.8 +/- 1.9% |
| scale-low-high | Metric | 256 |  | 30 | 769.2 +/- 38.8 | 37.6 +/- 1.4% |
| slow-worker-60ms | Metric | 32 |  | 30 | 508.2 +/- 32.4 | 33.3 +/- 1.3% |
| slow-worker-60ms | Random | 32 |  | 30 | 160.1 +/- 8.4 | 41.4 +/- 3.0% |
| slow-worker-60ms | StaticId | 32 |  | 30 | 108.9 +/- 9.6 | 48.5 +/- 6.2% |

A completed request may return a valid escalation with unmet resource needs. It is not necessarily a fully provisioned response. Requests are not failed merely because the requested resources do not exist or are leased. The pool starts at the recorded resource count; 5% offer traffic adds resources during the run. In a closed-loop workload both incident and resource-offer arrival rates change with achieved throughput, so these results do not isolate a fixed external offered-load arrival process.

## Paired policy comparisons


| Campaign | Users | Comparison | Paired runs | Throughput difference +/- CI | Relative difference +/- CI |
|---|---|---|---|---|---|
| balanced-8-64-effort30 | 8 | Metric - Random | 30 | -45.4 +/- 23.2 | -11.8 +/- 7.0% |
| balanced-8-64-effort30 | 8 | Metric - StaticId | 30 | -53.0 +/- 22.5 | -14.7 +/- 7.0% |
| balanced-8-64-effort30 | 64 | Metric - Random | 30 | -114.3 +/- 187.1 | 0.1 +/- 12.9% |
| balanced-8-64-effort30 | 64 | Metric - StaticId | 30 | 227.9 +/- 131.1 | 35.4 +/- 16.7% |
| slow-worker-60ms | 32 | Metric - Random | 30 | 508.0 +/- 50.7 | 187.8 +/- 33.1% |
| slow-worker-60ms | 32 | Metric - StaticId | 30 | 557.1 +/- 65.1 | 326.1 +/- 126.9% |

A difference interval spanning zero does not establish an advantage. These are within-host workload comparisons; background activity, common disk and run-to-run time correlation limit generalization.

## Slow-worker response after the scheduled injection


| Policy | Users | n | Pre-injection ops/s +/- CI | Post-injection ops/s +/- CI | Post-injection p99 ms +/- CI | Slow worker share after injection +/- CI |
|---|---|---|---|---|---|---|
| Metric | 32 | 30 | 877.4 +/- 114.3 | 786.6 +/- 47.2 | 317.7 +/- 51.8 | 1.4 +/- 0.1% |
| Random | 32 | 30 | 1,146.6 +/- 130.8 | 99.4 +/- 1.5 | 1,489.7 +/- 109.6 | 32.2 +/- 0.4% |
| StaticId | 32 | 30 | 1,165.9 +/- 178.7 | 34.4 +/- 0.2 | 1,453.9 +/- 131.5 | 100.0 +/- 0.0% |

Whole-run measurements above include the initial healthy period. This separate analysis splits completion times at the nominal --slow-at boundary in the saved native command. The event log confirms the slowdown was applied, but the generator does not save its exact applied time, so this boundary includes any admin-delivery jitter. It should not be interpreted as a sub-millisecond measurement of control response.

A capacity sanity check for this configuration: 2 planner threads with 60 ms added per plan can complete at most about 33.3 incident plans/second on that peer, before other overhead. Static routing should approach that ceiling; random routing still sends roughly one-third of incidents there. Metric routing should reduce its share. Resource offers bypass the planner, so all-operation throughput is a little higher than the incident-only ceiling. This explains the expected direction; the tables show whether the measured outcomes agree.

## Planned transfer attempts, including unsuccessful handovers


| Delivered attempts | Target later elected in saved observation | No target takeover observed | All-attempt longest gap ms +/- CI | Request failures |
|---|---|---|---|---|
| 30 | 23 | 7 | 712.6 +/- 280.7 | 0 |

The transfer admin acknowledgment means the attempt was accepted, not that the target became coordinator. Raft abandons the attempt after one election timeout if the target has not taken over. Unsuccessful attempts remain in throughput and gap measurements. Target-election event delay among observed takeovers: 356.7 +/- 322.0 ms. A later target election is an event-log observation; it is not independent proof that no unrelated election contributed. This transfer study uses 32 users, whereas the 20-second outage study uses 8 and 64; their gap averages are not a matched causal comparison. Shared-host disk and scheduling stalls can also dominate the intended handover advantage.

## Failure, recovery and convergence


| Campaign | Users | Variant | n | Longest gap ms +/- CI | p99 before | p99 during | p99 after | Recovery in timing sample | Observed catch-up ms +/- CI | First affected reassignment answer ms +/- CI |
|---|---|---|---|---|---|---|---|---|---|---|
| coordinator-silence-20s | 8 |  | 30 | 315.9 +/- 64.1 | 164.5 +/- 59.2 | 169.3 +/- 31.4 | 147.1 +/- 43.6 | 30 | 507.6 +/- 201.7 | 779.1 +/- 106.9 |
| coordinator-silence-20s | 64 |  | 30 | 461.8 +/- 107.9 | 264.4 +/- 81.2 | 231.8 +/- 24.0 | 273.6 +/- 75.5 | 30 | 1,708.9 +/- 289.9 | 791.9 +/- 77.6 |
| post-fix-pre-vote-return | 32 | pre-vote off | 30 | 557.7 +/- 170.7 | 134.7 +/- 55.4 | 121.3 +/- 29.0 | 137.6 +/- 63.5 | 30 | 788.5 +/- 193.1 | 760.4 +/- 66.5 |
| post-fix-pre-vote-return | 32 | pre-vote on | 30 | 257.1 +/- 23.2 | 99.0 +/- 36.5 | 105.8 +/- 27.6 | 119.3 +/- 33.2 | 30 | 1,128.5 +/- 321.5 | 707.5 +/- 31.4 |
| pre-vote-return | 32 | pre-vote off | 30 | 962.1 +/- 273.9 | 371.2 +/- 128.2 | 697.0 +/- 214.4 | 592.2 +/- 241.0 | 27 | 1,495.6 +/- 439.0 | 1,091.9 +/- 252.7 |
| pre-vote-return | 32 | pre-vote on | 30 | 752.2 +/- 385.7 | 370.2 +/- 138.7 | 741.8 +/- 399.4 | 395.9 +/- 112.5 | 29 | 1,296.8 +/- 307.1 | 1,091.3 +/- 387.2 |

Longest service gap is measured from fault onset through the end of the measured window. Catch-up begins when silence ends. coordinator_gap_ms excludes part of failure detection and must not be called total failover time. Fault-phase requests overlap the fault interval; a request started just before the fault and answered during it belongs to the during phase. A missing first-reassigned answer means no qualifying in-flight request was observed, not a zero-millisecond recovery. The native recovery flag is read from its post-drain timing sample; the later replica check can wait for additional catch-up. Recovery-time intervals in this table condition on recovery being observed in that sample. A false flag is censored, not proof the peer never recovered; the event-log audit below also retains later recoveries.

## Periodic agreed faults from node event logs


| Campaign | Runs | Observed silences | Silence duration range ms | Completed catch-ups | Mean catch-up ms | Maximum catch-up ms | Eligibility-before-catch-up observations | Longest whole-run gap ms +/- CI |
|---|---|---|---|---|---|---|---|---|
| periodic-agreed-faults | 10 | 28 | 1,895 - 19,742 | 26 | 812.8 | 2,601 | 0 | 515.2 +/- 234.2 |

A fault still in progress at the observation boundary has no completed catch-up yet. It is kept in the silence count and in the replica-comparison count. Event order is checked on the returning peer. Recovery observations within the same run are dependent, so the event-level mean is descriptive and has no independent-run confidence interval.

## Safety checks, resource contention and network overhead


| Campaign | Policy | Users | Variant | Failures | Rejected version conflicts | Stale completions rejected | Unmet plans | Reassigned answers | Elections/run +/- CI | Bid age ms +/- CI | Queue spread +/- CI | Slow fsyncs >=100ms | Bid+vote+append bytes/op +/- CI |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| balanced-8-64-effort30 | Metric | 8 |  | 0 | 11549 | 0 | 119 / 284,871 (0.0%) | 0 | 0.00 +/- 0.00 | 16.9 +/- 0.8 | 0.68 +/- 0.04 | 1749 | 1,679.7 +/- 7.9 |
| balanced-8-64-effort30 | Metric | 64 |  | 0 | 185280 | 0 | 133,810 / 285,019 (46.9%) | 0 | 0.10 +/- 0.20 | 29.8 +/- 2.4 | 5.32 +/- 0.41 | 508 | 1,766.6 +/- 30.4 |
| balanced-8-64-effort30 | Random | 8 |  | 0 | 23684 | 0 | 1,130 / 284,928 (0.4%) | 0 | 0.07 +/- 0.14 | not applicable | 0.82 +/- 0.07 | 2180 | 1,198.7 +/- 8.7 |
| balanced-8-64-effort30 | Random | 64 |  | 0 | 175573 | 0 | 136,490 / 285,130 (47.9%) | 0 | 0.00 +/- 0.00 | not applicable | 15.27 +/- 2.43 | 424 | 1,287.9 +/- 43.7 |
| balanced-8-64-effort30 | StaticId | 8 |  | 0 | 10675 | 0 | 1,558 / 284,877 (0.5%) | 0 | 0.00 +/- 0.00 | not applicable | 0.97 +/- 0.10 | 1805 | 1,156.2 +/- 12.2 |
| balanced-8-64-effort30 | StaticId | 64 |  | 0 | 42090 | 0 | 112,897 / 284,995 (39.6%) | 0 | 0.00 +/- 0.00 | not applicable | 35.43 +/- 3.92 | 801 | 1,084.1 +/- 28.9 |
| coordinator-silence-20s | Metric | 8 |  | 0 | 20443 | 0 | 857 / 278,735 (0.3%) | 31 | 1.20 +/- 0.23 | 12.5 +/- 0.5 | 0.91 +/- 0.07 | 212 | 1,470.7 +/- 96.9 |
| coordinator-silence-20s | Metric | 64 |  | 0 | 601048 | 0 | 475,679 / 1,240,484 (38.3%) | 446 | 1.37 +/- 0.29 | 23.7 +/- 1.2 | 13.37 +/- 0.89 | 369 | 1,125.7 +/- 24.2 |
| durability | Metric | 32 | sync off | 0 | 108820 | 0 | 128,536 / 284,840 (45.1%) | 0 | 0.03 +/- 0.07 | 17.6 +/- 1.6 | 3.73 +/- 0.23 | 15 | 1,935.6 +/- 41.8 |
| durability | Metric | 32 | sync on | 0 | 164646 | 0 | 95,208 / 284,794 (33.4%) | 0 | 0.00 +/- 0.00 | 21.5 +/- 1.8 | 2.43 +/- 0.20 | 1178 | 1,785.3 +/- 24.8 |
| growth-no-new-resources | Metric | 32 |  | 0 | 274398 | 0 | 289,784 / 506,395 (57.2%) | 0 | 0.00 (n=1) | 18.0 (n=1) | 2.38 (n=1) | 145 | 1,788.9 (n=1) |
| growth-with-resource-offers | Metric | 32 |  | 0 | 34327 | 0 | 6,995 / 469,774 (1.5%) | 0 | 0.00 (n=1) | 21.8 (n=1) | 3.14 (n=1) | 717 | 1,412.7 (n=1) |
| peer-loss-dup-10pct | Metric | 32 |  | 0 | 63147 | 0 | 5,557 / 284,973 (2.0%) | 0 | 0.00 +/- 0.00 | 44.9 +/- 2.2 | 1.88 +/- 0.19 | 1689 | 2,308.5 +/- 30.6 |
| periodic-agreed-faults | Metric | 32 |  | 0 | 145306 | 0 | 77,429 / 332,449 (23.3%) | 188 | 0.90 +/- 0.86 | 18.2 +/- 2.4 | 3.96 +/- 0.58 | 463 | 1,690.9 +/- 702.5 |
| planned-transfer | Metric | 32 |  | 0 | 90577 | 1 | 42,520 / 164,875 (25.8%) | 2 | 2.60 +/- 1.20 | 30.0 +/- 3.0 | 2.51 +/- 0.39 | 1241 | 1,833.1 +/- 27.9 |
| post-fix-pre-vote-return | Metric | 32 | pre-vote off | 0 | 250683 | 0 | 252,241 / 529,120 (47.7%) | 150 | 38.97 +/- 1.83 | 12.7 +/- 1.1 | 4.17 +/- 0.25 | 40 | 1,381.4 +/- 113.2 |
| post-fix-pre-vote-return | Metric | 32 | pre-vote on | 0 | 284039 | 0 | 262,428 / 549,751 (47.7%) | 177 | 1.13 +/- 0.19 | 12.2 +/- 0.6 | 4.53 +/- 0.31 | 34 | 1,320.5 +/- 38.7 |
| pre-vote-return | Metric | 32 | pre-vote off | 0 | 112786 | 0 | 79,889 / 247,095 (32.3%) | 164 | 49.27 +/- 11.73 | 25.7 +/- 3.1 | 3.51 +/- 0.38 | 1108 | 6,906.4 +/- 3,781.0 |
| pre-vote-return | Metric | 32 | pre-vote on | 0 | 132736 | 0 | 91,174 / 271,911 (33.5%) | 170 | 1.83 +/- 0.60 | 24.4 +/- 3.1 | 3.97 +/- 0.59 | 1054 | 5,387.4 +/- 2,946.8 |
| scale-low-high | Metric | 1 |  | 0 | 0 | 0 | 0 / 36,216 (0.0%) | 0 | 0.00 +/- 0.00 | 8.6 +/- 0.5 | 0.04 +/- 0.01 | 124 | 2,192.4 +/- 5.8 |
| scale-low-high | Metric | 16 |  | 0 | 106392 | 0 | 17,569 / 271,259 (6.5%) | 0 | 0.00 +/- 0.00 | 16.7 +/- 0.9 | 1.51 +/- 0.09 | 274 | 1,799.4 +/- 11.6 |
| scale-low-high | Metric | 128 |  | 0 | 522794 | 0 | 257,715 / 686,507 (37.5%) | 0 | 0.00 +/- 0.00 | 56.1 +/- 2.9 | 22.65 +/- 1.69 | 441 | 1,831.3 +/- 22.2 |
| scale-low-high | Metric | 256 |  | 0 | 604736 | 0 | 280,001 / 741,647 (37.8%) | 0 | 0.00 +/- 0.00 | 106.3 +/- 4.5 | 19.22 +/- 0.92 | 394 | 1,673.5 +/- 25.6 |
| slow-worker-60ms | Metric | 32 |  | 0 | 175877 | 0 | 122,408 / 366,428 (33.4%) | 0 | 0.00 +/- 0.00 | 20.5 +/- 1.5 | 3.13 +/- 0.17 | 346 | 1,701.6 +/- 19.6 |
| slow-worker-60ms | Random | 32 |  | 0 | 50242 | 0 | 57,937 / 134,808 (43.0%) | 0 | 0.00 +/- 0.00 | not applicable | 23.14 +/- 0.80 | 272 | 1,278.6 +/- 16.5 |
| slow-worker-60ms | StaticId | 32 |  | 0 | 11893 | 0 | 60,127 / 112,444 (53.5%) | 0 | 0.00 +/- 0.00 | not applicable | 26.25 +/- 0.48 | 146 | 1,107.0 +/- 45.7 |

conflicts counts rejected resource-version races. It is not a count of accepted double reservations. A plan may legitimately escalate unmet needs because resources are leased or retries exhaust their budget. Duplicate replies are expected from multicast first-response-wins clients. These should not be confused with duplicate accepted completion. The byte column covers encoded bid, vote and append messages, not total client traffic or TCP/IP overhead. Baseline policies do not make bids, so their bid age is not applicable. The raw request logs do not contain resource IDs; they cannot alone prove reservation safety.

| Network campaign | Users | n | Dropped peer messages/run +/- CI | Duplicated peer messages/run +/- CI | Election attempts in measurement | Failed requests |
|---|---|---|---|---|---|---|
| peer-loss-dup-10pct | 32 | 30 | 17,237.6 +/- 145.3 | 15,689.4 +/- 126.6 | 0 | 0 |

The configured loss and duplication probabilities act on peer messages inside the transport. This is not a measurement of raw packet loss on a real network. The explicit counters verify that the requested fault injection was active; duplicate replies at clients have a different cause and counter.

## Node CPU and storage observations


| Campaign | Policy | Users | Variant | Total node CPU core-equivalents +/- CI | Terminal smoothed log-sync sample ms +/- CI | Slow syncs per measured second +/- CI |
|---|---|---|---|---|---|---|
| balanced-8-64-effort30 | Metric | 8 |  | 1.47 +/- 0.11 | 4.132 +/- 0.429 | 1.39 +/- 0.36 |
| balanced-8-64-effort30 | Metric | 64 |  | 4.23 +/- 0.31 | 3.998 +/- 0.218 | 1.54 +/- 0.62 |
| balanced-8-64-effort30 | Random | 8 |  | 1.46 +/- 0.12 | 4.015 +/- 0.240 | 1.89 +/- 0.50 |
| balanced-8-64-effort30 | Random | 64 |  | 4.12 +/- 0.35 | 7.730 +/- 5.913 | 1.31 +/- 0.67 |
| balanced-8-64-effort30 | StaticId | 8 |  | 1.43 +/- 0.10 | 3.920 +/- 0.193 | 1.70 +/- 0.42 |
| balanced-8-64-effort30 | StaticId | 64 |  | 2.64 +/- 0.26 | 12.040 +/- 11.264 | 1.85 +/- 0.68 |
| coordinator-silence-20s | Metric | 8 |  | 1.80 +/- 0.09 | 15.456 +/- 9.864 | 0.24 +/- 0.11 |
| coordinator-silence-20s | Metric | 64 |  | 4.40 +/- 0.22 | 18.901 +/- 12.703 | 0.41 +/- 0.17 |
| durability | Metric | 32 | sync off | 5.06 +/- 0.37 | 0.041 +/- 0.012 | 0.05 +/- 0.05 |
| durability | Metric | 32 | sync on | 2.79 +/- 0.24 | 15.353 +/- 13.912 | 2.23 +/- 0.73 |
| growth-no-new-resources | Metric | 32 |  | 4.07 (n=1) | 41.889 (n=1) | 0.24 (n=1) |
| growth-with-resource-offers | Metric | 32 |  | 3.88 (n=1) | 3.743 (n=1) | 1.19 (n=1) |
| peer-loss-dup-10pct | Metric | 32 |  | 1.43 +/- 0.10 | 8.318 +/- 6.135 | 1.68 +/- 0.52 |
| periodic-agreed-faults | Metric | 32 |  | 2.81 +/- 0.32 | 18.540 +/- 20.917 | 1.16 +/- 0.53 |
| planned-transfer | Metric | 32 |  | 2.09 +/- 0.29 | 35.499 +/- 15.723 | 3.45 +/- 0.87 |
| post-fix-pre-vote-return | Metric | 32 | pre-vote off | 4.62 +/- 0.26 | 3.216 +/- 0.184 | 0.09 +/- 0.07 |
| post-fix-pre-vote-return | Metric | 32 | pre-vote on | 4.86 +/- 0.22 | 12.657 +/- 9.387 | 0.08 +/- 0.07 |
| pre-vote-return | Metric | 32 | pre-vote off | 2.17 +/- 0.26 | 19.894 +/- 12.804 | 2.46 +/- 0.64 |
| pre-vote-return | Metric | 32 | pre-vote on | 2.38 +/- 0.34 | 20.737 +/- 12.279 | 2.34 +/- 0.71 |
| scale-low-high | Metric | 1 |  | 0.88 +/- 0.05 | 10.668 +/- 8.172 | 0.21 +/- 0.15 |
| scale-low-high | Metric | 16 |  | 3.01 +/- 0.20 | 11.656 +/- 8.855 | 0.46 +/- 0.25 |
| scale-low-high | Metric | 128 |  | 5.37 +/- 0.34 | 21.395 +/- 10.424 | 0.73 +/- 0.47 |
| scale-low-high | Metric | 256 |  | 5.67 +/- 0.27 | 9.215 +/- 6.076 | 0.66 +/- 0.40 |
| slow-worker-60ms | Metric | 32 |  | 2.83 +/- 0.29 | 15.930 +/- 9.645 | 0.72 +/- 0.29 |
| slow-worker-60ms | Random | 32 |  | 1.34 +/- 0.12 | 15.199 +/- 11.423 | 0.57 +/- 0.29 |
| slow-worker-60ms | StaticId | 32 |  | 0.81 +/- 0.08 | 8.001 +/- 5.463 | 0.30 +/- 0.19 |

CPU is cumulative process CPU time divided by measured wall time, summed over the three peers. It does not include the Python server, generator or unrelated desktop processes. The terminal sync statistic can be low even when earlier writes stalled; the event logs retain those outliers. Direct retained-bid-map space is not exposed as a native metric, so log/request counts and OS working sets cannot by themselves prove that every internal map is bounded. Native node-counter endpoints are sampled after outstanding work drains, so ancillary CPU/message/election deltas can include that drain. They are approximate window-normalized observations; per-request latency and throughput use the stricter CSV window and late-answer exclusion.

Retained-log audits: 2106 node logs; 8,570,765 accepted completions checked; 0 failed audits. The auditor uses the production decoder/state machine plus independent preconditions for current attempts, distinct resources, lease absence and exact versions. Compacted history inside snapshots is not rechecked. Persisted tails can contain uncommitted entries. A completion may be checked on several replicas; these are per-log checks, not distinct completed-request counts.

| Protocol check | Runs | Observed |
|---|---|---|
| Fresh simultaneous starts | 30 | Common coordinator and all peers ready |
| Loss of majority | 30 | No update completed without quorum; stable-ID retry returned one resource after rejoin |
| Delayed old worker | 30 | Requests reassigned and stale work discarded; three replicas converged |

| Cold-start measurement | Mean ms +/- CI | Worst ms |
|---|---|---|
| First node start to first elected coordinator | 584.7 +/- 53.8 | 781 |
| First node start to all three initial ready events | 611.6 +/- 38.3 | 786 |
| Dashboard start API including process/bridge overhead | 998.4 +/- 35.0 | 1250.0 |

Cold-start event intervals use the single host's wall clock. The dashboard API duration also includes launching processes, readiness polling and bridge overhead, so it is not labelled as Raft election time. Observed final ready term by trial: term 1: 16 trials, term 2: 14 trials.

All three peers recorded actual term-1 ballots in 14/14 trials that settled in term 2, consistent with split votes. In trial 1, nodes 1 and 2 logged their first ballots at 245 ms after the first process start, and node 1 became coordinator in term 2 at 445 ms. The deadline correction gives each ballot its full interval; it does not eliminate legitimate competing candidacies. No simultaneous-coordinator or replica-divergence outcome was observed by these readiness checks. The saved events do not expose every vote grant.

Returning-peer event-order audit: 208 observed silences, 206 completed catch-ups, 206 observed returns to eligibility, and 0 eligibility-before-catch-up observations. This compares event order on the returning peer; it does not independently reconstruct the remote coordinator's commit index at every instant. A final periodic silence may extend beyond the saved observation window.

4 single-fault recovery events were saved although the native timing sample had not yet observed recovery. These later events are kept separate from the native timing-sample intervals. One pre-vote-disabled run, 09bdee25a9334789b75f1f03d98b1394, took 6,138 ms to catch up, after its measured window; the later check compared three matching replicas. It recorded 47 election attempts during measurement. Excluding this run for slow recovery would bias the pre-vote comparison.

## Measurement defects found and fixed


1. A request-budget imbalance run completed in 0.123 seconds while its slowdown was scheduled for second 1. It was labelled completed although the requested condition never occurred. Scheduled faults and slowdowns now require timed runs; periodic runs also require enough time for injection and rejoin. A saved before-fix reproduction is retained.
2. Campaign seed 1234 silently became seed 1. Campaigns now begin at the requested seed and increment per repetition. The repeated comparisons verify the actual native seed.
3. Campaigns previously ran every repetition of one policy before starting the next policy. Conditions are now shuffled within seed blocks to reduce run-order confounding. This is an experimental-design improvement, not a consensus fix.
4. The API can intentionally inherit current cluster startup settings. The saved plan now pins those settings in every campaign so a final sync-off or pre-vote-off variant cannot silently carry into a different experiment. This risk was caught before the variant campaigns began, and recorded settings are checked against the explicit plan.
5. Comparison curves for two conditions using the same policy could share a color. The dashboard now assigns distinct, order-stable colors within such comparisons, and exported report figures use the dashboard policy colors.
6. The results inspector called fsync_ms a mean log sync time, although the native field is a terminal smoothed sample. Its label now says terminal log sync sample.
7. The dashboard summary CSV omitted the startup flags that distinguish pre-vote and durability variants. It now includes those flags and the workload settings, so exported rows preserve the comparison condition.
8. The new audit initially required an accepted transfer request to result in a handover. One delivered request timed out during 254-337 ms disk-sync stalls near the 300 ms transfer deadline; the coordinator continued serving as designed. The audit now checks request delivery separately from takeover outcome. The first 12 completed attempts, including this unsuccessful handover, are retained; repetitions 13-30 continue in a separate campaign. The original audit index and cancelled next run are preserved. A regression test distinguishes a missing request from an unsuccessful delivered transfer.
9. Windows denied an atomic audit-index replacement while a reader held the destination open, stopping verification while native runs continued. Atomic JSON writes now use unique temporary files and bounded PermissionError retries, preserving the previous complete file until replacement succeeds. Persistent denials still raise an error. The audit runner can resume its recorded active campaign and verify runs already completed without restarting them. The original/pending indexes are retained; regression tests cover both temporary and persistent write denial.
10. The new audit also initially required a silenced peer to recover by the native timing sample. The 6,138 ms pre-vote-disabled recovery exceeded that observation, while the later consistency check correctly observed three converged replicas. Recovery is now treated as a censored outcome rather than a required injection condition. The first fifteen complete seed pairs remain, and the remaining pairs continue separately. A regression test preserves censored recovery results. Native summaries are not rewritten.
Regression tests cover scheduling validation and repeatable, complete randomized blocks. Protocol rules were not changed merely to obtain better performance.

## Checkpoint verification


The interim checkpoint verification and its initial parallel timing-test failure remain in local evidence.

Final-report mobile QA caught an unbroken 64-character executable hash extending beyond the page width. The report now wraps long text; table sections retain their own horizontal scroll. The repeated Chromium bounds check verifies the fix.

## Regression and browser verification


Release Rust suite: 104 passing tests across 8 test targets. Cargo formatting and JavaScript syntax checks also completed. Dashboard Python suite: 14 tests. The finalization runner stops if any required command returns a failure. Its full output is retained locally.

Completed-evaluation Chromium checks: passed. Actual durability variants, stable distinct colors, condition-preserving CSV/SVG export, filtering, report assets and mobile page bounds were checked. Full-report PDF printing is included. Browser page errors: 0.

Interactive Chromium workflow: passed. Actual cluster start, resource offer, incident, stable-ID retry, client-load edit, silence/recovery, four-run campaign, charts, raw ZIP/SVG exports, input/origin validation and mobile bounds were checked. These small QA runs are excluded from the 702-run performance matrix.

## Raft election deadline defect and focused retest


During original run cd0ab9ba1e8f49c791c5f0227ee53aad, pre-vote was enabled yet the service gap reached 5,592 ms. The trace shows repeated pre-vote and actual-election rounds before a coordinator appeared in term 9. It does not show a single five-second event-loop pause; recorded slow syncs near onset were approximately 101-108 ms. The code inspection identified a separate timing defect: after pre-vote succeeds, the actual candidate retained the pre-vote round's deadline. A late grant could leave only a few milliseconds for the actual ballot.

The deterministic regression delivers the necessary pre-vote just before that round expires and then checks that the actual candidate has a full minimum election interval. It fails on the original implementation and passes after resetting the deadline when the successful pre-vote starts the real election. Vote persistence, majority and log rules are unchanged. The focused post-fix campaign repeats both pre-vote variants, thirty fresh paired seeds each, using rebuilt binaries. This mechanism is a demonstrated defect; the trace alone does not establish that every millisecond of the original long gap was caused by it. Shared-host comparisons before and after also have time confounding.

## Limits and remaining evaluation


The laptop was shared with its normal desktop applications. Disk stalls and low available memory are recorded instead of silently deleting inconvenient runs. The fixed peer set needs a majority. This campaign does not test physical machine isolation, real power loss, independent disks, remote-client latency or live TCP reordering. Protocol simulation tests cover reordered messages under their stated fault model. Bully and ring remain separate simulations rather than drop-in replicated-state protocols. Phase 2 discovery, P2P delivery and offline conflict metrics cannot be measured yet. The single long runs describe retention behavior without claiming a 30-run long-term confidence interval.

Two healthy-load outliers were traced to their saved node events. Metric/64 run b464be5dc9e74bfeadb3e0d0ff2ba8cd recorded concurrent 252-264 ms log syncs, then a 127 ms snapshot encode and 253 ms event-loop pause before a new coordinator appeared in term 3. Random/8 run 4b36e33890524c46a8efc356a3b30a1d recorded 318-386 ms sync stalls around another election. Both completed without failed requests and converged. Snapshot encoding currently runs on the node event loop, so shared-host pauses comparable to the 150-300 ms election timeout can cause extra elections. This is an observed liveness/performance limitation; the tests do not establish that every latency tail has the same cause. The outliers remain in the analysis, and election settings were not retuned after observing them.

## Queueing sanity check


| Campaign | Policy | Users | Variant | Mean X*R/users | Range |
|---|---|---|---|---|---|
| balanced-8-64-effort30 | Metric | 8 |  | 0.997 | 0.988 - 0.999 |
| balanced-8-64-effort30 | Metric | 64 |  | 0.987 | 0.953 - 0.994 |
| balanced-8-64-effort30 | Random | 8 |  | 0.998 | 0.992 - 0.999 |
| balanced-8-64-effort30 | Random | 64 |  | 0.982 | 0.908 - 0.994 |
| balanced-8-64-effort30 | StaticId | 8 |  | 0.997 | 0.985 - 0.999 |
| balanced-8-64-effort30 | StaticId | 64 |  | 0.989 | 0.971 - 0.995 |
| coordinator-silence-20s | Metric | 8 |  | 0.997 | 0.989 - 0.999 |
| coordinator-silence-20s | Metric | 64 |  | 0.996 | 0.983 - 0.999 |
| durability | Metric | 32 | sync off | 0.990 | 0.979 - 0.996 |
| durability | Metric | 32 | sync on | 0.987 | 0.945 - 0.997 |
| growth-no-new-resources | Metric | 32 |  | 0.999 | 0.999 - 0.999 |
| growth-with-resource-offers | Metric | 32 |  | 1.000 | 1.000 - 1.000 |
| peer-loss-dup-10pct | Metric | 32 |  | 0.987 | 0.974 - 0.995 |
| periodic-agreed-faults | Metric | 32 |  | 0.997 | 0.989 - 0.999 |
| planned-transfer | Metric | 32 |  | 0.980 | 0.927 - 0.997 |
| post-fix-pre-vote-return | Metric | 32 | pre-vote off | 0.997 | 0.987 - 0.998 |
| post-fix-pre-vote-return | Metric | 32 | pre-vote on | 0.994 | 0.949 - 0.998 |
| pre-vote-return | Metric | 32 | pre-vote off | 0.982 | 0.861 - 0.998 |
| pre-vote-return | Metric | 32 | pre-vote on | 0.989 | 0.934 - 0.998 |
| scale-low-high | Metric | 1 |  | 0.997 | 0.990 - 0.999 |
| scale-low-high | Metric | 16 |  | 0.997 | 0.991 - 0.999 |
| scale-low-high | Metric | 128 |  | 0.991 | 0.974 - 0.996 |
| scale-low-high | Metric | 256 |  | 0.989 | 0.983 - 0.992 |
| slow-worker-60ms | Metric | 32 |  | 0.992 | 0.979 - 0.998 |
| slow-worker-60ms | Random | 32 |  | 0.967 | 0.950 - 0.981 |
| slow-worker-60ms | StaticId | 32 |  | 0.966 | 0.948 - 0.970 |

With zero think time, X*R/users should be close to 1 after accounting for finite windows and boundary requests. This check is computed from per-request response time and independently counted throughput. It is useful for detecting unit or denominator mistakes; it is not a proof of protocol safety.

Raw manifests, commands, native summaries, request CSV, node timelines and event logs remain in ignored dashboard/runtime/. The evidence index contains campaign/run IDs and verification results. Course PDFs and personal documents are not included in this report or exported into the repository.

## Long-run retention after minute two


| Workload | Node | Samples | Retained request range | Resources start -> end | Log-byte range | Snapshot base start -> end |
|---|---|---|---|---|---|---|
| growth-no-new-resources | 1 | 938 | 43,835 - 60,589 | 1,000 -> 1,000 | 406,055 - 3,900,092 | 258,046 -> 1,298,203 |
| growth-no-new-resources | 2 | 938 | 43,836 - 60,591 | 1,000 -> 1,000 | 437,574 - 4,252,178 | 262,041 -> 1,296,168 |
| growth-no-new-resources | 3 | 938 | 43,850 - 60,591 | 1,000 -> 1,000 | 390,025 - 4,578,979 | 262,030 -> 1,294,167 |
| growth-with-resource-offers | 1 | 935 | 26,167 - 71,261 | 7,374 -> 25,838 | 412,765 - 4,214,654 | 258,024 -> 1,018,189 |
| growth-with-resource-offers | 2 | 935 | 26,167 - 71,261 | 7,374 -> 25,838 | 412,906 - 4,609,549 | 262,037 -> 1,010,127 |
| growth-with-resource-offers | 3 | 935 | 26,167 - 71,261 | 7,374 -> 25,841 | 432,547 - 5,005,934 | 262,037 -> 1,006,143 |

Incidents expire after 30 seconds and completed request records after 60 seconds. Resource offers have a one-hour lifetime in the native workload. A run that keeps offering resources should accumulate live resources during a ten-minute observation; that growth is intentional retained domain state, not evidence by itself of a deduplication leak. Compare it with the fixed-resource run. RSS cannot be called bounded merely because log compaction works.

## Host pressure and external memory samples


1,150 host samples: available memory ranged from 58 to 1415 MB. Mean sampled total-host CPU use was 67.2%. These counters include unrelated desktop activity; they are not attributed entirely to RescueMesh.

External psutil working-set samples of dashboard-owned nodes ranged from 3.6 to 86.3 MB per process. These OS measurements are separate from the native engine RSS field, which is unavailable on Windows. A working-set sample is neither total allocation nor proof that no memory leak exists.

| Long workload | Node | Samples after 120 s | Working-set range MiB | First -> last MiB | Descriptive linear slope MiB/min |
|---|---|---|---|---|---|
| growth-no-new-resources | 1 | 31 | 48.0 - 52.3 | 50.3 -> 50.0 | 0.29 |
| growth-no-new-resources | 2 | 31 | 48.2 - 52.5 | 50.6 -> 50.7 | 0.26 |
| growth-no-new-resources | 3 | 31 | 48.5 - 59.4 | 51.3 -> 56.2 | 0.86 |
| growth-with-resource-offers | 1 | 31 | 39.0 - 66.8 | 63.8 -> 57.9 | -1.42 |
| growth-with-resource-offers | 2 | 31 | 37.6 - 86.3 | 64.4 -> 58.4 | -1.48 |
| growth-with-resource-offers | 3 | 31 | 39.8 - 66.4 | 64.2 -> 63.7 | -0.54 |

Long-workload memory points are matched by the saved launch/end wall times and dashboard-owned node identity. The first two minutes are excluded from the descriptive slope, which has no independent repetition interval. Windows working-set trimming and continued resource creation can affect the shape; neither a flat working set nor a positive slope alone establishes the presence or absence of a leak.

## Figures


![balanced-load](balanced-load.svg)

![slow-worker](slow-worker.svg)

![failure-recovery](failure-recovery.svg)

![variants](variants.svg)

![latency-cdf](latency-cdf.svg)

![retention](retention.svg)

![memory](memory.svg)
