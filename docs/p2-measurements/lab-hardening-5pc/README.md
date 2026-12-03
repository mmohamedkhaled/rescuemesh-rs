# Hardening on the lab PCs (2026-12-03): overload, the log in the request path, peer threads

Five lab PCs: PC .146 was off that afternoon, so three servers (.225, .18, .72) and two client PCs (.215, .21). The
summaries here are the output of the tools that computed every number from the raw rows (`tools/overload_report.py`,
`rm-load`'s own summaries, `tools/p2_check.py`); the raw rows themselves (about 270 MB of request rows) are not in the
repository.

| Folder | Build | What | In the report |
|---|---|---|---|
| `overload-before-14f264b/` | `14f264b` (before D162) | 1,000 to 10,000 requests a second offered for 20 s, then 60 s of probes; two runs each | Table "Offered load beyond capacity", rows "before" |
| `overload-refuse-told-3a726ae/` | `3a726ae` (D162) | the same; a refused request is told to the application at once | rows "refuse; told at once" |
| `overload-refuse-asks-again-3a726ae/` | `3a726ae` | the client asks again until its deadline (the default); one run | rows "refuse; asks again" |
| `overload-decline-3a726ae/`, `overload-silent-3a726ae/` | `3a726ae` | the alternatives that were not kept: a full server tells only the others, or says nothing | "What else was tried" |
| `overload-refuse-told-da61ed6/` | `da61ed6` (D162-D171) | the refusal again on a later build; seven runs of eight (the last was stopped to free the PCs) | confirmation |
| `cloud-mode-ab/` | `14f264b` against `da61ed6` | the log in the request path, five runs of 12 s of each build in turn, 4, 16 and 48 users per client PC | Table "The log in the request path" (D168-D171) |
| `peer-threads/` | `da61ed6` | 1,000 peers in four zones in one process, 1, 2, 4 and 8 threads, three runs each | Table "1,000 peers ... by the number of its threads" (D164) |

`queue1.log` and `queue2.log` are the lines the queues printed while they ran (one line per run and client PC for the
log in the request path).
