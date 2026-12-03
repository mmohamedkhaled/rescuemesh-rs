### heartbeat 2000 ms, expiry 6000 ms, loss 1% on CLIENT1's link
1000 clients on 100 hosts, each with its own connection to every server
| clients | seconds | false expiries per server | per server per minute | rows back per server | ms until every copy holds every client | runs that got there |
|---|---|---|---|---|---|---|
| 1000 | 5 x 30 | 0.00 ± 0.00 | 0.00 ± 0.00 | 0.00 ± 0.00 | 2.95 ± 0.28 | 5 of 5 |
### heartbeat 2000 ms, expiry 6000 ms, loss 5% on CLIENT1's link
1000 clients on 100 hosts, each with its own connection to every server
| clients | seconds | false expiries per server | per server per minute | rows back per server | ms until every copy holds every client | runs that got there |
|---|---|---|---|---|---|---|
| 1000 | 5 x 30 | 0.00 ± 0.00 | 0.00 ± 0.00 | 0.00 ± 0.00 | 3.11 ± 0.41 | 5 of 5 |
### heartbeat 2000 ms, expiry 6000 ms, loss 10% on CLIENT1's link
1000 clients on 100 hosts, each with its own connection to every server
| clients | seconds | false expiries per server | per server per minute | rows back per server | ms until every copy holds every client | runs that got there |
|---|---|---|---|---|---|---|
| 1000 | 5 x 30 | 0.00 ± 0.00 | 0.00 ± 0.00 | 0.00 ± 0.00 | 3.20 ± 0.64 | 5 of 5 |
