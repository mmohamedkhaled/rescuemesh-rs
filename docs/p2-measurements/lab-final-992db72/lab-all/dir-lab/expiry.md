### heartbeat 500 ms, expiry 1500 ms, loss 0% on CLIENT1's link
1000 clients on 100 hosts, each with its own connection to every server
| clients | seconds | false expiries per server | per server per minute | rows back per server | ms until every copy holds every client | runs that got there |
|---|---|---|---|---|---|---|
| 1000 | 5 x 30 | 0.00 ± 0.00 | 0.00 ± 0.00 | 0.00 ± 0.00 | 3.55 ± 0.26 | 5 of 5 |
### heartbeat 1000 ms, expiry 3000 ms, loss 0% on CLIENT1's link
1000 clients on 100 hosts, each with its own connection to every server
| clients | seconds | false expiries per server | per server per minute | rows back per server | ms until every copy holds every client | runs that got there |
|---|---|---|---|---|---|---|
| 1000 | 5 x 30 | 0.00 ± 0.00 | 0.00 ± 0.00 | 0.00 ± 0.00 | 3.46 ± 0.68 | 5 of 5 |
### heartbeat 2000 ms, expiry 6000 ms, loss 0% on CLIENT1's link
1000 clients on 100 hosts, each with its own connection to every server
| clients | seconds | false expiries per server | per server per minute | rows back per server | ms until every copy holds every client | runs that got there |
|---|---|---|---|---|---|---|
| 1000 | 5 x 30 | 0.00 ± 0.00 | 0.00 ± 0.00 | 0.00 ± 0.00 | 3.69 ± 0.53 | 5 of 5 |
