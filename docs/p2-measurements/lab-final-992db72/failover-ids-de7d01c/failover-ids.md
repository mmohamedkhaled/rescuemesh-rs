| outage | victim | from s | silent s (agreed) | interrupted | answered | by the others' plans | failed | not in the rows | answered after p50 / max ms | for example |
|---|---|---|---|---|---|---|---|---|---|---|
| 1 | 2 | 34.5 | 6.5 (6.5) | 8 | 8 | 8 (3: 8) | 0 | 0 | 462 / 515 | dde629b800000002:1411 (attempt 2, server 3); dde629b800000003:1375 (attempt 2, server 3) |
| 2 | 1 | 64.6 | 12.2 (12.2) | 9 | 9 | 9 (2: 2, 3: 7) | 0 | 0 | 437 / 541 | dde629b800000007:2598 (attempt 2, server 3); dde629b80000000b:2658 (attempt 2, server 3) |
| 3 | 2 | 94.6 | 17.2 (17.2) | 10 | 10 | 10 (1: 6, 3: 4) | 0 | 0 | 455 / 522 | dde629b800000000:3867 (attempt 2, server 3); dde629b800000005:3873 (attempt 2, server 3) |
| 4 | 2 | 124.6 | 17.1 (17.1) | 12 | 12 | 12 (1: 8, 3: 4) | 0 | 0 | 458 / 598 | dde629b800000003:4887 (attempt 2, server 1); dde629b800000006:4773 (attempt 2, server 1) |
| 5 | 3 | 154.6 | 12.9 (12.9) | 11 | 11 | 11 (2: 11) | 0 | 0 | 449 / 542 | dde629b800000002:5901 (attempt 2, server 2); dde629b800000004:5935 (attempt 2, server 2) |

5 outages; 50 requests interrupted (bid again without the silent server); 50 answered, 50 of them with another server's plan; 0 failed; 0 not in the clients' rows (another client's, or the warm-up).
