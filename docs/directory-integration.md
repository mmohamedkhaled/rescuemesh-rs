# Connecting the directory to the servers and clients (stage C)

Stage B built `src/directory/` as plain state machines with no I/O, in new files only, so it does
not conflict with the shared-log rewrite. This file lists every place stage C will touch.

**Stage C starts only when `shared-log` is on `origin`.** The branch `pubsub-middleware` is then rebased
onto it. The file and function names below are those on `main` at `09c328a`. The shared-log
branch rewrites most of `src/node.rs`, `PeerMsg` in `src/types.rs`, the message classes in
`src/net.rs`, `rm-ctl`, `rm-load`, the dashboard, the scripts and `tests/cluster.rs`. So every
row below must be checked against that branch first, and the "on shared-log" column filled in.

## 1. Decision needed first: what `Complete` carries and checks in directory mode

Today `CmdKind::Complete { request, attempt, plan }` is accepted only if every `PlanItem` names a
resource in `sm.resources` with the same version and no lease (`StateMachine::complete`, D16).
In directory mode the resources are not in replicated state, and the resource itself has already
decided. Stage C step 1 is a short proposal to the user, covering:

- how a `PlanItem` names a directory resource (`ResourceRef { owner, item }`; today `resource: ResourceId`);
- whether the log checks anything about resources in directory mode, or only that the attempt is current;
- what the worker does with each outcome: `Ok` keep the leases; `Stale` or another attempt's plan accepted: release at once; `Duplicate` of its own accepted plan: keep.

Nothing in `sm.rs` or in the existing `Complete` check changes before the user approves (prompt section 9).

## 2. Integration points

| Area | On `main` | Change | On shared-log |
|---|---|---|---|
| Wire format | `src/types.rs`: `Frame`, `ClientMsg`, `NodeReply`, `PeerMsg` | Carry `directory::msg::DirMsg` (client to server, server to client, `SnapshotReq`/`SnapshotReply` between servers) and `ClaimMsg` (to and from resource clients). Probably `Frame::Dir(DirMsg)` and `Frame::Claim(ClaimMsg)` plus a peer variant for snapshots. | to check |
| Silent switch | `src/net.rs`: `connection()` drops `Frame::Peer` and `ClientMsg::Request` while silent | The new frames must be dropped the same way, so a silent server ignores directory traffic (D22). | to check |
| Message accounting | `src/net.rs`: `MsgClass`, `NetStats`, `classify`; `types::NetCounters` | A class for directory updates and one for queries, to measure heartbeat overhead (messages and bytes per second). | to check |
| Event loop state | `src/node.rs`: the node struct, `on_event` | Hold a `Directory`; apply updates; answer queries from the local copy; write `take_notices()` to the event log. | to check |
| Timers | `src/node.rs`: `on_tick` | Call `Directory::expire` every 250 ms; drive the worker's `ClaimRound::tick`; call `ClaimTable::expire` only in clients. | to check |
| Returning server | `src/node.rs`: `end_silence`, `begin_silence` | On return, send `SnapshotReq` to a peer and `restore` the reply; answer queries only when `is_settled`. | to check |
| Status | `src/node.rs`: `status`; `types::NodeStatus` | Directory size, hash, `DirStats`, settled or not. | to check |
| Planner input | `src/node.rs`: `job_input` builds `sm.view(...)`; `src/planner.rs`: `WorldView`, `ResView` | In directory mode, build `ResView`s from `Directory::free_resources()`. `ResView.id` is a `ResourceId` (`u64`); map `ResourceRef` to it, or widen `ResView`. | to check |
| Claims before `Complete` | `src/node.rs`: `on_job_done` submits `Complete` | In directory mode: start a `ClaimRound` for the plan's items; on `Held`, submit `Complete`; on `Failed`, plan again without the refused items (small random backoff, at most 3 plans, as in D50); count refusals and replans. | to check |
| Outcome of `Complete` | `src/node.rs`: `on_apply`, the `CmdKind::Complete` arm | Release the round's leases when the plan is not accepted; keep closed rounds for about 200 ms so a late grant is released (as the claim test does). | to check |
| Outgoing claim links | none: servers only talk to servers and answer clients | A link from a server to a resource client's address (connect, send `ClaimMsg`, read the answer), lossy like the peer links (D20). | to check |
| Client middleware | `src/client.rs`: `Client` | Register and heartbeat (`Owner::poll` on a timer, sent to all three), `leave` on shutdown; queries with multicast and the first reply; direct claims with `ClaimRound`. A resource client needs a listener that answers claims with `ClaimTable::handle`. | to check |
| Load generator | `src/bin/rm-load.rs`: users are tasks sharing one `Client` | Users and resource clients; one listener for many resource clients, routing by `ResourceRef.owner` (the simulation shortcut). | to check |
| Node flags | `src/bin/rm-node.rs`, `NodeConfig` | `--dir-heartbeat-ms` (2000), `--dir-expiry-ms` (6000), `--resources cloud\|directory` (default `cloud` until the user approves). | to check |
| Control | `src/bin/rm-ctl.rs` | `dir status`, `dir query`, `dir check` (the same hash on all three servers). | to check |
| Shared configuration | `types::SharedConfig::lease_ms` | Resource clients take the lease length from it. They need a way to learn it, for example in query answers. | to check |
| End-to-end tests | `tests/cluster.rs` | New `tests/directory.rs` (prompt section 6). | to check |
| Mutation check | `tools/mutation_check.py` | Add the entries in section 3, plus "release when the plan is not accepted" once it exists in `node.rs`. | to check |
| Documents | `docs/design-log.md`, `README.md`, `docs/known-issues.md`, `docs/verification.md`, `docs/HANDOVER.md` | Merge `docs/design-log-directory.md` with numbers after the teammate's entries; README diagram, protocol and timer tables; known issues; test-per-claim table. | to check |

## 3. Mutation entries for `tools/mutation_check.py`

All 12 were run on 2026-10-31 with a copy of the tool's procedure; each test failed as it should.
They are in the tool's format `(file, original, mutated, test filter, cargo args)`:

```python
    # The directory and claims (design log, directory entries).
    ("src/directory/mod.rs", "            if key < have {", "            if key < have && false {", "copies_never_go_back", ["--lib"]),
    ("src/directory/mod.rs", ">= expiry).map(|(id, _)| *id)", ">= expiry * 10).map(|(id, _)| *id)", "copies_never_go_back", ["--lib"]),
    ("src/directory/mod.rs", "MarkKind::Left => key > m.mark.key,", "MarkKind::Left => true,", "an_update_older_than_a_leave", ["--lib"]),
    ("src/directory/mod.rs", "self.publish(row, now_ms.saturating_sub(*age_ms))", "self.publish(row, now_ms)", "a_copy_that_missed_everything", ["--lib"]),
    ("src/directory/msg.rs", "if self.zone >= ZONES {", "if false && self.zone >= ZONES {", "rows_from_clients_are_checked", ["--lib"]),
    ("src/directory/claim.rs", "Some(h) if h.request != request => {", "Some(h) if false && h.request != request => {", "claims_never_give_one_item", ["--lib"]),
    ("src/directory/claim.rs", "if attempt < seen.0 {", "if false && attempt < seen.0 {", "claims_never_give_one_item", ["--lib"]),
    ("src/directory/claim.rs", "h.request == request && h.attempt == attempt && plan >= h.plan", "h.request == request && plan >= h.plan", "claims_never_give_one_item", ["--lib"]),
    ("src/directory/claim.rs", "h.attempt == attempt && plan >= h.plan", "h.attempt == attempt", "claims_never_give_one_item", ["--lib"]),
    ("src/directory/claim.rs", "lease_ms: h.until_ms.saturating_sub(now_ms), version: h.version", "lease_ms: self.lease_ms, version: h.version", "claims_never_give_one_item", ["--lib"]),
    ("src/directory/claim.rs", "            out.push(self.release(it));", "            let _ = it;", "claims_never_give_one_item", ["--lib"]),
    ("src/directory/claim.rs", "                _ => Next::Release,", "                _ => Next::Nothing,", "claims_never_give_one_item", ["--lib"]),
```

The prompt's list maps onto them as follows: "higher version wins" is entry 1; "claim
exclusivity" entry 6; "expiry" entry 2; "the attempt rule" entries 7 and 8. "Release when the plan
is not accepted" needs the node code from stage C.
