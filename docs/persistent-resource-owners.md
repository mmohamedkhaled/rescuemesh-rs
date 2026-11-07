# Resource ownership across process restart

`ClientHost::start_persistent` is the restart-safe resource-host API. Pass a
dedicated state directory on a local filesystem that survives process restart:

```rust,ignore
let host = ClientHost::start_persistent(
    "0.0.0.0:7300", Some("10.7.57.215:7300"), servers,
    HostConfig::default(), Path::new("resource-owner-state"),
).await?;
```

The host synchronizes a checkpoint of resource rows, claim holders and remembered
attempts before returning a grant. Replacement writes synchronize the new file,
rename it, and synchronize the containing directory on Unix. An OS file lock
prevents two hosts from opening the same state directory concurrently. Missing
or damaged existing state refuses startup. A checkpoint error stops heartbeats
and all further grants; `storage_error()` exposes the reason.

Recovery does not compare wall clocks. A saved holder remains reserved for the
**whole original grant duration** measured from recovery on the new monotonic
clock. This deliberately delays availability rather than shortening an old
consumer's valid lease. A smaller new lease setting cannot shorten that hold.
Leaving/re-adding a persistent resource cannot erase it either. Recovered rows
receive a higher incarnation before they are republished.

The existing `ClientHost::start` remains the explicitly ephemeral simulation API.
Its grant tables do not survive a process restart. Stable resource IDs must use
the persistent constructor when restart safety is required. Historical physical
campaigns used ephemeral load-generator hosts; their cloud-peer restart results
do not establish resource-owner restart safety and are not reclassified.

Consumers must honor their lease deadlines. The API does not issue fencing
tokens enforced by an external actuator, and cannot stop an external consumer
that continues operating after its lease. Lost/replaced disks, two different
state directories serving the same resource ID, hostile clients, and hardware
that acknowledges sync without preserving data are outside this guarantee.
Repeated owner crashes may extend conservative reservation time; this is an
availability tradeoff. Checkpoint synchronization also changes performance and
must be included in any benchmark of persistent resource owners.

Validation commands:

```bash
cargo test --locked --release --lib directory:: -- --test-threads=1
cargo build --locked --release --bin rm-owner-check
target/release/rm-owner-check --out results/owner-crash-check
```

Tests cover actual child-process kill/reopen, a valid old lease versus a competing
claim, shorter new leases, leave/re-add, availability after conservative expiry,
exclusive open, every truncated/corrupted checkpoint byte, missing state, and a
real checkpoint-create failure with no grant response. Process kill and these
filesystem checks are not physical power-cut validation.
