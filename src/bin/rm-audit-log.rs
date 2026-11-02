//! Read-only audit of a stopped node's shared-log directory (`<data>/paxos`): its snapshot and
//! the chosen slots it retains. This does not change files. The replay uses the production
//! state machine; independent predicates check that a completion is accepted only for its
//! current attempt and free resources at the recorded versions, and that no slot is recorded
//! with two different values. A directory-mode completion (`CompleteClaimed`, design log D82) is
//! checked for its current attempt and for naming each claimed resource once; its resources are
//! held by their owners, not by the log, so there are no versions to check. Since design log D90 the
//! log only records directory-mode outcomes (`Started`, `Taken`): two plans recorded as taken for one
//! request would mean two deciders, and make the replay unsafe; two servers starting one attempt (a late
//! bid) is counted, not refused.
use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use rescuemesh::paxos::storage::{decode_records, decode_snapshot, Record};
use rescuemesh::paxos::{Slot, Value};
use rescuemesh::sm::StateMachine;
use rescuemesh::types::*;
use serde_json::json;

/// One command of a chosen slot, in apply order.
struct Entry {
    index: Index,
    cmd: Command,
}

fn audit(directory: &Path) -> Result<serde_json::Value, String> {
    let mut sm = StateMachine::new(&[1, 2, 3]);
    let mut snapshot_index = 0;
    let snapshot_path = directory.join("snapshot.bin");
    if snapshot_path.exists() {
        let bytes = std::fs::read(snapshot_path).map_err(|e| e.to_string())?;
        let (index, base, data) = decode_snapshot(&bytes).map_err(|e| e.to_string())?;
        if base > index {
            return Err("invalid snapshot boundary".into());
        }
        sm = StateMachine::restore(&data);
        if sm.applied != index {
            return Err("snapshot index disagrees with its state".into());
        }
        snapshot_index = index;
    }
    let bytes = std::fs::read(directory.join("log.bin")).map_err(|e| e.to_string())?;
    let (records, valid) = decode_records(&bytes);
    if valid != bytes.len() {
        return Err(format!("damaged record at {valid}"));
    }
    let mut chosen: BTreeMap<Slot, Value> = BTreeMap::new();
    for r in records {
        if let Record::Chosen { slot, value } = r {
            if let Some(old) = chosen.get(&slot) {
                if *old != value {
                    return Err(format!("slot {slot} recorded as chosen with two values"));
                }
            }
            chosen.insert(slot, value);
        }
    }
    let mut ordered = Vec::new();
    let mut next = snapshot_index + 1;
    for (slot, value) in chosen.range(next..) {
        if *slot != next {
            return Err(format!("noncontiguous log at {} after {} (stopped before a gap was filled)", slot, next - 1));
        }
        ordered.extend(value.iter().map(|cmd| Entry { index: *slot, cmd: cmd.clone() }));
        next += 1;
    }
    let mut entries = 0u64;
    let (mut accepted, mut conflicts, mut stale, mut duplicates) = (0u64, 0u64, 0u64, 0u64);
    let (mut taken, mut taken_copies) = (0u64, 0u64);
    let mut starts: BTreeMap<(RequestId, u32), BTreeSet<NodeId>> = BTreeMap::new();
    for entry in ordered {
        let valid = if let CmdKind::CompleteClaimed { request, attempt, plan, claimed } = &entry.cmd.kind {
            let current = sm.requests.get(request).map_or(false, |r| r.attempt == *attempt && r.done.is_none());
            current && claimed.len() == plan.items.len() && claimed.iter().collect::<BTreeSet<_>>().len() == claimed.len()
        } else if let CmdKind::Complete { request, attempt, plan } = &entry.cmd.kind {
            let current = sm.requests.get(request).map_or(false, |r| r.attempt == *attempt && r.done.is_none());
            let distinct = plan.items.iter().map(|i| i.resource).collect::<BTreeSet<_>>().len() == plan.items.len();
            current
                && distinct
                && plan
                    .items
                    .iter()
                    .all(|i| sm.resources.get(&i.resource).map_or(false, |r| r.version == i.version && r.lease.is_none() && r.spec.kind == i.kind && r.spec.zone == i.zone))
        } else {
            true
        };
        let outcome = sm.apply(entry.index, &entry.cmd);
        if let CmdKind::Complete { .. } | CmdKind::CompleteClaimed { .. } = &entry.cmd.kind {
            match outcome {
                Outcome::Ok => {
                    if !valid {
                        return Err(format!("unsafe completion accepted at {}", entry.index));
                    }
                    accepted += 1;
                }
                Outcome::Conflict => conflicts += 1,
                Outcome::Stale => stale += 1,
                Outcome::Duplicate => duplicates += 1,
                _ => {}
            }
        }
        match (&entry.cmd.kind, outcome) {
            (CmdKind::Started { request, attempt, worker, .. }, _) => {
                starts.entry((*request, *attempt)).or_default().insert(*worker);
            }
            (CmdKind::Taken { .. }, Outcome::Ok) => taken += 1,
            (CmdKind::Taken { .. }, Outcome::Duplicate) => taken_copies += 1,
            (CmdKind::Taken { request, .. }, _) => return Err(format!("two different plans recorded as taken for {request} at {}", entry.index)),
            _ => {}
        }
        entries += 1;
    }
    // Every lease whose request is still retained must be backed by its accepted plan.
    for resource in sm.resources.values() {
        if let Some(lease) = &resource.lease {
            if let Some(record) = sm.requests.get(&lease.request) {
                let backed = record.done.as_ref().map_or(false, |done| done.plan.items.iter().any(|i| i.resource == resource.id && i.version + 1 == resource.version));
                if !backed {
                    return Err(format!("lease {} has no matching accepted plan", resource.id));
                }
            }
        }
    }
    Ok(json!({"directory": directory, "snapshot_index": snapshot_index, "last_index": next - 1,
        "retained_entries_replayed": entries, "accepted_completions_checked": accepted,
        "conflicts_rejected": conflicts, "stale_rejected": stale, "duplicates_ignored": duplicates,
        "started_records": starts.values().map(|w| w.len()).sum::<usize>(), "attempts_started_twice": starts.values().filter(|w| w.len() > 1).count(),
        "taken_records": taken, "taken_copies": taken_copies,
        "resources": sm.resources.len(), "requests": sm.requests.len(), "state_hash": sm.hash(), "safe": true,
        "scope": "chosen slots retained on this node's disk; pruned snapshot history is not rechecked"}))
}

fn main() {
    let directories: Vec<String> = std::env::args().skip(1).collect();
    if directories.is_empty() {
        eprintln!("usage: rm-audit-log STOPPED_NODE_PAXOS_DIR [...]   (the paxos directory under a node's data)");
        std::process::exit(2);
    }
    let mut failed = false;
    for directory in directories {
        match audit(Path::new(&directory)) {
            Ok(value) => println!("{value}"),
            Err(error) => {
                println!("{}", json!({"directory": directory, "safe": false, "error": error}));
                failed = true;
            }
        }
    }
    if failed {
        std::process::exit(1);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fixture(name: &str) -> std::path::PathBuf {
        let nonce = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos();
        let path = std::env::temp_dir().join(format!("rm-audit-{name}-{}-{nonce}", std::process::id()));
        std::fs::create_dir(&path).unwrap();
        path
    }

    fn record(index: u64, kind: CmdKind, bytes: &mut Vec<u8>) {
        let value = vec![Command { origin: 1, seq: index, ts_ms: 100, kind }];
        rescuemesh::paxos::storage::encode_record(&Record::Chosen { slot: index, value }, bytes);
    }

    #[test]
    fn refuses_a_slot_recorded_with_two_values() {
        let path = fixture("two-values");
        let mut bytes = Vec::new();
        record(1, CmdKind::Noop, &mut bytes);
        record(1, CmdKind::Gc { before_ms: 5 }, &mut bytes);
        std::fs::write(path.join("log.bin"), &bytes).unwrap();
        assert!(audit(&path).unwrap_err().contains("two values"));
        clean(&path);
    }

    fn clean(path: &Path) {
        let resolved = path.canonicalize().unwrap();
        assert!(resolved.starts_with(std::env::temp_dir().canonicalize().unwrap()));
        assert!(resolved.file_name().unwrap().to_string_lossy().starts_with("rm-audit-"));
        std::fs::remove_dir_all(resolved).unwrap();
    }

    #[test]
    fn counts_one_accepted_completion_and_its_harmless_duplicate_without_writing() {
        let path = fixture("duplicate");
        let request = RequestId { client: 42, seq: 1 };
        let cfg = SharedConfig { version: 2, policy: Policy::StaticId, ..SharedConfig::default() };
        let incident = IncidentSpec { reporter: 42, category: Category::Flooding, zone: 100, severity: 3, created_ms: 100, ttl_ms: 10000 };
        let mut bytes = Vec::new();
        record(1, CmdKind::SetConfig(cfg), &mut bytes);
        record(2, CmdKind::Assign { request, incident, worker: 3, selection: Selection::StaticId }, &mut bytes);
        let completion = CmdKind::Complete { request, attempt: 1, plan: Plan::default() };
        record(3, completion.clone(), &mut bytes);
        record(4, completion, &mut bytes);
        std::fs::write(path.join("log.bin"), &bytes).unwrap();
        let result = audit(&path).unwrap();
        assert_eq!(result["accepted_completions_checked"], 1);
        assert_eq!(result["duplicates_ignored"], 1);
        assert_eq!(std::fs::read(path.join("log.bin")).unwrap(), bytes);
        clean(&path);
    }

    #[test]
    fn checks_directory_mode_completions_by_attempt() {
        use rescuemesh::directory::msg::ResourceRef;
        let path = fixture("claimed");
        let request = RequestId { client: 42, seq: 1 };
        let cfg = SharedConfig { version: 2, policy: Policy::StaticId, ..SharedConfig::default() };
        let incident = IncidentSpec { reporter: 42, category: Category::Flooding, zone: 100, severity: 3, created_ms: 100, ttl_ms: 10000 };
        let item = PlanItem { resource: 40, version: 3, kind: ResourceKind::Pump, zone: 100, eta: 1 };
        let completion = CmdKind::CompleteClaimed { request, attempt: 1, plan: Plan { items: vec![item], ..Plan::default() }, claimed: vec![ResourceRef { owner: 40, item: 0 }] };
        let mut bytes = Vec::new();
        record(1, CmdKind::SetConfig(cfg), &mut bytes);
        record(2, CmdKind::Assign { request, incident, worker: 3, selection: Selection::StaticId }, &mut bytes);
        record(3, completion.clone(), &mut bytes);
        record(4, completion, &mut bytes);
        std::fs::write(path.join("log.bin"), &bytes).unwrap();
        let result = audit(&path).unwrap();
        assert_eq!((result["accepted_completions_checked"].as_u64(), result["duplicates_ignored"].as_u64()), (Some(1), Some(1)));
        clean(&path);
    }

    /// Design log D90: a late bid can leave two starts of one attempt (counted), and the outcome can be
    /// recorded twice (a copy); two different plans taken for one request make the log unsafe.
    #[test]
    fn counts_directory_mode_records_and_refuses_two_taken_plans() {
        use rescuemesh::directory::msg::ResourceRef;
        let path = fixture("taken");
        let request = RequestId { client: 42, seq: 1 };
        let incident = IncidentSpec { reporter: 42, category: Category::Flooding, zone: 100, severity: 3, created_ms: 100, ttl_ms: 10000 };
        let started = |worker| CmdKind::Started { request, attempt: 1, worker, incident: incident.clone() };
        let taken = |worker, claimed| CmdKind::Taken { request, attempt: 1, worker, plan: Plan::default(), claimed };
        let mut bytes = Vec::new();
        record(1, started(2), &mut bytes);
        record(2, started(3), &mut bytes);
        record(3, taken(3, vec![ResourceRef { owner: 40, item: 0 }]), &mut bytes);
        record(4, taken(3, vec![]), &mut bytes);
        std::fs::write(path.join("log.bin"), &bytes).unwrap();
        let result = audit(&path).unwrap();
        let n = |k: &str| result[k].as_u64();
        assert_eq!((n("started_records"), n("attempts_started_twice"), n("taken_records"), n("taken_copies")), (Some(2), Some(1), Some(1), Some(1)));
        record(5, taken(2, vec![]), &mut bytes);
        std::fs::write(path.join("log.bin"), &bytes).unwrap();
        assert!(audit(&path).unwrap_err().contains("two different plans"));
        clean(&path);
    }

    #[test]
    fn refuses_a_gap_and_a_damaged_record_instead_of_reporting_a_safe_replay() {
        let path = fixture("damaged");
        let mut bytes = Vec::new();
        record(2, CmdKind::Noop, &mut bytes);
        std::fs::write(path.join("log.bin"), &bytes).unwrap();
        assert!(audit(&path).unwrap_err().contains("noncontiguous"));
        bytes[8] ^= 1;
        std::fs::write(path.join("log.bin"), &bytes).unwrap();
        assert!(audit(&path).unwrap_err().contains("damaged record"));
        clean(&path);
    }
}
