//! Read-only audit of a stopped node's snapshot and retained log. This does not change files.
//! The replay uses the production state machine; independent predicates check that a completion
//! is accepted only for its current attempt and free resources at the recorded versions.
use std::collections::BTreeSet;
use std::path::Path;

use rescuemesh::raft::Entry;
use rescuemesh::sm::StateMachine;
use rescuemesh::types::*;
use rescuemesh::util::fnv64;
use serde::Deserialize;
use serde_json::json;

#[derive(Deserialize)]
struct Snapshot {
    index: Index,
    term: Term,
    base_index: Index,
    base_term: Term,
    data: Vec<u8>,
}

fn audit(directory: &Path) -> Result<serde_json::Value, String> {
    let mut sm = StateMachine::new(&[1, 2, 3]);
    let mut snapshot_index = 0;
    let snapshot_path = directory.join("snapshot.bin");
    if snapshot_path.exists() {
        let bytes = std::fs::read(snapshot_path).map_err(|e| e.to_string())?;
        let snap: Snapshot = bincode::deserialize(&bytes).map_err(|e| e.to_string())?;
        if snap.base_index > snap.index || snap.base_term > snap.term {
            return Err("invalid snapshot boundary".into());
        }
        sm = StateMachine::restore(&snap.data);
        if sm.applied != snap.index {
            return Err("snapshot index disagrees with its state".into());
        }
        snapshot_index = snap.index;
    }
    let bytes = std::fs::read(directory.join("log.bin")).map_err(|e| e.to_string())?;
    let mut position = 0;
    let mut entries = 0u64;
    let (mut accepted, mut conflicts, mut stale, mut duplicates) = (0u64, 0u64, 0u64, 0u64);
    while position < bytes.len() {
        if bytes.len() - position < 8 {
            return Err(format!("incomplete record header at {position}"));
        }
        let length = u32::from_le_bytes(bytes[position..position + 4].try_into().unwrap()) as usize;
        let checksum = u32::from_le_bytes(bytes[position + 4..position + 8].try_into().unwrap());
        let end = position + 8 + length;
        if end > bytes.len() || fnv64(&bytes[position + 8..end]) as u32 != checksum {
            return Err(format!("damaged record at {position}"));
        }
        let entry: Entry = bincode::deserialize(&bytes[position + 8..end]).map_err(|e| e.to_string())?;
        position = end;
        if entry.index <= snapshot_index {
            continue;
        }
        if entry.index != sm.applied + 1 {
            return Err(format!("noncontiguous log at {} after {}", entry.index, sm.applied));
        }
        let valid = if let CmdKind::Complete { request, attempt, plan } = &entry.cmd.kind {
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
        if let CmdKind::Complete { .. } = &entry.cmd.kind {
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
    Ok(json!({"directory": directory, "snapshot_index": snapshot_index, "last_index": sm.applied,
        "retained_entries_replayed": entries, "accepted_completions_checked": accepted,
        "conflicts_rejected": conflicts, "stale_rejected": stale, "duplicates_ignored": duplicates,
        "resources": sm.resources.len(), "requests": sm.requests.len(), "state_hash": sm.hash(), "safe": true,
        "scope": "retained persisted log, possibly including an uncommitted tail; pruned snapshot history is not rechecked"}))
}

fn main() {
    let directories: Vec<String> = std::env::args().skip(1).collect();
    if directories.is_empty() {
        eprintln!("usage: rm-audit-log STOPPED_NODE_RAFT_DIR [...]");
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
        let body = bincode::serialize(&Entry { term: 1, index, cmd: Command { origin: 1, seq: index, ts_ms: 100, kind } }).unwrap();
        bytes.extend_from_slice(&(body.len() as u32).to_le_bytes());
        bytes.extend_from_slice(&(fnv64(&body) as u32).to_le_bytes());
        bytes.extend_from_slice(&body);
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
