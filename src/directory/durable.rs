//! Crash-recoverable resource-owner checkpoints. A checkpoint reaches stable
//! storage before any grant may be returned. One OS lock owns a state directory.
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};

use fs2::FileExt;
use serde::{Deserialize, Serialize};

use super::claim::{ClaimTable, ContestBook};
use super::msg::Row;
use crate::util::fnv64;

/// Version 2 added `Row::subscribed` (design log D141); version 3 the owner's contests (D131). Versions 1
/// and 2 are still read.
const MAGIC: &[u8; 8] = b"RMOWNR03";
const MAGIC_V2: &[u8; 8] = b"RMOWNR02";
const MAGIC_V1: &[u8; 8] = b"RMOWNR01";

#[derive(Clone, Serialize, Deserialize)]
pub(crate) struct SavedOwner {
    pub row: Row,
    pub table: ClaimTable,
    /// Saved apart from the table, whose encoding versions 1 and 2 share.
    pub contests: ContestBook,
}

impl SavedOwner {
    pub fn new(row: Row, table: &ClaimTable) -> Self {
        SavedOwner { row, table: table.clone(), contests: table.contests.clone() }
    }

    /// The claim table with its contests in it.
    pub fn table(self) -> (Row, ClaimTable) {
        let mut table = self.table;
        table.contests = self.contests;
        (self.row, table)
    }
}

#[derive(Deserialize)]
struct SavedOwnerV2 {
    row: Row,
    table: ClaimTable,
}

/// A row as version 1 wrote it: without `subscribed`.
#[derive(Deserialize)]
struct RowV1 {
    id: super::msg::ClientId,
    incarnation: u64,
    version: u64,
    role: super::msg::Role,
    zone: crate::types::ZoneId,
    caps: super::msg::Caps,
    addr: String,
    resources: Vec<super::msg::ResourceItem>,
}

#[derive(Deserialize)]
struct SavedOwnerV1 {
    row: RowV1,
    table: ClaimTable,
}

impl From<SavedOwnerV1> for SavedOwner {
    fn from(o: SavedOwnerV1) -> Self {
        let r = o.row;
        let row = Row { id: r.id, incarnation: r.incarnation, version: r.version, role: r.role, zone: r.zone, caps: r.caps, addr: r.addr, resources: r.resources, subscribed: Vec::new() };
        SavedOwner { row, table: o.table, contests: ContestBook::default() }
    }
}

fn checksum_v3(payload: &[u8]) -> u64 {
    let mut all = MAGIC.to_vec();
    all.extend_from_slice(payload);
    fnv64(&all)
}

pub(crate) struct DurableStore {
    dir: PathBuf,
    _lock: File,
    last: Option<Vec<u8>>,
}

impl DurableStore {
    pub fn open(dir: &Path) -> io::Result<Self> {
        // Persist newly created directory entries before any grant can depend
        // on this path surviving a crash. Syncing only the final directory does
        // not persist the entry that names it in its parent.
        #[cfg(unix)]
        let created: Vec<PathBuf> = dir.ancestors().take_while(|p| !p.as_os_str().is_empty() && !p.exists()).map(Path::to_path_buf).collect();
        fs::create_dir_all(dir)?;
        #[cfg(unix)]
        for path in created.iter().rev() {
            let parent = path.parent().filter(|p| !p.as_os_str().is_empty()).unwrap_or_else(|| Path::new("."));
            File::open(parent)?.sync_all()?;
        }
        let existed = dir.join("owner.lock").exists();
        let lock = OpenOptions::new().read(true).write(true).create(true).truncate(false).open(dir.join("owner.lock"))?;
        lock.try_lock_exclusive()?;
        let mut store = Self { dir: dir.to_path_buf(), _lock: lock, last: None };
        if existed && !dir.join("owners.bin").exists() {
            return Err(io::Error::new(io::ErrorKind::InvalidData, "owner checkpoint is missing; refusing to assume grants were empty"));
        }
        if !dir.join("owners.bin").exists() {
            store.save(&[])?;
        }
        Ok(store)
    }

    pub fn load(&self) -> io::Result<Vec<SavedOwner>> {
        let mut file = match File::open(self.dir.join("owners.bin")) {
            Ok(file) => file,
            Err(e) => return Err(e),
        };
        let mut bytes = Vec::new();
        file.read_to_end(&mut bytes)?;
        let invalid = || io::Error::new(io::ErrorKind::InvalidData, "resource-owner checkpoint is corrupt; refusing to forget grants");
        if bytes.len() < 24 || (&bytes[..8] != MAGIC && &bytes[..8] != MAGIC_V2 && &bytes[..8] != MAGIC_V1) {
            return Err(invalid());
        }
        let len = u64::from_le_bytes(bytes[8..16].try_into().unwrap());
        let checksum = u64::from_le_bytes(bytes[16..24].try_into().unwrap());
        // From version 3 the checksum covers the version too, so that a damaged version byte cannot make
        // a checkpoint read as an older version and lose what that version does not hold.
        let expected = if &bytes[..8] == MAGIC { checksum_v3(&bytes[24..]) } else { fnv64(&bytes[24..]) };
        if len != (bytes.len() - 24) as u64 || checksum != expected {
            return Err(invalid());
        }
        let owners: Vec<SavedOwner> = if &bytes[..8] == MAGIC_V1 {
            let old: Vec<SavedOwnerV1> = bincode::deserialize(&bytes[24..]).map_err(|_| invalid())?;
            old.into_iter().map(SavedOwner::from).collect()
        } else if &bytes[..8] == MAGIC_V2 {
            let old: Vec<SavedOwnerV2> = bincode::deserialize(&bytes[24..]).map_err(|_| invalid())?;
            old.into_iter().map(|o| SavedOwner { row: o.row, table: o.table, contests: ContestBook::default() }).collect()
        } else {
            bincode::deserialize(&bytes[24..]).map_err(|_| invalid())?
        };
        for owner in &owners {
            owner.row.check().map_err(|_| invalid())?;
        }
        Ok(owners)
    }

    pub fn save(&mut self, owners: &[SavedOwner]) -> io::Result<()> {
        let payload = bincode::serialize(owners).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
        if self.last.as_ref() == Some(&payload) {
            return Ok(());
        }
        let mut file = File::create(self.dir.join("owners.next"))?;
        file.write_all(MAGIC)?;
        file.write_all(&(payload.len() as u64).to_le_bytes())?;
        file.write_all(&checksum_v3(&payload).to_le_bytes())?;
        file.write_all(&payload)?;
        file.sync_all()?;
        fs::rename(self.dir.join("owners.next"), self.dir.join("owners.bin"))?;
        #[cfg(unix)]
        File::open(&self.dir)?.sync_all()?;
        self.last = Some(payload);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::directory::msg::{Caps, Role};
    use std::sync::atomic::{AtomicUsize, Ordering};
    static NEXT: AtomicUsize = AtomicUsize::new(0);

    fn fixture() -> PathBuf {
        let path = std::env::temp_dir().join(format!("rm-owner-store-{}-{}", std::process::id(), NEXT.fetch_add(1, Ordering::Relaxed)));
        fs::create_dir(&path).unwrap();
        path
    }
    fn owner(id: u64) -> SavedOwner {
        SavedOwner {
            row: Row { id, incarnation: 1, version: 1, role: Role::Resource, zone: 0, caps: Caps::default(), addr: String::new(), resources: vec![], subscribed: vec![] },
            table: ClaimTable::new(1000, 60000),
            contests: ContestBook::default(),
        }
    }
    #[test]
    fn only_one_process_can_own_the_checkpoint_and_drop_releases_it() {
        let path = fixture();
        let store = DurableStore::open(&path).unwrap();
        assert!(DurableStore::open(&path).is_err());
        drop(store);
        assert!(DurableStore::open(&path).is_ok());
        fs::remove_dir_all(path).unwrap();
    }
    #[test]
    fn every_truncation_and_byte_corruption_refuses_to_forget_saved_owners() {
        let path = fixture();
        let mut store = DurableStore::open(&path).unwrap();
        store.save(&[owner(7)]).unwrap();
        let file = path.join("owners.bin");
        let original = fs::read(&file).unwrap();
        for length in 0..original.len() {
            fs::write(&file, &original[..length]).unwrap();
            assert_eq!(store.load().err().unwrap().kind(), io::ErrorKind::InvalidData);
        }
        for i in 0..original.len() {
            let mut bad = original.clone();
            bad[i] ^= 1;
            fs::write(&file, bad).unwrap();
            assert!(store.load().is_err(), "corrupt byte {i}");
        }
        fs::write(&file, original).unwrap();
        assert_eq!(store.load().unwrap()[0].row.id, 7);
        drop(store);
        fs::remove_dir_all(path).unwrap();
    }
    #[test]
    fn a_failed_replacement_keeps_the_previous_checkpoint() {
        let path = fixture();
        let mut store = DurableStore::open(&path).unwrap();
        store.save(&[owner(7)]).unwrap();
        fs::create_dir(path.join("owners.next")).unwrap();
        assert!(store.save(&[owner(8)]).is_err());
        assert_eq!(store.load().unwrap()[0].row.id, 7);
        drop(store);
        fs::remove_dir_all(path).unwrap();
    }
    #[test]
    fn a_version_1_checkpoint_is_still_read() {
        #[derive(Serialize)]
        struct OldRow {
            id: u64,
            incarnation: u64,
            version: u64,
            role: Role,
            zone: u16,
            caps: Caps,
            addr: String,
            resources: Vec<crate::directory::msg::ResourceItem>,
        }
        #[derive(Serialize)]
        struct OldOwner {
            row: OldRow,
            table: ClaimTable,
        }
        let path = fixture();
        let store = DurableStore::open(&path).unwrap();
        let old = vec![OldOwner { row: OldRow { id: 9, incarnation: 3, version: 4, role: Role::Resource, zone: 2, caps: Caps(1), addr: "h:1".into(), resources: vec![] }, table: ClaimTable::new(1000, 60000) }];
        let payload = bincode::serialize(&old).unwrap();
        let mut bytes = MAGIC_V1.to_vec();
        bytes.extend_from_slice(&(payload.len() as u64).to_le_bytes());
        bytes.extend_from_slice(&fnv64(&payload).to_le_bytes());
        bytes.extend_from_slice(&payload);
        fs::write(path.join("owners.bin"), bytes).unwrap();
        let loaded = store.load().unwrap();
        assert_eq!((loaded[0].row.id, loaded[0].row.key(), loaded[0].row.zone, loaded[0].row.subscribed.len()), (9, (3, 4), 2, 0));
        drop(store);
        fs::remove_dir_all(path).unwrap();
    }
    #[test]
    fn a_missing_checkpoint_is_not_mistaken_for_a_fresh_owner() {
        let path = fixture();
        let store = DurableStore::open(&path).unwrap();
        drop(store);
        fs::remove_file(path.join("owners.bin")).unwrap();
        assert!(DurableStore::open(&path).is_err());
        fs::remove_dir_all(path).unwrap();
    }
    #[test]
    fn a_recreated_lock_file_does_not_erase_an_existing_checkpoint() {
        let path = fixture();
        let mut store = DurableStore::open(&path).unwrap();
        store.save(&[owner(7)]).unwrap();
        drop(store);
        fs::remove_file(path.join("owner.lock")).unwrap();
        let recovered = DurableStore::open(&path).unwrap();
        assert_eq!(recovered.load().unwrap()[0].row.id, 7);
        drop(recovered);
        fs::remove_dir_all(path).unwrap();
    }
}
