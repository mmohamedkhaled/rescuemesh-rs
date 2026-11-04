//! Crash-recoverable resource-owner checkpoints. A checkpoint reaches stable
//! storage before any grant may be returned. One OS lock owns a state directory.
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};

use fs2::FileExt;
use serde::{Deserialize, Serialize};

use super::claim::ClaimTable;
use super::msg::Row;
use crate::util::fnv64;

const MAGIC: &[u8; 8] = b"RMOWNR01";

#[derive(Clone, Serialize, Deserialize)]
pub(crate) struct SavedOwner {
    pub row: Row,
    pub table: ClaimTable,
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
        if bytes.len() < 24 || &bytes[..8] != MAGIC {
            return Err(invalid());
        }
        let len = u64::from_le_bytes(bytes[8..16].try_into().unwrap());
        let checksum = u64::from_le_bytes(bytes[16..24].try_into().unwrap());
        if len != (bytes.len() - 24) as u64 || checksum != fnv64(&bytes[24..]) {
            return Err(invalid());
        }
        let owners: Vec<SavedOwner> = bincode::deserialize(&bytes[24..]).map_err(|_| invalid())?;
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
        file.write_all(&fnv64(&payload).to_le_bytes())?;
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
            row: Row { id, incarnation: 1, version: 1, role: Role::Resource, zone: 0, caps: Caps::default(), addr: String::new(), resources: vec![] },
            table: ClaimTable::new(1000, 60000),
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
