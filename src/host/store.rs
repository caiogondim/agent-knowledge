//! The index on disk: `<folder>/.agent-knowledge/index`, plus the folder's device id, the mesh it
//! syncs with, a lock, and a clean-shutdown marker.
//!
//! The index is what stops a deleted file from coming back after a restart, so it is written
//! atomically (a sibling file, then a rename), loaded before the first scan, and never replaced
//! because it could not be read.

use std::fs::{self, File};
use std::io;
use std::path::{Path, PathBuf};

use agent_sync::index::Index;
use agent_sync::model::DeviceId;

pub struct Store {
    dir: PathBuf,
}

/// Held for as long as one process syncs the folder.
pub struct FolderLock {
    _file: File,
}

impl Store {
    /// The store in `meta_dir` (`<folder>/.agent-knowledge`).
    pub fn new(meta_dir: &Path) -> io::Result<Self> {
        fs::create_dir_all(meta_dir)?;
        Ok(Self {
            dir: meta_dir.to_path_buf(),
        })
    }

    /// Take the folder for this process. A second process on the same folder (another session,
    /// another mount of it) would clear the first one's staging files and write the same index
    /// from a different memory, so it is refused.
    pub fn lock(&self) -> io::Result<FolderLock> {
        let file = File::options()
            .create(true)
            .truncate(false)
            .write(true)
            .open(self.dir.join("lock"))?;
        match file.try_lock() {
            Ok(()) => Ok(FolderLock { _file: file }),
            Err(fs::TryLockError::WouldBlock) => Err(io::Error::other(format!(
                "{} is already synced by another process",
                self.dir.parent().unwrap_or(&self.dir).display()
            ))),
            Err(fs::TryLockError::Error(error)) => Err(error),
        }
    }

    /// This folder's device id: made once, kept in `device`, and the same after every restart, so
    /// version vectors keep naming the same device.
    pub fn device(&self) -> io::Result<DeviceId> {
        let path = self.dir.join("device");
        match fs::read_to_string(&path) {
            Ok(text) => {
                if let Some(device) = DeviceId::new(text.trim()) {
                    return Ok(device);
                }
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(error),
        }
        let id = hex::encode(random_bytes::<8>());
        write_atomic(&path, id.as_bytes())?;
        Ok(DeviceId::new(id).expect("hex is a valid device id"))
    }

    /// The persisted index, or a fresh one with a new epoch when there is none.
    ///
    /// - An index that cannot be read (permissions, I/O) is an error: starting fresh and saving
    ///   over it would lose its tombstones and history.
    /// - An index that does not decode (a format change, a torn file) starts fresh; peers resend
    ///   theirs in full.
    /// - An index left by a process that did not shut down cleanly may be older than what that
    ///   process announced, so it moves to a new epoch (see [`Index::rotate_epoch`]).
    pub fn load(&self, device: &DeviceId) -> io::Result<Index> {
        let clean = self.dir.join("clean");
        let was_clean = clean.exists();
        // Until a clean shutdown writes it again, a crash leaves no marker.
        match fs::remove_file(&clean) {
            Ok(()) => {}
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(error),
        }
        let bytes = match fs::read(self.dir.join("index")) {
            Ok(bytes) => bytes,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(self.fresh(device)),
            Err(error) => return Err(error),
        };
        let Ok(mut index) = postcard::from_bytes::<Index>(&bytes) else {
            return Ok(self.fresh(device));
        };
        if index.device() != device {
            return Ok(self.fresh(device));
        }
        if !was_clean {
            index.rotate_epoch(random_epoch());
        }
        Ok(index)
    }

    fn fresh(&self, device: &DeviceId) -> Index {
        Index::new(device.clone(), random_epoch())
    }

    pub fn save(&self, index: &Index) -> io::Result<()> {
        let bytes = postcard::to_allocvec(index).map_err(io::Error::other)?;
        write_atomic(&self.dir.join("index"), &bytes)
    }

    /// Record a clean shutdown, after the last save.
    pub fn mark_clean(&self) -> io::Result<()> {
        write_atomic(&self.dir.join("clean"), b"")
    }

    /// The mesh this index last synced with, if any.
    pub fn mesh(&self) -> io::Result<Option<String>> {
        match fs::read_to_string(self.dir.join("mesh")) {
            Ok(text) => Ok(Some(text.trim().to_owned())),
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(error) => Err(error),
        }
    }

    pub fn set_mesh(&self, mesh: &str) -> io::Result<()> {
        write_atomic(&self.dir.join("mesh"), mesh.as_bytes())
    }
}

fn write_atomic(path: &Path, bytes: &[u8]) -> io::Result<()> {
    let temp = path.with_extension("tmp");
    fs::write(&temp, bytes)?;
    fs::rename(&temp, path)
}

fn random_epoch() -> u64 {
    u64::from_le_bytes(random_bytes::<8>())
}

fn random_bytes<const N: usize>() -> [u8; N] {
    let mut bytes = [0u8; N];
    getrandom::fill(&mut bytes).expect("the OS has a random source");
    bytes
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn device_id_is_stable_and_a_clean_restart_keeps_the_epoch() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::new(dir.path()).unwrap();
        let device = store.device().unwrap();
        assert_eq!(store.device().unwrap(), device);
        assert_eq!(device.as_str().len(), 16);

        let index = store.load(&device).unwrap();
        store.save(&index).unwrap();
        store.mark_clean().unwrap();
        assert_eq!(store.load(&device).unwrap().epoch(), index.epoch());
    }

    #[test]
    fn a_crash_restart_moves_to_a_new_epoch() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::new(dir.path()).unwrap();
        let device = store.device().unwrap();
        let index = store.load(&device).unwrap();
        store.save(&index).unwrap();
        // No mark_clean: the process died.
        assert_ne!(store.load(&device).unwrap().epoch(), index.epoch());
    }

    #[test]
    fn a_torn_index_starts_fresh_but_an_unreadable_one_is_an_error() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::new(dir.path()).unwrap();
        let device = store.device().unwrap();
        fs::write(dir.path().join("index"), b"garbage").unwrap();
        assert_eq!(store.load(&device).unwrap().max_sequence(), 0);

        fs::remove_file(dir.path().join("index")).unwrap();
        fs::create_dir(dir.path().join("index")).unwrap();
        assert!(
            store.load(&device).is_err(),
            "a read error must not become a fresh index"
        );
    }

    #[test]
    fn a_second_lock_on_one_folder_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::new(dir.path()).unwrap();
        let held = store.lock().unwrap();
        assert!(store.lock().is_err());
        drop(held);
        assert!(store.lock().is_ok());
    }

    #[test]
    fn the_mesh_is_remembered() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::new(dir.path()).unwrap();
        assert_eq!(store.mesh().unwrap(), None);
        store.set_mesh("abc").unwrap();
        assert_eq!(store.mesh().unwrap().as_deref(), Some("abc"));
    }
}
