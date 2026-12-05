//! The engine's hands on a real folder: scan, read chunks, stage, commit, remove.
//!
//! Everything the engine asks for is checked against the disk first (`Expect`), so a local edit
//! made after the engine decided is never overwritten. Partial files live in
//! `<folder>/.agent-knowledge/staging/` until they are complete and verified.

use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use agent_sync::engine::{Expect, Observed, Outcome, is_safe_path};
use agent_sync::file::{Digest, FileKind};
use agent_sync::index::Index;
use habilis_network_chunks::{CHUNK_BYTES_USIZE, ChunkMapBuilder};

/// The engine's own dir inside a synced folder. Hidden, so it never syncs.
pub const META_DIR: &str = ".agent-knowledge";

pub struct Disk {
    root: PathBuf,
}

/// What a scan saw, and how much of it had to be hashed.
pub struct Scan {
    pub observed: Vec<Observed>,
    /// Paths that exist but could not be read (permissions, a file in use). They are neither
    /// changes nor deletions: the engine must leave their entries alone.
    pub skipped: Vec<String>,
    pub walked: usize,
    pub rehashed: usize,
}

impl Disk {
    /// A disk over `root`, with the metadata dirs created.
    ///
    /// Refuses a metadata dir (or staging dir) that is a symlink: the cleanup below must never
    /// delete outside the folder.
    pub fn open(root: PathBuf) -> io::Result<Self> {
        let disk = Self { root };
        let meta = disk.meta_dir();
        let staging = disk.staging_dir();
        for dir in [&meta, &staging] {
            if fs::symlink_metadata(dir).is_ok_and(|m| m.file_type().is_symlink()) {
                return Err(io::Error::other(format!("{} is a symlink", dir.display())));
            }
        }
        fs::create_dir_all(&staging)?;
        Ok(disk)
    }

    /// Remove staging files left by a crash. Call it only while holding the folder lock: another
    /// process syncing this folder would lose its partial files.
    pub fn clear_staging(&self) -> io::Result<()> {
        let staging = self.staging_dir();
        fs::remove_dir_all(&staging)?;
        fs::create_dir_all(&staging)
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    pub fn meta_dir(&self) -> PathBuf {
        self.root.join(META_DIR)
    }

    fn staging_dir(&self) -> PathBuf {
        self.meta_dir().join("staging")
    }

    /// The staging file for `path`: a hash of the path, so any name fits.
    fn staging_path(&self, path: &str) -> PathBuf {
        let digest = Digest::from(habilis_network_chunks::chunk_hash(path.as_bytes()));
        self.staging_dir().join(digest.to_hex())
    }

    /// The real path for a relative engine path, or `None` if it could leave the folder: a path
    /// with an unsafe component, or one that passes through a symlink (a symlinked dir inside the
    /// folder would point a write or a read outside it).
    fn resolve(&self, path: &str) -> Option<PathBuf> {
        if !is_safe_path(path) {
            return None;
        }
        let mut current = self.root.clone();
        for part in path.split('/') {
            current.push(part);
            match fs::symlink_metadata(&current) {
                Ok(meta) if meta.file_type().is_symlink() => return None,
                Ok(_) => {}
                // Nothing exists from here down, so nothing below can be a symlink.
                Err(_) => break,
            }
        }
        Some(self.root.join(path))
    }

    /// Walk the folder. A file whose size and mtime match its entry in `index` keeps that entry's
    /// chunks without being read again: the index doubles as the stat cache. Hidden entries are
    /// skipped (the engine ignores them anyway), and so are symlinks.
    pub fn scan(&self, index: &Index) -> io::Result<Scan> {
        let mut scan = Scan {
            observed: Vec::new(),
            skipped: Vec::new(),
            walked: 0,
            rehashed: 0,
        };
        let mut stack = vec![self.root.clone()];
        while let Some(dir) = stack.pop() {
            let entries = match fs::read_dir(&dir) {
                Ok(entries) => entries,
                // A dir can vanish between the listing and the read.
                Err(error) if error.kind() == io::ErrorKind::NotFound => continue,
                Err(error) => return Err(error),
            };
            for entry in entries {
                let entry = entry?;
                if entry.file_name().to_string_lossy().starts_with('.') {
                    continue;
                }
                let path = entry.path();
                let Some(name) = self.relative(&path) else { continue };
                let Ok(meta) = fs::symlink_metadata(&path) else {
                    // It was listed, so it exists: unreadable is not deleted.
                    scan.skipped.push(name);
                    continue;
                };
                if meta.is_dir() {
                    stack.push(path);
                    scan.observed.push(Observed {
                        name,
                        kind: FileKind::Dir,
                        size: 0,
                        mtime_ns: 0,
                        executable: false,
                        chunks: Vec::new(),
                        root: Digest([0; 32]),
                    });
                } else if meta.is_file() {
                    scan.walked += 1;
                    let mtime_ns = mtime_ns(&meta);
                    let executable = is_executable(&meta);
                    let cached = index
                        .get(&name)
                        .filter(|info| !info.deleted && info.size == meta.len() && info.mtime_ns == mtime_ns);
                    let (chunks, root, size) = match cached {
                        Some(info) => (info.chunks.clone(), info.root, info.size),
                        None => {
                            let Ok((chunks, root, size)) = hash_file(&path) else {
                                scan.skipped.push(name);
                                continue;
                            };
                            scan.rehashed += 1;
                            (chunks, root, size)
                        }
                    };
                    scan.observed.push(Observed {
                        name,
                        kind: FileKind::File,
                        size,
                        mtime_ns,
                        executable,
                        chunks,
                        root,
                    });
                }
            }
        }
        Ok(scan)
    }

    fn relative(&self, path: &Path) -> Option<String> {
        let rel = path.strip_prefix(&self.root).ok()?;
        let parts: Vec<&str> = rel
            .components()
            .map(|c| c.as_os_str().to_str())
            .collect::<Option<_>>()?;
        Some(parts.join("/"))
    }

    pub fn read_chunk(&self, path: &str, offset: u64, len: u64) -> Option<Vec<u8>> {
        let mut file = File::open(self.resolve(path)?).ok()?;
        file.seek(SeekFrom::Start(offset)).ok()?;
        let mut bytes = Vec::with_capacity(len as usize);
        file.take(len).read_to_end(&mut bytes).ok()?;
        Some(bytes)
    }

    pub fn stage(&self, path: &str, size: u64) -> io::Result<()> {
        let file = File::create(self.staging_path(path))?;
        file.set_len(size)
    }

    pub fn write(&self, path: &str, offset: u64, data: &[u8]) -> io::Result<()> {
        let mut file = OpenOptions::new().write(true).open(self.staging_path(path))?;
        file.seek(SeekFrom::Start(offset))?;
        file.write_all(data)
    }

    pub fn unstage(&self, path: &str) {
        let _ = fs::remove_file(self.staging_path(path));
    }

    /// True if `path` holds what `expect` says. A file is always rehashed: this guards a
    /// replace or a delete, and an edit that kept the size and mtime must still stop it.
    fn matches(&self, path: &Path, expect: &Expect) -> bool {
        let meta = fs::symlink_metadata(path);
        match expect {
            Expect::Absent => meta.is_err(),
            Expect::Dir => meta.is_ok_and(|meta| meta.is_dir()),
            Expect::File(root) => {
                meta.is_ok_and(|meta| meta.is_file()) && hash_file(path).is_ok_and(|(_, got, _)| &got == root)
            }
        }
    }

    /// Where a file is parked while its path changes hands, so a failed step can put it back.
    fn displaced_path(&self, path: &str) -> PathBuf {
        let mut displaced = self.staging_path(path).into_os_string();
        displaced.push(".displaced");
        PathBuf::from(displaced)
    }

    /// Move the staged file into place, after checking `expect`. A conflict copy takes the
    /// current file first. The staged file is made ready before the live path is touched, and a
    /// failed install puts the original back, so a failure never looks like a deletion.
    pub fn commit(
        &self,
        path: &str,
        expect: &Expect,
        conflict_copy: Option<&str>,
        mtime_ns: i128,
        executable: bool,
    ) -> Outcome {
        let Some(target) = self.resolve(path) else {
            return Outcome::Failed;
        };
        let copy = match conflict_copy {
            None => None,
            Some(copy) => match self.resolve(copy) {
                Some(copy) => Some(copy),
                None => return Outcome::Failed,
            },
        };
        if !self.matches(&target, expect) {
            return Outcome::Changed;
        }
        let staged = self.staging_path(path);
        // 1. Prepare the staged file: nothing live has changed if this fails.
        let prepared = (|| -> io::Result<()> {
            let file = OpenOptions::new().write(true).open(&staged)?;
            set_executable(&file, executable)?;
            file.set_modified(system_time(mtime_ns))?;
            if let Some(parent) = target.parent() {
                fs::create_dir_all(parent)?;
            }
            Ok(())
        })();
        if prepared.is_err() {
            return Outcome::Failed;
        }
        // 2. Move what is there out of the way, 3. install, and on failure put it back.
        match expect {
            Expect::Absent => match fs::rename(&staged, &target) {
                Ok(()) => Outcome::Done,
                Err(_) => Outcome::Failed,
            },
            Expect::Dir => {
                // Fails on a non-empty dir: a file created inside it since keeps it.
                if fs::remove_dir(&target).is_err() {
                    return Outcome::Failed;
                }
                match fs::rename(&staged, &target) {
                    Ok(()) => Outcome::Done,
                    Err(_) => {
                        let _ = fs::create_dir(&target);
                        Outcome::Failed
                    }
                }
            }
            Expect::File(_) => {
                let parked = match &copy {
                    Some(copy) => match rename_noreplace(&target, copy) {
                        Ok(parked) => parked,
                        Err(_) => return Outcome::Failed,
                    },
                    None => {
                        let parked = self.displaced_path(path);
                        if fs::rename(&target, &parked).is_err() {
                            return Outcome::Failed;
                        }
                        parked
                    }
                };
                match fs::rename(&staged, &target) {
                    Ok(()) => {
                        if copy.is_none() {
                            let _ = fs::remove_file(&parked);
                        }
                        Outcome::Done
                    }
                    Err(_) => {
                        let _ = fs::rename(&parked, &target);
                        Outcome::Failed
                    }
                }
            }
        }
    }

    /// Create the dir `path`. A file in the way is parked first and only dropped (or kept as
    /// the conflict copy) once the dir exists; on failure it is put back.
    pub fn make_dir(&self, path: &str, expect: &Expect, conflict_copy: Option<&str>) -> Outcome {
        let Some(target) = self.resolve(path) else {
            return Outcome::Failed;
        };
        let copy = match conflict_copy {
            None => None,
            Some(copy) => match self.resolve(copy) {
                Some(copy) => Some(copy),
                None => return Outcome::Failed,
            },
        };
        if !self.matches(&target, expect) {
            return Outcome::Changed;
        }
        if !matches!(expect, Expect::File(_)) {
            return if fs::create_dir_all(&target).is_ok() {
                Outcome::Done
            } else {
                Outcome::Failed
            };
        }
        let parked = self.displaced_path(path);
        if fs::rename(&target, &parked).is_err() {
            return Outcome::Failed;
        }
        if fs::create_dir_all(&target).is_err() {
            let _ = fs::rename(&parked, &target);
            return Outcome::Failed;
        }
        match &copy {
            // A file losing a conflict to a dir is kept as its conflict copy.
            Some(copy) => {
                if rename_noreplace(&parked, copy).is_err() {
                    // The dir is in place; keep the file inside the metadata dir rather than lose it.
                    return Outcome::Failed;
                }
            }
            None => {
                let _ = fs::remove_file(&parked);
            }
        }
        Outcome::Done
    }

    pub fn remove(&self, path: &str, expect: &Expect) -> Outcome {
        let Some(target) = self.resolve(path) else {
            return Outcome::Failed;
        };
        if !self.matches(&target, expect) {
            return Outcome::Changed;
        }
        let result = match expect {
            Expect::Dir => fs::remove_dir(&target),
            Expect::File(_) => fs::remove_file(&target),
            Expect::Absent => Ok(()),
        };
        if result.is_ok() { Outcome::Done } else { Outcome::Failed }
    }
}

/// Move the file `from` to `to`, or to the first free `stem-N.ext` beside it, never replacing
/// anything: a hard link fails if the name is taken, even if another process takes it between a
/// check and the move. Returns where the file went.
fn rename_noreplace(from: &Path, to: &Path) -> io::Result<PathBuf> {
    let name = to
        .file_name()
        .map(|name| name.to_string_lossy().into_owned())
        .unwrap_or_default();
    let (stem, ext) = match name.rfind('.') {
        Some(dot) if dot > 0 => (&name[..dot], &name[dot..]),
        _ => (name.as_str(), ""),
    };
    for n in 0..10_000 {
        let candidate = if n == 0 {
            to.to_path_buf()
        } else {
            to.with_file_name(format!("{stem}-{n}{ext}"))
        };
        match fs::hard_link(from, &candidate) {
            Ok(()) => {
                fs::remove_file(from)?;
                return Ok(candidate);
            }
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => continue,
            Err(error) => return Err(error),
        }
    }
    Err(io::Error::other("no free conflict-copy name"))
}

/// The chunk addresses, root and size of a file, read in 64 KiB pieces.
pub fn hash_file(path: &Path) -> io::Result<(Vec<Digest>, Digest, u64)> {
    let mut file = File::open(path)?;
    let mut builder = ChunkMapBuilder::new();
    let mut buffer = vec![0u8; CHUNK_BYTES_USIZE];
    loop {
        let mut filled = 0;
        while filled < buffer.len() {
            let read = file.read(&mut buffer[filled..])?;
            if read == 0 {
                break;
            }
            filled += read;
        }
        if filled == 0 {
            break;
        }
        builder.push(&buffer[..filled]);
        if filled < buffer.len() {
            break;
        }
    }
    let map = builder.finish();
    Ok((
        map.leaves().iter().copied().map(Digest::from).collect(),
        map.root().into(),
        map.size(),
    ))
}

fn mtime_ns(meta: &fs::Metadata) -> i128 {
    meta.modified()
        .ok()
        .and_then(|time| time.duration_since(UNIX_EPOCH).ok())
        .map_or(0, |elapsed| elapsed.as_nanos() as i128)
}

fn system_time(mtime_ns: i128) -> SystemTime {
    let nanos = u64::try_from(mtime_ns.max(0)).unwrap_or(u64::MAX);
    UNIX_EPOCH + Duration::from_nanos(nanos)
}

#[cfg(unix)]
fn is_executable(meta: &fs::Metadata) -> bool {
    use std::os::unix::fs::PermissionsExt;
    meta.permissions().mode() & 0o111 != 0
}

#[cfg(not(unix))]
fn is_executable(_: &fs::Metadata) -> bool {
    false
}

#[cfg(unix)]
fn set_executable(file: &File, executable: bool) -> io::Result<()> {
    use std::os::unix::fs::PermissionsExt;
    let mut permissions = file.metadata()?.permissions();
    let mode = permissions.mode();
    permissions.set_mode(if executable { mode | 0o111 } else { mode & !0o111 });
    file.set_permissions(permissions)
}

#[cfg(not(unix))]
fn set_executable(_: &File, _: bool) -> io::Result<()> {
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use agent_sync::model::DeviceId;

    fn disk() -> (tempfile::TempDir, Disk) {
        let dir = tempfile::tempdir().unwrap();
        let disk = Disk::open(dir.path().to_path_buf()).unwrap();
        (dir, disk)
    }

    #[test]
    fn scan_skips_hidden_and_reports_dirs_and_files() {
        let (dir, disk) = disk();
        fs::create_dir_all(dir.path().join("sub/.git")).unwrap();
        fs::write(dir.path().join("sub/a.md"), "a").unwrap();
        fs::write(dir.path().join("sub/.git/x"), "x").unwrap();
        fs::write(dir.path().join(".swp"), "x").unwrap();
        let index = Index::new(DeviceId::new("a").unwrap(), 1);
        let scan = disk.scan(&index).unwrap();
        let mut names: Vec<_> = scan.observed.iter().map(|o| (o.name.as_str(), o.kind)).collect();
        names.sort_by_key(|(name, _)| *name);
        assert_eq!(names, [("sub", FileKind::Dir), ("sub/a.md", FileKind::File)]);
        assert_eq!((scan.walked, scan.rehashed), (1, 1));
    }

    #[test]
    fn commit_checks_expect_and_keeps_a_conflict_copy() {
        let (dir, disk) = disk();
        fs::write(dir.path().join("x.md"), "local").unwrap();
        let (_, local_root, _) = hash_file(&dir.path().join("x.md")).unwrap();

        disk.stage("x.md", 6).unwrap();
        disk.write("x.md", 0, b"remote").unwrap();
        assert_eq!(disk.commit("x.md", &Expect::Absent, None, 1, false), Outcome::Changed);
        assert_eq!(
            disk.commit(
                "x.md",
                &Expect::File(local_root),
                Some("x.copy.md"),
                1_000_000_000,
                true
            ),
            Outcome::Done
        );
        assert_eq!(fs::read_to_string(dir.path().join("x.md")).unwrap(), "remote");
        assert_eq!(fs::read_to_string(dir.path().join("x.copy.md")).unwrap(), "local");
        let meta = fs::metadata(dir.path().join("x.md")).unwrap();
        assert_eq!(mtime_ns(&meta), 1_000_000_000);
        assert!(is_executable(&meta));
    }

    #[test]
    fn remove_refuses_a_changed_file_and_a_full_dir() {
        let (dir, disk) = disk();
        fs::create_dir_all(dir.path().join("d")).unwrap();
        fs::write(dir.path().join("d/f"), "f").unwrap();
        assert_eq!(disk.remove("d/f", &Expect::File(Digest([0; 32]))), Outcome::Changed);
        assert_eq!(disk.remove("d", &Expect::Dir), Outcome::Failed);
        let (_, root, _) = hash_file(&dir.path().join("d/f")).unwrap();
        assert_eq!(disk.remove("d/f", &Expect::File(root)), Outcome::Done);
        assert_eq!(disk.remove("d", &Expect::Dir), Outcome::Done);
        assert!(disk.read_chunk("../etc/passwd", 0, 10).is_none());
    }

    #[cfg(unix)]
    #[test]
    fn a_path_through_a_symlink_is_refused() {
        let (dir, disk) = disk();
        let outside = tempfile::tempdir().unwrap();
        fs::write(outside.path().join("secret"), "s").unwrap();
        std::os::unix::fs::symlink(outside.path(), dir.path().join("link")).unwrap();
        assert!(disk.read_chunk("link/secret", 0, 1).is_none());
        disk.stage("link/new", 1).unwrap();
        assert_eq!(
            disk.commit("link/new", &Expect::Absent, None, 0, false),
            Outcome::Failed
        );
        assert!(!outside.path().join("new").exists());
    }

    #[test]
    fn a_conflict_copy_never_overwrites_an_existing_file() {
        let (dir, disk) = disk();
        fs::write(dir.path().join("x.md"), "local").unwrap();
        fs::write(dir.path().join("x.copy.md"), "already here").unwrap();
        let (_, root, _) = hash_file(&dir.path().join("x.md")).unwrap();
        disk.stage("x.md", 6).unwrap();
        disk.write("x.md", 0, b"remote").unwrap();
        let outcome = disk.commit("x.md", &Expect::File(root), Some("x.copy.md"), 0, false);
        assert_eq!(outcome, Outcome::Done);
        assert_eq!(
            fs::read_to_string(dir.path().join("x.copy.md")).unwrap(),
            "already here"
        );
        assert_eq!(fs::read_to_string(dir.path().join("x.copy-1.md")).unwrap(), "local");
    }

    #[test]
    fn an_unreadable_file_is_skipped_not_dropped() {
        let (dir, disk) = disk();
        fs::write(dir.path().join("ok.md"), "ok").unwrap();
        fs::write(dir.path().join("locked.md"), "secret").unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(dir.path().join("locked.md"), fs::Permissions::from_mode(0o000)).unwrap();
            if fs::read(dir.path().join("locked.md")).is_ok() {
                return; // running as root: permissions do not apply
            }
            let index = Index::new(agent_sync::model::DeviceId::new("a").unwrap(), 1);
            let scan = disk.scan(&index).unwrap();
            assert_eq!(scan.skipped, ["locked.md"]);
            assert!(scan.observed.iter().all(|o| o.name != "locked.md"));
            fs::set_permissions(dir.path().join("locked.md"), fs::Permissions::from_mode(0o644)).unwrap();
        }
    }

    #[cfg(unix)]
    #[test]
    fn a_symlinked_metadata_dir_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let outside = tempfile::tempdir().unwrap();
        fs::create_dir_all(outside.path().join("staging")).unwrap();
        fs::write(outside.path().join("staging/keep"), "keep").unwrap();
        std::os::unix::fs::symlink(outside.path(), dir.path().join(META_DIR)).unwrap();
        assert!(Disk::open(dir.path().to_path_buf()).is_err());
        assert!(
            outside.path().join("staging/keep").exists(),
            "nothing outside the folder is removed"
        );
    }

    #[test]
    fn a_failed_install_puts_the_original_back() {
        let (dir, disk) = disk();
        fs::write(dir.path().join("x.md"), "local").unwrap();
        let (_, root, _) = hash_file(&dir.path().join("x.md")).unwrap();
        // Nothing staged: the install step cannot happen.
        assert_eq!(
            disk.commit("x.md", &Expect::File(root), Some("x.copy.md"), 0, false),
            Outcome::Failed
        );
        assert_eq!(fs::read_to_string(dir.path().join("x.md")).unwrap(), "local");
        assert!(!dir.path().join("x.copy.md").exists());
    }

    #[test]
    fn open_clears_leftover_staging() {
        let dir = tempfile::tempdir().unwrap();
        let staging = dir.path().join(META_DIR).join("staging");
        fs::create_dir_all(&staging).unwrap();
        fs::write(staging.join("partial"), "half").unwrap();
        Disk::open(dir.path().to_path_buf()).unwrap().clear_staging().unwrap();
        assert_eq!(fs::read_dir(&staging).unwrap().count(), 0);
    }

    #[test]
    fn hash_file_matches_the_chunk_map() {
        let dir = tempfile::tempdir().unwrap();
        let bytes: Vec<u8> = (0..200_000u32).map(|i| i as u8).collect();
        fs::write(dir.path().join("f"), &bytes).unwrap();
        let (chunks, root, size) = hash_file(&dir.path().join("f")).unwrap();
        let map = habilis_network_chunks::ChunkMap::build(&bytes);
        assert_eq!(size, 200_000);
        assert_eq!(chunks.len(), 4);
        assert_eq!(root, Digest::from(map.root()));
    }
}
