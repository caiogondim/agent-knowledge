//! The index: this device's view of every path, plus what each peer has announced.

use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};

use crate::file::FileInfo;
use crate::model::DeviceId;

/// What one peer has announced, and how far into its change log we have read.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PeerIndex {
    pub files: BTreeMap<String, FileInfo>,
    /// The highest sequence of that peer we have applied. On reconnect we ask for what follows.
    pub max_sequence: u64,
    /// The epoch of that peer's index our cursor refers to. A new epoch means the peer lost its
    /// index (a reset, a reinstall): its sequences restarted, so the cursor is void.
    pub epoch: u64,
}

/// This device's index. Serializable as a whole, so a host can persist it and restore it after a
/// restart: the tombstones and cursors in it are what stop a deleted file coming back.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Index {
    device: DeviceId,
    /// Identifies this incarnation of the index. The host picks a random one when it creates a
    /// fresh index and keeps it for as long as the index persists.
    epoch: u64,
    local: BTreeMap<String, FileInfo>,
    /// The last sequence handed out to a local entry.
    sequence: u64,
    peers: BTreeMap<DeviceId, PeerIndex>,
    /// Which present local files hold each chunk. Derived from `local`, so it is not persisted:
    /// [`Index::rebuild`] restores it after deserializing.
    #[serde(skip)]
    chunk_owners: BTreeMap<crate::file::Digest, BTreeSet<String>>,
}

impl Index {
    pub fn new(device: DeviceId, epoch: u64) -> Self {
        Self {
            device,
            epoch,
            local: BTreeMap::new(),
            sequence: 0,
            peers: BTreeMap::new(),
            chunk_owners: BTreeMap::new(),
        }
    }

    /// Rebuild what is derived from the persisted fields. Call after deserializing.
    pub fn rebuild(&mut self) {
        self.chunk_owners.clear();
        let entries: Vec<(String, Vec<crate::file::Digest>)> = self
            .local
            .values()
            .filter(|info| !info.deleted)
            .map(|info| (info.name.clone(), info.chunks.clone()))
            .collect();
        for (name, chunks) in entries {
            self.own_chunks(&name, &chunks);
        }
    }

    fn own_chunks(&mut self, name: &str, chunks: &[crate::file::Digest]) {
        for chunk in chunks {
            self.chunk_owners.entry(*chunk).or_default().insert(name.to_owned());
        }
    }

    fn disown_chunks(&mut self, name: &str) {
        let Some(previous) = self.local.get(name) else { return };
        for chunk in previous.chunks.clone() {
            if let Some(owners) = self.chunk_owners.get_mut(&chunk) {
                owners.remove(name);
                if owners.is_empty() {
                    self.chunk_owners.remove(&chunk);
                }
            }
        }
    }

    pub fn epoch(&self) -> u64 {
        self.epoch
    }

    /// Start a new incarnation of this index, keeping its entries. For an index that may have
    /// lost its last changes (a crash before a save): a new epoch is a new actor, so no counter
    /// it already announced is handed out again for other bytes, and peers resend their indexes
    /// in full because our cursors may have rolled back.
    pub fn rotate_epoch(&mut self, epoch: u64) {
        self.epoch = epoch;
        let peers: Vec<DeviceId> = self.peers.keys().cloned().collect();
        for peer in peers {
            let epoch = self.peers[&peer].epoch;
            self.reset_peer(&peer, epoch);
        }
    }

    /// Forget what every peer announced, keeping our own entries: for an index reused on another
    /// mesh, whose peers must not replay the old mesh's announcements.
    pub fn forget_peers(&mut self) {
        self.peers.clear();
    }

    /// Who bumps version vectors: this device in this incarnation of its index. A device that
    /// lost its index starts counting again under a new actor, so a counter it hands out can
    /// never collide with one it handed out before the reset.
    pub fn actor(&self) -> DeviceId {
        DeviceId::new(format!("{}-{:016x}", self.device, self.epoch)).expect("a device id plus hex is a device id")
    }

    pub fn device(&self) -> &DeviceId {
        &self.device
    }

    pub fn get(&self, name: &str) -> Option<&FileInfo> {
        self.local.get(name)
    }

    pub fn files(&self) -> impl Iterator<Item = &FileInfo> {
        self.local.values()
    }

    pub fn max_sequence(&self) -> u64 {
        self.sequence
    }

    /// Record a change this device made. `observed` carries the content and metadata a scan saw;
    /// its version, sequence and author are filled in here. Returns the new entry, or `None` if
    /// nothing that syncs changed (a touch, a rescan).
    pub fn record_local(&mut self, mut observed: FileInfo) -> Option<&FileInfo> {
        let previous = self.local.get(&observed.name);
        if previous.is_some_and(|previous| previous.same_content(&observed)) {
            return None;
        }
        if previous.is_none() && observed.deleted {
            // Deleting a path nobody ever announced needs no tombstone.
            return None;
        }
        let base = previous.map(|previous| previous.version.clone()).unwrap_or_default();
        observed.version = base.bumped(&self.actor());
        observed.modified_by = self.device.clone();
        Some(self.commit(observed))
    }

    /// Adopt a peer's version of a path as ours, keeping its version vector (not bumping it), so
    /// it reaches our other peers with its causal history intact.
    pub fn adopt(&mut self, remote: FileInfo) -> &FileInfo {
        self.commit(remote)
    }

    /// Record a resolved conflict: the winner's content under a version that has seen both sides,
    /// bumped by us so it supersedes both.
    pub fn resolve(&mut self, mut winner: FileInfo, loser: &FileInfo) -> &FileInfo {
        winner.version = winner.version.merged(&loser.version).bumped(&self.actor());
        self.commit(winner)
    }

    fn commit(&mut self, mut info: FileInfo) -> &FileInfo {
        self.sequence += 1;
        info.sequence = self.sequence;
        let name = info.name.clone();
        self.disown_chunks(&name);
        if !info.deleted {
            self.own_chunks(&name, &info.chunks);
        }
        self.local.insert(name.clone(), info);
        &self.local[&name]
    }

    /// Every local entry with a sequence after `after`, in sequence order: the delta a peer that
    /// has seen up to `after` needs.
    pub fn since(&self, after: u64) -> Vec<FileInfo> {
        let mut changed: Vec<FileInfo> = self
            .local
            .values()
            .filter(|info| info.sequence > after)
            .cloned()
            .collect();
        changed.sort_by_key(|info| info.sequence);
        changed
    }

    pub fn peer(&self, device: &DeviceId) -> Option<&PeerIndex> {
        self.peers.get(device)
    }

    /// Forget what a peer announced: its index restarted under `epoch`, or it is about to send
    /// its whole index again.
    pub fn reset_peer(&mut self, device: &DeviceId, epoch: u64) {
        self.peers.insert(
            device.clone(),
            PeerIndex {
                epoch,
                ..PeerIndex::default()
            },
        );
    }

    /// Every peer and what it announced.
    pub fn peers(&self) -> impl Iterator<Item = (&DeviceId, &PeerIndex)> {
        self.peers.iter()
    }

    /// A local, present file that holds a chunk with this address, and the chunk's position:
    /// where to read it to serve a peer, or to reuse it instead of fetching it.
    pub fn find_chunk(&self, hash: &crate::file::Digest) -> Option<(&FileInfo, usize)> {
        self.chunk_owners.get(hash)?.iter().find_map(|name| {
            let info = self.local.get(name)?;
            let position = info.chunks.iter().position(|chunk| chunk == hash)?;
            Some((info, position))
        })
    }

    /// Store what a peer announced and move its cursor forward.
    pub fn record_peer(&mut self, device: &DeviceId, files: &[FileInfo]) {
        let peer = self.peers.entry(device.clone()).or_default();
        for info in files {
            peer.max_sequence = peer.max_sequence.max(info.sequence);
            peer.files.insert(info.name.clone(), info.clone());
        }
    }

    /// The peers that announced `name` with exactly this content root, so a chunk can be fetched
    /// from any of them, not only the device that made the version.
    pub fn holders(&self, name: &str, root: &crate::file::Digest) -> Vec<DeviceId> {
        self.peers
            .iter()
            .filter(|(_, peer)| {
                peer.files
                    .get(name)
                    .is_some_and(|info| !info.deleted && &info.root == root)
            })
            .map(|(device, _)| device.clone())
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::file::tests::file;
    use crate::model::Causality;

    fn dev(id: &str) -> DeviceId {
        DeviceId::new(id).unwrap()
    }

    #[test]
    fn local_changes_bump_version_and_sequence() {
        let a = dev("a");
        let mut index = Index::new(a.clone(), 1);
        let first = index.record_local(file("x", b"1", &a)).unwrap().clone();
        assert_eq!(first.version.get(&index.actor()), 1);
        assert_eq!(first.sequence, 1);

        let second = index.record_local(file("x", b"2", &a)).unwrap().clone();
        assert_eq!(second.version.get(&index.actor()), 2);
        assert_eq!(second.sequence, 2);
        assert_eq!(second.version.compare(&first.version), Causality::Greater);
    }

    #[test]
    fn an_unchanged_rescan_makes_no_new_version() {
        let a = dev("a");
        let mut index = Index::new(a.clone(), 1);
        index.record_local(file("x", b"1", &a));
        let mut touched = file("x", b"1", &a);
        touched.mtime_ns = 42;
        assert!(index.record_local(touched).is_none());
        assert_eq!(index.max_sequence(), 1);
    }

    #[test]
    fn a_delete_is_a_tombstone_with_a_newer_version() {
        let a = dev("a");
        let mut index = Index::new(a.clone(), 1);
        index.record_local(file("x", b"1", &a));
        let mut gone = file("x", b"", &a);
        gone.deleted = true;
        let tombstone = index.record_local(gone).unwrap().clone();
        assert!(tombstone.deleted);
        assert_eq!(tombstone.version.get(&index.actor()), 2);

        let mut never = file("never-seen", b"", &a);
        never.deleted = true;
        assert!(
            index.record_local(never).is_none(),
            "no tombstone for a path nobody announced"
        );
    }

    #[test]
    fn since_returns_the_delta_in_order() {
        let a = dev("a");
        let mut index = Index::new(a.clone(), 1);
        for name in ["a", "b", "c"] {
            index.record_local(file(name, name.as_bytes(), &a));
        }
        index.record_local(file("a", b"edited", &a));
        let names: Vec<_> = index.since(2).into_iter().map(|info| info.name).collect();
        assert_eq!(names, ["c", "a"]);
        assert!(index.since(index.max_sequence()).is_empty());
    }

    #[test]
    fn adopt_keeps_the_remote_version_and_resequences() {
        let (a, b) = (dev("a"), dev("b"));
        let mut index = Index::new(a, 1);
        let mut remote = file("x", b"from b", &b);
        remote.version = remote.version.bumped(&b);
        remote.sequence = 77;
        let adopted = index.adopt(remote.clone()).clone();
        assert_eq!(adopted.version, remote.version);
        assert_eq!(adopted.sequence, 1, "our own log numbers it");
    }

    #[test]
    fn resolve_supersedes_both_sides() {
        let (a, b) = (dev("a"), dev("b"));
        let mut index = Index::new(a.clone(), 1);
        let base = crate::model::VersionVector::new().bumped(&a);
        let mut ours = file("x", b"ours", &a);
        ours.version = base.bumped(&a);
        let mut theirs = file("x", b"theirs", &b);
        theirs.version = base.bumped(&b);
        let resolved = index.resolve(theirs.clone(), &ours).clone();
        assert_eq!(resolved.version.compare(&ours.version), Causality::Greater);
        assert_eq!(resolved.version.compare(&theirs.version), Causality::Greater);
        assert_eq!(resolved.root, theirs.root);
    }

    #[test]
    fn peers_track_cursor_and_holders() {
        let (a, b, c) = (dev("a"), dev("b"), dev("c"));
        let mut index = Index::new(a, 1);
        let mut on_b = file("x", b"data", &b);
        on_b.sequence = 5;
        let mut on_c = on_b.clone();
        on_c.sequence = 9;
        index.record_peer(&b, std::slice::from_ref(&on_b));
        index.record_peer(&c, std::slice::from_ref(&on_c));
        assert_eq!(index.peer(&b).unwrap().max_sequence, 5);
        assert_eq!(index.peer(&c).unwrap().max_sequence, 9);
        assert_eq!(index.holders("x", &on_b.root), vec![b, c]);
        assert!(index.holders("x", &crate::file::Digest([1; 32])).is_empty());
    }

    #[test]
    fn reset_peer_voids_the_cursor_and_find_chunk_skips_tombstones() {
        let (a, b) = (dev("a"), dev("b"));
        let mut index = Index::new(a.clone(), 1);
        let mut on_b = file("x", b"data", &b);
        on_b.sequence = 5;
        index.record_peer(&b, std::slice::from_ref(&on_b));
        index.reset_peer(&b, 2);
        let peer = index.peer(&b).unwrap();
        assert_eq!((peer.max_sequence, peer.epoch, peer.files.len()), (0, 2, 0));

        let bytes = vec![5u8; 100 * 1024];
        let info = index.record_local(file("big", &bytes, &a)).unwrap().clone();
        let (found, position) = index.find_chunk(&info.chunks[1]).unwrap();
        assert_eq!((found.name.as_str(), position), ("big", 1));
        let mut gone = file("big", b"", &a);
        gone.deleted = true;
        index.record_local(gone);
        assert!(index.find_chunk(&info.chunks[1]).is_none());
    }

    #[test]
    fn index_roundtrips_through_postcard() {
        let a = dev("a");
        let mut index = Index::new(a.clone(), 1);
        index.record_local(file("x", &vec![3u8; 70_000], &a));
        let bytes = postcard::to_allocvec(&index).unwrap();
        let mut back: Index = postcard::from_bytes(&bytes).unwrap();
        back.rebuild();
        assert_eq!(back, index);
    }
}
