//! One entry of the index: what a device knows about one path.

use habilis_network_chunks::{ChunkHash, ChunkMap, Root};
use serde::{Deserialize, Serialize};

use crate::model::{DeviceId, VersionVector};

/// A blake3 digest on the wire: a chunk address or a file root. `ChunkHash` and `Root` stay the
/// in-memory types; this is their serializable form.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct Digest(pub [u8; 32]);

impl From<ChunkHash> for Digest {
    fn from(hash: ChunkHash) -> Self {
        Self(*hash.as_bytes())
    }
}

impl From<Digest> for ChunkHash {
    fn from(digest: Digest) -> Self {
        ChunkHash::from_bytes(digest.0)
    }
}

impl From<Root> for Digest {
    fn from(root: Root) -> Self {
        Self(*root.as_bytes())
    }
}

impl Digest {
    pub fn to_hex(&self) -> String {
        self.0.iter().map(|byte| format!("{byte:02x}")).collect()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum FileKind {
    File,
    Dir,
}

/// What a device knows about one path: the content (chunks and root), the metadata that syncs,
/// and the causal version. A delete is kept as a tombstone (`deleted`), so "deleted" and "never
/// seen" stay apart.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FileInfo {
    /// Relative, `/`-separated path.
    pub name: String,
    pub kind: FileKind,
    pub size: u64,
    /// Modification time in nanoseconds since the Unix epoch.
    pub mtime_ns: i128,
    pub executable: bool,
    pub deleted: bool,
    pub version: VersionVector,
    /// The device that made this version: the conflict tie-break and the conflict-copy name.
    pub modified_by: DeviceId,
    /// The position of this entry in its device's change log. Peers resume from the highest
    /// sequence they have seen, so a reconnect sends only what changed.
    pub sequence: u64,
    /// The chunk addresses in order. Empty for a dir, a tombstone, or an empty file.
    pub chunks: Vec<Digest>,
    /// The commitment to `chunks` and `size`.
    pub root: Digest,
}

impl FileInfo {
    /// The chunk map this entry describes, with its root recomputed and checked, so a peer
    /// cannot send chunks that do not add up to the root it claims.
    pub fn chunk_map(&self) -> Option<ChunkMap> {
        let leaves = self.chunks.iter().copied().map(ChunkHash::from).collect();
        let map = ChunkMap::build_tree(leaves, self.size).ok()?;
        (Digest::from(map.root()) == self.root).then_some(map)
    }

    /// True if two entries hold the same content and synced metadata, whatever their versions.
    /// A rescan that finds a touched but unchanged file must not make a new version.
    pub fn same_content(&self, other: &Self) -> bool {
        self.kind == other.kind
            && self.deleted == other.deleted
            && self.executable == other.executable
            && (self.deleted || self.kind == FileKind::Dir || (self.size == other.size && self.root == other.root))
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    /// A file entry for `bytes`, with an empty version and sequence 0.
    pub fn file(name: &str, bytes: &[u8], device: &DeviceId) -> FileInfo {
        let map = ChunkMap::build(bytes);
        FileInfo {
            name: name.to_owned(),
            kind: FileKind::File,
            size: map.size(),
            mtime_ns: 1,
            executable: false,
            deleted: false,
            version: VersionVector::new(),
            modified_by: device.clone(),
            sequence: 0,
            chunks: map.leaves().iter().copied().map(Digest::from).collect(),
            root: map.root().into(),
        }
    }

    #[test]
    fn chunk_map_recomputes_and_checks_the_root() {
        let device = DeviceId::new("a").unwrap();
        let bytes = vec![7u8; 200 * 1024];
        let mut info = file("x", &bytes, &device);
        let map = info.chunk_map().expect("a consistent entry");
        assert_eq!(map.len(), 4);
        assert!(map.verify(3, &bytes[3 * 64 * 1024..]));

        info.root = Digest([0; 32]);
        assert!(info.chunk_map().is_none(), "a forged root is refused");
        info = file("x", &bytes, &device);
        info.size += 1;
        assert!(
            info.chunk_map().is_none(),
            "a size that does not match the row is refused"
        );
    }

    #[test]
    fn empty_file_has_no_chunks_and_a_valid_map() {
        let info = file("e", b"", &DeviceId::new("a").unwrap());
        assert!(info.chunks.is_empty());
        assert!(info.chunk_map().is_some());
    }

    #[test]
    fn same_content_ignores_version_and_mtime() {
        let a = DeviceId::new("a").unwrap();
        let one = file("x", b"hello", &a);
        let mut touched = one.clone();
        touched.mtime_ns = 99;
        touched.version = VersionVector::new().bumped(&a);
        assert!(one.same_content(&touched));

        let mut chmod = one.clone();
        chmod.executable = true;
        assert!(!one.same_content(&chmod));
        assert!(!one.same_content(&file("x", b"other", &a)));
    }
}
