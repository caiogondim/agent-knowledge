//! The sync engine: a state machine with no I/O.
//!
//! The host tells it what happened (a scan, a peer connected, a message arrived, a chunk was
//! read, a file was committed) and it answers with [`Action`]s to carry out: send a message, read
//! a chunk, stage and commit a file, remove a path, persist the index. Every byte of file content
//! passes through the engine and is checked against its chunk address before it is written.

use std::collections::{BTreeMap, BTreeSet, VecDeque};

use habilis_network_chunks::{CHUNK_BYTES, chunk_hash};

use crate::conflict::{self, Side, Winner};
use crate::file::{Digest, FileInfo, FileKind};
use crate::ignore::Ignore;
use crate::index::Index;
use crate::model::{Causality, DeviceId};
use crate::protocol::{self, Message, PROTOCOL_VERSION};

/// How many chunk requests may be in flight to one peer at once.
const MAX_IN_FLIGHT_PER_PEER: usize = 16;

/// What the host must find at a path before it acts, so a local edit made since the engine
/// decided is never overwritten. If the path holds something else, the host reports
/// [`Outcome::Changed`] and the next scan records the edit as a new local version.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Expect {
    /// Nothing (or a path the host may treat as absent).
    Absent,
    /// A file with this content root.
    File(Digest),
    /// A dir.
    Dir,
}

/// Why the host reads a chunk from disk.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReadPurpose {
    /// To answer a peer's request.
    Serve { peer: DeviceId, id: u64 },
    /// To reuse a chunk we already have instead of fetching it: position `chunk` of the pull
    /// for `path`.
    Reuse { path: String, chunk: usize, pull: u64 },
}

/// A chunk the host must read: `len` bytes at `offset` of the local file `path`, expected to
/// hash to `hash`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChunkRead {
    pub purpose: ReadPurpose,
    pub path: String,
    pub offset: u64,
    pub len: u64,
    pub hash: Digest,
}

/// Something the engine wants observed, for logs and tests.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Event {
    Indexed {
        path: String,
        deleted: bool,
        sequence: u64,
    },
    IndexSent {
        to: DeviceId,
        count: usize,
        full: bool,
    },
    ChunkFetched {
        path: String,
        hash: Digest,
        from: DeviceId,
    },
    ChunkReused {
        path: String,
        count: usize,
    },
    Conflict {
        path: String,
        copy: Option<String>,
        winner: DeviceId,
    },
    Committed {
        path: String,
    },
    Removed {
        path: String,
    },
    Refused {
        path: String,
        reason: String,
    },
    Error {
        op: String,
        path: Option<String>,
        error: String,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Action {
    Send {
        to: DeviceId,
        message: Message,
    },
    /// Drop the connection to a peer.
    Disconnect {
        peer: DeviceId,
        reason: String,
    },
    /// Read a chunk; answer with [`Engine::chunk_read`].
    Read(ChunkRead),
    /// Create an empty staging file of `size` bytes for `path` (dropping an older one).
    Stage {
        path: String,
        size: u64,
    },
    /// Write verified bytes into the staging file for `path`. If a write fails, the host must
    /// answer the next `Commit` for `path` with [`Outcome::Failed`] (and drop the staging file),
    /// so a partial file is never installed; the pull is retried on the next scan.
    Write {
        path: String,
        offset: u64,
        data: Vec<u8>,
    },
    /// Move the staging file into place. First, if `conflict_copy` is set, move the current file
    /// at `path` there. Then set the mtime and the exec bit. Check `expect` first. Answer with
    /// [`Engine::done`].
    Commit {
        path: String,
        expect: Expect,
        conflict_copy: Option<String>,
        mtime_ns: i128,
        executable: bool,
    },
    /// Create the dir `path`, replacing what `expect` describes. If `conflict_copy` is set, move
    /// the file at `path` there first instead of deleting it. Answer with [`Engine::done`].
    MakeDir {
        path: String,
        expect: Expect,
        conflict_copy: Option<String>,
    },
    /// Remove the file or the empty dir at `path`. Answer with [`Engine::done`].
    Remove {
        path: String,
        expect: Expect,
    },
    /// Drop the staging file for `path`, if any.
    Unstage {
        path: String,
    },
    /// The index changed: persist [`Engine::index`].
    Persist,
    Event(Event),
}

/// The result of a `Commit`, `MakeDir` or `Remove`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Outcome {
    Done,
    /// The path no longer matched `expect`: a local edit raced the change. Nothing was touched.
    Changed,
    Failed,
}

/// A host's view of one path at scan time.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Observed {
    pub name: String,
    pub kind: FileKind,
    pub size: u64,
    pub mtime_ns: i128,
    pub executable: bool,
    /// Empty for a dir.
    pub chunks: Vec<Digest>,
    pub root: Digest,
}

/// One peer's connection state.
#[derive(Debug, Default)]
struct Peer {
    /// It sent its `Hello`, so it gets our index updates.
    ready: bool,
    /// The next `Index` batch continues a full index exchange.
    receiving_full: bool,
    in_flight: usize,
}

/// The next chunk position `pump` gives a source.
struct Next {
    chunk: usize,
    hash: Digest,
    root: Digest,
    pull: u64,
    reuse: bool,
    failed: BTreeSet<DeviceId>,
}

/// A file being pulled from peers.
#[derive(Debug)]
struct Pull {
    /// Tells this pull apart from a later one for the same path, for reads still in flight.
    id: u64,
    /// Chunk positions whose local copy failed to read: fetched from peers from now on.
    no_reuse: BTreeSet<usize>,
    /// Peers that answered a chunk position with nothing or with bad bytes.
    failed: BTreeMap<usize, BTreeSet<DeviceId>>,
    /// The entry we will adopt once committed (version already merged for a conflict).
    target: FileInfo,
    expect: Expect,
    conflict_copy: Option<String>,
    /// Chunks still to be written, by position.
    missing: BTreeSet<usize>,
    /// Chunks waiting for a source (no request or read in flight).
    queued: VecDeque<usize>,
    reused: usize,
    committing: bool,
}

#[derive(Debug)]
struct Request {
    peer: DeviceId,
    path: String,
    chunk: usize,
    hash: Digest,
}

/// A change waiting on the host, keyed by path.
#[derive(Debug)]
enum Pending {
    Remove(FileInfo),
    MakeDir(FileInfo),
}

pub struct Engine {
    folder: String,
    index: Index,
    ignore: Ignore,
    peers: BTreeMap<DeviceId, Peer>,
    pulls: BTreeMap<String, Pull>,
    requests: BTreeMap<u64, Request>,
    next_request: u64,
    pending: BTreeMap<String, Pending>,
    /// Dir tombstones waiting for the paths under them to go first.
    deferred_dirs: BTreeMap<String, FileInfo>,
    /// Paths whose last commit or remove found a local edit in the way. They wait for the next
    /// scan to record that edit, instead of retrying into the same wall.
    held: BTreeSet<String>,
    /// Conflicts we won, by path and the remote version we won against: reported once.
    won: BTreeMap<String, crate::model::VersionVector>,
    /// Outstanding reuse reads per local source path. A source is not removed while a pull is
    /// still copying chunks out of it (a rename arrives as a delete and a create).
    reuse_reads: BTreeMap<String, usize>,
    /// Pulls with chunks waiting for a source: the only ones `pump` has to look at.
    waiting: BTreeSet<String>,
    next_pull: u64,
}

impl Engine {
    /// An engine for `folder` over a (restored or fresh) index.
    pub fn new(folder: impl Into<String>, mut index: Index, ignore: Ignore) -> Self {
        index.rebuild();
        Self {
            folder: folder.into(),
            index,
            ignore,
            peers: BTreeMap::new(),
            pulls: BTreeMap::new(),
            requests: BTreeMap::new(),
            next_request: 1,
            pending: BTreeMap::new(),
            deferred_dirs: BTreeMap::new(),
            held: BTreeSet::new(),
            won: BTreeMap::new(),
            reuse_reads: BTreeMap::new(),
            waiting: BTreeSet::new(),
            next_pull: 1,
        }
    }

    pub fn index(&self) -> &Index {
        &self.index
    }

    pub fn device(&self) -> &DeviceId {
        self.index.device()
    }

    /// Replace the ignore rules. A pull for a path the new rules ignore is dropped before it
    /// can commit.
    pub fn set_ignore(&mut self, ignore: Ignore) -> Vec<Action> {
        let mut out = Vec::new();
        if ignore == self.ignore {
            return out;
        }
        self.ignore = ignore;
        let ignored: Vec<String> = self
            .pulls
            .keys()
            .filter(|name| self.ignore.is_ignored(name, false))
            .cloned()
            .collect();
        for name in ignored {
            self.cancel_pull(&name, &mut out);
        }
        // A path the old rules ignored may be wanted now: everything peers announced is recorded,
        // so look at all of it again.
        let every: BTreeSet<String> = self
            .index
            .peers()
            .flat_map(|(_, known)| known.files.keys().cloned())
            .collect();
        self.replan(every, 0, &mut out);
        out
    }

    /// True while a path is being pulled or changed on the host's behalf. A host scan should not
    /// report a change it caused as a local edit; this lets it tell.
    pub fn is_busy(&self, path: &str) -> bool {
        self.pulls.contains_key(path) || self.pending.contains_key(path)
    }

    /// True when nothing is in flight: no pulls, no pending removes, no requests.
    pub fn is_idle(&self) -> bool {
        self.pulls.is_empty() && self.pending.is_empty() && self.requests.is_empty() && self.deferred_dirs.is_empty()
    }

    // ── Inputs ──────────────────────────────────────────────────────────

    /// A complete scan of the folder: every path the host saw. A path the index holds as present
    /// that the scan did not see was deleted. `now_secs` names any conflict copy.
    pub fn local_scan(&mut self, observed: Vec<Observed>, skipped: Vec<String>, now_secs: i64) -> Vec<Action> {
        let mut out = Vec::new();
        let mut dirty: BTreeSet<String> = std::mem::take(&mut self.held);
        // A path the host could not read is still there: neither a change nor a deletion.
        let mut seen: BTreeSet<String> = skipped.into_iter().collect();
        let mut changed = Vec::new();
        for item in observed {
            if self.ignore.is_ignored(&item.name, item.kind == FileKind::Dir) || self.is_busy(&item.name) {
                seen.insert(item.name.clone());
                continue;
            }
            if item.chunks.len() > protocol::MAX_FILE_CHUNKS {
                // Too large for one index entry: keep it out of the index (and so off every
                // peer) rather than announce what cannot be sent.
                seen.insert(item.name.clone());
                out.push(Action::Event(Event::Error {
                    op: "index".into(),
                    path: Some(item.name.clone()),
                    error: format!(
                        "{} chunks exceed the limit of {}",
                        item.chunks.len(),
                        protocol::MAX_FILE_CHUNKS
                    ),
                }));
                continue;
            }
            seen.insert(item.name.clone());
            let info = FileInfo {
                name: item.name,
                kind: item.kind,
                size: item.size,
                mtime_ns: item.mtime_ns,
                executable: item.executable,
                deleted: false,
                version: Default::default(),
                modified_by: self.device().clone(),
                sequence: 0,
                chunks: item.chunks,
                root: item.root,
            };
            // The entry as it would be recorded, with its bumped version: an inherited version
            // vector plus new chunks can outgrow a frame even when the chunk count alone fits.
            let mut prospective = info.clone();
            prospective.version = self
                .index
                .get(&info.name)
                .map(|previous| previous.version.clone())
                .unwrap_or_default()
                .bumped(&self.index.actor());
            if !protocol::entry_fits(&prospective) {
                out.push(Action::Event(Event::Error {
                    op: "index".into(),
                    path: Some(info.name.clone()),
                    error: "the entry would be too large to send".into(),
                }));
                continue;
            }
            if let Some(recorded) = self.index.record_local(info) {
                changed.push(recorded.clone());
            }
        }
        let gone: Vec<FileInfo> = self
            .index
            .files()
            .filter(|info| !info.deleted && !seen.contains(&info.name) && !self.is_busy(&info.name))
            .cloned()
            .collect();
        for mut info in gone {
            info.deleted = true;
            info.chunks.clear();
            info.size = 0;
            if let Some(recorded) = self.index.record_local(info) {
                changed.push(recorded.clone());
            }
        }
        for info in &changed {
            out.push(Action::Event(Event::Indexed {
                path: info.name.clone(),
                deleted: info.deleted,
                sequence: info.sequence,
            }));
        }
        let changed_names: Vec<String> = changed.iter().map(|info| info.name.clone()).collect();
        if !changed.is_empty() {
            out.push(Action::Persist);
            self.broadcast(changed, &mut out);
        }
        // A local change can settle or start a pull for its own path.
        dirty.extend(changed_names);
        self.replan(dirty, now_secs, &mut out);
        out
    }

    pub fn peer_connected(&mut self, peer: DeviceId) -> Vec<Action> {
        let (resume_after, resume_epoch) = self
            .index
            .peer(&peer)
            .map(|known| (known.max_sequence, known.epoch))
            .unwrap_or((0, 0));
        self.peers.insert(peer.clone(), Peer::default());
        vec![Action::Send {
            to: peer,
            message: Message::Hello {
                protocol: PROTOCOL_VERSION,
                device: self.device().clone(),
                folder: self.folder.clone(),
                epoch: self.index.epoch(),
                resume_after,
                resume_epoch,
            },
        }]
    }

    /// The connection to `peer` is gone. Its requests go back to the queue for another source.
    pub fn peer_disconnected(&mut self, peer: &DeviceId) -> Vec<Action> {
        self.peers.remove(peer);
        let lost: Vec<u64> = self
            .requests
            .iter()
            .filter(|(_, r)| &r.peer == peer)
            .map(|(id, _)| *id)
            .collect();
        for id in lost {
            if let Some(request) = self.requests.remove(&id)
                && let Some(pull) = self.pulls.get_mut(&request.path)
            {
                pull.queued.push_back(request.chunk);
                self.waiting.insert(request.path);
            }
        }
        let mut out = Vec::new();
        self.pump(&mut out);
        out
    }

    pub fn message(&mut self, peer: &DeviceId, message: Message, now_secs: i64) -> Vec<Action> {
        let mut out = Vec::new();
        let Some(state) = self.peers.get(peer) else {
            return out;
        };
        // Nothing but the handshake (and teardown) before a valid `Hello`: a request must not
        // read a file for a peer whose folder and protocol were never checked.
        if !state.ready && !matches!(message, Message::Hello { .. } | Message::Close { .. } | Message::Ping) {
            return out;
        }
        match message {
            Message::Hello {
                protocol,
                device,
                folder,
                epoch,
                resume_after,
                resume_epoch,
            } => self.on_hello(
                peer,
                protocol,
                &device,
                &folder,
                epoch,
                resume_after,
                resume_epoch,
                now_secs,
                &mut out,
            ),
            Message::Index { files, full, last } => self.on_index(peer, files, full, last, now_secs, &mut out),
            Message::ChunkRequest { id, hash } => self.on_chunk_request(peer, id, hash, &mut out),
            Message::ChunkResponse { id, data } => self.on_chunk_response(peer, id, data, &mut out),
            Message::Ping => {}
            Message::Close { .. } => {
                out.extend(self.peer_disconnected(peer));
            }
        }
        out
    }

    /// The bytes the host read for a [`ChunkRead`], or `None` if it could not read them.
    pub fn chunk_read(&mut self, read: ChunkRead, data: Option<Vec<u8>>) -> Vec<Action> {
        let mut out = Vec::new();
        // The file may have changed since it was indexed: check before trusting the bytes.
        let data = data.filter(|bytes| Digest::from(chunk_hash(bytes)) == read.hash);
        let mut source_released = false;
        if matches!(read.purpose, ReadPurpose::Reuse { .. })
            && let Some(count) = self.reuse_reads.get_mut(&read.path)
        {
            *count -= 1;
            if *count == 0 {
                self.reuse_reads.remove(&read.path);
                source_released = true;
            }
        }
        let source = read.path.clone();
        match read.purpose {
            ReadPurpose::Serve { peer, id } => {
                if self.peers.contains_key(&peer) {
                    out.push(Action::Send {
                        to: peer,
                        message: Message::ChunkResponse { id, data },
                    });
                }
            }
            ReadPurpose::Reuse { path, chunk, pull } => {
                // A read for a pull that was replaced since is stale: its count was released
                // above, and its bytes belong to another version.
                if self.pulls.get(&path).is_some_and(|current| current.id == pull) {
                    match data {
                        Some(bytes) => {
                            if let Some(current) = self.pulls.get_mut(&path) {
                                current.reused += 1;
                            }
                            self.write_chunk(&path, chunk, bytes, &mut out);
                        }
                        None => {
                            // The local copy moved on: fetch this position from a peer instead.
                            if let Some(current) = self.pulls.get_mut(&path) {
                                current.no_reuse.insert(chunk);
                                current.queued.push_back(chunk);
                                self.waiting.insert(path);
                            }
                            self.pump(&mut out);
                        }
                    }
                }
            }
        }
        if source_released {
            // A delete of the source may have waited for this read.
            self.replan([source], 0, &mut out);
        }
        out
    }

    /// The result of a `Commit`, `MakeDir` or `Remove` for `path`.
    pub fn done(&mut self, path: &str, outcome: Outcome, now_secs: i64) -> Vec<Action> {
        let mut out = Vec::new();
        if let Some(pull) = self.pulls.remove(path) {
            match outcome {
                Outcome::Done => {
                    if pull.reused > 0 {
                        out.push(Action::Event(Event::ChunkReused {
                            path: path.to_owned(),
                            count: pull.reused,
                        }));
                    }
                    let adopted = self.index.adopt(pull.target).clone();
                    out.push(Action::Event(Event::Committed { path: path.to_owned() }));
                    out.push(Action::Persist);
                    self.broadcast(vec![adopted], &mut out);
                }
                Outcome::Changed | Outcome::Failed => {
                    self.held.insert(path.to_owned());
                    out.push(Action::Unstage { path: path.to_owned() });
                    out.push(Action::Event(Event::Error {
                        op: "commit".into(),
                        path: Some(path.to_owned()),
                        error: format!("{outcome:?}"),
                    }));
                }
            }
        } else if let Some(pending) = self.pending.remove(path) {
            if outcome != Outcome::Done {
                self.held.insert(path.to_owned());
                out.push(Action::Event(Event::Error {
                    op: match pending {
                        Pending::Remove(_) => "remove".into(),
                        Pending::MakeDir(_) => "make_dir".into(),
                    },
                    path: Some(path.to_owned()),
                    error: format!("{outcome:?}"),
                }));
            } else {
                let (info, event) = match pending {
                    Pending::Remove(info) => (info, Event::Removed { path: path.to_owned() }),
                    Pending::MakeDir(info) => (info, Event::Committed { path: path.to_owned() }),
                };
                let adopted = self.index.adopt(info).clone();
                out.push(Action::Event(event));
                out.push(Action::Persist);
                self.broadcast(vec![adopted], &mut out);
            }
        }
        self.flush_dirs(&mut out);
        self.replan([path.to_owned()], now_secs, &mut out);
        out
    }

    // ── Message handlers ────────────────────────────────────────────────

    #[allow(clippy::too_many_arguments)]
    fn on_hello(
        &mut self,
        peer: &DeviceId,
        protocol: u32,
        device: &DeviceId,
        folder: &str,
        epoch: u64,
        resume_after: u64,
        resume_epoch: u64,
        now_secs: i64,
        out: &mut Vec<Action>,
    ) {
        let refuse = if protocol != PROTOCOL_VERSION {
            Some(format!("protocol {protocol}, want {PROTOCOL_VERSION}"))
        } else if device != peer {
            Some(format!("hello from {device} on the connection of {peer}"))
        } else if folder != self.folder {
            Some(format!("folder {folder:?}, want {:?}", self.folder))
        } else {
            None
        };
        if let Some(reason) = refuse {
            self.peers.remove(peer);
            out.push(Action::Disconnect {
                peer: peer.clone(),
                reason,
            });
            return;
        }
        if self.index.peer(peer).is_none_or(|known| known.epoch != epoch) {
            self.index.reset_peer(peer, epoch);
            out.push(Action::Persist);
        }
        let full = resume_epoch != self.index.epoch() || resume_after > self.index.max_sequence() || resume_after == 0;
        let files = self.index.since(if full { 0 } else { resume_after });
        out.push(Action::Event(Event::IndexSent {
            to: peer.clone(),
            count: files.len(),
            full,
        }));
        for message in protocol::index_batches(files, full) {
            out.push(Action::Send {
                to: peer.clone(),
                message,
            });
        }
        if let Some(state) = self.peers.get_mut(peer) {
            state.ready = true;
        }
        // A peer (re)joined: every holder that failed a chunk gets another turn.
        for pull in self.pulls.values_mut() {
            pull.failed.clear();
        }
        let every: BTreeSet<String> = self
            .index
            .peers()
            .flat_map(|(_, known)| known.files.keys().cloned())
            .collect();
        self.replan(every, now_secs, out);
    }

    fn on_index(
        &mut self,
        peer: &DeviceId,
        files: Vec<FileInfo>,
        full: bool,
        last: bool,
        now_secs: i64,
        out: &mut Vec<Action>,
    ) {
        let Some(state) = self.peers.get_mut(peer) else { return };
        if full && !state.receiving_full {
            // A full index replaces what we knew of the peer, under the same epoch.
            let epoch = self.index.peer(peer).map_or(0, |known| known.epoch);
            self.index.reset_peer(peer, epoch);
        }
        state.receiving_full = full && !last;
        let mut accepted = Vec::new();
        for info in files {
            if let Some(reason) = self.refusal(&info) {
                out.push(Action::Event(Event::Refused {
                    path: info.name.clone(),
                    reason,
                }));
                continue;
            }
            // An ignored entry is still recorded, only never applied (`decide` skips it): the
            // peer's cursor moves past it, so dropping it here would lose it for good if the rules
            // later let it through.
            if self.ignore.is_ignored(&info.name, info.kind == FileKind::Dir) {
                out.push(Action::Event(Event::Refused {
                    path: info.name.clone(),
                    reason: "ignored".into(),
                }));
            }
            accepted.push(info);
        }
        let names: Vec<String> = accepted.iter().map(|info| info.name.clone()).collect();
        for name in &names {
            // Fresh source information for this path.
            if let Some(pull) = self.pulls.get_mut(name) {
                pull.failed.clear();
                self.waiting.insert(name.clone());
            }
        }
        // Fresh source information for chunks: a peer that announces a chunk (under any path) gets
        // another turn for it in every pull that needs it.
        let announced: BTreeSet<Digest> = accepted
            .iter()
            .filter(|info| !info.deleted)
            .flat_map(|info| info.chunks.iter().copied())
            .collect();
        if !announced.is_empty() {
            for (name, pull) in &mut self.pulls {
                let mut refreshed = false;
                for (position, failed) in &mut pull.failed {
                    if announced.contains(&pull.target.chunks[*position]) && failed.remove(peer) {
                        refreshed = true;
                    }
                }
                if refreshed {
                    self.waiting.insert(name.clone());
                }
            }
        }
        self.index.record_peer(peer, &accepted);
        out.push(Action::Persist);
        self.replan(names, now_secs, out);
    }

    /// Why a peer's entry must not be applied, if it must not.
    fn refusal(&self, info: &FileInfo) -> Option<String> {
        if !is_safe_path(&info.name) {
            return Some("unsafe path".into());
        }
        if info.chunks.len() > protocol::MAX_FILE_CHUNKS || !protocol::entry_fits(info) {
            return Some("too large for one entry".into());
        }
        if (info.deleted || info.kind == FileKind::Dir) && (!info.chunks.is_empty() || info.size != 0) {
            return Some("a dir or tombstone with content".into());
        }
        if info.kind == FileKind::File && !info.deleted && info.chunk_map().is_none() {
            return Some("chunks do not add up to the root".into());
        }
        None
    }

    fn on_chunk_request(&mut self, peer: &DeviceId, id: u64, hash: Digest, out: &mut Vec<Action>) {
        match self.index.find_chunk(&hash) {
            Some((info, position)) => {
                let offset = position as u64 * CHUNK_BYTES;
                out.push(Action::Read(ChunkRead {
                    purpose: ReadPurpose::Serve { peer: peer.clone(), id },
                    path: info.name.clone(),
                    offset,
                    len: CHUNK_BYTES.min(info.size - offset),
                    hash,
                }));
            }
            None => out.push(Action::Send {
                to: peer.clone(),
                message: Message::ChunkResponse { id, data: None },
            }),
        }
    }

    fn on_chunk_response(&mut self, peer: &DeviceId, id: u64, data: Option<Vec<u8>>, out: &mut Vec<Action>) {
        let Some(request) = self.requests.remove(&id) else {
            return;
        };
        if &request.peer != peer {
            // Not this peer's request to answer: put it back.
            self.requests.insert(id, request);
            return;
        }
        if let Some(state) = self.peers.get_mut(peer) {
            state.in_flight = state.in_flight.saturating_sub(1);
        }
        match data.filter(|bytes| Digest::from(chunk_hash(bytes)) == request.hash) {
            Some(bytes) => {
                out.push(Action::Event(Event::ChunkFetched {
                    path: request.path.clone(),
                    hash: request.hash,
                    from: peer.clone(),
                }));
                self.write_chunk(&request.path, request.chunk, bytes, out);
            }
            None => {
                // Missing or corrupt: try again, from another source first.
                if let Some(pull) = self.pulls.get_mut(&request.path) {
                    pull.failed.entry(request.chunk).or_default().insert(peer.clone());
                    pull.queued.push_back(request.chunk);
                    self.waiting.insert(request.path);
                }
            }
        }
        self.pump(out);
    }

    // ── Planning ────────────────────────────────────────────────────────

    /// Compare the peers' entries for `names` with ours and start what is needed. Idempotent: a
    /// path already being pulled toward the same version is left alone.
    ///
    /// Creations and updates go first and get their chunk sources, then deletions: a rename
    /// arrives as a delete and a create, and the create reuses the deleted file's chunks.
    fn replan(&mut self, names: impl IntoIterator<Item = String>, now_secs: i64, out: &mut Vec<Action>) {
        let mut deletions = Vec::new();
        for name in names {
            let Some(remote) = self.newest_remote(&name) else {
                continue;
            };
            if remote.deleted {
                deletions.push(remote);
            } else {
                self.decide(remote, now_secs, out);
            }
        }
        self.pump(out);
        for remote in deletions {
            if self.reuse_reads.contains_key(&remote.name) {
                continue;
            }
            self.decide(remote, now_secs, out);
        }
        self.flush_dirs(out);
    }

    /// The entry for `name` this device should act on next. Of entries that supersede each
    /// other, the newest. Of concurrent ones, the one the conflict rule picks, so every device
    /// converges on the same version; the others are resolved against it on the next plan.
    fn newest_remote(&self, name: &str) -> Option<FileInfo> {
        let candidates: Vec<&FileInfo> = self
            .index
            .peers()
            .filter_map(|(_, peer)| peer.files.get(name))
            .collect();
        let maximal = candidates.iter().copied().filter(|info| {
            !candidates
                .iter()
                .any(|other| other.version.compare(&info.version) == Causality::Greater)
        });
        maximal
            .reduce(|best, info| {
                if info.version == best.version {
                    return best;
                }
                let left = Side {
                    mtime_ns: best.mtime_ns,
                    device: &best.modified_by,
                    deleted: best.deleted,
                    root: best.root.0,
                };
                let right = Side {
                    mtime_ns: info.mtime_ns,
                    device: &info.modified_by,
                    deleted: info.deleted,
                    root: info.root.0,
                };
                match conflict::winner(&left, &right) {
                    Winner::Left => best,
                    Winner::Right => info,
                }
            })
            .cloned()
    }

    fn decide(&mut self, remote: FileInfo, now_secs: i64, out: &mut Vec<Action>) {
        let name = remote.name.clone();
        if self.pending.contains_key(&name)
            || self.held.contains(&name)
            || self.ignore.is_ignored(&name, remote.kind == FileKind::Dir)
        {
            return;
        }
        if let Some(deferred) = self.deferred_dirs.get(&name) {
            if deferred.version == remote.version {
                return;
            }
            // A newer entry replaced the tombstone this dir was waiting to apply.
            self.deferred_dirs.remove(&name);
        }
        if let Some(pull) = self.pulls.get(&name) {
            if pull.target.version == remote.version || pull.committing {
                return;
            }
            // A newer version superseded the one being pulled: start over.
            self.cancel_pull(&name, out);
        }
        let Some(local) = self.index.get(&name).cloned() else {
            if remote.deleted {
                let adopted = self.index.adopt(remote).clone();
                out.push(Action::Persist);
                self.broadcast(vec![adopted], out);
            } else {
                self.apply(remote, Expect::Absent, None, out);
            }
            return;
        };
        match remote.version.compare(&local.version) {
            Causality::Lesser | Causality::Equal => {}
            Causality::Greater => {
                if local.same_content(&remote) {
                    let adopted = self.index.adopt(remote).clone();
                    out.push(Action::Persist);
                    self.broadcast(vec![adopted], out);
                } else {
                    self.apply(remote, expect_of(&local), None, out);
                }
            }
            Causality::Concurrent => self.resolve_conflict(local, remote, now_secs, out),
        }
    }

    fn resolve_conflict(&mut self, local: FileInfo, mut remote: FileInfo, now_secs: i64, out: &mut Vec<Action>) {
        // Whatever happens, the result has seen both sides.
        remote.version = remote.version.merged(&local.version);
        if !protocol::entry_fits(&remote) {
            // Two entries that each fit can merge into one that does not. Keep ours rather than
            // record an entry no peer could be sent.
            out.push(Action::Event(Event::Error {
                op: "merge".into(),
                path: Some(local.name.clone()),
                error: "the merged entry is too large to send".into(),
            }));
            return;
        }
        if local.same_content(&remote) {
            let adopted = self.index.adopt(remote).clone();
            out.push(Action::Persist);
            self.broadcast(vec![adopted], out);
            return;
        }
        let ours = Side {
            mtime_ns: local.mtime_ns,
            device: &local.modified_by,
            deleted: local.deleted,
            root: local.root.0,
        };
        let theirs = Side {
            mtime_ns: remote.mtime_ns,
            device: &remote.modified_by,
            deleted: remote.deleted,
            root: remote.root.0,
        };
        match conflict::winner(&ours, &theirs) {
            Winner::Left => {
                // We win. The other side keeps its version as a conflict copy and takes ours when
                // it sees our entry, so nothing to do here but say so, once.
                if self.won.get(&local.name) != Some(&remote.version) {
                    self.won.insert(local.name.clone(), remote.version.clone());
                    out.push(Action::Event(Event::Conflict {
                        path: local.name.clone(),
                        copy: None,
                        winner: local.modified_by.clone(),
                    }));
                }
            }
            Winner::Right => {
                // Named from the loser's own mtime, not our clock, so any device that keeps the
                // same losing version names its copy the same and the copies merge.
                let loser_secs = i64::try_from(local.mtime_ns.div_euclid(1_000_000_000)).unwrap_or(now_secs);
                let copy = (local.kind == FileKind::File && !local.deleted)
                    .then(|| conflict::copy_path(&local.name, loser_secs, &local.modified_by));
                out.push(Action::Event(Event::Conflict {
                    path: local.name.clone(),
                    copy: copy.clone(),
                    winner: remote.modified_by.clone(),
                }));
                self.apply(remote, expect_of(&local), copy, out);
            }
        }
    }

    /// Make the disk match `target`, from what `expect` says is there now.
    fn apply(&mut self, target: FileInfo, expect: Expect, conflict_copy: Option<String>, out: &mut Vec<Action>) {
        let name = target.name.clone();
        if target.deleted {
            if expect == Expect::Absent {
                let adopted = self.index.adopt(target).clone();
                out.push(Action::Persist);
                self.broadcast(vec![adopted], out);
            } else if expect == Expect::Dir {
                self.deferred_dirs.insert(name, target);
            } else {
                out.push(Action::Remove {
                    path: name.clone(),
                    expect,
                });
                self.pending.insert(name, Pending::Remove(target));
            }
            return;
        }
        if target.kind == FileKind::Dir {
            out.push(Action::MakeDir {
                path: name.clone(),
                expect,
                conflict_copy,
            });
            self.pending.insert(name, Pending::MakeDir(target));
            return;
        }
        let count = target.chunks.len();
        out.push(Action::Stage {
            path: name.clone(),
            size: target.size,
        });
        let pull = Pull {
            target,
            expect,
            conflict_copy,
            missing: (0..count).collect(),
            queued: (0..count).collect(),
            reused: 0,
            committing: false,
            id: self.next_pull,
            no_reuse: BTreeSet::new(),
            failed: BTreeMap::new(),
        };
        self.next_pull += 1;
        self.pulls.insert(name.clone(), pull);
        self.waiting.insert(name.clone());
        if count == 0 {
            self.maybe_commit(&name, out);
        }
    }

    fn cancel_pull(&mut self, name: &str, out: &mut Vec<Action>) {
        self.pulls.remove(name);
        let stale: Vec<u64> = self
            .requests
            .iter()
            .filter(|(_, r)| r.path == name)
            .map(|(id, _)| *id)
            .collect();
        for id in stale {
            if let Some(request) = self.requests.remove(&id)
                && let Some(state) = self.peers.get_mut(&request.peer)
            {
                state.in_flight = state.in_flight.saturating_sub(1);
            }
        }
        out.push(Action::Unstage { path: name.to_owned() });
    }

    /// Give queued chunks a source: a local copy first, else a peer that has the file.
    fn pump(&mut self, out: &mut Vec<Action>) {
        let names: Vec<String> = self.waiting.iter().cloned().collect();
        for name in names {
            if self.pulls.get(&name).is_none_or(|pull| pull.queued.is_empty()) {
                self.waiting.remove(&name);
                continue;
            }
            while let Some(next) = self.pulls.get_mut(&name).and_then(|pull| {
                let chunk = pull.queued.pop_front()?;
                Some(Next {
                    chunk,
                    hash: pull.target.chunks[chunk],
                    root: pull.target.root,
                    pull: pull.id,
                    reuse: !pull.no_reuse.contains(&chunk),
                    failed: pull.failed.get(&chunk).cloned().unwrap_or_default(),
                })
            }) {
                let Next {
                    chunk,
                    hash,
                    root,
                    pull: pull_id,
                    reuse,
                    failed,
                } = next;
                if let Some((local, position)) = self.index.find_chunk(&hash).filter(|_| reuse) {
                    *self.reuse_reads.entry(local.name.clone()).or_insert(0) += 1;
                    let offset = position as u64 * CHUNK_BYTES;
                    out.push(Action::Read(ChunkRead {
                        purpose: ReadPurpose::Reuse {
                            path: name.clone(),
                            chunk,
                            pull: pull_id,
                        },
                        path: local.name.clone(),
                        offset,
                        len: CHUNK_BYTES.min(local.size - offset),
                        hash,
                    }));
                    continue;
                }
                let Some(source) = self.pick_source(&name, &root, &hash, &failed) else {
                    // Nobody connected has it now, or every holder failed it. The failures stay until
                    // there is fresh source information (a peer's Hello, a new index entry for the
                    // path), so a holder that keeps failing is not asked again in a loop.
                    if let Some(pull) = self.pulls.get_mut(&name) {
                        pull.queued.push_front(chunk);
                    }
                    break;
                };
                let id = self.next_request;
                self.next_request += 1;
                if let Some(state) = self.peers.get_mut(&source) {
                    state.in_flight += 1;
                }
                self.requests.insert(
                    id,
                    Request {
                        peer: source.clone(),
                        path: name.clone(),
                        chunk,
                        hash,
                    },
                );
                out.push(Action::Send {
                    to: source,
                    message: Message::ChunkRequest { id, hash },
                });
            }
        }
    }

    /// A connected, ready peer that announced this exact content, with the fewest requests in
    /// flight and room for one more.
    ///
    /// If none has the file's exact content, fall back to any connected peer that announced the
    /// chunk in some other file or version: a chunk is a chunk, wherever it lives.
    fn pick_source(&self, name: &str, root: &Digest, hash: &Digest, failed: &BTreeSet<DeviceId>) -> Option<DeviceId> {
        let usable = |device: DeviceId| {
            if failed.contains(&device) {
                return None;
            }
            let state = self.peers.get(&device)?;
            (state.ready && state.in_flight < MAX_IN_FLIGHT_PER_PEER).then_some((state.in_flight, device))
        };
        let best = |devices: Vec<DeviceId>| devices.into_iter().filter_map(usable).min().map(|(_, device)| device);
        let holders: Vec<DeviceId> = self
            .index
            .holders(name, root)
            .into_iter()
            .filter(|device| self.peers.contains_key(device) && !failed.contains(device))
            .collect();
        if !holders.is_empty() {
            // Busy holders are waited for, not routed around: the fallback scans every entry.
            return best(holders);
        }
        {
            let any: Vec<DeviceId> = self
                .index
                .peers()
                .filter(|(device, _)| self.peers.contains_key(*device))
                .filter(|(_, known)| {
                    known
                        .files
                        .values()
                        .any(|info| !info.deleted && info.chunks.contains(hash))
                })
                .map(|(device, _)| device.clone())
                .collect();
            best(any)
        }
    }

    fn write_chunk(&mut self, name: &str, chunk: usize, data: Vec<u8>, out: &mut Vec<Action>) {
        let Some(pull) = self.pulls.get_mut(name) else { return };
        if !pull.missing.remove(&chunk) {
            return;
        }
        out.push(Action::Write {
            path: name.to_owned(),
            offset: chunk as u64 * CHUNK_BYTES,
            data,
        });
        self.maybe_commit(name, out);
    }

    fn maybe_commit(&mut self, name: &str, out: &mut Vec<Action>) {
        let Some(pull) = self.pulls.get_mut(name) else { return };
        if !pull.missing.is_empty() || pull.committing {
            return;
        }
        pull.committing = true;
        out.push(Action::Commit {
            path: name.to_owned(),
            expect: pull.expect.clone(),
            conflict_copy: pull.conflict_copy.clone(),
            mtime_ns: pull.target.mtime_ns,
            executable: pull.target.executable,
        });
    }

    /// Remove deferred dirs once nothing under them is still pending, deepest first.
    fn flush_dirs(&mut self, out: &mut Vec<Action>) {
        if self.deferred_dirs.is_empty() {
            return;
        }
        let mut ready: Vec<String> = self
            .deferred_dirs
            .keys()
            .filter(|dir| {
                let prefix = format!("{dir}/");
                let busy = |path: &String| path.starts_with(&prefix);
                !self.pulls.keys().any(busy)
                    && !self.pending.keys().any(busy)
                    && !self
                        .index
                        .files()
                        .any(|info| !info.deleted && info.name.starts_with(&prefix))
            })
            .cloned()
            .collect();
        ready.sort_by_key(|dir| std::cmp::Reverse(dir.matches('/').count()));
        let mut redecide = Vec::new();
        for dir in ready {
            if let Some(target) = self.deferred_dirs.remove(&dir) {
                // Still the entry to apply? A newer remote entry may have replaced the tombstone, or
                // a local change since may be concurrent with it: decide again then.
                if self
                    .newest_remote(&dir)
                    .is_some_and(|newest| newest.version != target.version)
                {
                    continue;
                }
                if self
                    .index
                    .get(&dir)
                    .is_some_and(|local| target.version.compare(&local.version) != Causality::Greater)
                {
                    redecide.push(target);
                    continue;
                }
                out.push(Action::Remove {
                    path: dir.clone(),
                    expect: Expect::Dir,
                });
                self.pending.insert(dir, Pending::Remove(target));
            }
        }
        for target in redecide {
            self.decide(target, 0, out);
        }
    }

    /// Send changed local entries to every ready peer.
    fn broadcast(&self, files: Vec<FileInfo>, out: &mut Vec<Action>) {
        for (device, state) in &self.peers {
            if !state.ready {
                continue;
            }
            out.push(Action::Event(Event::IndexSent {
                to: device.clone(),
                count: files.len(),
                full: false,
            }));
            for message in protocol::index_batches(files.clone(), false) {
                out.push(Action::Send {
                    to: device.clone(),
                    message,
                });
            }
        }
    }
}

fn expect_of(local: &FileInfo) -> Expect {
    if local.deleted {
        Expect::Absent
    } else if local.kind == FileKind::Dir {
        Expect::Dir
    } else {
        Expect::File(local.root)
    }
}

/// A relative path that cannot leave the folder: no empty, `.` or `..` component, no leading
/// `/`, no backslash or NUL.
pub fn is_safe_path(path: &str) -> bool {
    !path.is_empty()
        && !path.starts_with('/')
        && !path.contains('\\')
        && !path.contains('\0')
        && path
            .split('/')
            .all(|part| !part.is_empty() && part != "." && part != "..")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn safe_paths() {
        for ok in ["a", "a/b.md", "dir/sub/x"] {
            assert!(is_safe_path(ok), "{ok}");
        }
        for bad in [
            "",
            "/etc/passwd",
            "../x",
            "a/../b",
            "a//b",
            "a/./b",
            "a\\b",
            "a\0b",
            "a/",
        ] {
            assert!(!is_safe_path(bad), "{bad:?}");
        }
    }
}
