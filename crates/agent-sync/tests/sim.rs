//! A deterministic simulation: several devices, each an `Engine` over an in-memory disk, joined
//! by an in-memory network that delivers messages in order. No threads, no clock, no I/O, so
//! every run is the same and a failure replays exactly.
//!
//! The scenarios mirror the e2e suite, so the engine's logic is proven here and the e2e suite
//! only has to prove the host adapters.

use std::collections::{BTreeMap, BTreeSet, VecDeque};

use agent_sync::conflict;
use agent_sync::engine::{Action, ChunkRead, Engine, Event, Expect, Observed, Outcome};
use agent_sync::file::{Digest, FileKind};
use agent_sync::ignore::Ignore;
use agent_sync::index::Index;
use agent_sync::model::DeviceId;
use agent_sync::protocol::{Decoder, Message, encode};
use habilis_network_chunks::ChunkMap;

const FOLDER: &str = "test-folder";

#[derive(Debug, Clone, PartialEq, Eq)]
struct File {
    bytes: Vec<u8>,
    mtime_ns: i128,
    executable: bool,
}

#[derive(Debug, Default, Clone, PartialEq, Eq)]
struct Disk {
    files: BTreeMap<String, File>,
    dirs: BTreeSet<String>,
}

impl Disk {
    fn root_of(&self, path: &str) -> Option<Digest> {
        self.files
            .get(path)
            .map(|file| ChunkMap::build(&file.bytes).root().into())
    }

    fn matches(&self, path: &str, expect: &Expect) -> bool {
        match expect {
            Expect::Absent => !self.files.contains_key(path) && !self.dirs.contains(path),
            Expect::File(root) => self.root_of(path).as_ref() == Some(root),
            Expect::Dir => self.dirs.contains(path),
        }
    }

    fn has_children(&self, dir: &str) -> bool {
        let prefix = format!("{dir}/");
        self.files
            .keys()
            .chain(self.dirs.iter())
            .any(|path| path.starts_with(&prefix))
    }

    /// Create every parent dir of `path`, as a host's `create_dir_all` would.
    fn make_parents(&mut self, path: &str) {
        let mut parent = String::new();
        let parts: Vec<&str> = path.split('/').collect();
        for part in &parts[..parts.len() - 1] {
            if !parent.is_empty() {
                parent.push('/');
            }
            parent.push_str(part);
            self.dirs.insert(parent.clone());
        }
    }

    /// The visible tree: files with bytes and exec bit, and dirs. What two converged devices share.
    fn visible(&self) -> Visible {
        let files = self
            .files
            .iter()
            .filter(|(path, _)| !hidden(path))
            .map(|(path, file)| (path.clone(), (file.bytes.clone(), file.executable)))
            .collect();
        let dirs = self.dirs.iter().filter(|path| !hidden(path)).cloned().collect();
        (files, dirs)
    }
}

type Visible = (BTreeMap<String, (Vec<u8>, bool)>, BTreeSet<String>);

fn hidden(path: &str) -> bool {
    path.split('/').any(|part| part.starts_with('.'))
}

struct Device {
    id: DeviceId,
    /// What a real host's stat cache does: rehash a file only when its bytes changed.
    chunk_cache: std::cell::RefCell<BTreeMap<String, (Vec<u8>, ChunkMap)>>,
    engine: Engine,
    disk: Disk,
    staging: BTreeMap<String, Vec<u8>>,
    /// The last persisted index, as postcard bytes: what survives a restart.
    persisted: Vec<u8>,
    online: bool,
    events: Vec<Event>,
    epoch: u64,
    /// A `Persist` arrived since the last save.
    dirty: bool,
}

impl Device {
    fn new(name: &str, epoch: u64) -> Self {
        let id = DeviceId::new(name).unwrap();
        let index = Index::new(id.clone(), epoch);
        let persisted = postcard::to_allocvec(&index).unwrap();
        Self {
            engine: Engine::new(FOLDER, index, Ignore::default()),
            chunk_cache: Default::default(),
            id,
            disk: Disk::default(),
            staging: BTreeMap::new(),
            persisted,
            online: true,
            events: Vec::new(),
            epoch,
            dirty: false,
        }
    }

    fn observe(&self) -> Vec<Observed> {
        let mut observed: Vec<Observed> = self
            .disk
            .files
            .iter()
            .map(|(name, file)| {
                let map = self.chunk_map(name, &file.bytes);
                Observed {
                    name: name.clone(),
                    kind: FileKind::File,
                    size: map.size(),
                    mtime_ns: file.mtime_ns,
                    executable: file.executable,
                    chunks: map.leaves().iter().copied().map(Digest::from).collect(),
                    root: map.root().into(),
                }
            })
            .collect();
        observed.extend(self.disk.dirs.iter().map(|name| Observed {
            name: name.clone(),
            kind: FileKind::Dir,
            size: 0,
            mtime_ns: 0,
            executable: false,
            chunks: Vec::new(),
            root: Digest([0; 32]),
        }));
        observed
    }

    fn chunk_map(&self, name: &str, bytes: &[u8]) -> ChunkMap {
        let mut cache = self.chunk_cache.borrow_mut();
        if let Some((cached, map)) = cache.get(name)
            && cached == bytes
        {
            return map.clone();
        }
        let map = ChunkMap::build(bytes);
        cache.insert(name.to_owned(), (bytes.to_vec(), map.clone()));
        map
    }

    fn count(&self, pred: impl Fn(&Event) -> bool) -> usize {
        self.events.iter().filter(|event| pred(event)).count()
    }
}

/// The network: devices, links between them, and a FIFO of frames in transit.
struct Sim {
    devices: Vec<Device>,
    links: BTreeSet<(usize, usize)>,
    wire: VecDeque<(usize, usize, Vec<u8>)>,
    now_secs: i64,
    clock_ns: i128,
}

impl Sim {
    fn new(names: &[&str]) -> Self {
        let devices = names
            .iter()
            .enumerate()
            .map(|(i, name)| Device::new(name, 100 + i as u64))
            .collect();
        Self {
            devices,
            links: BTreeSet::new(),
            wire: VecDeque::new(),
            now_secs: 1_796_400_000,
            clock_ns: 1_796_400_000_000_000_000,
        }
    }

    fn idx(&self, name: &str) -> usize {
        self.devices.iter().position(|d| d.id.as_str() == name).unwrap()
    }

    fn tick(&mut self) -> i128 {
        self.clock_ns += 1_000_000_000;
        self.now_secs += 1;
        self.clock_ns
    }

    // ── Disk edits, as a user would make them ──

    fn write(&mut self, device: &str, path: &str, bytes: &[u8]) {
        let mtime_ns = self.tick();
        let d = self.idx(device);
        self.devices[d].disk.make_parents(path);
        self.devices[d].disk.files.insert(
            path.into(),
            File {
                bytes: bytes.to_vec(),
                mtime_ns,
                executable: false,
            },
        );
    }

    fn write_at(&mut self, device: &str, path: &str, bytes: &[u8], mtime_ns: i128) {
        let d = self.idx(device);
        self.devices[d].disk.make_parents(path);
        self.devices[d].disk.files.insert(
            path.into(),
            File {
                bytes: bytes.to_vec(),
                mtime_ns,
                executable: false,
            },
        );
    }

    fn remove(&mut self, device: &str, path: &str) {
        let d = self.idx(device);
        let disk = &mut self.devices[d].disk;
        disk.files.remove(path);
        let prefix = format!("{path}/");
        disk.files.retain(|p, _| !p.starts_with(&prefix));
        disk.dirs.retain(|p| p != path && !p.starts_with(&prefix));
    }

    fn rename(&mut self, device: &str, from: &str, to: &str) {
        let d = self.idx(device);
        let file = self.devices[d].disk.files.remove(from).unwrap();
        self.devices[d].disk.files.insert(to.into(), file);
    }

    fn read(&self, device: &str, path: &str) -> Option<Vec<u8>> {
        self.devices[self.idx(device)]
            .disk
            .files
            .get(path)
            .map(|f| f.bytes.clone())
    }

    // ── Lifecycle ──

    fn connect(&mut self, a: &str, b: &str) {
        let (a, b) = (self.idx(a), self.idx(b));
        if !self.devices[a].online || !self.devices[b].online {
            return;
        }
        self.links.insert((a.min(b), a.max(b)));
        let (id_a, id_b) = (self.devices[a].id.clone(), self.devices[b].id.clone());
        let actions = self.devices[a].engine.peer_connected(id_b);
        self.run(a, actions);
        let actions = self.devices[b].engine.peer_connected(id_a);
        self.run(b, actions);
    }

    fn connect_all(&mut self) {
        let names: Vec<String> = self.devices.iter().map(|d| d.id.as_str().to_owned()).collect();
        for i in 0..names.len() {
            for j in i + 1..names.len() {
                self.connect(&names[i], &names[j]);
            }
        }
    }

    fn disconnect(&mut self, a: usize, b: usize) {
        if !self.links.remove(&(a.min(b), a.max(b))) {
            return;
        }
        let (id_a, id_b) = (self.devices[a].id.clone(), self.devices[b].id.clone());
        let actions = self.devices[a].engine.peer_disconnected(&id_b);
        self.run(a, actions);
        let actions = self.devices[b].engine.peer_disconnected(&id_a);
        self.run(b, actions);
    }

    /// Take a device offline: its links drop, and its engine stops (as if the process exited).
    fn stop(&mut self, name: &str) {
        let d = self.idx(name);
        let peers: Vec<usize> = (0..self.devices.len())
            .filter(|&o| self.links.contains(&(d.min(o), d.max(o))))
            .collect();
        for other in peers {
            self.disconnect(d, other);
        }
        self.devices[d].online = false;
        self.wire.retain(|(from, to, _)| *from != d && *to != d);
        // Flush the debounced index, as a host does on shutdown.
        let device = &mut self.devices[d];
        if device.dirty {
            device.persisted = postcard::to_allocvec(device.engine.index()).unwrap();
            device.dirty = false;
        }
    }

    /// Start a device again from its persisted index, as a restarted process would.
    fn start(&mut self, name: &str) {
        let d = self.idx(name);
        let device = &mut self.devices[d];
        let index: Index = postcard::from_bytes(&device.persisted).unwrap();
        device.engine = Engine::new(FOLDER, index, Ignore::default());
        device.staging.clear();
        device.online = true;
    }

    /// A process that lost its index (a reinstall): same device id, fresh index, new epoch.
    fn wipe_index(&mut self, name: &str) {
        let d = self.idx(name);
        let device = &mut self.devices[d];
        device.epoch += 1000;
        let index = Index::new(device.id.clone(), device.epoch);
        device.persisted = postcard::to_allocvec(&index).unwrap();
    }

    fn scan(&mut self, d: usize) {
        if !self.devices[d].online {
            return;
        }
        let observed = self.devices[d].observe();
        let now = self.now_secs;
        let actions = self.devices[d].engine.local_scan(observed, Vec::new(), now);
        self.run(d, actions);
    }

    /// Deliver every frame and rescan every device until nothing moves.
    fn settle(&mut self) {
        for _ in 0..200 {
            while let Some((from, to, frame)) = self.wire.pop_front() {
                self.deliver(from, to, frame);
            }
            let before = self.fingerprint();
            for d in 0..self.devices.len() {
                self.scan(d);
            }
            if self.wire.is_empty()
                && before == self.fingerprint()
                && self.devices.iter().all(|d| !d.online || d.engine.is_idle())
            {
                return;
            }
        }
        panic!("the simulation did not settle in 200 rounds");
    }

    fn fingerprint(&self) -> Vec<(u64, Disk)> {
        self.devices
            .iter()
            .map(|d| (d.engine.index().max_sequence(), d.disk.clone()))
            .collect()
    }

    fn deliver(&mut self, from: usize, to: usize, frame: Vec<u8>) {
        if !self.links.contains(&(from.min(to), from.max(to))) {
            return;
        }
        let mut decoder = Decoder::new();
        decoder.push(&frame);
        let message = decoder.next_message().expect("valid frame").expect("one whole frame");
        let id = self.devices[from].id.clone();
        let now = self.now_secs;
        let actions = self.devices[to].engine.message(&id, message, now);
        self.run(to, actions);
    }

    // ── The host: carry out actions ──

    fn run(&mut self, d: usize, actions: Vec<Action>) {
        let mut queue: VecDeque<Action> = actions.into();
        while let Some(action) = queue.pop_front() {
            let follow = self.act(d, action);
            queue.extend(follow);
        }
    }

    fn act(&mut self, d: usize, action: Action) -> Vec<Action> {
        let now = self.now_secs;
        match action {
            Action::Send { to, message } => {
                let to = self.idx(to.as_str());
                // Every message goes through the real codec.
                self.wire.push_back((d, to, encode(&message).expect("encodable")));
                vec![]
            }
            Action::Disconnect { peer, .. } => {
                let other = self.idx(peer.as_str());
                self.disconnect(d, other);
                vec![]
            }
            Action::Read(read) => {
                let data = self.read_chunk(d, &read);
                self.devices[d].engine.chunk_read(read, data)
            }
            Action::Stage { path, size } => {
                self.devices[d].staging.insert(path, vec![0; size as usize]);
                vec![]
            }
            Action::Write { path, offset, data } => {
                let staged = self.devices[d].staging.get_mut(&path).expect("staged before write");
                staged[offset as usize..offset as usize + data.len()].copy_from_slice(&data);
                vec![]
            }
            Action::Commit {
                path,
                expect,
                conflict_copy,
                mtime_ns,
                executable,
            } => {
                let device = &mut self.devices[d];
                let outcome = if !device.disk.matches(&path, &expect) {
                    Outcome::Changed
                } else if device.disk.dirs.contains(&path) && device.disk.has_children(&path) {
                    Outcome::Failed
                } else {
                    if let Some(copy) = conflict_copy
                        && let Some(file) = device.disk.files.remove(&path)
                    {
                        device.disk.files.insert(copy, file);
                    }
                    device.disk.dirs.remove(&path);
                    let bytes = device.staging.remove(&path).expect("staged before commit");
                    device.disk.make_parents(&path);
                    device.disk.files.insert(
                        path.clone(),
                        File {
                            bytes,
                            mtime_ns,
                            executable,
                        },
                    );
                    Outcome::Done
                };
                self.devices[d].engine.done(&path, outcome, now)
            }
            Action::MakeDir {
                path,
                expect,
                conflict_copy,
            } => {
                let device = &mut self.devices[d];
                let outcome = if device.disk.matches(&path, &expect) {
                    if let Some(file) = device.disk.files.remove(&path)
                        && let Some(copy) = conflict_copy
                    {
                        device.disk.files.insert(copy, file);
                    }
                    device.disk.make_parents(&path);
                    device.disk.dirs.insert(path.clone());
                    Outcome::Done
                } else {
                    Outcome::Changed
                };
                self.devices[d].engine.done(&path, outcome, now)
            }
            Action::Remove { path, expect } => {
                let device = &mut self.devices[d];
                let outcome = if !device.disk.matches(&path, &expect) {
                    Outcome::Changed
                } else if expect == Expect::Dir && device.disk.has_children(&path) {
                    Outcome::Failed
                } else {
                    device.disk.files.remove(&path);
                    device.disk.dirs.remove(&path);
                    Outcome::Done
                };
                self.devices[d].engine.done(&path, outcome, now)
            }
            Action::Unstage { path } => {
                self.devices[d].staging.remove(&path);
                vec![]
            }
            Action::Persist => {
                // A host debounces this; the simulation saves when the device stops.
                self.devices[d].dirty = true;
                vec![]
            }
            Action::Event(event) => {
                self.devices[d].events.push(event);
                vec![]
            }
        }
    }

    fn read_chunk(&self, d: usize, read: &ChunkRead) -> Option<Vec<u8>> {
        let file = self.devices[d].disk.files.get(&read.path)?;
        let start = read.offset as usize;
        let end = (start + read.len as usize).min(file.bytes.len());
        file.bytes.get(start..end).map(<[u8]>::to_vec)
    }

    fn assert_converged(&self, names: &[&str]) {
        let first = self.devices[self.idx(names[0])].disk.visible();
        for name in &names[1..] {
            let other = self.devices[self.idx(name)].disk.visible();
            assert_eq!(
                first.0.keys().collect::<Vec<_>>(),
                other.0.keys().collect::<Vec<_>>(),
                "{} and {name} hold different files",
                names[0]
            );
            assert_eq!(first, other, "{} and {name} differ", names[0]);
        }
    }

    fn device(&self, name: &str) -> &Device {
        &self.devices[self.idx(name)]
    }

    fn clear_events(&mut self) {
        for device in &mut self.devices {
            device.events.clear();
        }
    }
}

fn pseudo_random(size: usize, seed: u32) -> Vec<u8> {
    let mut x = seed.max(1);
    (0..size)
        .map(|_| {
            x ^= x << 13;
            x ^= x >> 17;
            x ^= x << 5;
            x as u8
        })
        .collect()
}

fn files_named(sim: &Sim, device: &str, pred: impl Fn(&str) -> bool) -> Vec<String> {
    sim.device(device)
        .disk
        .files
        .keys()
        .filter(|p| pred(p))
        .cloned()
        .collect()
}

// ── Scenarios ──────────────────────────────────────────────────────────

#[test]
fn initial_sync_and_two_way_edits() {
    let mut sim = Sim::new(&["a", "b"]);
    sim.write("a", "notes/2026/12/05.md", b"today");
    sim.write("a", "README.md", b"# root");
    sim.settle();
    sim.connect_all();
    sim.settle();
    sim.assert_converged(&["a", "b"]);

    sim.write("b", "back.md", b"from b");
    sim.settle();
    assert_eq!(sim.read("a", "back.md").as_deref(), Some(&b"from b"[..]));

    sim.write("a", "back.md", b"edited by a");
    sim.settle();
    assert_eq!(sim.read("b", "back.md").as_deref(), Some(&b"edited by a"[..]));

    sim.remove("b", "README.md");
    sim.settle();
    assert!(sim.read("a", "README.md").is_none());
    sim.assert_converged(&["a", "b"]);
}

#[test]
fn offline_delete_does_not_come_back() {
    for (deleter, offline) in [("a", "b"), ("b", "a")] {
        let mut sim = Sim::new(&["a", "b"]);
        sim.write("a", "x.md", b"x");
        sim.write("a", "keep.md", b"keep");
        sim.settle();
        sim.connect_all();
        sim.settle();

        sim.stop(offline);
        sim.remove(deleter, "x.md");
        sim.settle();
        sim.start(offline);
        sim.connect_all();
        sim.settle();

        assert!(
            sim.read("a", "x.md").is_none(),
            "{deleter} deleted x.md while {offline} was offline"
        );
        assert!(sim.read("b", "x.md").is_none());
        sim.assert_converged(&["a", "b"]);
    }
}

#[test]
fn concurrent_edits_keep_both_versions_everywhere() {
    let mut sim = Sim::new(&["a", "b"]);
    sim.write("a", "x.md", b"base");
    sim.settle();
    sim.connect_all();
    sim.settle();

    sim.stop("b");
    sim.write("a", "x.md", b"edit from a");
    sim.settle();
    sim.write("b", "x.md", b"edit from b");
    sim.start("b");
    sim.connect_all();
    sim.settle();

    sim.assert_converged(&["a", "b"]);
    let copies = files_named(&sim, "a", conflict::is_copy);
    assert_eq!(copies.len(), 1, "one conflict copy: {copies:?}");
    let contents: BTreeSet<Vec<u8>> = [sim.read("a", "x.md").unwrap(), sim.read("a", &copies[0]).unwrap()].into();
    assert!(contents.contains(&b"edit from a"[..]) && contents.contains(&b"edit from b"[..]));
    // b's edit is newer (b wrote last), so b wins and a keeps a's edit as the copy.
    assert_eq!(sim.read("a", "x.md").as_deref(), Some(&b"edit from b"[..]));
}

#[test]
fn equal_mtime_conflict_breaks_the_tie_by_device_id() {
    let mut sim = Sim::new(&["a", "b"]);
    sim.write("a", "x.md", b"base");
    sim.settle();
    sim.connect_all();
    sim.settle();

    sim.stop("b");
    sim.write_at("a", "x.md", b"AAAA", 42);
    sim.settle();
    sim.write_at("b", "x.md", b"BBBB", 42);
    sim.start("b");
    sim.connect_all();
    sim.settle();

    sim.assert_converged(&["a", "b"]);
    assert_eq!(
        sim.read("a", "x.md").as_deref(),
        Some(&b"BBBB"[..]),
        "device b > a wins the tie"
    );
    assert_eq!(files_named(&sim, "a", conflict::is_copy).len(), 1);
}

#[test]
fn an_edit_beats_a_concurrent_delete_both_ways() {
    // b is offline in both cases; first a deletes while b edits, then a edits while b deletes.
    for a_deletes in [true, false] {
        let mut sim = Sim::new(&["a", "b"]);
        sim.write("a", "x.md", b"base");
        sim.settle();
        sim.connect_all();
        sim.settle();

        sim.stop("b");
        if a_deletes {
            sim.remove("a", "x.md");
            sim.settle();
            sim.write("b", "x.md", b"edited");
        } else {
            sim.write("a", "x.md", b"edited");
            sim.settle();
            sim.remove("b", "x.md");
        }
        sim.start("b");
        sim.connect_all();
        sim.settle();

        sim.assert_converged(&["a", "b"]);
        assert_eq!(
            sim.read("a", "x.md").as_deref(),
            Some(&b"edited"[..]),
            "a_deletes={a_deletes}"
        );
    }
}

#[test]
fn reconnect_sends_only_the_delta() {
    let mut sim = Sim::new(&["a", "b"]);
    for i in 0..100 {
        sim.write("a", &format!("f/{i:03}.md"), format!("file {i}").as_bytes());
    }
    sim.settle();
    sim.connect_all();
    sim.settle();
    sim.assert_converged(&["a", "b"]);

    sim.stop("b");
    sim.write("a", "f/042.md", b"changed");
    sim.settle();
    sim.start("b");
    sim.clear_events();
    sim.connect_all();
    sim.settle();

    let b = sim.device("b").id.clone();
    let sent: Vec<(usize, bool)> = sim
        .device("a")
        .events
        .iter()
        .filter_map(|e| match e {
            Event::IndexSent { to, count, full } if to == &b => Some((*count, *full)),
            _ => None,
        })
        .collect();
    assert_eq!(sent, vec![(1, false)], "a sends b one entry on reconnect");
    sim.assert_converged(&["a", "b"]);
}

#[test]
fn a_wiped_peer_gets_the_full_index_again() {
    let mut sim = Sim::new(&["a", "b"]);
    for i in 0..10 {
        sim.write("a", &format!("{i}.md"), b"x");
    }
    sim.settle();
    sim.connect_all();
    sim.settle();

    sim.stop("b");
    sim.wipe_index("b");
    sim.devices[1].disk = Disk::default();
    sim.start("b");
    sim.connect_all();
    sim.settle();
    sim.assert_converged(&["a", "b"]);
}

#[test]
fn a_one_byte_append_fetches_one_chunk() {
    let mut sim = Sim::new(&["a", "b"]);
    let original = pseudo_random(10 * 1024 * 1024 + 1000, 7);
    sim.write("a", "big.bin", &original);
    sim.settle();
    sim.connect_all();
    sim.settle();
    assert!(sim.device("b").count(|e| matches!(e, Event::ChunkFetched { .. })) > 0);

    sim.clear_events();
    let mut appended = original.clone();
    appended.push(42);
    sim.write("a", "big.bin", &appended);
    sim.settle();
    sim.assert_converged(&["a", "b"]);
    assert_eq!(sim.device("b").count(|e| matches!(e, Event::ChunkFetched { .. })), 1);
    assert!(sim.device("b").count(|e| matches!(e, Event::ChunkReused { .. })) > 0);
}

#[test]
fn a_rename_reuses_every_chunk() {
    let mut sim = Sim::new(&["a", "b"]);
    sim.write("a", "a.bin", &pseudo_random(1024 * 1024, 5));
    sim.settle();
    sim.connect_all();
    sim.settle();

    sim.clear_events();
    sim.rename("a", "a.bin", "b.bin");
    sim.settle();
    sim.assert_converged(&["a", "b"]);
    assert!(sim.read("b", "a.bin").is_none());
    assert_eq!(sim.device("b").count(|e| matches!(e, Event::ChunkFetched { .. })), 0);
    assert_eq!(
        sim.device("b")
            .count(|e| matches!(e, Event::ChunkReused { path, count } if path == "b.bin" && *count == 16)),
        1
    );
}

#[test]
fn a_new_peer_pulls_from_a_non_origin_peer() {
    let mut sim = Sim::new(&["a", "b", "c"]);
    sim.write("a", "data.bin", &pseudo_random(2 * 1024 * 1024, 9));
    sim.settle();
    sim.stop("c");
    sim.connect("a", "b");
    sim.settle();

    sim.stop("a");
    sim.start("c");
    sim.connect("b", "c");
    sim.settle();
    sim.assert_converged(&["b", "c"]);
    let b = sim.device("b").id.clone();
    let froms: BTreeSet<DeviceId> = sim
        .device("c")
        .events
        .iter()
        .filter_map(|e| match e {
            Event::ChunkFetched { from, .. } => Some(from.clone()),
            _ => None,
        })
        .collect();
    assert_eq!(froms, BTreeSet::from([b]));
}

#[test]
fn dirs_are_removed_and_files_and_dirs_swap() {
    let mut sim = Sim::new(&["a", "b"]);
    sim.write("a", "dir/a.md", b"a");
    sim.write("a", "dir/sub/b.md", b"b");
    sim.write("a", "foo", b"a file");
    sim.settle();
    sim.connect_all();
    sim.settle();
    sim.assert_converged(&["a", "b"]);

    sim.remove("a", "dir");
    sim.settle();
    assert!(!sim.device("b").disk.dirs.contains("dir"), "the dir is gone on b");
    sim.assert_converged(&["a", "b"]);

    sim.remove("a", "foo");
    sim.write("a", "foo/bar.md", b"now a dir");
    sim.settle();
    sim.assert_converged(&["a", "b"]);
    assert_eq!(sim.read("b", "foo/bar.md").as_deref(), Some(&b"now a dir"[..]));

    sim.remove("b", "foo");
    sim.write("b", "foo", b"a file again");
    sim.settle();
    sim.assert_converged(&["a", "b"]);
    assert_eq!(sim.read("a", "foo").as_deref(), Some(&b"a file again"[..]));
}

#[test]
fn the_exec_bit_syncs() {
    let mut sim = Sim::new(&["a", "b"]);
    sim.write("a", "run.sh", b"#!/bin/sh");
    sim.devices[0].disk.files.get_mut("run.sh").unwrap().executable = true;
    sim.settle();
    sim.connect_all();
    sim.settle();
    assert!(sim.device("b").disk.files["run.sh"].executable);

    sim.devices[0].disk.files.get_mut("run.sh").unwrap().executable = false;
    sim.settle();
    assert!(!sim.device("b").disk.files["run.sh"].executable);
}

#[test]
fn edge_sizes_sync() {
    let mut sim = Sim::new(&["a", "b"]);
    sim.write("a", "empty", b"");
    sim.write("a", "one", &pseudo_random(64 * 1024, 1));
    sim.write("a", "two", &pseudo_random(128 * 1024, 2));
    sim.write("a", "plus", &pseudo_random(64 * 1024 + 1, 3));
    sim.settle();
    sim.connect_all();
    sim.settle();
    sim.assert_converged(&["a", "b"]);

    sim.write("a", "one", b"");
    sim.write("a", "empty", &pseudo_random(64 * 1024, 4));
    sim.settle();
    sim.assert_converged(&["a", "b"]);
}

#[test]
fn a_large_index_converges() {
    let mut sim = Sim::new(&["a", "b"]);
    for i in 0..3000 {
        sim.write("a", &format!("d{}/f{i:04}.md", i % 30), format!("file {i}").as_bytes());
    }
    sim.settle();
    sim.connect_all();
    sim.settle();
    sim.assert_converged(&["a", "b"]);
}

#[test]
fn unsafe_and_ignored_paths_from_a_peer_are_refused() {
    let mut sim = Sim::new(&["a", "b"]);
    sim.connect_all();
    sim.settle();
    let a = sim.device("a").id.clone();
    let b_index = sim.idx("b");
    let map = ChunkMap::build(b"evil");
    let entry = |name: &str| agent_sync::file::FileInfo {
        name: name.into(),
        kind: FileKind::File,
        size: map.size(),
        mtime_ns: 1,
        executable: false,
        deleted: false,
        version: agent_sync::model::VersionVector::new().bumped(&a),
        modified_by: a.clone(),
        sequence: 1,
        chunks: map.leaves().iter().copied().map(Digest::from).collect(),
        root: map.root().into(),
    };
    let mut dir_with_content = entry("dir");
    dir_with_content.kind = FileKind::Dir;
    let mut forged_root = entry("forged");
    forged_root.root = Digest([7; 32]);
    let files = vec![
        entry("../escape"),
        entry("/etc/passwd"),
        entry(".agent-knowledge/index"),
        entry(".git/config"),
        dir_with_content,
        forged_root,
    ];
    let now = sim.now_secs;
    let actions = sim.devices[b_index].engine.message(
        &a,
        Message::Index {
            files,
            full: false,
            last: true,
        },
        now,
    );
    sim.run(b_index, actions);
    sim.settle();
    assert_eq!(sim.device("b").count(|e| matches!(e, Event::Refused { .. })), 6);
    assert!(sim.device("b").disk.files.is_empty());
}

#[test]
fn a_local_edit_during_a_pull_is_not_overwritten() {
    let mut sim = Sim::new(&["a", "b"]);
    sim.write("a", "x.md", b"v1");
    sim.settle();
    sim.connect_all();
    sim.settle();

    // a changes x; before b commits, b's user edits x too. The commit must refuse, and the edit
    // must end up as a conflict rather than being lost.
    sim.write("a", "x.md", b"v2 from a");
    sim.scan(0);
    // Deliver only up to b's index; then edit on b before b's pull completes.
    while let Some((from, to, frame)) = sim.wire.pop_front() {
        sim.deliver(from, to, frame);
        if sim.devices[1].engine.is_busy("x.md") {
            break;
        }
    }
    sim.write("b", "x.md", b"edit on b");
    sim.settle();
    sim.assert_converged(&["a", "b"]);
    let all: BTreeSet<Vec<u8>> = sim.device("a").disk.files.values().map(|f| f.bytes.clone()).collect();
    assert!(all.contains(&b"edit on b"[..]), "b's edit survives: {all:?}");
    assert!(all.contains(&b"v2 from a"[..]), "a's edit survives: {all:?}");
}

// ── Regressions from review ───────────────────────────────────────────

impl Sim {
    /// Deliver every frame in flight, without rescanning anyone: lets a test change a disk
    /// behind its engine's back.
    fn drain_wire(&mut self) {
        while let Some((from, to, frame)) = self.wire.pop_front() {
            self.deliver(from, to, frame);
        }
    }
}

#[test]
fn a_hub_between_two_concurrent_editors_converges_everyone() {
    // a - b - c, with no a-c link: b relays. a and c edit the same file while cut off from b.
    let mut sim = Sim::new(&["a", "b", "c"]);
    sim.write("a", "x.md", b"base");
    sim.settle();
    sim.connect("a", "b");
    sim.connect("b", "c");
    sim.settle();
    sim.assert_converged(&["a", "b", "c"]);

    let (a, b, c) = (sim.idx("a"), sim.idx("b"), sim.idx("c"));
    sim.disconnect(a, b);
    sim.disconnect(b, c);
    sim.write("a", "x.md", b"edit from a");
    sim.write("c", "x.md", b"edit from c");
    sim.settle();
    sim.connect("a", "b");
    sim.connect("b", "c");
    sim.settle();

    sim.assert_converged(&["a", "b", "c"]);
    let all: BTreeSet<Vec<u8>> = sim.device("b").disk.files.values().map(|f| f.bytes.clone()).collect();
    assert!(
        all.contains(&b"edit from a"[..]) && all.contains(&b"edit from c"[..]),
        "{all:?}"
    );
}

#[test]
fn an_index_reset_does_not_reuse_version_counters() {
    let mut sim = Sim::new(&["a", "b"]);
    sim.write("a", "x.md", b"v1");
    sim.settle();
    sim.connect_all();
    sim.settle();

    // a loses its index, and its file changes before the first scan of the new index.
    sim.stop("a");
    sim.wipe_index("a");
    sim.write("a", "x.md", b"edited after the reset");
    sim.start("a");
    sim.connect_all();
    sim.settle();

    sim.assert_converged(&["a", "b"]);
    let all: BTreeSet<Vec<u8>> = sim.device("b").disk.files.values().map(|f| f.bytes.clone()).collect();
    assert!(
        all.contains(&b"edited after the reset"[..]),
        "a's edit reached b: {all:?}"
    );
}

#[test]
fn a_bad_chunk_source_is_skipped_for_another_holder() {
    let mut sim = Sim::new(&["b", "c", "d"]);
    let bytes = pseudo_random(256 * 1024, 11);
    sim.write("b", "data.bin", &bytes);
    sim.settle();
    sim.stop("d");
    sim.connect("b", "c");
    sim.settle();
    sim.assert_converged(&["b", "c"]);

    // b's copy rots behind its engine's back: b still announces it, but can no longer serve it.
    let b = sim.idx("b");
    sim.devices[b].disk.files.get_mut("data.bin").unwrap().bytes = pseudo_random(256 * 1024, 99);
    sim.start("d");
    sim.connect("b", "d");
    sim.connect("c", "d");
    sim.drain_wire();

    assert_eq!(
        sim.read("d", "data.bin").as_deref(),
        Some(&bytes[..]),
        "d got the file from c"
    );
    let c = sim.device("c").id.clone();
    assert!(
        sim.device("d")
            .events
            .iter()
            .any(|e| matches!(e, Event::ChunkFetched { from, .. } if from == &c))
    );
}

#[test]
fn nothing_but_hello_is_answered_before_the_handshake() {
    let a = DeviceId::new("a").unwrap();
    let b = DeviceId::new("b").unwrap();
    let mut index = Index::new(b.clone(), 1);
    let map = ChunkMap::build(b"secret");
    index.record_local(agent_sync::file::FileInfo {
        name: "secret.md".into(),
        kind: FileKind::File,
        size: map.size(),
        mtime_ns: 1,
        executable: false,
        deleted: false,
        version: Default::default(),
        modified_by: b.clone(),
        sequence: 0,
        chunks: map.leaves().iter().copied().map(Digest::from).collect(),
        root: map.root().into(),
    });
    let hash = Digest::from(map.leaves()[0]);
    let mut engine = Engine::new(FOLDER, index, Ignore::default());
    engine.peer_connected(a.clone());
    let actions = engine.message(&a, Message::ChunkRequest { id: 1, hash }, 0);
    assert!(
        actions.is_empty(),
        "a chunk request before Hello is dropped: {actions:?}"
    );
}

#[test]
fn a_file_too_large_for_one_entry_is_not_indexed() {
    let a = DeviceId::new("a").unwrap();
    let mut engine = Engine::new(FOLDER, Index::new(a, 1), Ignore::default());
    let too_many = agent_sync::protocol::MAX_FILE_CHUNKS + 1;
    let observed = Observed {
        name: "huge.bin".into(),
        kind: FileKind::File,
        size: too_many as u64 * 64 * 1024,
        mtime_ns: 1,
        executable: false,
        chunks: vec![Digest([1; 32]); too_many],
        root: Digest([2; 32]),
    };
    let actions = engine.local_scan(vec![observed], Vec::new(), 0);
    assert!(engine.index().get("huge.bin").is_none());
    assert!(
        actions
            .iter()
            .any(|a| matches!(a, Action::Event(Event::Error { op, .. }) if op == "index"))
    );
}

#[test]
fn a_holder_that_keeps_failing_is_not_asked_in_a_loop() {
    let mut sim = Sim::new(&["b", "d"]);
    let bytes = pseudo_random(256 * 1024, 13);
    sim.write("b", "data.bin", &bytes);
    sim.settle();
    sim.stop("d");

    // b's copy rots behind its engine's back, and b is d's only source.
    let b = sim.idx("b");
    sim.devices[b].disk.files.get_mut("data.bin").unwrap().bytes = pseudo_random(256 * 1024, 77);
    sim.start("d");
    sim.connect("b", "d");
    let mut frames = 0;
    while let Some((from, to, frame)) = sim.wire.pop_front() {
        frames += 1;
        assert!(frames < 200, "d keeps asking a holder that keeps failing");
        sim.deliver(from, to, frame);
    }
    assert!(sim.read("d", "data.bin").is_none());

    // Fresh source information: b rescans and announces what it really has.
    sim.settle();
    sim.assert_converged(&["b", "d"]);
}

#[test]
fn a_merge_too_large_to_send_keeps_the_local_entry() {
    let (a, b) = (DeviceId::new("a").unwrap(), DeviceId::new("b").unwrap());
    // Each side's vector alone fits a frame; merged, they do not.
    let vector = |prefix: &str| -> agent_sync::model::VersionVector {
        (0..95_000)
            .map(|i| (DeviceId::new(format!("{prefix}{i:0>90}")).unwrap(), 1))
            .collect()
    };
    let entry = |bytes: &[u8], version, by: &DeviceId| {
        let map = ChunkMap::build(bytes);
        agent_sync::file::FileInfo {
            name: "x.md".into(),
            kind: FileKind::File,
            size: map.size(),
            mtime_ns: 1,
            executable: false,
            deleted: false,
            version,
            modified_by: by.clone(),
            sequence: 1,
            chunks: map.leaves().iter().copied().map(Digest::from).collect(),
            root: map.root().into(),
        }
    };
    let ours = entry(b"ours", vector("p"), &b);
    let theirs = entry(b"theirs", vector("q"), &a);
    assert!(agent_sync::protocol::entry_fits(&ours) && agent_sync::protocol::entry_fits(&theirs));

    let mut index = Index::new(b.clone(), 1);
    index.adopt(ours.clone());
    let mut engine = Engine::new(FOLDER, index, Ignore::default());
    engine.peer_connected(a.clone());
    let hello = Message::Hello {
        protocol: agent_sync::protocol::PROTOCOL_VERSION,
        device: a.clone(),
        folder: FOLDER.into(),
        epoch: 9,
        resume_after: 0,
        resume_epoch: 0,
    };
    engine.message(&a, hello, 0);
    let actions = engine.message(
        &a,
        Message::Index {
            files: vec![theirs],
            full: true,
            last: true,
        },
        0,
    );
    assert!(
        actions
            .iter()
            .any(|action| matches!(action, Action::Event(Event::Error { op, .. }) if op == "merge"))
    );
    assert_eq!(
        engine.index().get("x.md").unwrap().root,
        ours.root,
        "the local entry is kept"
    );
}

#[test]
fn an_entry_ignored_then_allowed_is_pulled_without_a_resync() {
    let (a, b) = (DeviceId::new("a").unwrap(), DeviceId::new("b").unwrap());
    let entry = |name: &str, sequence| {
        let map = ChunkMap::build(name.as_bytes());
        agent_sync::file::FileInfo {
            name: name.into(),
            kind: FileKind::File,
            size: map.size(),
            mtime_ns: 1,
            executable: false,
            deleted: false,
            version: agent_sync::model::VersionVector::new().bumped(&a),
            modified_by: a.clone(),
            sequence,
            chunks: map.leaves().iter().copied().map(Digest::from).collect(),
            root: map.root().into(),
        }
    };
    let mut engine = Engine::new(FOLDER, Index::new(b, 1), Ignore::parse("x.md\n"));
    engine.peer_connected(a.clone());
    let hello = Message::Hello {
        protocol: agent_sync::protocol::PROTOCOL_VERSION,
        device: a.clone(),
        folder: FOLDER.into(),
        epoch: 9,
        resume_after: 0,
        resume_epoch: 0,
    };
    engine.message(&a, hello, 0);
    let files = vec![entry("x.md", 1), entry("y.md", 2)];
    let actions = engine.message(
        &a,
        Message::Index {
            files,
            full: true,
            last: true,
        },
        0,
    );
    let staged = |actions: &[Action], name: &str| {
        actions
            .iter()
            .any(|action| matches!(action, Action::Stage { path, .. } if path == name))
    };
    assert!(staged(&actions, "y.md") && !staged(&actions, "x.md"));
    assert_eq!(
        engine.index().peer(&a).unwrap().max_sequence,
        2,
        "the cursor moved past x.md"
    );

    // The rule goes away: x.md is pulled from what was recorded, with no new index from a.
    let actions = engine.set_ignore(Ignore::default());
    assert!(
        staged(&actions, "x.md"),
        "x.md is pulled once no longer ignored: {actions:?}"
    );
}
