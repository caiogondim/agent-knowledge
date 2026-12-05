# The agent-sync protocol

agent-knowledge keeps a folder in sync between devices with a trimmed version of
Syncthing's Block Exchange Protocol (BEP). The engine is the `agent-sync` crate
(`crates/agent-sync`). It is sans-IO: it never touches a disk, a clock or a
socket, so agent-share (native and browser) and habilis-network can host it.
agent-knowledge's CLI is one host (`src/host/`, `src/sync.rs`).

## Model

**Device.** A folder on one machine. Its id is random, made once, and kept in
`<folder>/.agent-knowledge/device`.

**Index.** What a device knows about every path, persisted in
`<folder>/.agent-knowledge/index`. Each entry (`FileInfo`) holds:

| Field | Meaning |
|---|---|
| `name` | Relative `/`-separated path |
| `kind` | `File` or `Dir` |
| `size`, `mtime_ns`, `executable` | Synced metadata |
| `deleted` | A tombstone: the path was deleted. Kept, so "deleted" and "never seen" stay apart |
| `version` | Version vector: one counter per actor that changed the path |
| `modified_by` | The device that made this version |
| `sequence` | Position in this device's change log |
| `chunks`, `root` | 64 KiB blake3 chunk addresses and their root (from `habilis-network-chunks`) |

**Actor.** The device id plus the index epoch. A device that loses its index
starts counting under a new actor, so it never reuses a version vector for
other bytes.

**Epoch.** A random id for one incarnation of an index. A peer's resume cursor
is only valid under the epoch it was taken in.

## Wire

Frames are a 4-byte big-endian length then a postcard body, capped at 16 MiB.

| Message | Purpose |
|---|---|
| `Hello { protocol, device, folder, epoch, resume_after, resume_epoch }` | First message each way. Nothing else is answered before it. |
| `Index { files, full, last }` | Index entries, in batches under 512 KiB. `full` replaces what the receiver knew of the sender. |
| `ChunkRequest { id, hash }` / `ChunkResponse { id, data }` | Fetch one chunk by its address, from any peer that has it |
| `Ping`, `Close { reason }` | |

On `Hello`, the receiver sends its whole index if `resume_epoch` is not its
current epoch (or the cursor is 0 or ahead of its log), and otherwise only the
entries after `resume_after`. After that, every local change is sent as a
delta.

## Pulling

For each path, a device compares the newest remote entry with its own:

- **Remote is newer** (its version dominates): pull it. A tombstone removes the
  file. A dir tombstone waits until nothing is left under the dir.
- **Remote is older or equal:** nothing.
- **Concurrent:** a conflict. If the content is the same, the versions merge.
  Otherwise the winner is the edit over a delete, then the newer mtime, then
  the higher device id. The loser is kept as
  `stem.sync-conflict-YYYYMMDD-HHMMSS-DEVICE.ext`, a normal file that syncs
  everywhere. The winner's side does nothing; the loser's side keeps the copy
  and takes the winner.

When several peers announce concurrent versions, a device acts on the one the
conflict rule picks, so every device converges on the same winner.

A pull builds the file in `<folder>/.agent-knowledge/staging/`:

1. Each chunk is read from a local file that already has it (a rename or an
   append moves no bytes), or else requested from a connected peer that holds
   it. A peer that fails a chunk is skipped for it.
2. Every chunk is checked against its address before it is written.
3. The file is moved into place only if the path still holds what the engine
   expected (`Expect`), so a local edit made meanwhile is never overwritten;
   the next scan records that edit as a new version instead.

## Discovery and trust

The habilis-network mesh does discovery and trust. Each member publishes
`{"sync": {"device", "addr", "at"}}` in its own slice of the mesh state. The
newest entry per device wins, and entries dated more than a minute ahead are
ignored. Files move on a separate iroh endpoint with ALPN
`agent-knowledge/sync/1`:

- The device with the lower id dials.
- Each side first sends its device id.
- The acceptor admits only an endpoint the mesh state lists under that id.

### Link cap

A device holds at most 16 links (`DEFAULT_MAX_PEERS`; set
`AGENT_KNOWLEDGE_MAX_PEERS` to change it, at least 2). Up to the cap, every
pair links directly. Past it, each device sorts the listed device ids, its own
included, into a ring and links only to the `max / 2` devices on each side.
The rule is symmetric, so both ends agree on a link, and the ring is
connected. A change still reaches every device: a device that applies a file
records it in its own index and announces it to its own neighbors, hop by hop.
Links to devices that stop being neighbors (when others join) are closed.

## Scanning

The host walks the folder on watcher events and every 2 s. A file whose size
and mtime match its index entry is not read again: the index is the stat
cache. Ignored: any path with a component that starts with `.` (which covers
`.agent-knowledge/` and `.git/`), and the globs in `.agentignore` (`*`, `?`,
`**`, a leading or inner `/` anchors, a trailing `/` matches dirs).

## Limits

- One entry lists at most `MAX_FILE_CHUNKS` chunks (about 15 GiB). A larger
  file is not indexed and an `index` error is reported.
- Symlinks are not synced, and no path through a symlink is written or read.
- No file versioning or trash yet. Tombstones are never collected.
- Past the link cap, a change crosses the ring hop by hop, each device
  applying it before passing it on.
- The mesh is the trust boundary: any member can change any file. Two folders
  that share one `.agent-knowledge/device` (a copied folder) confuse each
  other; delete `device` and `index` in the copy.
