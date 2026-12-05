//! A sans-IO folder sync engine in the style of Syncthing's Block Exchange Protocol.
//!
//! The crate decides; it never touches a disk, a clock or a socket. A host (agent-knowledge's
//! CLI, agent-share, a browser) feeds it what it observed and carries out what it asks for.
//! That keeps it deterministic, testable without I/O, and buildable for `wasm32`.

pub mod conflict;
pub mod engine;
pub mod file;
pub mod ignore;
pub mod index;
pub mod model;
pub mod protocol;

pub use engine::{Action, ChunkRead, Engine, Event, Expect, Observed, Outcome, ReadPurpose};
pub use file::{Digest, FileInfo, FileKind};
pub use index::Index;
pub use model::{Causality, DeviceId, VersionVector};
pub use protocol::Message;
