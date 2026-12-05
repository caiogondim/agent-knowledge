//! The wire protocol between two devices, and its framing.
//!
//! A trimmed Syncthing BEP: a handshake that says where to resume, index exchange (full on first
//! contact, deltas after), and chunk requests by content address. Compression, encryption and
//! auth belong to the transport. Frames are a 4-byte big-endian length then a postcard body.

use serde::{Deserialize, Serialize};

use crate::file::{Digest, FileInfo};
use crate::model::DeviceId;

/// Bumped on any incompatible change to `Message`. A peer with another version is refused at
/// the handshake rather than misread.
pub const PROTOCOL_VERSION: u32 = 1;

/// A frame body may not exceed this. A 64 KiB chunk and a batch of index entries fit easily; a
/// larger length prefix means a broken or hostile peer.
pub const MAX_FRAME_BYTES: usize = 16 * 1024 * 1024;

/// Index entries are sent in batches that encode to at most this, so a large folder never
/// produces a frame near the limit.
pub const INDEX_BATCH_BYTES: usize = 512 * 1024;

/// Room for the message envelope around a batch of entries.
const ENVELOPE_BYTES: usize = 64;

/// The most one encoded index entry may take, so any entry fits a frame on its own.
pub const MAX_ENTRY_BYTES: usize = MAX_FRAME_BYTES - 4 * 1024;

/// The most chunks one index entry may list: about 14 GiB at 64 KiB a chunk, leaving 1 MiB of the
/// entry for its name and version vector. The engine refuses to index or accept a larger file.
pub const MAX_FILE_CHUNKS: usize = (MAX_ENTRY_BYTES - 1024 * 1024) / 33;

/// True if `info` encodes within [`MAX_ENTRY_BYTES`]. Cheap for the common case: an entry whose
/// size bound is far below the limit is not serialized to find out.
pub fn entry_fits(info: &FileInfo) -> bool {
    // Each actor: its id, a length prefix and a counter (at most 10 bytes each).
    let actors: usize = info.version.actors().map(|actor| actor.as_str().len() + 20).sum();
    let bound = 33 * info.chunks.len() + actors + info.modified_by.as_str().len() + info.name.len() + 256;
    if bound < MAX_ENTRY_BYTES / 2 {
        return true;
    }
    postcard::to_allocvec(info).is_ok_and(|bytes| bytes.len() <= MAX_ENTRY_BYTES)
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Message {
    /// First message each way. `epoch` is the sender's index epoch. `resume_after` is the highest
    /// sequence of the receiver's log the sender has applied, under the receiver's epoch
    /// `resume_epoch`: if that is still the receiver's epoch, it sends only what follows,
    /// otherwise its whole index.
    Hello {
        protocol: u32,
        device: DeviceId,
        folder: String,
        epoch: u64,
        resume_after: u64,
        resume_epoch: u64,
    },
    /// Index entries. `full` is true for the first batches after a `Hello` with `resume_after`
    /// 0; `last` marks the final batch of one exchange.
    Index {
        files: Vec<FileInfo>,
        full: bool,
        last: bool,
    },
    /// Ask for one chunk by its address.
    ChunkRequest {
        id: u64,
        hash: Digest,
    },
    /// The chunk, or `None` if the peer no longer has it.
    ChunkResponse {
        id: u64,
        data: Option<Vec<u8>>,
    },
    Ping,
    Close {
        reason: String,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FrameError {
    TooLarge(usize),
    Malformed(String),
}

impl std::fmt::Display for FrameError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::TooLarge(len) => write!(f, "frame of {len} bytes exceeds {MAX_FRAME_BYTES}"),
            Self::Malformed(error) => write!(f, "malformed frame: {error}"),
        }
    }
}

impl std::error::Error for FrameError {}

/// One message as a frame: length prefix and body.
pub fn encode(message: &Message) -> Result<Vec<u8>, FrameError> {
    let body = postcard::to_allocvec(message).map_err(|error| FrameError::Malformed(error.to_string()))?;
    if body.len() > MAX_FRAME_BYTES {
        return Err(FrameError::TooLarge(body.len()));
    }
    let len = u32::try_from(body.len()).map_err(|_| FrameError::TooLarge(body.len()))?;
    let mut frame = Vec::with_capacity(4 + body.len());
    frame.extend_from_slice(&len.to_be_bytes());
    frame.extend_from_slice(&body);
    Ok(frame)
}

/// Split index entries into `Index` messages that each encode under `INDEX_BATCH_BYTES`. Always
/// returns at least one message, so an empty index still tells the peer the exchange is done.
pub fn index_batches(files: Vec<FileInfo>, full: bool) -> Vec<Message> {
    let mut batches = Vec::new();
    let mut batch = Vec::new();
    let mut batch_bytes = 0;
    for info in files {
        let size = postcard::to_allocvec(&info)
            .map(|bytes| bytes.len())
            .unwrap_or(INDEX_BATCH_BYTES);
        if !batch.is_empty() && batch_bytes + size + ENVELOPE_BYTES > INDEX_BATCH_BYTES {
            batches.push(std::mem::take(&mut batch));
            batch_bytes = 0;
        }
        batch_bytes += size;
        batch.push(info);
    }
    batches.push(batch);
    let count = batches.len();
    batches
        .into_iter()
        .enumerate()
        .map(|(position, files)| Message::Index {
            files,
            full,
            last: position + 1 == count,
        })
        .collect()
}

/// Turns a byte stream back into messages. Feed it whatever the transport delivered; it keeps a
/// partial frame until the rest arrives. No I/O of its own.
#[derive(Debug, Default)]
pub struct Decoder {
    buffer: Vec<u8>,
}

impl Decoder {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn push(&mut self, bytes: &[u8]) {
        self.buffer.extend_from_slice(bytes);
    }

    /// The next complete message, `Ok(None)` if more bytes are needed, or an error after which
    /// the connection must be dropped.
    pub fn next_message(&mut self) -> Result<Option<Message>, FrameError> {
        let Some(prefix) = self.buffer.first_chunk::<4>() else {
            return Ok(None);
        };
        let len = u32::from_be_bytes(*prefix) as usize;
        if len > MAX_FRAME_BYTES {
            return Err(FrameError::TooLarge(len));
        }
        if self.buffer.len() < 4 + len {
            return Ok(None);
        }
        let message =
            postcard::from_bytes(&self.buffer[4..4 + len]).map_err(|error| FrameError::Malformed(error.to_string()));
        self.buffer.drain(..4 + len);
        message.map(Some)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::file::tests::file;

    fn dev(id: &str) -> DeviceId {
        DeviceId::new(id).unwrap()
    }

    fn roundtrip(message: &Message) -> Message {
        let mut decoder = Decoder::new();
        decoder.push(&encode(message).unwrap());
        let back = decoder.next_message().unwrap().unwrap();
        assert!(decoder.next_message().unwrap().is_none());
        back
    }

    #[test]
    fn every_message_roundtrips() {
        let a = dev("a");
        let messages = [
            Message::Hello {
                protocol: PROTOCOL_VERSION,
                device: a.clone(),
                folder: "f".into(),
                epoch: 3,
                resume_after: 7,
                resume_epoch: 4,
            },
            Message::Index {
                files: vec![file("x", b"hello", &a)],
                full: true,
                last: true,
            },
            Message::ChunkRequest {
                id: 1,
                hash: Digest([9; 32]),
            },
            Message::ChunkResponse {
                id: 1,
                data: Some(vec![1, 2, 3]),
            },
            Message::ChunkResponse { id: 2, data: None },
            Message::Ping,
            Message::Close { reason: "bye".into() },
        ];
        for message in &messages {
            assert_eq!(&roundtrip(message), message);
        }
    }

    #[test]
    fn decoder_reassembles_split_and_joined_frames() {
        let one = encode(&Message::Ping).unwrap();
        let two = encode(&Message::ChunkResponse {
            id: 3,
            data: Some(vec![7; 70_000]),
        })
        .unwrap();
        let stream: Vec<u8> = one.iter().chain(two.iter()).copied().collect();

        let mut decoder = Decoder::new();
        let mut out = Vec::new();
        for byte_chunk in stream.chunks(1000) {
            decoder.push(byte_chunk);
            while let Some(message) = decoder.next_message().unwrap() {
                out.push(message);
            }
        }
        assert_eq!(out.len(), 2);
        assert_eq!(out[0], Message::Ping);
    }

    #[test]
    fn decoder_refuses_an_oversized_or_garbage_frame() {
        let mut decoder = Decoder::new();
        decoder.push(&(MAX_FRAME_BYTES as u32 + 1).to_be_bytes());
        assert!(matches!(decoder.next_message(), Err(FrameError::TooLarge(_))));

        let mut decoder = Decoder::new();
        decoder.push(&3u32.to_be_bytes());
        decoder.push(&[0xff, 0xff, 0xff]);
        assert!(matches!(decoder.next_message(), Err(FrameError::Malformed(_))));
    }

    #[test]
    fn index_batches_split_a_large_index_and_mark_the_last() {
        let a = dev("a");
        let files: Vec<_> = (0..10_000)
            .map(|i| file(&format!("d/f{i:04}.md"), format!("{i}").as_bytes(), &a))
            .collect();
        let batches = index_batches(files, true);
        assert!(batches.len() > 1, "10,000 entries need more than one batch");
        let mut total = 0;
        for (position, batch) in batches.iter().enumerate() {
            let frame = encode(batch).unwrap();
            assert!(
                frame.len() <= INDEX_BATCH_BYTES + 4096,
                "batch {position} is {} bytes",
                frame.len()
            );
            let Message::Index { files, full, last } = batch else {
                panic!("not an index")
            };
            assert!(full);
            assert_eq!(*last, position + 1 == batches.len());
            total += files.len();
        }
        assert_eq!(total, 10_000);
    }

    #[test]
    fn entry_fits_counts_the_real_length_of_actor_ids() {
        let a = dev("a");
        let mut info = file("x", b"hello", &a);
        assert!(entry_fits(&info));
        let long = |c: char| DeviceId::new(c.to_string().repeat(9 * 1024 * 1024)).unwrap();
        info.version = [(long('p'), 1), (long('q'), 1)].into_iter().collect();
        assert!(!entry_fits(&info), "two 9 MiB actor ids cannot fit a 16 MiB frame");
    }

    #[test]
    fn an_empty_index_is_one_last_batch() {
        assert_eq!(
            index_batches(Vec::new(), false),
            vec![Message::Index {
                files: vec![],
                full: false,
                last: true
            }]
        );
    }
}
