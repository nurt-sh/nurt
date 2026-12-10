//! Cuts the IPC stream Arrow's writer writes into the frames of its messages.
//!
//! Each message's header and body are copied into an allocation sized to them before its body is
//! written. A batch's body is written there once, buffer by buffer, where Arrow's own encoder
//! grows a body as it writes each buffer, to up to twice its length; a dictionary's is copied
//! there out of the body Arrow builds for it, which grows so.

#[cfg(test)]
mod tests;

use std::io::{self, Write};
use std::mem;

use bytes::Bytes;

use super::IpcFrame;

/// Bytes: what opens each message, its continuation marker and its metadata's length.
const OPENING: usize = 8;

/// The marker that opens each message, before its metadata's length.
const CONTINUATION: [u8; 4] = [0xff; 4];

/// Bytes: where a frame's body begins in its allocation, after its header, a multiple of the
/// alignment the stream gives each buffer and of every one a type needs.
const BODY_ALIGNMENT: usize = 64;

/// A stream as a writer writes it, and the frames of the messages written whole.
#[derive(Debug, Default)]
pub(super) struct Written {
    /// What has been written of the opening of the message begun.
    opening: [u8; OPENING],
    opened: usize,
    /// Bytes of the message's metadata and its padding yet to be written.
    padded: usize,
    /// The message begun: its header, then its body from the next multiple of [`BODY_ALIGNMENT`],
    /// in an allocation of exactly that length.
    message: Vec<u8>,
    /// Bytes: the message's header, once written; none before.
    header: usize,
    /// Bytes of the message's body yet to be written.
    body: usize,
    /// The frames of the messages written whole, in the order written.
    frames: Vec<IpcFrame>,
}

impl Written {
    /// The frame of the last message written whole, its room kept for those written next.
    pub(super) fn last(&mut self) -> Option<IpcFrame> {
        self.frames.pop()
    }

    /// The frames of the messages written whole since the last call, in the order written.
    pub(super) fn take(&mut self) -> Vec<IpcFrame> {
        mem::take(&mut self.frames)
    }

    /// Forgets the message begun and every frame not taken, after a write that failed part way.
    pub(super) fn forget(&mut self) {
        *self = Self::default();
    }

    /// Takes as much of `bytes` as the message begun needs next; how much it took.
    fn step(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if self.opened < OPENING {
            let taken = bytes.len().min(OPENING - self.opened);
            self.opening[self.opened..self.opened + taken].copy_from_slice(&bytes[..taken]);
            self.opened += taken;
            if self.opened == OPENING {
                self.open()?;
            }
            return Ok(taken);
        }
        let taken = if self.header == 0 {
            // Arrow writes a message's metadata in one call, and its padding after it.
            let taken = bytes.len().min(self.padded);
            self.metadata(&bytes[..taken])?;
            taken
        } else if self.padded > 0 {
            let taken = bytes.len().min(self.padded);
            self.padded -= taken;
            taken
        } else {
            let taken = bytes.len().min(self.body);
            self.message.extend_from_slice(&bytes[..taken]);
            self.body -= taken;
            taken
        };
        self.end();
        Ok(taken)
    }

    /// Reads the opening of the message begun: its marker, and how long its padded metadata is.
    fn open(&mut self) -> io::Result<()> {
        let (marker, length) = self.opening.split_at(CONTINUATION.len());
        let length = <[u8; 4]>::try_from(length).map(i32::from_le_bytes);
        match (marker == CONTINUATION, length.map(usize::try_from)) {
            (true, Ok(Ok(padded))) if padded > 0 => {
                self.padded = padded;
                Ok(())
            }
            _ => Err(unexpected("a message opened with no metadata")),
        }
    }

    /// Takes `metadata`, the message's header, and makes room for it and the body it declares.
    fn metadata(&mut self, metadata: &[u8]) -> io::Result<()> {
        // The writer's own metadata, held to no limit: a schema's nests as deep as its fields.
        let options = flatbuffers::VerifierOptions {
            max_depth: usize::MAX,
            max_tables: usize::MAX,
            max_apparent_size: usize::MAX,
            ignore_missing_null_terminator: false,
        };
        let message = arrow_ipc::root_as_message_with_opts(&options, metadata)
            .map_err(|_| unexpected("a message's metadata is not a message"))?;
        let body = usize::try_from(message.bodyLength())
            .map_err(|_| unexpected("a message's body has a negative length"))?;
        let start = match body {
            0 => metadata.len(),
            _ => metadata.len().next_multiple_of(BODY_ALIGNMENT),
        };
        self.message = Vec::with_capacity(start + body);
        self.message.extend_from_slice(metadata);
        self.message.resize(start, 0);
        self.header = metadata.len();
        self.padded -= metadata.len();
        self.body = body;
        Ok(())
    }

    /// Makes the message begun a frame, where it has been written whole.
    fn end(&mut self) {
        if self.header == 0 || self.padded > 0 || self.body > 0 {
            return;
        }
        let message = Bytes::from(mem::take(&mut self.message));
        let frame = if message.len() == self.header {
            IpcFrame::new(message, Bytes::new())
        } else {
            // Header and body lie in one allocation, as they do in a frame that arrived.
            let start = self.header.next_multiple_of(BODY_ALIGNMENT);
            IpcFrame {
                header: message.slice(..self.header),
                body: message.slice(start..),
                allocation: message,
            }
        };
        self.frames.push(frame);
        self.opened = 0;
        self.header = 0;
    }
}

impl Write for Written {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        let mut rest = bytes;
        while !rest.is_empty() {
            let taken = self.step(rest)?;
            rest = &rest[taken..];
        }
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// The error of a stream that is not as Arrow's writer writes one, for `why`.
fn unexpected(why: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, why)
}
