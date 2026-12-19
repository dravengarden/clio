//! `VLC1`: sealed generations as immutable columnar segments (`seg-<n>.col`).

pub(crate) mod file;
pub(crate) mod fuse;
pub(crate) mod index;
pub(crate) mod pack;
pub(crate) mod shred;
pub(crate) mod text;
pub(crate) mod token;

use std::io;

/// Most rows of one block.
pub(crate) const MAX_ROWS: usize = 4096;
/// A block ends with the line that reaches this much raw text.
pub(crate) const TARGET_RAW_BYTES: usize = 6 << 20;
/// Most bytes that one decoded column, or the lines of one block, can take.
pub(crate) const MAX_DECODED: usize = 16 << 20;

pub(crate) fn damaged() -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, "damaged columnar segment")
}
