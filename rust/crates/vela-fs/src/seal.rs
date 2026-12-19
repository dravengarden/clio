//! The seal trailer of a version 7 payload, and reading its frames.
//!
//! A sealed payload is a run of zstd data frames, each with a content checksum,
//! followed by one zstd skippable frame: the seal trailer. It carries a random
//! seal id, the generation number, the number of data frames and their byte
//! length. Decoders skip it. Indexes name the seal id, so an index of another
//! payload is never trusted, and trusting an index reads only these 48 bytes.

use std::io::{self, Read, Seek, SeekFrom};
use std::path::Path;
use zstd::stream::raw::{InBuffer, Operation, OutBuffer};

/// Magic of the skippable frame that holds the trailer.
const MAGIC: u32 = 0x184D_2A5E;
const CONTENT: u32 = 40;
/// Bytes of the whole trailer, at the end of the payload.
pub(crate) const LEN: u64 = 48;
const ZSTD_MAGIC: u32 = 0xFD2F_B528;
/// The content checksum flag of a frame header descriptor.
const CHECKSUM_FLAG: u8 = 0x04;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Trailer {
    pub(crate) id: [u8; 16],
    pub(crate) generation: u64,
    pub(crate) frames: u64,
    pub(crate) data_len: u64,
}

impl Trailer {
    /// A trailer with a new random seal id.
    #[cfg(any(test, feature = "legacy-writer"))]
    pub(crate) fn new(generation: u64, frames: u64, data_len: u64) -> io::Result<Self> {
        let mut id = [0; 16];
        getrandom::getrandom(&mut id).map_err(|e| io::Error::other(e.to_string()))?;
        Ok(Self {
            id,
            generation,
            frames,
            data_len,
        })
    }

    #[cfg(any(test, feature = "legacy-writer"))]
    pub(crate) fn encode(&self) -> [u8; LEN as usize] {
        let mut out = [0; LEN as usize];
        out[..4].copy_from_slice(&MAGIC.to_le_bytes());
        out[4..8].copy_from_slice(&CONTENT.to_le_bytes());
        out[8..24].copy_from_slice(&self.id);
        out[24..32].copy_from_slice(&self.generation.to_le_bytes());
        out[32..40].copy_from_slice(&self.frames.to_le_bytes());
        out[40..48].copy_from_slice(&self.data_len.to_le_bytes());
        out
    }

    fn decode(bytes: &[u8; LEN as usize]) -> Option<Self> {
        let word = |at: usize| u32::from_le_bytes(bytes[at..at + 4].try_into().unwrap());
        let number = |at: usize| u64::from_le_bytes(bytes[at..at + 8].try_into().unwrap());
        (word(0) == MAGIC && word(4) == CONTENT).then(|| Self {
            id: bytes[8..24].try_into().unwrap(),
            generation: number(24),
            frames: number(32),
            data_len: number(40),
        })
    }

    /// The seal id as an index stores it.
    pub(crate) fn id_hex(&self) -> String {
        hex(&self.id)
    }

    /// Whether a payload of `len` bytes ends with exactly this trailer.
    pub(crate) fn covers(&self, len: u64) -> bool {
        self.data_len.checked_add(LEN) == Some(len)
    }
}

pub(crate) fn hex(bytes: &[u8]) -> String {
    use std::fmt::Write;
    bytes.iter().fold(String::new(), |mut out, b| {
        let _ = write!(out, "{b:02x}");
        out
    })
}

/// The length of the payload at `path` and its trailer, from one `stat` and
/// one read of the last 48 bytes. `None` when it has no valid trailer.
pub(crate) fn read(path: &Path) -> io::Result<(u64, Option<Trailer>)> {
    let mut file = crate::fs_security::open_regular_file_read(path)?;
    let len = file.metadata()?.len();
    let Some(at) = len.checked_sub(LEN) else {
        return Ok((len, None));
    };
    file.seek(SeekFrom::Start(at))?;
    let mut bytes = [0; LEN as usize];
    file.read_exact(&mut bytes)?;
    let trailer = Trailer::decode(&bytes).filter(|t| t.covers(len));
    Ok((len, trailer))
}

/// Whether the payload at `path` ends with what starts a seal trailer: its
/// skippable frame magic and size, whatever lengths it records.
pub(crate) fn has_seal(path: &Path) -> io::Result<bool> {
    let mut file = crate::fs_security::open_regular_file_read(path)?;
    let Some(at) = file.metadata()?.len().checked_sub(LEN) else {
        return Ok(false);
    };
    file.seek(SeekFrom::Start(at))?;
    let mut head = [0; 8];
    file.read_exact(&mut head)?;
    Ok(head[..4] == MAGIC.to_le_bytes() && head[4..] == CONTENT.to_le_bytes())
}

/// Whether a zstd frame starts with this header and has a content checksum.
pub(crate) fn has_checksum(frame: &[u8]) -> bool {
    frame.len() > 4 && frame[..4] == ZSTD_MAGIC.to_le_bytes() && frame[4] & CHECKSUM_FLAG != 0
}

fn invalid(what: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, what.to_owned())
}

/// The decompressed text of a version 7 payload. Every data frame must have a
/// content checksum, which zstd verifies, and the payload must end with the
/// expected trailer after as many frames and bytes as it records. Any other
/// content is an error.
pub(crate) struct Frames<R> {
    input: R,
    buf: Box<[u8]>,
    pos: usize,
    end: usize,
    eof: bool,
    decoder: zstd::stream::raw::Decoder<'static>,
    in_frame: bool,
    seen: u64,
    data_len: u64,
    expected: Trailer,
    done: bool,
}

impl<R: Read> Frames<R> {
    pub(crate) fn new(input: R, expected: Trailer) -> io::Result<Self> {
        Ok(Self {
            input,
            buf: vec![0; 64 * 1024].into_boxed_slice(),
            pos: 0,
            end: 0,
            eof: false,
            decoder: zstd::stream::raw::Decoder::new()?,
            in_frame: false,
            seen: 0,
            data_len: 0,
            expected,
            done: false,
        })
    }

    /// Read until at least `want` bytes are buffered, or the input ends.
    fn fill(&mut self, want: usize) -> io::Result<()> {
        if self.end - self.pos >= want || self.eof {
            return Ok(());
        }
        self.buf.copy_within(self.pos..self.end, 0);
        self.end -= self.pos;
        self.pos = 0;
        while self.end < want.max(1) && !self.eof {
            let n = self.input.read(&mut self.buf[self.end..])?;
            if n == 0 {
                self.eof = true;
            }
            self.end += n;
        }
        Ok(())
    }

    fn start(&mut self) -> io::Result<()> {
        self.fill(8)?;
        let head = &self.buf[self.pos..self.end];
        if head.len() >= 4 && head[..4] == MAGIC.to_le_bytes() {
            self.fill(LEN as usize + 1)?;
            let rest = &self.buf[self.pos..self.end];
            let trailer = rest
                .get(..LEN as usize)
                .and_then(|b| Trailer::decode(b.try_into().unwrap()));
            if rest.len() != LEN as usize
                || trailer != Some(self.expected)
                || self.seen != self.expected.frames
                || self.data_len != self.expected.data_len
            {
                return Err(invalid("payload does not match its seal"));
            }
            self.done = true;
            return Ok(());
        }
        if !has_checksum(head) {
            return Err(invalid("zstd frame without a content checksum"));
        }
        self.decoder.reinit()?;
        self.in_frame = true;
        self.seen += 1;
        Ok(())
    }
}

impl<R: Read> Read for Frames<R> {
    fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
        if out.is_empty() {
            return Ok(0);
        }
        loop {
            if self.done {
                return Ok(0);
            }
            if !self.in_frame {
                self.start()?;
                continue;
            }
            let buffered = self.end - self.pos;
            let mut input = InBuffer::around(&self.buf[self.pos..self.end]);
            let mut output = OutBuffer::around(&mut *out);
            let hint = self.decoder.run(&mut input, &mut output)?;
            let used = input.pos();
            self.pos += used;
            self.data_len += used as u64;
            if hint == 0 {
                self.in_frame = false;
            }
            if output.pos() > 0 {
                return Ok(output.pos());
            }
            if hint != 0 && used == buffered {
                // The decoder holds what it got and needs more.
                self.fill(1)?;
                if self.pos == self.end {
                    return Err(io::ErrorKind::UnexpectedEof.into());
                }
            }
        }
    }
}
