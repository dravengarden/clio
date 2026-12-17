//! Compressed ranges of files that are read at once. Threads that read are
//! short-lived, so contexts and buffers stay with the process: a new context
//! and its memory cost more than most ranges.
use super::{File, invalid, io, pread_into};
use std::{
    ops::{Deref, DerefMut},
    sync::{Mutex, PoisonError},
};

/// As many as readers commonly run at a time.
const IDLE: usize = 4;
/// Larger buffers are not kept.
const KEEP: usize = 1 << 20;

pub(super) struct Inflate {
    context: zstd::bulk::Decompressor<'static>,
    pub compressed: Vec<u8>,
    pub data: Vec<u8>,
}
impl Inflate {
    pub fn read(&mut self, file: &File, offset: u64, len: usize) -> io::Result<()> {
        pread_into(file, offset, len, &mut self.compressed)
    }
    /// Decompress what was read, which must have this size.
    pub fn run(&mut self, size: usize) -> io::Result<()> {
        self.data.clear();
        self.data.reserve_exact(size);
        self.context
            .decompress_to_buffer(&self.compressed, &mut self.data)
            .map_err(|_| invalid())?;
        if self.data.len() == size {
            Ok(())
        } else {
            Err(invalid())
        }
    }
}

static POOL: Mutex<Vec<Inflate>> = Mutex::new(Vec::new());

/// Returns to the pool when it is dropped. The buffers are empty at first.
pub(super) struct Lease(Option<Inflate>);
pub(super) fn lease() -> io::Result<Lease> {
    let idle = POOL.lock().unwrap_or_else(PoisonError::into_inner).pop();
    Ok(Lease(Some(match idle {
        Some(idle) => idle,
        None => Inflate {
            context: zstd::bulk::Decompressor::new()?,
            compressed: vec![],
            data: vec![],
        },
    })))
}
impl Deref for Lease {
    type Target = Inflate;
    fn deref(&self) -> &Inflate {
        self.0.as_ref().expect("until it is dropped")
    }
}
impl DerefMut for Lease {
    fn deref_mut(&mut self) -> &mut Inflate {
        self.0.as_mut().expect("until it is dropped")
    }
}
impl Drop for Lease {
    fn drop(&mut self) {
        let Some(mut used) = self.0.take() else {
            return;
        };
        for buffer in [&mut used.compressed, &mut used.data] {
            buffer.clear();
            if buffer.capacity() > KEEP {
                *buffer = vec![];
            }
        }
        let mut pool = POOL.lock().unwrap_or_else(PoisonError::into_inner);
        if pool.len() < IDLE {
            pool.push(used);
        }
    }
}
