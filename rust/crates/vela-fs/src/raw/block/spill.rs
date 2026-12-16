//! Bound sequence scratch independently of event order and sequence span.
//! Sorted partial runs use exactly the footer gap/length representation.
use super::{Sequences, Sink, check, invalid, io, number, secure, var};
use std::{
    cmp::Reverse,
    collections::BinaryHeap,
    io::{BufRead, BufReader, BufWriter, Write},
    path::Path,
    sync::atomic::{AtomicU64, Ordering},
};

// Merge equal-size batches before reaching the descriptor limit. This
// avoids rewriting the oldest run on every spill for a full day of data.
#[derive(Default)]
pub(super) struct Files {
    pub files: Vec<secure::PinnedTempFile>,
    levels: Vec<u8>,
}
impl Files {
    pub fn push(
        &mut self,
        file: secure::PinnedTempFile,
        root: &Path,
        stem: &str,
        left: &AtomicU64,
        merge: impl Fn(&[secure::PinnedTempFile], &mut BufWriter<Sink<'_>>) -> io::Result<()>,
    ) -> io::Result<()> {
        self.files.push(file);
        self.levels.push(0);
        loop {
            let end = self.files.len();
            let start = if end >= 128 {
                0
            } else if end >= 16 && self.levels[end - 16] == self.levels[end - 1] {
                end - 16
            } else {
                break;
            };
            let mut replacement = secure::create_pinned_evidence_temp_file(
                &root.join(stem),
                crate::EvidenceAccess::Private,
            )?;
            let mut out = BufWriter::new(Sink::new(&mut replacement, left)?);
            merge(&self.files[start..], &mut out)?;
            out.flush()?;
            drop(out);
            let level = self.levels[start] + 1;
            self.levels.truncate(start);
            self.levels.push(level);
            for tmp in self.files.drain(start..) {
                let path = tmp.path.clone();
                let bytes = path.metadata()?.len();
                drop(tmp);
                if !path.try_exists()? {
                    left.fetch_add(bytes, Ordering::Relaxed);
                }
            }
            self.files.push(replacement);
        }
        Ok(())
    }
}

#[derive(Default)]
pub(super) struct Runs {
    pending: Sequences,
    runs: Files,
}
impl Runs {
    pub(super) fn insert(&mut self, n: u64, root: &Path, left: &AtomicU64) -> io::Result<()> {
        self.pending.insert(n)?;
        if self.pending.0.len() >= 4096 {
            self.flush(root, left)?;
        }
        Ok(())
    }
    fn flush(&mut self, root: &Path, left: &AtomicU64) -> io::Result<()> {
        if self.pending.0.is_empty() {
            return Ok(());
        }
        let mut tmp = secure::create_pinned_evidence_temp_file(
            &root.join("sequence"),
            crate::EvidenceAccess::Private,
        )?;
        let mut w = BufWriter::new(Sink::new(&mut tmp, left)?);
        self.pending.runs(|gap, len| {
            var(&mut w, gap)?;
            var(&mut w, len)
        })?;
        w.flush()?;
        drop(w);
        self.runs.push(tmp, root, "sequence", left, |files, out| {
            Self::sorted(files, |gap, len| {
                var(out, gap)?;
                var(out, len)
            })?;
            Ok(())
        })?;
        self.pending.0.clear();
        Ok(())
    }
    fn sorted(
        files: &[secure::PinnedTempFile],
        mut emit: impl FnMut(u64, u64) -> io::Result<()>,
    ) -> io::Result<u64> {
        let mut inputs = vec![];
        let mut heap = BinaryHeap::new();
        for (i, tmp) in files.iter().enumerate() {
            let mut r = BufReader::new(secure::open_regular_file_read(&tmp.path)?);
            let gap = number(&mut r)?;
            let len = number(&mut r)?;
            heap.push(Reverse((
                gap.checked_add(1).ok_or_else(invalid)?,
                gap.checked_add(len).ok_or_else(invalid)?,
                i,
            )));
            inputs.push(r);
        }
        let (mut first, mut last, mut prev, mut count) = (0, 0, 0, 0);
        while let Some(Reverse((start, end, i))) = heap.pop() {
            check(start > last && end >= start)?;
            if first != 0 && start != last + 1 {
                emit(first - prev - 1, last - first + 1)?;
                count += 1;
                prev = last;
                first = 0;
            }
            if first == 0 {
                first = start;
            }
            last = end;
            let r = &mut inputs[i];
            if !r.fill_buf()?.is_empty() {
                let base = end.checked_add(number(r)?).ok_or_else(invalid)?;
                heap.push(Reverse((
                    base.checked_add(1).ok_or_else(invalid)?,
                    base.checked_add(number(r)?).ok_or_else(invalid)?,
                    i,
                )));
            }
        }
        check(first != 0)?;
        emit(first - prev - 1, last - first + 1)?;
        Ok(count + 1)
    }
    pub(super) fn write(
        &mut self,
        w: &mut impl Write,
        root: &Path,
        left: &AtomicU64,
    ) -> io::Result<()> {
        if self.runs.files.is_empty() {
            var(w, self.pending.runs(|_, _| Ok(()))?)?;
            self.pending.runs(|gap, len| {
                var(w, gap)?;
                var(w, len)
            })?;
        } else {
            self.flush(root, left)?;
            var(w, Self::sorted(&self.runs.files, |_, _| Ok(()))?)?;
            Self::sorted(&self.runs.files, |gap, len| {
                var(w, gap)?;
                var(w, len)
            })?;
        }
        Ok(())
    }
}
