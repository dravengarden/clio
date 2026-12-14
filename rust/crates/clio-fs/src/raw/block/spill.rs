//! Bound sequence scratch independently of event order and sequence span.
//! Sorted partial runs use exactly the footer gap/length representation.
use super::{Sequences, Sink, check, invalid, io, number, secure, var};
use std::{
    cmp::Reverse,
    collections::BinaryHeap,
    io::{BufRead, BufReader, BufWriter, Write},
    path::Path,
    sync::atomic::AtomicU64,
};

#[derive(Default)]
pub(super) struct Runs {
    pending: Sequences,
    files: Vec<secure::PinnedTempFile>,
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
        if self.files.len() >= 128 {
            return Err(io::Error::other("raw sequence scratch limit"));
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
        self.files.push(tmp);
        self.pending.0.clear();
        Ok(())
    }
    fn sorted(&self, mut emit: impl FnMut(u64, u64) -> io::Result<()>) -> io::Result<u64> {
        let mut inputs = vec![];
        let mut heap = BinaryHeap::new();
        for (i, tmp) in self.files.iter().enumerate() {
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
        if self.files.is_empty() {
            var(w, self.pending.runs(|_, _| Ok(()))?)?;
            self.pending.runs(|gap, len| {
                var(w, gap)?;
                var(w, len)
            })?;
        } else {
            self.flush(root, left)?;
            var(w, self.sorted(|_, _| Ok(()))?)?;
            self.sorted(|gap, len| {
                var(w, gap)?;
                var(w, len)
            })?;
        }
        Ok(())
    }
}
