use super::{LabelSet, label_bytes};
use serde::{Serialize, Serializer};
use std::{collections::HashMap, ops::Deref, sync::Arc};

/// A label set that every row with these labels shares.
#[derive(Clone, Debug)]
pub struct Labels(Arc<Shared>);
#[derive(Debug)]
struct Shared {
    set: LabelSet,
    id: usize,
    bytes: usize,
}
impl Labels {
    /// Equal exactly for equal label sets of one [`Interner`], and dense.
    pub(super) fn id(&self) -> usize {
        self.0.id
    }
    pub(super) fn bytes(&self) -> usize {
        self.0.bytes
    }
}
impl Deref for Labels {
    type Target = LabelSet;
    fn deref(&self) -> &LabelSet {
        &self.0.set
    }
}
impl Serialize for Labels {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        self.0.set.serialize(s)
    }
}

/// What one node makes of the labels of a row. It depends on nothing else,
/// so one evaluation derives it once and not again for every step.
#[derive(Clone, Copy)]
pub(super) enum Derive {
    /// Without `__name__`.
    Nameless,
    /// The grouping or matching key of the node.
    Key,
    /// Without `le`.
    Bucketless,
}
const DERIVES: usize = 3;

#[derive(Default)]
pub(super) struct Interner {
    sets: HashMap<LabelSet, Labels>,
    derived: Vec<Vec<Option<Labels>>>,
    /// What the sets occupy.
    pub(super) bytes: u64,
}
impl Interner {
    pub(super) fn len(&self) -> usize {
        self.sets.len()
    }
    pub(super) fn intern(&mut self, set: LabelSet) -> Labels {
        if let Some(l) = self.sets.get(&set) {
            return l.clone();
        }
        let bytes = label_bytes(&set);
        let l = Labels(Arc::new(Shared {
            set: set.clone(),
            id: self.sets.len(),
            bytes,
        }));
        self.sets.insert(set, l.clone());
        self.bytes = self.bytes.saturating_add(2 * bytes as u64);
        l
    }
    /// `make` must depend on `node`, `what` and the labels only.
    pub(super) fn derive(
        &mut self,
        node: usize,
        what: Derive,
        from: &Labels,
        make: impl FnOnce(&LabelSet) -> LabelSet,
    ) -> Labels {
        let slot = node * DERIVES + what as usize;
        if let Some(Some(l)) = self.derived.get(slot).and_then(|v| v.get(from.id())) {
            return l.clone();
        }
        let l = self.intern(make(from));
        if self.derived.len() <= slot {
            self.derived.resize_with(slot + 1, Vec::new);
        }
        let known = &mut self.derived[slot];
        if known.len() <= from.id() {
            known.resize(from.id() + 1, None);
        }
        known[from.id()] = Some(l.clone());
        l
    }
    pub(super) fn nameless(&mut self, node: usize, from: &Labels) -> Labels {
        self.derive(node, Derive::Nameless, from, |l| without(l, "__name__"))
    }
}
pub(super) fn without(l: &LabelSet, name: &str) -> LabelSet {
    let mut l = l.clone();
    l.remove(name);
    l
}

/// Positions of label sets in a list under construction.
pub(super) struct Positions(Vec<usize>);
impl Positions {
    pub(super) fn new(labels: &Interner) -> Self {
        Self(vec![usize::MAX; labels.len()])
    }
    /// The position of `l`, or `Err` after recording `next` as its position.
    pub(super) fn get_or_set(&mut self, l: &Labels, next: usize) -> Result<usize, usize> {
        if self.0.len() <= l.id() {
            self.0.resize(l.id() + 1, usize::MAX);
        }
        let at = &mut self.0[l.id()];
        if *at == usize::MAX {
            *at = next;
            return Err(next);
        }
        Ok(*at)
    }
    pub(super) fn get(&self, l: &Labels) -> Option<usize> {
        self.0.get(l.id()).copied().filter(|at| *at != usize::MAX)
    }
}
