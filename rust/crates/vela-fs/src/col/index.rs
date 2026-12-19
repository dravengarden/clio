//! What the records of one block contain, so that a query can skip it.

use super::fuse::{self, Domain};
use super::token::Tokens;
use crate::raw::fold::{Map, Set};
use serde_json::Value;
use std::borrow::Borrow;
use std::collections::{BTreeMap, BTreeSet};
use vela_core::{FieldView, Severity};

/// Distinct keys of one filter before it is left out.
const MAX_KEYS: usize = 64 * 1024;
/// Distinct values of a path before they are left out.
const MAX_VALUES: usize = 8 * 1024;
/// Bytes of the values that are remembered for one block.
const MAX_VALUE_BYTES: usize = 4 << 20;
/// Distinct paths of a block before its directory is incomplete.
const MAX_PATHS: usize = 512;
/// The field whose largest value is kept for each block.
pub(crate) const LONGEST_KEY: &str = "duration_ms";
/// The span id of a record, which has a filter of its own.
pub(crate) const SPAN_KEY: &str = "span_id";

/// The filters of a block, in the order in which they are stored.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Kind {
    Trace,
    Span,
    Code,
    Pair,
    Text,
}
pub(crate) const KINDS: [Kind; 5] = [Kind::Trace, Kind::Span, Kind::Code, Kind::Pair, Kind::Text];

/// Distinct texts of one kind, unless there are too many.
#[derive(Default)]
struct Keys {
    texts: Set<Box<[u8]>>,
    omitted: bool,
}
impl Keys {
    fn insert(&mut self, text: &[u8]) {
        if !self.omitted && !self.texts.contains(text) {
            self.texts.insert(text.into());
            if self.texts.len() > MAX_KEYS {
                self.omitted = true;
                self.texts.clear();
            }
        }
    }
    fn take(&mut self, domain: Domain) -> Option<Vec<u64>> {
        let keys = self.texts.drain().map(|text| fuse::key(domain, &text));
        let keys = keys.collect();
        (!std::mem::take(&mut self.omitted)).then_some(keys)
    }
}

/// The index of one block.
#[derive(Debug, Default)]
pub(crate) struct Summary {
    pub(crate) records: u64,
    pub(crate) min_ts_ms: u64,
    pub(crate) max_ts_ms: u64,
    pub(crate) counts: BTreeMap<(u32, u8), u64>,
    pub(crate) longest: Option<f64>,
    /// Some trace or span id is not lower-case hexadecimal of the usual size.
    pub(crate) odd_ids: bool,
    /// Every path that a record can be asked for. Nothing if there are too
    /// many to tell.
    pub(crate) paths: Option<BTreeSet<Box<str>>>,
    /// Paths whose values are not in the filter.
    pub(crate) over_budget: BTreeSet<Box<str>>,
    /// The filter of each kind. Nothing excludes nothing.
    pub(crate) filters: [Option<Vec<u8>>; KINDS.len()],
    /// The keys of the pairs of each path.
    pairs: Vec<(Box<str>, Vec<u64>)>,
}

impl Summary {
    /// Build the filter of pairs within `most` bytes, leaving out the paths
    /// with the most values first.
    pub(crate) fn fit(&mut self, most: usize) {
        self.pairs
            .sort_by(|a, b| (a.1.len(), &a.0).cmp(&(b.1.len(), &b.0)));
        // Nine bits for each key, and somewhat more for a small set.
        while self.pairs.iter().map(|pair| pair.1.len()).sum::<usize>() * 5 / 4 > most
            && let Some((path, _)) = self.pairs.pop()
        {
            self.over_budget.insert(path);
        }
        let mut keys: Vec<u64> = self.pairs.drain(..).flat_map(|pair| pair.1).collect();
        self.filters[Kind::Pair as usize] = self
            .paths
            .is_some()
            .then(|| fuse::build(&mut keys))
            .flatten();
    }
}

/// Gathers the index of one block after the other.
#[derive(Default)]
pub(crate) struct Index {
    open: Summary,
    keys: [Keys; 3],
    tokens: Tokens,
    /// The values of each path, and whether the tokens of each are known.
    values: Map<Box<str>, Map<Box<[u8]>, bool>>,
    value_bytes: usize,
    /// More paths than [`MAX_PATHS`].
    overflow: bool,
    services: Map<Box<str>, u32>,
}

impl Index {
    /// The number of `service` among those that have records.
    pub(crate) fn service(&mut self, service: &str) -> u32 {
        if let Some(&number) = self.services.get(service) {
            return number;
        }
        let number = self.services.len() as u32;
        self.services.insert(service.into(), number);
        number
    }
    pub(crate) fn services(&self) -> Vec<String> {
        let mut all: Vec<_> = self.services.iter().collect();
        all.sort_unstable_by_key(|service| service.1);
        all.into_iter().map(|(name, _)| name.to_string()).collect()
    }

    /// A record, whose ids, fields and other text are reported on their own.
    pub(crate) fn record(&mut self, ts_ms: u64, service: u32, level: Severity) {
        let open = &mut self.open;
        if open.records == 0 {
            (open.min_ts_ms, open.max_ts_ms) = (ts_ms, ts_ms);
        }
        open.records += 1;
        open.min_ts_ms = open.min_ts_ms.min(ts_ms);
        open.max_ts_ms = open.max_ts_ms.max(ts_ms);
        *open
            .counts
            .entry((service, vela_core::severity_number(level)))
            .or_insert(0) += 1;
    }

    fn id(&mut self, kind: Kind, id: &str, len: usize) {
        let canonical = |b: u8| matches!(b, b'0'..=b'9' | b'a'..=b'f');
        self.open.odd_ids |= id.len() != len || !id.bytes().all(canonical);
        if id.bytes().any(|b| b.is_ascii_uppercase()) {
            self.keys[kind as usize].insert(id.to_ascii_lowercase().as_bytes());
        } else {
            self.keys[kind as usize].insert(id.as_bytes());
        }
    }
    pub(crate) fn trace(&mut self, id: &str) {
        self.id(Kind::Trace, id, 32);
    }
    pub(crate) fn span(&mut self, id: &str) {
        self.id(Kind::Span, id, 16);
    }
    pub(crate) fn code(&mut self, code: &str) {
        self.keys[Kind::Code as usize].insert(code.as_bytes());
    }

    /// Text that a search for a part of it has to find.
    pub(crate) fn text(&mut self, text: &str) {
        self.tokens.add(text.as_bytes());
    }

    pub(crate) fn fields<K: Borrow<str>>(&mut self, fields: &[(K, FieldView<'_>)]) {
        for (key, value) in fields {
            let key = key.borrow();
            match value {
                FieldView::Text(text) if key == SPAN_KEY => {
                    self.leave_out(key);
                    self.tokens.add(text.as_bytes());
                }
                FieldView::Text(text) => {
                    // Text that this path had before adds nothing.
                    if self.insert(key, text.as_bytes(), true) {
                        self.tokens.add(text.as_bytes());
                    }
                    if key == LONGEST_KEY {
                        self.reach(f64::INFINITY);
                    }
                }
                FieldView::Other(value) => {
                    self.json(key, value);
                    if let Some(longest) = longest(key, value) {
                        self.reach(longest);
                    }
                }
            }
        }
    }

    fn reach(&mut self, value: f64) {
        let longest = self.open.longest.get_or_insert(value);
        *longest = longest.max(value);
    }

    /// Do not keep the values of `path`.
    fn leave_out(&mut self, path: &str) {
        if self.overflow || self.open.over_budget.contains(path) {
            return;
        }
        for (value, _) in self.values.remove(path).into_iter().flatten() {
            self.value_bytes -= value.len();
        }
        self.open.over_budget.insert(path.into());
    }

    /// Whether the tokens of `value` may be unknown, if it is `text`. A number
    /// or a nested value is equal to its text, but no search finds it.
    fn insert(&mut self, path: &str, value: &[u8], text: bool) -> bool {
        if self.overflow {
            return true;
        }
        let Some(values) = self.values.get_mut(path) else {
            if self.open.over_budget.contains(path) {
                return true;
            }
            if self.values.len() + self.open.over_budget.len() >= MAX_PATHS {
                self.overflow = true;
                self.values.clear();
                self.open.over_budget.clear();
                return true;
            }
            self.value_bytes += value.len();
            self.values
                .insert(path.into(), Map::from_iter([(value.into(), text)]));
            return true;
        };
        if let Some(tokens) = values.get_mut(value) {
            return text && !std::mem::replace(tokens, *tokens || text);
        }
        self.value_bytes += value.len();
        values.insert(value.into(), text);
        if values.len() > MAX_VALUES || self.value_bytes > MAX_VALUE_BYTES {
            self.leave_out(path);
        }
        true
    }

    /// A value as `QuerySpec::field_equals` and filter paths compare it: a
    /// string by its text, anything else by its JSON text. The fields of an
    /// object are also reachable under their keys joined with `.`.
    fn json(&mut self, path: &str, value: &Value) {
        if let Value::String(text) = value {
            self.insert(path, text.as_bytes(), false);
            return;
        }
        self.insert(path, value.to_string().as_bytes(), false);
        if let Value::Object(fields) = value {
            for (name, value) in fields {
                self.json(&format!("{path}.{name}"), value);
            }
        }
    }

    /// The index of the open block, which is then forgotten.
    pub(crate) fn take(&mut self) -> Summary {
        let mut open = std::mem::take(&mut self.open);
        for (kind, domain) in [
            (Kind::Trace, Domain::Trace),
            (Kind::Span, Domain::Span),
            (Kind::Code, Domain::Code),
        ] {
            let keys = self.keys[kind as usize].take(domain);
            open.filters[kind as usize] = keys.and_then(|mut keys| fuse::build(&mut keys));
        }
        let tokens = self.tokens.take();
        open.filters[Kind::Text as usize] = tokens.and_then(|mut keys| fuse::build(&mut keys));
        self.value_bytes = 0;
        if !std::mem::take(&mut self.overflow) {
            let mut paths = open.over_budget.clone();
            for (path, values) in self.values.drain() {
                let keys = values.keys().map(|value| fuse::pair(&path, value));
                open.pairs.push((path.clone(), keys.collect()));
                paths.insert(path);
            }
            open.paths = Some(paths);
        }
        open
    }
}

/// The largest number under [`LONGEST_KEY`] at any depth. A reader has to judge
/// anything else under that key.
fn longest(key: &str, value: &Value) -> Option<f64> {
    if key == LONGEST_KEY {
        return Some(value.as_f64().unwrap_or(f64::INFINITY));
    }
    let most = |values: &mut dyn Iterator<Item = f64>| values.reduce(f64::max);
    match value {
        Value::Object(map) => most(&mut map.iter().filter_map(|(k, v)| longest(k, v))),
        Value::Array(items) => most(&mut items.iter().filter_map(|item| longest("", item))),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A number and a nested value equal the text of a later record, whose
    /// parts have to be found all the same.
    #[test]
    fn equal_values_of_other_kinds_do_not_hide_text() {
        let mut index = Index::default();
        let nested = serde_json::json!({"b": "needle"});
        let number = serde_json::json!(5005);
        index.fields(&[
            ("a", FieldView::from(&nested)),
            ("n", FieldView::from(&number)),
        ]);
        let texts = [serde_json::json!("needle"), serde_json::json!("5005")];
        index.fields(&[
            ("a.b", FieldView::from(&texts[0])),
            ("n", FieldView::from(&texts[1])),
        ]);
        let mut summary = index.take();
        summary.fit(usize::MAX);
        let filter = summary.filters[Kind::Text as usize].as_ref().unwrap();
        let filter = fuse::Filter::parse(filter).unwrap();
        for needle in ["needle", "5005"] {
            let keys = super::super::token::needle(needle);
            assert!(keys.into_iter().all(|key| filter.has(key)), "{needle}");
        }
    }

    #[test]
    fn values_are_left_out_path_by_path() {
        let mut index = Index::default();
        for n in 0..1_000 {
            let (many, few) = (serde_json::json!(n), serde_json::json!(n % 3));
            index.fields(&[
                ("many", FieldView::from(&many)),
                ("few", FieldView::from(&few)),
            ]);
        }
        let mut summary = index.take();
        summary.fit(200);
        let over: Vec<&str> = summary.over_budget.iter().map(|path| &**path).collect();
        assert_eq!(over, ["many"]);
        let filter = summary.filters[Kind::Pair as usize].as_ref().unwrap();
        let filter = fuse::Filter::parse(filter).unwrap();
        assert!((0..3).all(|n| filter.has(fuse::pair("few", n.to_string().as_bytes()))));
    }
}
