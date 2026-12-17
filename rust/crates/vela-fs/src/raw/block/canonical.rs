//! The canonical JSON of a series, read in place. A dictionary has thousands of
//! them, and most are neither new nor wanted.
use super::{Hash, label};

/// Parts of a canonical text.
pub(in crate::raw) struct Parts<'a> {
    pub service: &'a str,
    pub name: &'a str,
    /// Names without quotes, and values as JSON.
    labels: Vec<(&'a str, &'a str)>,
    pub exponential: bool,
}
impl Parts<'_> {
    /// As [`super::labels`].
    pub fn keys(&self) -> Vec<Hash> {
        let mut keys = Vec::with_capacity(self.labels.len() + 2);
        keys.push(label(0, &[], self.name.as_bytes()));
        keys.push(label(1, &[], self.service.as_bytes()));
        let labels = self.labels.iter();
        keys.extend(labels.map(|(k, v)| label(2, k.as_bytes(), v.as_bytes())));
        keys.sort_unstable();
        keys.dedup();
        keys
    }
}
/// The series at the beginning of a text, and its length. Returns nothing if it
/// is not canonical, and also for rare canonical ones: with escaped characters,
/// or with labels that are not strings.
pub(in crate::raw) fn parts(text: &str) -> Option<(Parts<'_>, usize)> {
    let mut at = Scanner(text);
    at.literal("{\"service\":")?;
    let service = at.string()?;
    at.literal(",\"resource\":")?;
    at.map(|_, _| ())?;
    for key in [
        ",\"resource_schema\":",
        ",\"scope\":",
        ",\"scope_version\":",
        ",\"scope_schema\":",
    ] {
        at.literal(key)?;
        at.string()?;
    }
    at.literal(",\"scope_labels\":")?;
    at.map(|_, _| ())?;
    at.literal(",\"name\":")?;
    let name = at.string()?;
    at.literal(",\"unit\":")?;
    at.string()?;
    at.literal(",\"labels\":")?;
    let mut labels = vec![];
    at.map(|k, v| labels.push((k, v)))?;
    at.literal(",\"kind\":")?;
    let exponential = if at.literal("\"Gauge\"").is_some() {
        false
    } else if at.literal("{\"Sum\":{\"temporality\":").is_some() {
        at.temporality()?;
        at.literal(",\"monotonic\":")?;
        at.literal("true").or_else(|| at.literal("false"))?;
        at.literal("}}")?;
        false
    } else {
        let exponential = at.literal("{\"Exponential\":").is_some();
        if !exponential {
            at.literal("{\"Explicit\":")?;
        }
        at.temporality()?;
        at.literal("}")?;
        exponential
    };
    at.literal("}")?;
    let parts = Parts {
        service,
        name,
        labels,
        exponential,
    };
    Some((parts, text.len() - at.0.len()))
}
/// As [`parts`], for a text that has nothing else.
pub(super) fn whole(text: &[u8]) -> Option<Parts<'_>> {
    let text = std::str::from_utf8(text).ok()?;
    parts(text).and_then(|(parts, len)| (len == text.len()).then_some(parts))
}

struct Scanner<'a>(&'a str);
impl<'a> Scanner<'a> {
    fn literal(&mut self, text: &str) -> Option<()> {
        self.0 = self.0.strip_prefix(text)?;
        Some(())
    }
    fn temporality(&mut self) -> Option<()> {
        let delta = self.literal("\"Delta\"");
        delta.or_else(|| self.literal("\"Cumulative\""))
    }
    /// A string with its quotes.
    fn quoted(&mut self) -> Option<&'a str> {
        self.0.strip_prefix('"')?;
        let end = 1 + self.0.as_bytes()[1..]
            .iter()
            .position(|b| matches!(b, b'"' | b'\\' | 0..0x20))?;
        if self.0.as_bytes()[end] != b'"' {
            return None;
        }
        let (text, rest) = self.0.split_at(end + 1);
        self.0 = rest;
        Some(text)
    }
    fn string(&mut self) -> Option<&'a str> {
        self.quoted().map(|s| &s[1..s.len() - 1])
    }
    /// An object with strings, in the order of its keys.
    fn map(&mut self, mut visit: impl FnMut(&'a str, &'a str)) -> Option<()> {
        self.literal("{")?;
        if self.literal("}").is_some() {
            return Some(());
        }
        let mut last = None;
        loop {
            let key = self.string()?;
            if last.is_some_and(|last| last >= key) {
                return None;
            }
            last = Some(key);
            self.literal(":")?;
            visit(key, self.quoted()?);
            if self.literal(",").is_none() {
                return self.literal("}");
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use vela_core::raw::{Kind, Series, Temporality};

    #[test]
    fn parts_are_those_of_a_parsed_canonical_text() {
        let mut read = 0;
        let mut check = |text: &[u8]| {
            let Some(parts) = whole(text) else { return };
            let series: Series = serde_json::from_slice(text).unwrap();
            assert_eq!(serde_json::to_vec(&series).unwrap(), text);
            assert_eq!(parts.keys(), super::super::labels(&series).unwrap());
            assert_eq!(
                (parts.name, parts.service),
                (&*series.name, &*series.service)
            );
            assert_eq!(
                parts.exponential,
                matches!(series.kind, Kind::Exponential(_))
            );
            read += 1;
        };
        let mut kinds = vec![Kind::Gauge];
        for t in [Temporality::Delta, Temporality::Cumulative] {
            kinds.extend([Kind::Explicit(t), Kind::Exponential(t)]);
            kinds.extend([true, false].map(|monotonic| Kind::Sum {
                temporality: t,
                monotonic,
            }));
        }
        for (i, kind) in kinds.iter().enumerate() {
            for words in [
                &["", "x"][..],
                &["a \u{e9}\u{1F600}", "b", "bb", "\u{7f}"],
                &["a\"b", "c"],
                &["a\\", "\u{1}"],
            ] {
                let mut s = crate::raw::tests::point(1).series.as_ref().clone();
                s.kind = *kind;
                s.name = words[i % words.len()].into();
                s.scope = words[1].into();
                for (j, w) in words.iter().enumerate() {
                    s.labels
                        .insert((*w).into(), words[(i + j) % words.len()].into());
                }
                std::sync::Arc::make_mut(&mut s.resource).insert(words[1].into(), "v".into());
                let text = serde_json::to_vec(&s).unwrap();
                check(&text);
                // Whatever else is accepted has to be canonical too.
                for at in 0..text.len() {
                    for byte in b"\"\\ ,:{}a0\x00\xff" {
                        let mut other = text.clone();
                        other[at] = *byte;
                        check(&other);
                        other[at] = text[at];
                        other.insert(at, *byte);
                        check(&other);
                        other.drain(at..(at + 1 + usize::from(*byte) % 5).min(other.len()));
                        check(&other);
                    }
                }
                s.labels.insert("n".into(), 5.into());
                assert!(whole(&serde_json::to_vec(&s).unwrap()).is_none());
            }
        }
        // The last two lists of words have to be parsed.
        assert!(read > 1000, "{read}");
    }
}
