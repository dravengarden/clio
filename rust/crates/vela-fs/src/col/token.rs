//! The `v2` text tokenizer, which writers and readers share: runs of ASCII
//! letters and digits of at least three characters, ignoring case. A filter
//! has every three-character part of each run, and each whole run.

use super::fuse::{self, Domain};

/// The number of different three-character parts.
pub(crate) const TRIGRAMS: usize = 36 * 36 * 36;
/// A run shorter than this is in no filter.
const MIN: usize = 3;

const OTHER: u8 = 255;
/// The position of a character among digits and letters, ignoring case.
const PLACES: [u8; 256] = {
    let mut places = [OTHER; 256];
    let mut at = 0;
    while at < 26 {
        if at < 10 {
            places[b'0' as usize + at] = at as u8;
        }
        places[b'a' as usize + at] = at as u8 + 10;
        places[b'A' as usize + at] = at as u8 + 10;
        at += 1;
    }
    places
};

/// The text of a part, in lower case.
pub(crate) fn trigram_text(part: usize) -> [u8; 3] {
    const CHARS: &[u8; 36] = b"0123456789abcdefghijklmnopqrstuvwxyz";
    [part / 36 / 36, part / 36 % 36, part % 36].map(|at| CHARS[at])
}

/// The position of a part among all of them.
#[cfg(test)]
pub(crate) fn trigram_of(text: &[u8; 3]) -> Option<usize> {
    text.iter().try_fold(0, |at, &b| {
        let place = PLACES[usize::from(b)];
        (place != OTHER).then_some(at * 36 + usize::from(place))
    })
}

/// The runs of `text`, each with its start.
fn runs(text: &[u8]) -> impl Iterator<Item = (usize, &[u8])> {
    let mut at = 0;
    std::iter::from_fn(move || {
        while PLACES[usize::from(*text.get(at)?)] == OTHER {
            at += 1;
        }
        let start = at;
        while text
            .get(at)
            .is_some_and(|&b| PLACES[usize::from(b)] != OTHER)
        {
            at += 1;
        }
        Some((start, &text[start..at]))
    })
    .filter(|(_, run)| run.len() >= MIN)
}

fn trigrams(run: &[u8]) -> impl Iterator<Item = usize> + '_ {
    run.windows(MIN).map(|part| {
        part.iter()
            .fold(0, |at, &b| at * 36 + usize::from(PLACES[usize::from(b)]))
    })
}

fn word(run: &[u8]) -> u64 {
    if run.iter().any(u8::is_ascii_uppercase) {
        fuse::key(Domain::Word, &run.to_ascii_lowercase())
    } else {
        fuse::key(Domain::Word, run)
    }
}

/// The tokens of the texts of one block.
pub(crate) struct Tokens {
    /// One bit for each part.
    parts: Box<[u64; TRIGRAMS.div_ceil(64)]>,
    words: std::collections::HashSet<Box<[u8]>>,
    /// Memory for a word in lower case.
    lower: Vec<u8>,
}

impl Default for Tokens {
    fn default() -> Self {
        Self {
            parts: Box::new([0; TRIGRAMS.div_ceil(64)]),
            words: std::collections::HashSet::new(),
            lower: Vec::new(),
        }
    }
}

impl Tokens {
    pub(crate) fn add(&mut self, text: &[u8]) {
        for (_, run) in runs(text) {
            for part in trigrams(run) {
                self.parts[part / 64] |= 1 << (part % 64);
            }
            self.lower.clear();
            self.lower.extend(run.iter().map(u8::to_ascii_lowercase));
            if !self.words.contains(&self.lower[..]) {
                self.words.insert(self.lower.as_slice().into());
            }
        }
    }

    /// The keys of all tokens so far, which are then forgotten.
    pub(crate) fn take(&mut self) -> Vec<u64> {
        let mut keys: Vec<u64> = self.words.drain().map(|run| word(&run)).collect();
        for (at, bits) in self.parts.iter_mut().enumerate() {
            let mut bits = std::mem::take(bits);
            while bits != 0 {
                keys.push(fuse::trigram(at * 64 + bits.trailing_zeros() as usize));
                bits &= bits - 1;
            }
        }
        keys
    }
}

/// Keys that every text containing `needle`, ignoring ASCII case, has. The
/// first and last run of the needle can be a part of a longer one there, so
/// only the others are whole. None at all means that no filter can tell.
pub(crate) fn needle(needle: &str) -> Vec<u64> {
    let bytes = needle.as_bytes();
    let mut keys = Vec::new();
    for (start, run) in runs(bytes) {
        keys.extend(trigrams(run).map(fuse::trigram));
        if start > 0 && start + run.len() < bytes.len() {
            keys.push(word(run));
        }
    }
    keys.sort_unstable();
    keys.dedup();
    keys
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Whatever part of a text one looks for, the filter of the text has it.
    #[test]
    fn no_part_of_a_text_is_missed() {
        let texts = [
            "GET /api/v2/Users/42abc failed: timeout=1500ms (retry 3)",
            "ÄÖ über-naïve7x straße\u{212a}elvin \"quoted\\n\" a_b-cd_efg",
            "0123456789 x yy zzz",
            "",
        ];
        for text in texts {
            let mut tokens = Tokens::default();
            tokens.add(text.as_bytes());
            let filter = fuse::build(&mut tokens.take()).unwrap();
            let filter = fuse::Filter::parse(&filter).unwrap();
            for from in 0..text.len() {
                for to in from..=text.len() {
                    let Some(part) = text.get(from..to) else {
                        continue;
                    };
                    for part in [
                        part.to_owned(),
                        part.to_ascii_uppercase(),
                        part.to_ascii_lowercase(),
                    ] {
                        let keys = needle(&part);
                        assert!(keys.iter().all(|&key| filter.has(key)), "{part:?}");
                    }
                }
            }
        }
    }

    #[test]
    fn taking_tokens_forgets_them() {
        let mut tokens = Tokens::default();
        tokens.add(b"alpha beta2");
        // Three parts of each word, and two words.
        assert_eq!(tokens.take().len(), 8);
        assert!(tokens.take().is_empty());
        assert!(needle("ab c- 1").is_empty());
    }
}
