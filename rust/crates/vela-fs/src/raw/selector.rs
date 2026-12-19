//! Resolve the OR against exact dictionary identities first. Each possible
//! ID needs only one matching conjunction, regardless of the plan's width.
use super::{Hash, block::label};
use vela_core::raw::Series;

struct Branch<'a> {
    terms: Vec<(&'a str, &'a str)>,
    keys: Vec<Hash>,
}
impl Branch<'_> {
    /// Whether a value that is not a string had to be converted, if all match.
    fn matches(&self, s: &Series) -> Option<bool> {
        let mut coerced = false;
        self.terms
            .iter()
            .all(|&(k, v)| match k {
                "__name__" => s.name.as_ref() == v,
                "__service__" => s.service.as_ref() == v,
                _ => s.labels.get(k).is_some_and(|x| {
                    if let Some(text) = x.as_str() {
                        text == v
                    } else {
                        coerced = true;
                        x.to_string().as_str() == v
                    }
                }),
            })
            .then_some(coerced)
    }
}
pub(super) struct Filter<'a> {
    branches: Vec<Branch<'a>>,
    slug: Option<&'a str>,
    evidence: bool,
    pub evidence_only: bool,
    pub memory: usize,
}
#[derive(Clone, Copy)]
pub(super) enum Candidate {
    Skip,
    Keep,
    Intersect(usize, usize),
}
impl<'a> Filter<'a> {
    pub fn new(terms: Vec<Vec<(&'a str, &'a str)>>, slug: Option<&'a str>, evidence: bool) -> Self {
        let branches = terms
            .into_iter()
            .map(|terms| {
                let mut keys: Vec<_> = terms
                    .iter()
                    .map(|&(k, v)| match k {
                        "__name__" => label(0, &[], v.as_bytes()),
                        "__service__" => label(1, &[], v.as_bytes()),
                        _ => label(2, k.as_bytes(), &serde_json::to_vec(v).expect("string")),
                    })
                    .collect();
                keys.sort_unstable();
                keys.dedup();
                Branch { terms, keys }
            })
            .collect();
        Self {
            branches,
            slug,
            evidence,
            evidence_only: false,
            memory: 16 << 20,
        }
    }
    /// False only for a name and service whose series are all skipped, so that
    /// most of them need not be parsed.
    pub fn possible(&self, name: &str, service: &str) -> bool {
        self.branches.is_empty()
            || self.evidence
                && service == "prometheus"
                && (name == "up" || name.starts_with("scrape_"))
            || !self.evidence_only
                && self.branches.iter().any(|b| {
                    b.terms.iter().all(|&(k, v)| match k {
                        "__name__" => name == v,
                        "__service__" => service == v,
                        _ => true,
                    })
                })
    }
    /// As [`Filter::possible`], for the JSON of a series. Returns nothing if
    /// it has no name or service.
    pub fn possible_text(&self, series: &str) -> Option<bool> {
        #[derive(serde::Deserialize)]
        struct Head<'a> {
            #[serde(borrow)]
            name: std::borrow::Cow<'a, str>,
            #[serde(borrow)]
            service: std::borrow::Cow<'a, str>,
        }
        let head: Head = serde_json::from_str(series).ok()?;
        Some(self.possible(&head.name, &head.service))
    }
    pub fn candidate(&self, s: &Series) -> Candidate {
        if self
            .slug
            .is_some_and(|slug| vela_core::sanitize_service_slug(&s.service) != slug)
        {
            return Candidate::Skip;
        }
        // Scrape evidence is a separate input to coverage and diagnostics.
        if self.branches.is_empty()
            || self.evidence
                && s.scope == "vela.pull"
                && &*s.service == "prometheus"
                && s.labels.contains_key("target_id")
                && (&*s.name == "up" || s.name.starts_with("scrape_"))
        {
            return Candidate::Keep;
        }
        if self.evidence_only {
            return Candidate::Skip;
        }
        for (i, b) in self.branches.iter().enumerate() {
            if let Some(coerced) = b.matches(s) {
                return if coerced || b.keys.is_empty() {
                    Candidate::Keep
                } else {
                    Candidate::Intersect(i, b.keys.len())
                };
            }
        }
        Candidate::Skip
    }
    pub fn posting(&self, c: &mut Candidate, key: &Hash) {
        if let Candidate::Intersect(i, left) = c
            && self.branches[*i].keys.binary_search(key).is_ok()
        {
            *left -= 1;
            if *left == 0 {
                *c = Candidate::Keep;
            }
        }
    }
    /// Whether a series that matches is read for the state of scrapes only.
    pub fn only_evidence(&self, s: &Series) -> bool {
        !self.branches.is_empty()
            && (self.evidence_only || !self.branches.iter().any(|b| b.matches(s).is_some()))
    }
    pub fn matches(&self, s: &Series) -> bool {
        !matches!(self.candidate(s), Candidate::Skip)
    }

    /// Return a sound, sorted, deduplicated superset of series IDs that could match
    /// this filter using exact string postings (`__name__`, `__service__`, and
    /// optional scrape evidence `prometheus`), or `None` if all series must be checked.
    pub fn posting_candidates(
        &self,
        postings: &[(Hash, u32, u32)],
        posting_ids: &[u32],
    ) -> Option<Vec<u32>> {
        let lookup = |key: &Hash| -> Option<&[u32]> {
            let idx = postings.binary_search_by_key(key, |(h, _, _)| *h).ok()?;
            let (_, start, count) = postings[idx];
            Some(&posting_ids[start as usize..(start + count) as usize])
        };

        if self.branches.is_empty() {
            return None;
        }
        let mut out: Vec<u32> = Vec::new();
        if self.evidence {
            let prom = label(1, &[], b"prometheus");
            if let Some(ids) = lookup(&prom) {
                out.extend_from_slice(ids);
            }
        }
        if self.evidence_only {
            out.sort_unstable();
            out.dedup();
            return Some(out);
        }
        for b in &self.branches {
            let mut slices: Vec<&[u32]> = Vec::new();
            let mut empty_branch = false;
            for &(k, v) in &b.terms {
                let hash = match k {
                    "__name__" => label(0, &[], v.as_bytes()),
                    "__service__" => label(1, &[], v.as_bytes()),
                    _ => continue,
                };
                if let Some(ids) = lookup(&hash) {
                    slices.push(ids);
                } else {
                    empty_branch = true;
                    break;
                }
            }
            if empty_branch {
                continue;
            }
            if slices.is_empty() {
                return None;
            }
            slices.sort_unstable_by_key(|s| s.len());
            if slices.len() == 1 {
                out.extend_from_slice(slices[0]);
            } else {
                let mut cur: Vec<u32> = slices[0].to_vec();
                for other in &slices[1..] {
                    cur.retain(|id| other.binary_search(id).is_ok());
                    if cur.is_empty() {
                        break;
                    }
                }
                out.extend_from_slice(&cur);
            }
        }
        out.sort_unstable();
        out.dedup();
        Some(out)
    }
}
