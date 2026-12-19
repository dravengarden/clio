//! `--filter` expressions: a small, bounded boolean language over records.
//!
//! ```text
//! expr  := or ;  or := and ("or" and)* ;  and := unary ("and" unary)*
//! unary := "not" unary | "(" expr ")" | "exists" path | path op literal
//! op    := = | != | < | <= | > | >= | =~ | !~
//! path  := msg | body | level | severity | service | code | id | trace_id | ts
//!        | fields.<key> | attributes.<key> | fields["<key>"]
//! literal := "string" | 'string' | number | true | false | null | bare-word
//! ```
//!
//! A missing field makes every comparison false. Numbers compare numerically,
//! strings with strings; `level`/`severity` compare by severity order
//! (`level >= warning`). Regexes use the linear-time `regex` crate.

use crate::{Row, Severity};
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use serde_json::Value;
use std::fmt;

const MAX_EXPR_BYTES: usize = 4096;
const MAX_PREDICATES: usize = 64;
const MAX_IN_ITEMS: usize = 64;
const MAX_REGEX_BYTES: usize = 1 << 20;

/// Sound necessary index-pruning constraints extracted from a compiled [`Filter`] AST.
///
/// Every populated field is guaranteed to be a *necessary* condition for any matching row
/// (zero false negatives):
/// - `Some(vec)` on a set field means a matching row's value MUST belong to `vec`.
/// - `Some(sev)` on `min_level` means a matching row's severity MUST be `>= sev`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct IndexHints {
    pub trace_ids: Option<Vec<String>>,
    pub span_ids: Option<Vec<String>>,
    pub codes: Option<Vec<String>>,
    /// Tracked independently from `codes` so rows with both `legacy.code` and `event_name`
    /// never intersect to empty (R11#5).
    pub event_names: Option<Vec<String>>,
    pub services: Option<Vec<String>>,
    pub min_level: Option<Severity>,
    /// Exact string values of attributes: a matching row has, under each
    /// key, a string equal to one of its values. A key can occur more than
    /// once, and every entry holds.
    pub values: Vec<(String, Vec<String>)>,
}

/// A compiled filter. Serializes as its source text.
#[derive(Clone)]
pub struct Filter {
    source: String,
    root: Node,
}

impl fmt::Debug for Filter {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("Filter").field(&self.source).finish()
    }
}

impl Serialize for Filter {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        s.serialize_str(&self.source)
    }
}

impl<'de> Deserialize<'de> for Filter {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        let s = String::deserialize(d)?;
        Filter::parse(&s).map_err(serde::de::Error::custom)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FilterError(pub String);

impl fmt::Display for FilterError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "invalid filter: {}", self.0)
    }
}

impl std::error::Error for FilterError {}

#[derive(Clone)]
enum Node {
    And(Box<Node>, Box<Node>),
    Or(Box<Node>, Box<Node>),
    Not(Box<Node>),
    Exists(Path),
    Cmp(Path, Op, Lit),
    In(Path, bool, Vec<Lit>),
    Re(Path, bool, regex::Regex),
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum Path {
    Msg,
    Level,
    Service,
    Code,
    Id,
    TraceId,
    Ts,
    ServiceId,
    Field(String),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Op {
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
}

#[derive(Clone, Debug)]
enum Lit {
    Str(String),
    Int(i128),
    Num(f64),
    Bool(bool),
    Null,
}

#[derive(Debug, Clone, PartialEq)]
enum Tok {
    Ident(String),
    Str(String),
    Int(i128),
    Num(f64),
    Op(&'static str),
    LParen,
    RParen,
    LBracket,
    RBracket,
    Comma,
    Dot,
}

fn err(msg: impl Into<String>) -> FilterError {
    FilterError(msg.into())
}

fn lex(src: &str) -> Result<Vec<Tok>, FilterError> {
    let chars: Vec<char> = src.chars().collect();
    let mut out = Vec::new();
    let mut i = 0;
    while i < chars.len() {
        let c = chars[i];
        if c.is_whitespace() {
            i += 1;
            continue;
        }
        match c {
            '(' => out.push(Tok::LParen),
            ')' => out.push(Tok::RParen),
            '[' => out.push(Tok::LBracket),
            ']' => out.push(Tok::RBracket),
            ',' => out.push(Tok::Comma),
            '.' if !chars.get(i + 1).is_some_and(char::is_ascii_digit) => out.push(Tok::Dot),
            '"' | '\'' => {
                let quote = c;
                let mut s = String::new();
                i += 1;
                loop {
                    let Some(&ch) = chars.get(i) else {
                        return Err(err("unterminated string"));
                    };
                    if ch == quote {
                        break;
                    }
                    if ch == '\\' {
                        i += 1;
                        let Some(&esc) = chars.get(i) else {
                            return Err(err("unterminated string"));
                        };
                        match esc {
                            'n' => s.push('\n'),
                            'r' => s.push('\r'),
                            't' => s.push('\t'),
                            'b' => s.push('\u{0008}'),
                            'f' => s.push('\u{000c}'),
                            '\\' => s.push('\\'),
                            '"' => s.push('"'),
                            '\'' => s.push('\''),
                            '/' => s.push('/'),
                            'u' => {
                                let parse_hex4 = |start: usize| -> Result<u16, FilterError> {
                                    let slice = chars
                                        .get(start..start + 4)
                                        .ok_or_else(|| err("incomplete \\uXXXX escape"))?;
                                    let hex: String = slice.iter().collect();
                                    u16::from_str_radix(&hex, 16)
                                        .map_err(|_| err("invalid \\uXXXX escape"))
                                };
                                let code = parse_hex4(i + 1)?;
                                i += 4;
                                if (0xD800..=0xDBFF).contains(&code) {
                                    if chars.get(i + 1) != Some(&'\\')
                                        || chars.get(i + 2) != Some(&'u')
                                    {
                                        return Err(err("unpaired high surrogate in \\u escape"));
                                    }
                                    let low = parse_hex4(i + 3)?;
                                    if !(0xDC00..=0xDFFF).contains(&low) {
                                        return Err(err("invalid low surrogate in \\u escape"));
                                    }
                                    i += 6;
                                    let cp = 0x10000
                                        + ((u32::from(code) - 0xD800) << 10)
                                        + (u32::from(low) - 0xDC00);
                                    let decoded = char::from_u32(cp)
                                        .ok_or_else(|| err("invalid unicode scalar"))?;
                                    s.push(decoded);
                                } else if (0xDC00..=0xDFFF).contains(&code) {
                                    return Err(err("unpaired low surrogate in \\u escape"));
                                } else {
                                    let decoded = char::from_u32(u32::from(code))
                                        .ok_or_else(|| err("invalid unicode scalar"))?;
                                    s.push(decoded);
                                }
                            }
                            other => s.push(other),
                        }
                    } else {
                        s.push(ch);
                    }
                    i += 1;
                }
                out.push(Tok::Str(s));
            }
            '=' | '!' | '<' | '>' => {
                let next = chars.get(i + 1).copied();
                let op = match (c, next) {
                    ('=', Some('~')) => "=~",
                    ('!', Some('~')) => "!~",
                    ('!', Some('=')) => "!=",
                    ('<', Some('=')) => "<=",
                    ('>', Some('=')) => ">=",
                    ('=', Some('=')) => "==",
                    ('=', _) => "=",
                    ('<', _) => "<",
                    ('>', _) => ">",
                    _ => return Err(err(format!("unexpected `{c}`"))),
                };
                if op.len() == 2 {
                    i += 1;
                }
                out.push(Tok::Op(if op == "==" { "=" } else { op }));
            }
            c if c.is_ascii_digit() || c == '-' || c == '.' => {
                let start = i;
                i += 1;
                while i < chars.len()
                    && (chars[i].is_ascii_alphanumeric() || matches!(chars[i], '.' | '+' | '-'))
                {
                    i += 1;
                }
                let text: String = chars[start..i].iter().collect();
                if let Ok(n) = text.parse::<i128>() {
                    out.push(Tok::Int(n));
                    continue;
                }
                match text.parse::<f64>() {
                    Ok(n) if n.is_finite() => out.push(Tok::Num(n)),
                    _ => out.push(Tok::Ident(text)),
                }
                continue;
            }
            c if c.is_alphanumeric() || c == '_' || c == '@' => {
                let start = i;
                while i < chars.len()
                    && (chars[i].is_alphanumeric() || matches!(chars[i], '_' | '-' | '@' | ':'))
                {
                    i += 1;
                }
                out.push(Tok::Ident(chars[start..i].iter().collect()));
                continue;
            }
            other => return Err(err(format!("unexpected `{other}`"))),
        }
        i += 1;
    }
    Ok(out)
}

struct Parser {
    toks: Vec<Tok>,
    pos: usize,
    preds: usize,
}

impl Parser {
    fn peek(&self) -> Option<&Tok> {
        self.toks.get(self.pos)
    }

    fn next(&mut self) -> Option<Tok> {
        let t = self.toks.get(self.pos).cloned();
        self.pos += 1;
        t
    }

    fn keyword(&self, kw: &str) -> bool {
        matches!(self.peek(), Some(Tok::Ident(s)) if s.eq_ignore_ascii_case(kw))
    }

    fn expr(&mut self) -> Result<Node, FilterError> {
        let mut left = self.and()?;
        while self.keyword("or") {
            self.pos += 1;
            left = Node::Or(Box::new(left), Box::new(self.and()?));
        }
        Ok(left)
    }

    fn and(&mut self) -> Result<Node, FilterError> {
        let mut left = self.unary()?;
        while self.keyword("and") {
            self.pos += 1;
            left = Node::And(Box::new(left), Box::new(self.unary()?));
        }
        Ok(left)
    }

    fn unary(&mut self) -> Result<Node, FilterError> {
        if self.keyword("not") {
            self.pos += 1;
            return Ok(Node::Not(Box::new(self.unary()?)));
        }
        if self.peek() == Some(&Tok::LParen) {
            self.pos += 1;
            let inner = self.expr()?;
            if self.next() != Some(Tok::RParen) {
                return Err(err("expected `)`"));
            }
            return Ok(inner);
        }
        self.preds += 1;
        if self.preds > MAX_PREDICATES {
            return Err(err("too many predicates"));
        }
        if self.keyword("exists") {
            self.pos += 1;
            return Ok(Node::Exists(self.path()?));
        }
        let path = self.path()?;
        // Support `path in (a, b)` / `path not in [a, b]` list predicates.
        let not_in = if self.keyword("not") {
            let saved = self.pos;
            self.pos += 1;
            if self.keyword("in") {
                true
            } else {
                self.pos = saved;
                false
            }
        } else {
            false
        };
        if not_in || self.keyword("in") {
            self.pos += 1;
            let close = match self.next() {
                Some(Tok::LParen) => Tok::RParen,
                Some(Tok::LBracket) => Tok::RBracket,
                _ => return Err(err("expected `(` or `[` after `in`")),
            };
            let mut items = Vec::new();
            if self.peek() != Some(&close) {
                loop {
                    if items.len() >= MAX_IN_ITEMS {
                        return Err(err("too many values in `in` list"));
                    }
                    items.push(self.literal()?);
                    if self.peek() == Some(&Tok::Comma) {
                        self.pos += 1;
                        if self.peek() == Some(&close) {
                            break;
                        }
                    } else {
                        break;
                    }
                }
            }
            if self.next() != Some(close) {
                return Err(err("expected closing `)` or `]` for `in` list"));
            }
            return Ok(Node::In(path, not_in, items));
        }
        let Some(Tok::Op(op)) = self.next() else {
            return Err(err("expected an operator after the path"));
        };
        let lit = self.literal()?;
        match op {
            "=~" | "!~" => {
                let Lit::Str(pattern) = lit else {
                    return Err(err("a regex needs a string"));
                };
                let re = regex::RegexBuilder::new(&pattern)
                    .size_limit(MAX_REGEX_BYTES)
                    .build()
                    .map_err(|e| err(e.to_string()))?;
                Ok(Node::Re(path, op == "!~", re))
            }
            _ => {
                let op = match op {
                    "=" => Op::Eq,
                    "!=" => Op::Ne,
                    "<" => Op::Lt,
                    "<=" => Op::Le,
                    ">" => Op::Gt,
                    _ => Op::Ge,
                };
                Ok(Node::Cmp(path, op, lit))
            }
        }
    }

    fn literal(&mut self) -> Result<Lit, FilterError> {
        match self.next() {
            Some(Tok::Str(s)) => Ok(Lit::Str(s)),
            Some(Tok::Ident(s)) => {
                let mut word = s;
                while self.peek() == Some(&Tok::Dot) {
                    self.pos += 1;
                    match self.next() {
                        Some(Tok::Ident(part)) => {
                            word.push('.');
                            word.push_str(&part);
                        }
                        Some(Tok::Int(n)) => {
                            word.push('.');
                            word.push_str(&n.to_string());
                        }
                        Some(Tok::Num(n)) => {
                            word.push('.');
                            word.push_str(&n.to_string());
                        }
                        _ => return Err(err("expected a word after `.`")),
                    }
                }
                Ok(match word.as_str() {
                    "true" => Lit::Bool(true),
                    "false" => Lit::Bool(false),
                    "null" => Lit::Null,
                    _ => Lit::Str(word),
                })
            }
            Some(Tok::Int(n)) => Ok(Lit::Int(n)),
            Some(Tok::Num(n)) => Ok(Lit::Num(n)),
            _ => Err(err("expected a value")),
        }
    }

    fn path(&mut self) -> Result<Path, FilterError> {
        let Some(Tok::Ident(head)) = self.next() else {
            return Err(err("expected a field path"));
        };
        let base = match head.as_str() {
            "body" if matches!(self.peek(), Some(Tok::Dot | Tok::LBracket)) => "body.",
            "msg" | "body" | "message" => return Ok(Path::Msg),
            "level" | "severity" => return Ok(Path::Level),
            "service" => return Ok(Path::Service),
            "code" => return Ok(Path::Code),
            "id" => return Ok(Path::Id),
            "trace_id" => return Ok(Path::TraceId),
            "ts" | "time" => return Ok(Path::Ts),
            "vela_service_id" => return Ok(Path::ServiceId),
            "fields" | "attributes" => "",
            // Resource attributes and the scope are projected into the record
            // as `resource.<key>` and `scope.name`/`scope.version`.
            "origin" => "origin.",
            "redaction" => "redaction.",
            "resource" => "resource.",
            "scope" => "scope.",
            other => return Ok(Path::Field(other.to_owned())),
        };
        match self.next() {
            Some(Tok::Dot) => {
                // A dotted key (`attributes.http.route`) is one flat key.
                let mut key = String::new();
                loop {
                    match self.next() {
                        Some(Tok::Ident(part)) => key.push_str(&part),
                        Some(Tok::Int(n)) => key.push_str(&n.to_string()),
                        Some(Tok::Num(n)) => key.push_str(&n.to_string()),
                        _ => return Err(err("expected a key after `.`")),
                    }
                    if self.peek() == Some(&Tok::Dot) {
                        self.pos += 1;
                        key.push('.');
                    } else {
                        break;
                    }
                }
                Ok(Path::Field(format!("{base}{key}")))
            }
            Some(Tok::LBracket) => {
                let Some(Tok::Str(key)) = self.next() else {
                    return Err(err("expected a quoted key"));
                };
                if self.next() != Some(Tok::RBracket) {
                    return Err(err("expected `]`"));
                }
                Ok(Path::Field(format!("{base}{key}")))
            }
            _ => Err(err("expected `.key` or `[\"key\"]`")),
        }
    }
}

impl Filter {
    pub fn parse(src: &str) -> Result<Self, FilterError> {
        if src.len() > MAX_EXPR_BYTES {
            return Err(err("expression too long"));
        }
        let mut p = Parser {
            toks: lex(src)?,
            pos: 0,
            preds: 0,
        };
        let root = p.expr()?;
        if p.pos != p.toks.len() {
            return Err(err("unexpected trailing input"));
        }
        Ok(Self {
            source: src.to_owned(),
            root,
        })
    }

    #[must_use]
    pub fn source(&self) -> &str {
        &self.source
    }

    #[must_use]
    pub fn matches(&self, rec: &Row) -> bool {
        eval(&self.root, rec)
    }

    /// Extract sound necessary index-pruning hints from this filter expression.
    #[must_use]
    pub fn index_hints(&self) -> IndexHints {
        extract_hints(&self.root)
    }
}

fn intersect_sets(a: Option<Vec<String>>, b: Option<Vec<String>>) -> Option<Vec<String>> {
    match (a, b) {
        (None, x) | (x, None) => x,
        (Some(sa), Some(sb)) => Some(sa.into_iter().filter(|x| sb.contains(x)).collect()),
    }
}

fn union_sets(a: Option<Vec<String>>, b: Option<Vec<String>>) -> Option<Vec<String>> {
    let (mut sa, sb) = (a?, b?);
    for item in sb {
        if !sa.contains(&item) {
            sa.push(item);
        }
    }
    (sa.len() <= MAX_IN_ITEMS).then_some(sa)
}

/// A key constrains either side only if it constrains both.
fn union_values(
    a: Vec<(String, Vec<String>)>,
    b: &[(String, Vec<String>)],
) -> Vec<(String, Vec<String>)> {
    let mut out: Vec<(String, Vec<String>)> = Vec::new();
    for (key, values) in a {
        if out.iter().any(|(done, _)| *done == key) {
            continue;
        }
        let other = b.iter().find(|(k, _)| *k == key).map(|(_, v)| v.clone());
        if let Some(values) = union_sets(Some(values), other) {
            out.push((key, values));
        }
    }
    out
}

fn next_severity(s: Severity) -> Option<Severity> {
    match s {
        Severity::Trace => Some(Severity::Debug),
        Severity::Debug => Some(Severity::Info),
        Severity::Info => Some(Severity::Warning),
        Severity::Warning => Some(Severity::Error),
        Severity::Error => Some(Severity::Critical),
        Severity::Critical => None,
    }
}

fn hint_from_equality(path: &Path, lits: &[Lit]) -> IndexHints {
    let mut out = IndexHints::default();
    let collect_strings = |lowercase: bool, flexible_attr: bool| -> Option<Vec<String>> {
        // Flexible JSON attributes (`fields.*` / `attributes.*`) can match non-string values
        // (e.g. `fields.span_id = 7` or mixed-type `in [7, "abc"]`). Never emit a string-only
        // index hint when any literal is non-string, or segments holding typed attributes would
        // be pruned with false complete coverage (R14#33).
        if flexible_attr && lits.iter().any(|lit| !matches!(lit, Lit::Str(_))) {
            return None;
        }
        let mut vals = Vec::new();
        for lit in lits {
            if let Lit::Str(s) = lit {
                let v = if lowercase {
                    s.to_ascii_lowercase()
                } else {
                    s.clone()
                };
                if !vals.contains(&v) {
                    vals.push(v);
                }
            }
        }
        Some(vals)
    };
    match path {
        Path::TraceId => out.trace_ids = collect_strings(true, false),
        Path::Field(f) if f == "span_id" => out.span_ids = collect_strings(true, true),
        Path::Code => out.codes = collect_strings(false, false),
        Path::Field(f) if f == "event_name" => {
            out.event_names = collect_strings(false, true);
            out.values = out
                .event_names
                .clone()
                .map(|values| (f.clone(), values))
                .into_iter()
                .collect();
        }
        Path::Service => out.services = collect_strings(false, false),
        // `span_id` compares without case.
        Path::Field(f) if f != "span_id" => {
            out.values = collect_strings(false, true)
                .map(|values| (f.clone(), values))
                .into_iter()
                .collect();
        }
        Path::Level => {
            let mut min_lvl: Option<Severity> = None;
            for lit in lits {
                if let Lit::Str(name) = lit
                    && let Some(sev) = severity_rank(name)
                {
                    min_lvl = Some(min_lvl.map_or(sev, |cur| cur.min(sev)));
                }
            }
            out.min_level = min_lvl;
        }
        _ => {}
    }
    out
}

fn extract_hints(node: &Node) -> IndexHints {
    match node {
        Node::And(a, b) => {
            let ha = extract_hints(a);
            let hb = extract_hints(b);
            IndexHints {
                trace_ids: intersect_sets(ha.trace_ids, hb.trace_ids),
                span_ids: intersect_sets(ha.span_ids, hb.span_ids),
                codes: intersect_sets(ha.codes, hb.codes),
                event_names: intersect_sets(ha.event_names, hb.event_names),
                services: intersect_sets(ha.services, hb.services),
                min_level: match (ha.min_level, hb.min_level) {
                    (Some(x), Some(y)) => Some(x.max(y)),
                    (Some(x), None) | (None, Some(x)) => Some(x),
                    (None, None) => None,
                },
                values: [ha.values, hb.values].concat(),
            }
        }
        Node::Or(a, b) => {
            let ha = extract_hints(a);
            let hb = extract_hints(b);
            IndexHints {
                trace_ids: union_sets(ha.trace_ids, hb.trace_ids),
                span_ids: union_sets(ha.span_ids, hb.span_ids),
                codes: union_sets(ha.codes, hb.codes),
                event_names: union_sets(ha.event_names, hb.event_names),
                services: union_sets(ha.services, hb.services),
                min_level: match (ha.min_level, hb.min_level) {
                    (Some(x), Some(y)) => Some(x.min(y)),
                    _ => None,
                },
                values: union_values(ha.values, &hb.values),
            }
        }
        Node::Cmp(path, Op::Eq, lit) => hint_from_equality(path, std::slice::from_ref(lit)),
        Node::Cmp(Path::Level, Op::Ge, Lit::Str(name)) => IndexHints {
            min_level: severity_rank(name),
            ..IndexHints::default()
        },
        Node::Cmp(Path::Level, Op::Gt, Lit::Str(name)) => IndexHints {
            min_level: severity_rank(name).and_then(next_severity),
            ..IndexHints::default()
        },
        Node::In(path, false, lits) => hint_from_equality(path, lits),
        Node::Not(_) | Node::Exists(_) | Node::Re(..) | Node::Cmp(..) | Node::In(_, true, _) => {
            IndexHints::default()
        }
    }
}

enum Val<'a> {
    Str(std::borrow::Cow<'a, str>),
    Int(i128),
    Num(f64),
    Bool(bool),
    Null,
    Other(&'a Value),
    Level(Severity),
}

fn get<'a>(rec: &'a Row, path: &Path) -> Option<Val<'a>> {
    Some(match path {
        Path::Msg => Val::Str(rec.msg.as_str().into()),
        Path::Level => Val::Level(rec.level),
        Path::Service => Val::Str(rec.service.as_str().into()),
        Path::Code => Val::Str(rec.code.as_deref()?.into()),
        Path::Id => Val::Str(rec.id.as_deref()?.into()),
        Path::TraceId => Val::Str(rec.trace_id.as_deref()?.into()),
        Path::Ts => Val::Int(rec.ts_ms.into()),
        Path::ServiceId => {
            if let Some(sid) = rec.vela_service_id.as_deref() {
                Val::Str(sid.into())
            } else if crate::redact_str(&rec.service) != rec.service {
                // Pre-upgrade `_other` compatibility: derive selector strictly from the stored
                // resource `service.name`, never from producer-controlled attributes (R8#21).
                Val::Str(format!("redacted-{}", crate::fnv1a64_hex(&rec.service)).into())
            } else {
                return None;
            }
        }
        Path::Field(k) => match rec.fields.get(k).or_else(|| {
            let (head, tail) = k.split_once('.')?;
            let mut value = rec.fields.get(head)?;
            let mut remaining = tail;
            loop {
                if let Some(exact) = value.get(remaining) {
                    return Some(exact);
                }
                let (a, b) = remaining.split_once('.')?;
                value = value.get(a)?;
                remaining = b;
            }
        })? {
            Value::Object(m)
                if m.get("@t")
                    .and_then(Value::as_str)
                    .is_some_and(|t| matches!(t, "u64" | "i64")) =>
            {
                Val::Int(m.get("v")?.as_str()?.parse().ok()?)
            }
            Value::String(s) => Val::Str(s.as_str().into()),
            Value::Number(n) if n.is_i64() => Val::Int(n.as_i64()?.into()),
            Value::Number(n) if n.is_u64() => Val::Int(n.as_u64()?.into()),
            Value::Number(n) => Val::Num(n.as_f64()?),
            Value::Bool(b) => Val::Bool(*b),
            Value::Null => Val::Null,
            other => Val::Other(other),
        },
    })
}

fn severity_rank(s: &str) -> Option<Severity> {
    Severity::parse(s).or_else(|| match s.to_ascii_lowercase().as_str() {
        "warn" => Some(Severity::Warning),
        "fatal" => Some(Severity::Critical),
        _ => None,
    })
}

fn cmp_ord(op: Op, ord: std::cmp::Ordering) -> bool {
    use std::cmp::Ordering::{Equal, Greater, Less};
    match op {
        Op::Eq => ord == Equal,
        Op::Ne => ord != Equal,
        Op::Lt => ord == Less,
        Op::Le => ord != Greater,
        Op::Gt => ord == Greater,
        Op::Ge => ord != Less,
    }
}

/// Compare without rounding the integer, as a double only holds 53 bits.
fn cmp_int_num(int: i128, num: f64) -> Option<std::cmp::Ordering> {
    const END: f64 = 1.701_411_834_604_692_3e38; // 2^127
    if num >= END {
        return Some(std::cmp::Ordering::Less);
    }
    if num < -END {
        return Some(std::cmp::Ordering::Greater);
    }
    let whole = num.trunc();
    let rest = 0.0.partial_cmp(&(num - whole))?;
    Some(int.cmp(&(whole as i128)).then(rest))
}

fn cmp_value(path: &Path, value: &Val<'_>, lit: &Lit) -> Option<std::cmp::Ordering> {
    match (value, lit) {
        (Val::Level(level), Lit::Str(name)) => severity_rank(name).map(|want| level.cmp(&want)),
        (Val::Str(have), Lit::Str(want)) => {
            if matches!(path, Path::TraceId) || matches!(path, Path::Field(f) if f == "span_id") {
                Some(
                    have.as_ref()
                        .to_ascii_lowercase()
                        .cmp(&want.to_ascii_lowercase()),
                )
            } else {
                Some(have.as_ref().cmp(want.as_str()))
            }
        }
        (Val::Int(a), Lit::Int(b)) => Some(a.cmp(b)),
        (Val::Int(a), Lit::Num(b)) => cmp_int_num(*a, *b),
        (Val::Num(a), Lit::Int(b)) => cmp_int_num(*b, *a).map(std::cmp::Ordering::reverse),
        (Val::Num(have), Lit::Num(want)) => have.partial_cmp(want),
        (Val::Bool(have), Lit::Bool(want)) => Some(have.cmp(want)),
        (Val::Null, Lit::Null) => Some(std::cmp::Ordering::Equal),
        _ => None,
    }
}

fn eval(node: &Node, rec: &Row) -> bool {
    match node {
        Node::And(a, b) => eval(a, rec) && eval(b, rec),
        Node::Or(a, b) => eval(a, rec) || eval(b, rec),
        Node::Not(a) => !eval(a, rec),
        Node::Exists(p) => get(rec, p).is_some(),
        Node::Re(p, negate, re) => {
            let Some(v) = get(rec, p) else {
                return false;
            };
            let text = match v {
                Val::Str(s) => s.into_owned(),
                Val::Int(n) => n.to_string(),
                Val::Num(n) => n.to_string(),
                Val::Bool(b) => b.to_string(),
                Val::Null => "null".to_owned(),
                Val::Other(v) => v.to_string(),
                Val::Level(l) => l.as_str().to_owned(),
            };
            re.is_match(&text) != *negate
        }
        Node::In(path, negate, lits) => {
            let Some(value) = get(rec, path) else {
                return false;
            };
            let matched = lits
                .iter()
                .any(|lit| cmp_value(path, &value, lit) == Some(std::cmp::Ordering::Equal));
            matched != *negate
        }
        Node::Cmp(path, op, lit) => {
            let Some(value) = get(rec, path) else {
                return false;
            };
            match cmp_value(path, &value, lit) {
                Some(ord) => cmp_ord(*op, ord),
                None => {
                    if matches!((&value, lit), (Val::Level(_), Lit::Str(_))) {
                        false
                    } else {
                        matches!(op, Op::Ne)
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;

    fn rec() -> Row {
        let mut fields = BTreeMap::new();
        fields.insert("http.route".into(), Value::from("/v1/items"));
        fields.insert("latency_ms".into(), Value::from(120));
        fields.insert("ok".into(), Value::from(false));
        Row {
            ts_ms: 1_000,
            id: None,
            level: Severity::Error,
            service: "api".into(),
            code: Some("E_TIMEOUT".into()),
            trace_id: None,
            msg: "upstream timeout".into(),
            vela_service_id: None,
            fields,
        }
    }

    fn m(expr: &str) -> bool {
        Filter::parse(expr).expect(expr).matches(&rec())
    }

    #[test]
    fn evaluates_paths_operators_and_logic() {
        assert!(m("level >= warning"));
        assert!(!m("level < info"));
        assert!(m("service = api and code = E_TIMEOUT"));
        assert!(m("attributes.http.route = \"/v1/items\""));
        assert!(m("fields[\"http.route\"] =~ '^/v1/'"));
        assert!(m(
            "fields.latency_ms > 100 and not fields.latency_ms >= 500"
        ));
        assert!(m("fields.ok = false"));
        assert!(m("msg =~ 'time(out)?' or service = other"));
        assert!(m("exists code and not exists trace_id"));
        assert!(!m("fields.missing = 1"));
        assert!(!m("fields.missing != 1"));
        assert!(m("(service = x or service = api) and level = error"));
    }

    #[test]
    fn integers_and_doubles_are_compared_exactly() {
        use std::cmp::Ordering::{Equal, Greater, Less};
        let big = 9_007_199_254_740_993_i128; // 2^53 + 1
        for (int, num, want) in [
            (big, 9_007_199_254_740_992.0, Greater),
            (-big, -9_007_199_254_740_992.0, Less),
            (u64::MAX.into(), 18_446_744_073_709_551_616.0, Less),
            (i64::MIN.into(), -9_223_372_036_854_775_808.0, Equal),
            (i128::MAX, 2f64.powi(127), Less),
            (i128::MIN, -(2f64.powi(127)), Equal),
            (i128::MIN, f64::MIN, Greater),
            (5, 5.5, Less),
            (-5, -5.5, Greater),
            (0, -0.0, Equal),
            (0, f64::INFINITY, Less),
            (0, f64::NEG_INFINITY, Greater),
        ] {
            assert_eq!(cmp_int_num(int, num), Some(want), "{int} {num}");
        }
        assert_eq!(cmp_int_num(0, f64::NAN), None);
        let mut row = rec();
        for (value, expr) in [
            (
                serde_json::json!(9_007_199_254_740_993_u64),
                "fields.n > 9007199254740992.0",
            ),
            (
                serde_json::json!(9_007_199_254_740_992.0),
                "fields.n < 9007199254740993",
            ),
        ] {
            row.fields.insert("n".into(), value);
            assert!(Filter::parse(expr).unwrap().matches(&row), "{expr}");
            let equal = expr.replace(['<', '>'], "=");
            assert!(!Filter::parse(&equal).unwrap().matches(&row), "{equal}");
        }
    }

    #[test]
    fn rejects_malformed_or_oversized_expressions() {
        for bad in [
            "level >=",
            "(service = api",
            "service api",
            "fields. = 1",
            "a ~ b",
        ] {
            assert!(Filter::parse(bad).is_err(), "{bad}");
        }
        let many = vec!["service = a"; 65].join(" or ");
        assert!(Filter::parse(&many).is_err());
    }

    #[test]
    fn quoted_keywords_stay_strings() {
        let mut r = rec();
        r.msg = "true".into();
        assert!(Filter::parse(r#"msg = "true""#).unwrap().matches(&r));
        assert!(!Filter::parse("msg = true").unwrap().matches(&r));
        assert!(Filter::parse(r#"msg =~ "null""#).is_ok());
    }

    #[test]
    fn resource_and_scope_paths_read_projected_fields() {
        let mut r = rec();
        r.fields
            .insert("resource.host.name".into(), "node-1".into());
        r.fields.insert("scope.name".into(), "http".into());
        assert!(
            Filter::parse("resource.host.name = 'node-1'")
                .unwrap()
                .matches(&r)
        );
        assert!(
            Filter::parse(r#"resource["host.name"] = "node-1""#)
                .unwrap()
                .matches(&r)
        );
        assert!(Filter::parse("scope.name = 'http'").unwrap().matches(&r));
        assert!(
            !Filter::parse("attributes.name = 'http'")
                .unwrap()
                .matches(&r)
        );
    }

    #[test]
    fn bare_dotted_words_are_strings() {
        let mut r = rec();
        r.fields.insert("event".into(), "db.timeout".into());
        assert!(
            Filter::parse("fields.event = db.timeout")
                .unwrap()
                .matches(&r)
        );
    }

    #[test]
    fn round_trips_through_serde() {
        let f = Filter::parse("level >= warning").expect("parse");
        let json = serde_json::to_string(&f).expect("ser");
        let back: Filter = serde_json::from_str(&json).expect("de");
        assert_eq!(back.source(), "level >= warning");
    }

    #[test]
    fn round9_json_string_escapes_and_surrogate_pairs_round_trip() {
        let mut r = rec();
        r.service = "svc\r\n\u{000b}\u{1f680}".into();
        let expr = format!(
            "service == {}",
            serde_json::to_string(&r.service).expect("json escape")
        );
        let f = Filter::parse(&expr).expect("parse escaped service");
        assert!(f.matches(&r), "escaped filter {expr} must match record");

        // Explicit surrogate pair form for U+1F680 (rocket): \uD83D\uDE80
        let f_surr =
            Filter::parse(r#"service == "svc\r\n\u000b\uD83D\uDE80""#).expect("parse surrogate");
        assert!(f_surr.matches(&r), "surrogate pair must decode to U+1F680");
    }

    #[test]
    fn in_operator_and_index_hints_work() {
        let mut r = rec();
        r.service = "api".into();
        r.trace_id = Some("0123456789abcdef0123456789abcdef".into());
        r.code = Some("db.timeout".into());
        r.level = Severity::Error;

        let f = Filter::parse(
            r#"service in ("api", "web") and trace_id in ["0123456789ABCDEF0123456789ABCDEF", "ffff"] and code not in ("ok")"#,
        )
        .expect("parse in");
        assert!(f.matches(&r));

        let hints = f.index_hints();
        assert_eq!(hints.services, Some(vec!["api".into(), "web".into()]));
        assert_eq!(
            hints.trace_ids,
            Some(vec![
                "0123456789abcdef0123456789abcdef".into(),
                "ffff".into()
            ])
        );
        assert_eq!(hints.codes, None, "`not in` must stay conservative");

        let f_or =
            Filter::parse(r#"(trace_id == "aaa" or trace_id == "bbb") and level >= warning"#)
                .expect("parse or");
        let h_or = f_or.index_hints();
        assert_eq!(h_or.trace_ids, Some(vec!["aaa".into(), "bbb".into()]));
        assert_eq!(h_or.min_level, Some(Severity::Warning));

        // R11#5: combining `code == "A"` and `event_name == "B"` must keep them independent.
        let f_both = Filter::parse(r#"code == "A" and event_name == "B""#).expect("parse both");
        let h_both = f_both.index_hints();
        assert_eq!(h_both.codes, Some(vec!["A".into()]));
        assert_eq!(h_both.event_names, Some(vec!["B".into()]));

        // R14#33: non-string equality or mixed-type `in` on flexible fields disables string-only hints.
        let f_num = Filter::parse("fields.span_id == 7").expect("parse num span_id");
        assert_eq!(f_num.index_hints().span_ids, None);
        let f_mix = Filter::parse(r#"fields.span_id in [7, "abc"]"#).expect("parse mix span_id");
        assert_eq!(f_mix.index_hints().span_ids, None);
        let f_str = Filter::parse(r#"fields.span_id == "abc""#).expect("parse str span_id");
        assert_eq!(f_str.index_hints().span_ids, Some(vec!["abc".into()]));
    }

    #[test]
    fn attribute_equality_hints_are_necessary_constraints() {
        let values = |expr: &str| Filter::parse(expr).expect(expr).index_hints().values;
        let pair = |key: &str, values: &[&str]| {
            (
                key.to_owned(),
                values.iter().map(|v| (*v).to_owned()).collect::<Vec<_>>(),
            )
        };
        assert_eq!(
            values(r#"attributes["user.id"] = "u1""#),
            [pair("user.id", &["u1"])]
        );
        assert_eq!(
            values(r#"fields.a in ["x", "y"] and resource.zone = "z""#),
            [pair("a", &["x", "y"]), pair("resource.zone", &["z"])]
        );
        assert_eq!(
            values(r#"a = "x" or (a = "y" and b = "z")"#),
            [pair("a", &["x", "y"])]
        );
        assert_eq!(values(r#"event_name = "E""#), [pair("event_name", &["E"])]);
        // Other literals, negations, disjunctions over different keys, case
        // folding and the fixed paths yield none.
        for expr in [
            "a = 7",
            r#"a in ["x", 7]"#,
            "a = true",
            r#"not a = "x""#,
            r#"a != "x""#,
            r#"a = "x" or b = "y""#,
            r#"a = "x" or level >= error"#,
            r#"span_id = "abc""#,
            r#"service = "api""#,
            r#"msg = "m""#,
            r#"a =~ "x""#,
            "exists a",
        ] {
            assert_eq!(values(expr), [], "{expr}");
        }

        // Every row that matches has one of the values under each key.
        let mut rows = Vec::new();
        for i in 0..64_u64 {
            let mut row = rec();
            row.fields
                .insert("a".into(), Value::from(["x", "y", "z"][(i % 3) as usize]));
            if i % 2 == 0 {
                row.fields
                    .insert("b".into(), Value::from(format!("v{}", i % 5)));
            }
            if i % 4 == 0 {
                row.fields
                    .insert("n".into(), serde_json::json!({"k": "x", "d.e": "y"}));
            }
            if i % 5 == 0 {
                row.fields.insert("a".into(), Value::from(1));
            }
            rows.push(row);
        }
        for expr in [
            r#"a = "x""#,
            r#"a = "x" and b = "v2""#,
            r#"(a = "x" or a = "y") and not b = "v1""#,
            r#"a in ["x", "z"] or (a = "y" and b in ["v0", "v3"])"#,
            r#"attributes.n.k = "x""#,
            r#"attributes.n.d.e = "y" and a = "z""#,
            r#"b = "v4" and (a = "q" or a = "y")"#,
        ] {
            let filter = Filter::parse(expr).expect(expr);
            let hints = filter.index_hints().values;
            assert!(!hints.is_empty(), "{expr}");
            for row in rows.iter().filter(|row| filter.matches(row)) {
                for (key, values) in &hints {
                    let have = get(row, &Path::Field(key.clone()));
                    assert!(
                        matches!(&have, Some(Val::Str(s)) if values.contains(&s.to_string())),
                        "{expr}: {key}"
                    );
                }
            }
        }
    }
}
