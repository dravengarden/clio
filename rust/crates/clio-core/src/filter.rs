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
const MAX_REGEX_BYTES: usize = 1 << 20;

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
    Num(f64),
    Bool(bool),
    Null,
}

#[derive(Debug, Clone, PartialEq)]
enum Tok {
    Ident(String),
    Str(String),
    Num(f64),
    Op(&'static str),
    LParen,
    RParen,
    LBracket,
    RBracket,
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
        let Some(Tok::Op(op)) = self.next() else {
            return Err(err("expected an operator after the path"));
        };
        let lit = match self.next() {
            // Quoted text is always a string; bare words may be keywords.
            Some(Tok::Str(s)) => Lit::Str(s),
            Some(Tok::Ident(s)) => {
                // Read the whole bare word first (`db.timeout`, `true.x`), so a
                // keyword prefix does not end it.
                let mut word = s;
                while self.peek() == Some(&Tok::Dot) {
                    self.pos += 1;
                    match self.next() {
                        Some(Tok::Ident(part)) => {
                            word.push('.');
                            word.push_str(&part);
                        }
                        Some(Tok::Num(n)) => {
                            word.push('.');
                            word.push_str(&n.to_string());
                        }
                        _ => return Err(err("expected a word after `.`")),
                    }
                }
                match word.as_str() {
                    "true" => Lit::Bool(true),
                    "false" => Lit::Bool(false),
                    "null" => Lit::Null,
                    _ => Lit::Str(word),
                }
            }
            Some(Tok::Num(n)) => Lit::Num(n),
            _ => return Err(err("expected a value")),
        };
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

    fn path(&mut self) -> Result<Path, FilterError> {
        let Some(Tok::Ident(head)) = self.next() else {
            return Err(err("expected a field path"));
        };
        let base = match head.as_str() {
            "msg" | "body" | "message" => return Ok(Path::Msg),
            "level" | "severity" => return Ok(Path::Level),
            "service" => return Ok(Path::Service),
            "code" => return Ok(Path::Code),
            "id" => return Ok(Path::Id),
            "trace_id" => return Ok(Path::TraceId),
            "ts" | "time" => return Ok(Path::Ts),
            "clio_service_id" => return Ok(Path::ServiceId),
            "fields" | "attributes" => "",
            // Resource attributes and the scope are projected into the record
            // as `resource.<key>` and `scope.name`/`scope.version`.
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
}

enum Val<'a> {
    Str(std::borrow::Cow<'a, str>),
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
        Path::Ts => Val::Num(rec.ts_ms as f64),
        Path::ServiceId => {
            if let Some(sid) = rec.clio_service_id.as_deref() {
                Val::Str(sid.into())
            } else if crate::redact_str(&rec.service) != rec.service {
                // Pre-upgrade `_other` compatibility: derive selector strictly from the stored
                // resource `service.name`, never from producer-controlled attributes (R8#21).
                Val::Str(format!("redacted-{}", crate::fnv1a64_hex(&rec.service)).into())
            } else {
                return None;
            }
        }
        Path::Field(k) => match rec.fields.get(k)? {
            Value::String(s) => Val::Str(s.as_str().into()),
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
                Val::Num(n) => n.to_string(),
                Val::Bool(b) => b.to_string(),
                Val::Null => "null".to_owned(),
                Val::Other(v) => v.to_string(),
                Val::Level(l) => l.as_str().to_owned(),
            };
            re.is_match(&text) != *negate
        }
        Node::Cmp(path, op, lit) => {
            let Some(value) = get(rec, path) else {
                return false;
            };
            let ord = match (&value, lit) {
                (Val::Level(level), Lit::Str(name)) => match severity_rank(name) {
                    Some(want) => level.cmp(&want),
                    None => return false,
                },
                (Val::Str(have), Lit::Str(want)) => {
                    if matches!(path, Path::TraceId) {
                        have.as_ref()
                            .to_ascii_lowercase()
                            .cmp(&want.to_ascii_lowercase())
                    } else {
                        have.as_ref().cmp(want.as_str())
                    }
                }
                (Val::Num(have), Lit::Num(want)) => match have.partial_cmp(want) {
                    Some(o) => o,
                    None => return false,
                },
                (Val::Bool(have), Lit::Bool(want)) => have.cmp(want),
                (Val::Null, Lit::Null) => std::cmp::Ordering::Equal,
                // Mismatched kinds are unequal and unordered.
                _ => return matches!(op, Op::Ne),
            };
            cmp_ord(*op, ord)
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
            clio_service_id: None,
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
}
