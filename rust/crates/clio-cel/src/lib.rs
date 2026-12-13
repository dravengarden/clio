//! Bounded, statically typed CEL subset. No ambient clock or dynamic dispatch.
mod check;
pub use check::*;
use clio_compute::{
    Code as C, Diagnostic, Instruction as I, MAX_CODE, Program, Scalar as S, SlotId, Type as T,
};
use regex::Regex;
use std::{collections::BTreeMap, sync::LazyLock};

pub type Symbols = BTreeMap<String, (SlotId, T)>;
type Node = (u16, T);
type Result<T> = std::result::Result<T, Diagnostic>;

struct Parser<'a> {
    src: &'a str,
    path: &'a str,
    symbols: &'a Symbols,
    attrs: &'a Symbols,
    at: usize,
    end: usize,
    code: Vec<I>,
    lints: Vec<Diagnostic>,
}

pub fn compile(
    src: &str,
    path: &str,
    symbols: &Symbols,
    attrs: &Symbols,
) -> Result<(Program, Vec<Diagnostic>)> {
    let mut p = Parser {
        src,
        path,
        symbols,
        attrs,
        at: 0,
        end: 0,
        code: vec![],
        lints: vec![],
    };
    if src.len() > 4096 {
        return Err(p.err("CEL_LIMIT", "shorten expression to 4096 bytes"));
    }
    p.next();
    let (_, ty) = p.expr(0, 0)?;
    if !p.tok().is_empty() {
        return Err(p.err(
            "CEL_SYNTAX",
            "use a supported operator and check closing delimiters",
        ));
    }
    Ok((Program::lower(ty, p.code), p.lints))
}
impl<'a> Parser<'a> {
    fn err(&self, code: &'static str, suggestion: &str) -> Diagnostic {
        Diagnostic {
            code,
            path: self.path.into(),
            span: [self.at, self.end],
            suggestion: suggestion.into(),
        }
    }
    fn next(&mut self) {
        static TOKEN: LazyLock<Regex> = LazyLock::new(|| {
            Regex::new(r#"^(?:[a-zA-Z_][a-zA-Z_0-9]*|(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)(?:[eE][+-]?[0-9]+)?|"(?:[^"\\\r\n]|\\.)*"|'(?:[^'\\\r\n]|\\.)*'|&&|\|\||<=|>=|!=|==|.)"#).unwrap()
        });
        let rest = self.src[self.end..].trim_start_matches([' ', '\t', '\n', '\r']);
        self.at = self.src.len() - rest.len();
        self.end = self.at + TOKEN.find(rest).map_or(0, |m| m.end());
    }
    fn tok(&self) -> &'a str {
        &self.src[self.at..self.end]
    }
    fn take(&mut self, s: &str) -> bool {
        if self.tok() != s {
            return false;
        }
        self.next();
        true
    }
    fn need(&mut self, s: &str) -> Result<()> {
        if self.take(s) {
            Ok(())
        } else {
            Err(self.err("CEL_SYNTAX", &format!("expected {s}")))
        }
    }
    fn emit(&mut self, i: I, t: T) -> Result<Node> {
        if self.code.len() >= MAX_CODE {
            return Err(self.err(
                "CEL_LIMIT",
                "split expression into fewer than 128 operations",
            ));
        }
        self.code.push(i);
        Ok(((self.code.len() - 1) as u16, t))
    }
    fn literal(&mut self, v: S) -> Result<Node> {
        let ty = v
            .ty()
            .ok_or_else(|| self.err("CEL_LITERAL", "use a bounded scalar literal"))?;
        self.emit(I::Const(v), ty)
    }
    fn mismatch(&self) -> Diagnostic {
        self.err(
            "CEL_TYPE",
            "use matching operand types or explicitly convert with double(...)",
        )
    }
    fn expr(&mut self, min: u8, d: u8) -> Result<Node> {
        if d > 32 {
            return Err(self.err("CEL_LIMIT", "reduce expression nesting to 32"));
        }
        let mut left = self.atom(d + 1, min)?;
        loop {
            if self.take(".") {
                let name = self.tok();
                let span = [self.at, self.end];
                self.next();
                left = self.function(name, Some(left), d + 1, span)?;
                continue;
            }
            if min == 0 && self.take("?") {
                let a = self.expr(0, d + 1)?;
                self.need(":")?;
                let b = self.expr(0, d + 1)?;
                if left.1 != T::Bool || a.1 != b.1 {
                    return Err(self.mismatch());
                }
                return self.emit(I::Choose(left.0, a.0, b.0), a.1);
            }
            let (level, c) = match self.tok() {
                "||" => (1, C::Or),
                "&&" => (2, C::And),
                "==" => (3, C::Eq),
                "!=" => (3, C::Ne),
                "<" => (3, C::Lt),
                "<=" => (3, C::Le),
                ">" => (3, C::Gt),
                ">=" => (3, C::Ge),
                "+" => (4, C::Add),
                "-" => (4, C::Sub),
                "*" => (5, C::Mul),
                "/" => (5, C::Div),
                "%" => (5, C::Mod),
                _ => break,
            };
            if level < min {
                break;
            }
            let span = [self.at, self.end];
            self.next();
            let right = self.expr(level + 1, d + 1)?;
            let ty = binary(c, left.1, right.1).ok_or_else(|| {
                let mut e = self.mismatch();
                e.span = span;
                e
            })?;
            if c == C::Div && ty == T::Int {
                let mut lint = self.err(
                    "CEL_INTEGER_RATIO",
                    "integer division truncates toward zero. For ratios use double(a) / double(b)",
                );
                lint.span = span;
                self.lints.push(lint);
            }
            left = self.emit(I::Apply(c, left.0, right.0), ty)?;
        }
        Ok(left)
    }
    fn string(&mut self) -> Result<String> {
        let s = self.tok();
        if s.len() < 2 || !s.starts_with(['\'', '"']) {
            return Err(self.err(
                "CEL_DYNAMIC_KEY",
                "use a constant quoted key declared in fields",
            ));
        }
        let mut value = String::new();
        let mut chars = s[1..s.len() - 1].chars();
        while let Some(ch) = chars.next() {
            value.push(if ch == '\\' {
                match chars.next() {
                    Some(c @ ('\\' | '\'' | '"')) => c,
                    Some('n') => '\n',
                    Some('r') => '\r',
                    Some('t') => '\t',
                    _ => {
                        return Err(
                            self.err("CEL_ESCAPE", "use literal UTF-8 or a supported escape")
                        );
                    }
                }
            } else {
                ch
            });
        }
        self.next();
        Ok(value)
    }
    fn key(&mut self, key: &str, present: bool) -> Result<Node> {
        let &(id, t) = self
            .attrs
            .get(key)
            .ok_or_else(|| self.err("CEL_KEY", "declare this attributes path in fields"))?;
        if present {
            self.emit(I::Present(id), T::Bool)
        } else {
            self.emit(I::Load(id), t)
        }
    }
    fn atom(&mut self, d: u8, min: u8) -> Result<Node> {
        let token = self.tok();
        if self.take("(") {
            let v = self.expr(0, d)?;
            self.need(")")?;
            return Ok(v);
        }
        if self.take("!") || self.take("-") {
            if token == "-" && self.take("9223372036854775808") {
                return self.literal(S::Int(i64::MIN));
            }
            let (id, t) = self.expr(6, d)?;
            let c = match (token, t) {
                ("!", T::Bool) => C::Not,
                ("-", T::Int | T::Double) => C::Neg,
                _ => return Err(self.mismatch()),
            };
            return self.emit(I::Apply(c, id, id), t);
        }
        if token.starts_with(['\'', '"']) {
            let s = self.string()?;
            if min <= 3 && self.take("in") {
                self.need("attributes")?;
                return self.key(&s, true);
            }
            return self.literal(S::text(&s));
        }
        if token == "[" {
            return Err(self.err("CEL_COMPREHENSION", "use a scalar binding or a reducer"));
        }
        if token.is_empty() {
            return Err(self.err("CEL_SYNTAX", "provide a scalar expression"));
        }
        let span = [self.at, self.end];
        self.next();
        match token {
            "true" | "false" => self.literal(S::Bool(token == "true")),
            "attributes" if self.take("[") => {
                let key = self.string()?;
                self.need("]")?;
                self.key(&key, false)
            }
            "b" if self.at == span[1] && self.tok().starts_with(['\'', '"']) => {
                let s = self.string()?;
                self.literal(S::text(&s).typed(T::Bytes))
            }
            _ if token.starts_with(|c: char| c.is_ascii_digit() || c == '.') => {
                let v = if token.contains(['.', 'e', 'E']) {
                    token
                        .parse::<f64>()
                        .ok()
                        .filter(|v| v.is_finite())
                        .map(S::Double)
                } else if token.len() > 1 && token.starts_with('0') {
                    None
                } else {
                    token.parse().ok().map(S::Int)
                };
                self.literal(v.unwrap_or(S::Invalid))
            }
            _ if self.tok() == "(" => self.function(token, None, d, span),
            _ => {
                let Some(&(id, t)) = self.symbols.get(token) else {
                    let mut e = self.err(
                        "CEL_NAME",
                        "declare the variable in fields or use a known reducer",
                    );
                    e.span = span;
                    return Err(e);
                };
                self.emit(I::Load(id), t)
            }
        }
    }
    fn function(
        &mut self,
        name: &str,
        receiver: Option<Node>,
        d: u8,
        span: [usize; 2],
    ) -> Result<Node> {
        let unsupported = match name {
            "now" => Some(("CEL_CLOCK", "bind a timestamp explicitly")),
            "matches" => Some((
                "CEL_REGEX",
                "use contains, startsWith or endsWith with a string",
            )),
            "map" | "filter" | "exists" | "exists_one" | "all" => {
                Some(("CEL_COMPREHENSION", "use count_if with a scalar condition"))
            }
            "double" | "size" | "bytes" | "startsWith" | "endsWith" | "contains" | "duration"
            | "timestamp" => None,
            _ => Some(("CEL_FUNCTION", "use an allowlisted cel-v1 function")),
        };
        if let Some((code, hint)) = unsupported {
            let mut e = self.err(code, hint);
            e.span = span;
            return Err(e);
        }
        self.need("(")?;
        if receiver.is_none() && matches!(name, "duration" | "timestamp") {
            let s = self.string()?;
            self.need(")")?;
            let value = if name == "duration" {
                duration(&s).map(S::Duration)
            } else {
                timestamp(&s).map(S::Timestamp)
            };
            return self.literal(value.unwrap_or(S::Invalid));
        }
        let a = if let Some(r) = receiver {
            r
        } else {
            self.expr(0, d)?
        };
        let (op, b, t) = match (name, a.1, receiver.is_some()) {
            ("size", T::String | T::Bytes, _) => (C::Size, a, T::Int),
            ("double", T::Int | T::Double, false) => (C::Double, a, T::Double),
            ("bytes", T::String, false) => (C::Bytes, a, T::Bytes),
            ("startsWith" | "endsWith" | "contains", T::String, true) => {
                let b = self.expr(0, d)?;
                if b.1 != T::String {
                    return Err(self.mismatch());
                }
                (
                    match name {
                        "startsWith" => C::Starts,
                        "endsWith" => C::Ends,
                        _ => C::Contains,
                    },
                    b,
                    T::Bool,
                )
            }
            _ => return Err(self.mismatch()),
        };
        self.need(")")?;
        self.emit(I::Apply(op, a.0, b.0), t)
    }
}

fn binary(c: C, a: T, b: T) -> Option<T> {
    use T::{Bool, Double, Duration, Int, Timestamp};
    match (c, a, b) {
        (C::Eq | C::Ne | C::Lt | C::Le | C::Gt | C::Ge, _, _) if a == b => Some(Bool),
        (C::And | C::Or, Bool, Bool) => Some(Bool),
        (C::Mod, Int, Int) => Some(Int),
        (C::Add | C::Sub | C::Mul | C::Div, Int | Double, _) if a == b => Some(a),
        (C::Add | C::Sub, Timestamp, Duration) | (C::Add, Duration, Timestamp) => Some(Timestamp),
        (C::Sub, Timestamp, Timestamp) | (C::Add | C::Sub, Duration, Duration) => Some(Duration),
        _ => None,
    }
}

fn duration(s: &str) -> Option<i128> {
    let (digits, scale) = ["ms", "us", "ns", "s", "m", "h"]
        .into_iter()
        .zip([
            1_000_000,
            1000,
            1,
            1_000_000_000,
            60_000_000_000,
            3_600_000_000_000_i128,
        ])
        .find_map(|(unit, m)| s.strip_suffix(unit).map(|n| (n, m)))?;
    let n = digits.parse::<i64>().ok()?;
    let ns = i128::from(n) * scale;
    (ns.abs() <= 315_576_000_000_000_000_000).then_some(ns)
}

// UTC whole-second RFC3339 subset, proleptic Gregorian calendar.
#[allow(clippy::many_single_char_names)]
fn timestamp(s: &str) -> Option<i128> {
    if s.len() != 20
        || !s.is_ascii()
        || &s[4..5] != "-"
        || &s[7..8] != "-"
        || &s[10..11] != "T"
        || &s[13..14] != ":"
        || &s[16..17] != ":"
        || !s.ends_with('Z')
    {
        return None;
    }
    let num = |a, b| {
        s.get(a..b)
            .filter(|t| t.bytes().all(|c| c.is_ascii_digit()))?
            .parse::<u64>()
            .ok()
    };
    let (y, m, d, h, min, sec) = (
        num(0, 4)?,
        num(5, 7)?,
        num(8, 10)?,
        num(11, 13)?,
        num(14, 16)?,
        num(17, 19)?,
    );
    let leap = y % 4 == 0 && (y % 100 != 0 || y % 400 == 0);
    let months = [
        31,
        28 + u64::from(leap),
        31,
        30,
        31,
        30,
        31,
        31,
        30,
        31,
        30,
        31,
    ];
    if y == 0
        || !(1..=12).contains(&m)
        || d == 0
        || d > months[m as usize - 1]
        || h > 23
        || min > 59
        || sec > 59
    {
        return None;
    }
    let p = y - 1;
    let days =
        p * 365 + p / 4 - p / 100 + p / 400 + months[..m as usize - 1].iter().sum::<u64>() + d - 1;
    Some(
        ((i128::from(days) - 719_162) * 86400 + i128::from(h * 3600 + min * 60 + sec))
            * 1_000_000_000,
    )
}
