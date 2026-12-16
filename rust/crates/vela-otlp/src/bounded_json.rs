//! Bounded RFC 8259 JSON parser that enforces decoded-memory and nesting-depth caps BEFORE
//! constructing `serde_json::Value`, rejects duplicate object keys at every nesting level, and
//! preserves exact decimal/scientific integers before any `f64` conversion (R17#27).

use crate::DecodeError;
use serde_json::{Map, Number, Value};

/// Maximum JSON container nesting depth accepted by bounded OTLP JSON decoding.
pub const MAX_JSON_DEPTH: usize = 128;

/// Parse `input` into a `serde_json::Value` while capping cumulative decoded heap bytes at
/// `max_bytes` and nesting depth at `max_depth`.
pub fn parse_json_bounded(
    input: &str,
    max_bytes: usize,
    max_depth: usize,
) -> Result<Value, DecodeError> {
    parse_json_bounded_inner(input, max_bytes, max_depth, false)
}

/// Like [`parse_json_bounded`], additionally rejecting nonzero numeric lexemes that underflow to
/// `0.0_f64` (used for strict OTLP `partialSuccess` response validation, R17#27).
pub fn parse_json_bounded_strict_numbers(
    input: &str,
    max_bytes: usize,
    max_depth: usize,
) -> Result<Value, DecodeError> {
    parse_json_bounded_inner(input, max_bytes, max_depth, true)
}

fn parse_json_bounded_inner(
    input: &str,
    max_bytes: usize,
    max_depth: usize,
    reject_nonzero_underflow: bool,
) -> Result<Value, DecodeError> {
    let mut parser = BoundedParser {
        src: input,
        bytes: input.as_bytes(),
        pos: 0,
        remaining: max_bytes,
        max_depth,
        reject_nonzero_underflow,
    };
    let val = parser.parse_value(0)?;
    parser.skip_ws();
    if parser.pos != parser.bytes.len() {
        return Err(DecodeError::Malformed);
    }
    Ok(val)
}

struct BoundedParser<'a> {
    src: &'a str,
    bytes: &'a [u8],
    pos: usize,
    remaining: usize,
    max_depth: usize,
    reject_nonzero_underflow: bool,
}

impl BoundedParser<'_> {
    fn charge(&mut self, bytes: usize) -> Result<(), DecodeError> {
        if bytes > self.remaining {
            return Err(DecodeError::TooLarge);
        }
        self.remaining -= bytes;
        Ok(())
    }

    fn skip_ws(&mut self) {
        while self.pos < self.bytes.len() {
            match self.bytes[self.pos] {
                b' ' | b'\t' | b'\r' | b'\n' => self.pos += 1,
                _ => break,
            }
        }
    }

    fn peek(&self) -> Option<u8> {
        self.bytes.get(self.pos).copied()
    }

    fn parse_value(&mut self, depth: usize) -> Result<Value, DecodeError> {
        self.skip_ws();
        match self.peek() {
            Some(b'n') => self.parse_literal(b"null", Value::Null),
            Some(b't') => self.parse_literal(b"true", Value::Bool(true)),
            Some(b'f') => self.parse_literal(b"false", Value::Bool(false)),
            Some(b'"') => self.parse_string().map(Value::String),
            Some(b'[') => self.parse_array(depth),
            Some(b'{') => self.parse_object(depth),
            Some(b'-' | b'0'..=b'9') => self.parse_number(),
            _ => Err(DecodeError::Malformed),
        }
    }

    fn parse_literal(&mut self, lit: &[u8], val: Value) -> Result<Value, DecodeError> {
        if self.bytes[self.pos..].starts_with(lit) {
            self.pos += lit.len();
            self.charge(16)?;
            Ok(val)
        } else {
            Err(DecodeError::Malformed)
        }
    }

    fn parse_string(&mut self) -> Result<String, DecodeError> {
        let start = self.pos;
        if self.peek() != Some(b'"') {
            return Err(DecodeError::Malformed);
        }
        self.pos += 1;
        while self.pos < self.bytes.len() {
            match self.bytes[self.pos] {
                b'"' => {
                    self.pos += 1;
                    let raw = &self.src[start..self.pos];
                    // Charge conservative bound before allocating decoded string.
                    self.charge(24_usize.saturating_add(raw.len().saturating_sub(2)))?;
                    return serde_json::from_str::<String>(raw).map_err(|_| DecodeError::Malformed);
                }
                b'\\' => {
                    self.pos += 1;
                    if self.pos >= self.bytes.len() {
                        return Err(DecodeError::Malformed);
                    }
                    self.pos += 1;
                }
                b if b < 0x20 => return Err(DecodeError::Malformed),
                _ => self.pos += 1,
            }
        }
        Err(DecodeError::Malformed)
    }

    fn parse_array(&mut self, depth: usize) -> Result<Value, DecodeError> {
        if depth >= self.max_depth {
            return Err(DecodeError::Malformed);
        }
        self.pos += 1; // '['
        let slot_size = std::mem::size_of::<Value>();
        self.charge(std::mem::size_of::<Vec<Value>>())?;
        let mut vec = Vec::new();
        let mut cap = 0_usize;
        self.skip_ws();
        if self.peek() == Some(b']') {
            self.pos += 1;
            return Ok(Value::Array(vec));
        }
        loop {
            let elem = self.parse_value(depth + 1)?;
            if vec.len() == cap {
                let new_cap = if cap == 0 { 4 } else { cap.saturating_mul(2) };
                self.charge((new_cap - cap).saturating_mul(slot_size))?;
                vec.reserve_exact(new_cap - cap);
                cap = new_cap;
            }
            vec.push(elem);
            self.skip_ws();
            match self.peek() {
                Some(b',') => self.pos += 1,
                Some(b']') => {
                    self.pos += 1;
                    return Ok(Value::Array(vec));
                }
                _ => return Err(DecodeError::Malformed),
            }
        }
    }

    fn parse_object(&mut self, depth: usize) -> Result<Value, DecodeError> {
        if depth >= self.max_depth {
            return Err(DecodeError::Malformed);
        }
        self.pos += 1; // '{'
        self.charge(48)?;
        let mut map = Map::new();
        self.skip_ws();
        if self.peek() == Some(b'}') {
            self.pos += 1;
            return Ok(Value::Object(map));
        }
        loop {
            self.skip_ws();
            if self.peek() != Some(b'"') {
                return Err(DecodeError::Malformed);
            }
            let key = self.parse_string()?;
            self.skip_ws();
            if self.peek() != Some(b':') {
                return Err(DecodeError::Malformed);
            }
            self.pos += 1;
            let val = self.parse_value(depth + 1)?;
            self.charge(64)?;
            if map.contains_key(&key) {
                return Err(DecodeError::Malformed);
            }
            map.insert(key, val);
            self.skip_ws();
            match self.peek() {
                Some(b',') => self.pos += 1,
                Some(b'}') => {
                    self.pos += 1;
                    return Ok(Value::Object(map));
                }
                _ => return Err(DecodeError::Malformed),
            }
        }
    }

    fn parse_number(&mut self) -> Result<Value, DecodeError> {
        let start = self.pos;
        if self.peek() == Some(b'-') {
            self.pos += 1;
        }
        match self.peek() {
            Some(b'0') => self.pos += 1,
            Some(b'1'..=b'9') => {
                self.pos += 1;
                while self.peek().is_some_and(|b| b.is_ascii_digit()) {
                    self.pos += 1;
                }
            }
            _ => return Err(DecodeError::Malformed),
        }
        let mut has_frac_or_exp = false;
        if self.peek() == Some(b'.') {
            has_frac_or_exp = true;
            self.pos += 1;
            if !self.peek().is_some_and(|b| b.is_ascii_digit()) {
                return Err(DecodeError::Malformed);
            }
            while self.peek().is_some_and(|b| b.is_ascii_digit()) {
                self.pos += 1;
            }
        }
        if matches!(self.peek(), Some(b'e' | b'E')) {
            has_frac_or_exp = true;
            self.pos += 1;
            if matches!(self.peek(), Some(b'+' | b'-')) {
                self.pos += 1;
            }
            if !self.peek().is_some_and(|b| b.is_ascii_digit()) {
                return Err(DecodeError::Malformed);
            }
            while self.peek().is_some_and(|b| b.is_ascii_digit()) {
                self.pos += 1;
            }
        }
        self.charge(16)?;
        let lex = &self.src[start..self.pos];
        if !has_frac_or_exp {
            if let Ok(u) = lex.parse::<u64>() {
                return Ok(Value::Number(Number::from(u)));
            }
            if let Ok(i) = lex.parse::<i64>() {
                return Ok(Value::Number(Number::from(i)));
            }
        } else if let Some(exact) = parse_exact_decimal_number(lex) {
            return Ok(Value::Number(exact));
        }
        let f: f64 = lex.parse().map_err(|_| DecodeError::Malformed)?;
        if !f.is_finite() {
            return Err(DecodeError::Malformed);
        }
        if self.reject_nonzero_underflow && f == 0.0 && has_nonzero_mantissa_digit(lex) {
            return Err(DecodeError::Malformed);
        }
        Number::from_f64(f)
            .map(Value::Number)
            .ok_or(DecodeError::Malformed)
    }
}

fn has_nonzero_mantissa_digit(lex: &str) -> bool {
    let mantissa = lex.split(['e', 'E']).next().unwrap_or(lex);
    mantissa.bytes().any(|b| matches!(b, b'1'..=b'9'))
}

/// Convert an exact decimal/scientific JSON numeric lexeme into an exact `serde_json::Number`
/// (`u64` or `i64`) without intermediate `f64` rounding (R17#27).
fn parse_exact_decimal_number(lex: &str) -> Option<Number> {
    let (neg, body) = match lex.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, lex),
    };
    let (mantissa, exp) = match body.find(['e', 'E']) {
        Some(pos) => {
            let e: i64 = body[pos + 1..].parse().ok()?;
            (&body[..pos], e)
        }
        None => (body, 0_i64),
    };
    let (int_part, frac_part) = match mantissa.split_once('.') {
        Some((i, f)) => (i, f),
        None => (mantissa, ""),
    };
    let mut digits = String::with_capacity(int_part.len() + frac_part.len());
    digits.push_str(int_part);
    digits.push_str(frac_part);
    let Some(first_nz) = digits.bytes().position(|b| b != b'0') else {
        // Exact zero (`-0.0` preserved as float if negative; `0.0` exact u64(0)).
        return (!neg).then(|| Number::from(0_u64));
    };
    let last_nz = digits.bytes().rposition(|b| b != b'0')?;
    let sig = &digits[first_nz..=last_nz];
    let trailing_zeros = i64::try_from(digits.len() - 1 - last_nz).ok()?;
    let frac_len = i64::try_from(frac_part.len()).ok()?;
    let scale = exp.checked_sub(frac_len)?.checked_add(trailing_zeros)?;
    if scale < 0 {
        return None;
    }
    let total_digits = i64::try_from(sig.len()).ok()?.checked_add(scale)?;
    if total_digits > 20 {
        return None;
    }
    let mut expanded = String::with_capacity(usize::try_from(total_digits).ok()?);
    if neg {
        expanded.push('-');
    }
    expanded.push_str(sig);
    for _ in 0..scale {
        expanded.push('0');
    }
    if neg {
        expanded.parse::<i64>().ok().map(Number::from)
    } else {
        expanded.parse::<u64>().ok().map(Number::from)
    }
}
