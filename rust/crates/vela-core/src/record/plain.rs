//! Checks the lines that a writer of records makes. That is several times as
//! fast as a JSON parser, which has to be ready for any other text.

struct Scanner<'a>(&'a [u8]);

/// Values deeper than this are left to the parser.
const DEPTH: usize = 8;

/// Whether `line` is a record as `LogRecord` serializes it, and the definition
/// that it refers to. Nothing means that a JSON parser must decide, also for
/// rare texts of a writer: with escapes, exponents or deep values.
#[allow(clippy::option_option)]
pub(super) fn record(line: &str) -> Option<Option<u32>> {
    let mut at = Scanner(line.as_bytes());
    at.literal(b"{")?;
    if at.literal(b"\"redaction\":{\"policy_version\":").is_some() {
        at.number(2)?;
        at.literal(b",\"removed_keys\":[")?;
        if at.literal(b"]").is_none() {
            at.list(b']', Scanner::string)?;
        }
        at.literal(b",\"removed_keys_overflow\":")?;
        at.number(9)?;
        at.literal(b",\"rewritten_values\":")?;
        at.number(9)?;
        at.literal(b"},")?;
    }
    for key in [&b"\"time_unix_nano\":"[..], b"\"observed_time_unix_nano\":"] {
        if at.literal(key).is_some() {
            at.number(19)?;
            at.literal(b",")?;
        }
    }
    at.literal(b"\"received_unix_nano\":")?;
    at.number(19)?;
    at.member(b",\"severity_number\":", |at| at.number(2).map(drop))?;
    at.member(b",\"severity_text\":", Scanner::string)?;
    at.member(b",\"body\":", |at| at.value(0))?;
    at.member(b",\"attributes\":", |at| {
        at.literal(b"{")?;
        at.object(0)
    })?;
    at.member(b",\"dropped_attributes_count\":", |at| {
        at.number(9).map(drop)
    })?;
    at.member(b",\"trace_id\":", Scanner::string)?;
    at.member(b",\"span_id\":", Scanner::string)?;
    at.member(b",\"flags\":", |at| at.number(9).map(drop))?;
    at.member(b",\"event_name\":", Scanner::string)?;
    let mut definition = None;
    at.member(b",\"res\":", |at| {
        definition = Some(at.number(9)? as u32);
        Some(())
    })?;
    at.member(b",\"vela_service_id\":", Scanner::string)?;
    at.literal(b"}")?;
    at.0.is_empty().then_some(definition)
}

impl Scanner<'_> {
    fn literal(&mut self, text: &[u8]) -> Option<()> {
        self.0 = self.0.strip_prefix(text)?;
        Some(())
    }
    fn member(&mut self, key: &[u8], value: impl FnOnce(&mut Self) -> Option<()>) -> Option<()> {
        match self.literal(key) {
            Some(()) => value(self),
            None => Some(()),
        }
    }
    /// An integer without a sign and with at most `digits` digits.
    fn number(&mut self, digits: usize) -> Option<u64> {
        let mut value = 0;
        let mut len = 0;
        while let Some(digit @ b'0'..=b'9') = self.0.get(len) {
            if len == digits {
                return None;
            }
            value = value * 10 + u64::from(digit - b'0');
            len += 1;
        }
        if len == 0 || len > 1 && self.0[0] == b'0' {
            return None;
        }
        self.0 = &self.0[len..];
        Some(value)
    }
    /// A string without escapes.
    fn string(&mut self) -> Option<()> {
        const ONES: u64 = u64::from_ne_bytes([1; 8]);
        const TOPS: u64 = ONES << 7;
        self.literal(b"\"")?;
        let mut len = 0;
        // Of eight bytes, find the first one that is special. What a borrow
        // marks by mistake comes after it.
        while let Some(word) = self.0.get(len..len + 8) {
            let word = u64::from_le_bytes(word.try_into().ok()?);
            let equal = |byte: u8| {
                let x = word ^ (ONES * u64::from(byte));
                x.wrapping_sub(ONES) & !x
            };
            let control = word.wrapping_sub(ONES * 0x20) & !word;
            let special = (equal(b'"') | equal(b'\\') | control) & TOPS;
            if special != 0 {
                len += special.trailing_zeros() as usize / 8;
                break;
            }
            len += 8;
        }
        while !matches!(self.0.get(len)?, b'"' | b'\\' | 0..0x20) {
            len += 1;
        }
        self.0 = &self.0[len..];
        self.literal(b"\"")
    }
    /// What follows `[` or `{`, if that is not empty.
    fn list(&mut self, end: u8, mut item: impl FnMut(&mut Self) -> Option<()>) -> Option<()> {
        loop {
            item(self)?;
            let (&next, rest) = self.0.split_first()?;
            self.0 = rest;
            if next != b',' {
                return (next == end).then_some(());
            }
        }
    }
    fn object(&mut self, depth: usize) -> Option<()> {
        if self.literal(b"}").is_some() {
            return Some(());
        }
        self.list(b'}', |at| {
            at.string()?;
            at.literal(b":")?;
            at.value(depth + 1)
        })
    }
    fn value(&mut self, depth: usize) -> Option<()> {
        if depth > DEPTH {
            return None;
        }
        match self.0.first()? {
            b'"' => self.string(),
            b'-' | b'0'..=b'9' => {
                let _ = self.literal(b"-");
                self.number(18)?;
                if self.literal(b".").is_some() {
                    let digits = self.0.iter().take_while(|b| b.is_ascii_digit()).count();
                    self.0 = &self.0[digits..];
                    (digits > 0 && !matches!(self.0.first(), Some(b'e' | b'E'))).then_some(())
                } else {
                    Some(())
                }
            }
            b'{' => {
                self.0 = &self.0[1..];
                self.object(depth)
            }
            b'[' => {
                self.0 = &self.0[1..];
                if self.literal(b"]").is_some() {
                    return Some(());
                }
                self.list(b']', |at| at.value(depth + 1))
            }
            b't' => self.literal(b"true"),
            b'f' => self.literal(b"false"),
            _ => self.literal(b"null"),
        }
    }
}
