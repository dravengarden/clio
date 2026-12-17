//! Find text that no redaction rule can change, without running the rules.
//!
//! Each rule of [`super::scrub_every_rule`] needs some literal bytes. One pass
//! over the text looks for them. A false alarm only costs time. A miss would
//! store a secret, so every check here is weaker than the rule it stands for.

use std::borrow::Cow;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Suspect {
    /// No rule can match.
    Nothing,
    /// Only the dotted IPv4 rule can match, and the text is ASCII.
    Ipv4,
    Anything,
}

/// Bytes that end, or are, the literal part of a rule.
static ENDS: [bool; 256] = {
    let mut table = [false; 256];
    let bytes = b":=@.-_JAarRcC";
    let mut i = 0;
    while i < bytes.len() {
        table[bytes[i] as usize] = true;
        i += 1;
    }
    table
};

pub(super) fn suspect(s: &str) -> Suspect {
    let bytes = s.as_bytes();
    let mut dots = 0_usize;
    for (i, &b) in bytes.iter().enumerate() {
        if !ENDS[usize::from(b)] {
            continue;
        }
        let before = &bytes[..i];
        let ends_with = |word: &[u8]| {
            before.len() >= word.len()
                && before[before.len() - word.len()..].eq_ignore_ascii_case(word)
        };
        let found = match b {
            // URL user info, headers, `key: value`, `key=value`, IPv6.
            b':' | b'=' | b'@' => true,
            // `\d` also matches digits outside ASCII.
            b'.' => {
                let digit = |b: &u8| b.is_ascii_digit() || !b.is_ascii();
                dots += usize::from(
                    before.last().is_some_and(digit) && bytes.get(i + 1).is_some_and(digit),
                );
                false
            }
            // sk-, xoxb-, xoxp-
            b'-' => ends_with(b"sk") || ends_with(b"xoxb") || ends_with(b"xoxp"),
            // ghp_, gho_, ghu_, ghs_, github_pat_
            b'_' => {
                ends_with(b"github")
                    || (before.len() >= 3 && ends_with(&[b'g', b'h', before[i - 1]]))
            }
            // eyJ
            b'J' => ends_with(b"ey"),
            // AKIA and the other AWS prefixes: four letters, from A to A.
            b'A' => i >= 3 && bytes[i - 3] == b'A',
            // AIza
            b'a' => ends_with(b"AIz"),
            _ => ends_with(b"beare") || ends_with(b"basi"),
        };
        if found {
            return Suspect::Anything;
        }
    }
    match dots {
        0..=2 => Suspect::Nothing,
        _ if s.is_ascii() => Suspect::Ipv4,
        _ => Suspect::Anything,
    }
}

/// `\b(?:\d{1,3}\.){3}\d{1,3}\b` replaced by `[REDACTED]`, for ASCII text.
pub(super) fn scrub_ipv4(s: &str) -> Cow<'_, str> {
    let bytes = s.as_bytes();
    let word = |b: &u8| b.is_ascii_alphanumeric() || *b == b'_';
    let mut out = String::new();
    let (mut copied, mut i) = (0, 0);
    while i < bytes.len() {
        if bytes[i].is_ascii_digit()
            && !bytes[..i].last().is_some_and(word)
            && let Some(end) = ipv4_end(bytes, i)
            && !bytes.get(end).is_some_and(word)
        {
            out.push_str(&s[copied..i]);
            out.push_str("[REDACTED]");
            (copied, i) = (end, end);
        } else {
            i += 1;
        }
    }
    if copied == 0 {
        return Cow::Borrowed(s);
    }
    out.push_str(&s[copied..]);
    Cow::Owned(out)
}

/// End of four dotted groups of one to three digits that start at `at`.
fn ipv4_end(bytes: &[u8], mut at: usize) -> Option<usize> {
    for group in 0..4 {
        if group > 0 {
            if bytes.get(at) != Some(&b'.') {
                return None;
            }
            at += 1;
        }
        let digits = bytes[at..]
            .iter()
            .take(3)
            .take_while(|b| b.is_ascii_digit())
            .count();
        if digits == 0 {
            return None;
        }
        at += digits;
    }
    Some(at)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::diagnostics::{scrub_every_rule, scrub_text};

    /// Pieces of every rule, and pieces that almost match one.
    const PIECES: &[&str] = &[
        "a",
        "Z",
        "x",
        "0",
        "7",
        "42",
        "255",
        "1234",
        ".",
        ".",
        ".",
        ":",
        "=",
        "@",
        "-",
        "_",
        "/",
        "//",
        "://",
        "?",
        "&",
        ";",
        "#",
        "%",
        "%3d",
        " ",
        " ",
        "\t",
        "\n",
        "\r\n",
        "\"",
        "'",
        ",",
        "(",
        ")",
        "[",
        "]",
        "{",
        "}",
        "\u{e9}",
        "\u{663}",
        "\u{ff11}",
        "\u{17f}",
        "\u{212a}",
        "sk",
        "SK-",
        "sk-",
        "ghp_",
        "gho_",
        "ghu_",
        "ghs_",
        "ghx_",
        "github",
        "github_pat_",
        "xoxb-",
        "xoxp-",
        "xox",
        "AKIA",
        "ASIA",
        "AIDA",
        "AROA",
        "ABIA",
        "ACCA",
        "AGPA",
        "AIPA",
        "ANPA",
        "ANVA",
        "ASCA",
        "AIza",
        "eyJ",
        "eyj",
        "Bearer",
        "bearer ",
        "BASIC ",
        "basic",
        "cookie",
        "Set-Cookie",
        "Authorization",
        "locals",
        "local_vars",
        "request.body",
        "response data",
        "token",
        "secret",
        "password",
        "api_key",
        "signature",
        "sig",
        "session",
        "credential",
        "192.0.2.10",
        "10.0.0",
        "1.2.3.4.5.6.7.8",
        "2001:db8::1",
        "::",
        "std::io",
        "https",
        "user",
        "host.example",
        "handled",
        "0123456789ABCDEF",
        "abcdefghijklmnop",
        "ABCDEFGHIJKL",
        "[REDACTED]",
        "timeout after",
        "/v1/orders/{id}",
    ];

    fn check(text: &str) {
        assert_eq!(scrub_text(text), scrub_every_rule(text), "{text:?}");
    }

    #[test]
    fn quick_scan_never_hides_a_rule() {
        for text in [
            "\u{661}\u{669}\u{662}.\u{660}.\u{ff12}.\u{ff11}",
            "1.\u{662}.3.4",
            "//alice@host.example",
        ] {
            assert_ne!(scrub_every_rule(text), text);
            check(text);
        }
        for a in PIECES {
            for b in PIECES {
                check(&format!("{a}{b}"));
                check(&format!("{a}{b}0123456789ABCDEFGHIJabcdefghij0123456789"));
                check(&format!("{a} {b}"));
                check(&format!("{a} {b} 0123456789abcdef"));
            }
        }
        // xorshift, so that a failure repeats.
        let mut state = 0x9e37_79b9_7f4a_7c15_u64;
        let mut next = |n: usize| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            (state >> 16) as usize % n
        };
        let rounds = std::env::var("VELA_SCRUB_ROUNDS")
            .ok()
            .and_then(|n| n.parse().ok())
            .unwrap_or(20_000);
        let mut quick = [0_usize; 2];
        for _ in 0..rounds {
            // A small set makes neighbours that complete a rule likely.
            let set: Vec<&str> = (0..=next(5)).map(|_| PIECES[next(PIECES.len())]).collect();
            let text: String = (0..=next(14)).map(|_| set[next(set.len())]).collect();
            check(&text);
            match suspect(&text) {
                Suspect::Nothing => quick[0] += 1,
                Suspect::Ipv4 => quick[1] += 1,
                Suspect::Anything => {}
            }
        }
        assert!(
            quick[0] > rounds / 50 && quick[1] > rounds / 1000,
            "{quick:?}"
        );
    }

    #[test]
    fn quick_scan_skips_ordinary_text_and_handles_addresses() {
        assert_eq!(suspect("handled /v1/cart in 1.5 ms"), Suspect::Nothing);
        let text = "handled /v1/cart for user 7 from 10.1.2.3 in 4 ms";
        assert_eq!(suspect(text), Suspect::Ipv4);
        assert_eq!(
            scrub_text(text),
            "handled /v1/cart for user 7 from [REDACTED] in 4 ms"
        );
    }
}
