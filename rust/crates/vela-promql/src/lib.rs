//! Strict Pratt parser. Lower directly into the same topological IR used by JSON/TOML.
use vela_compute::metric::{
    AGG, BINARY, Checked, Error, MAX_DEPTH, MAX_NODES, Matcher, MetricPlanV1, Node, Result, error,
};
pub fn compile(text: &str) -> Result<Checked> {
    parse(text)?.check()
}
pub fn parse(text: &str) -> Result<MetricPlanV1> {
    if text.len() > 16_384 {
        return Err(error(
            "PROMQL_SIZE",
            [0, text.len()],
            "shorten expression to 16 KiB",
        ));
    }
    let mut p = Parser {
        text,
        pos: 0,
        nodes: vec![],
    };
    p.expr(1, 0)?;
    if !p.rest().is_empty() {
        return Err(p.bad());
    }
    Ok(MetricPlanV1::new(p.nodes))
}
struct Parser<'a> {
    text: &'a str,
    pos: usize,
    nodes: Vec<Node>,
}
impl Parser<'_> {
    fn rest(&mut self) -> &str {
        let tail = self.text[self.pos..].trim_start();
        self.pos = self.text.len() - tail.len();
        tail
    }
    fn bad(&self) -> Error {
        error(
            "PROMQL_SYNTAX",
            [self.pos, (self.pos + 1).min(self.text.len())],
            "check delimiters and supported PromQL syntax",
        )
    }
    fn take(&mut self, s: &str) -> bool {
        if self.rest().starts_with(s) {
            self.pos += s.len();
            true
        } else {
            false
        }
    }
    fn need(&mut self, s: &str) -> Result<()> {
        if self.take(s) {
            Ok(())
        } else {
            Err(self.bad())
        }
    }
    fn word(&mut self) -> String {
        let len = self
            .rest()
            .bytes()
            .enumerate()
            .take_while(|(i, b)| {
                b.is_ascii_alphabetic() || *b == b'_' || *b == b':' || *i > 0 && b.is_ascii_digit()
            })
            .count();
        let start = self.pos;
        self.pos += len;
        self.text[start..self.pos].into()
    }
    fn keyword(&mut self, options: &[&str]) -> Option<String> {
        let start = self.pos;
        let w = self.word();
        if options.contains(&w.as_str()) {
            Some(w)
        } else {
            self.pos = start;
            None
        }
    }
    fn string(&mut self) -> Result<String> {
        self.need("\"")?;
        let start = self.pos - 1;
        let mut escaped = false;
        for b in self.text[self.pos..].bytes() {
            self.pos += 1;
            if !escaped && b == b'"' {
                return serde_json::from_str(&self.text[start..self.pos]).map_err(|_| self.bad());
            }
            escaped = !escaped && b == b'\\';
        }
        Err(self.bad())
    }
    fn duration(&mut self) -> Result<u64> {
        self.rest();
        let mut total = 0u64;
        let mut last = u64::MAX;
        loop {
            let len = self.text[self.pos..]
                .bytes()
                .take_while(u8::is_ascii_digit)
                .count();
            if len == 0 {
                break;
            }
            let n = self.text[self.pos..self.pos + len]
                .parse::<u64>()
                .map_err(|_| self.bad())?;
            self.pos += len;
            let (u, k) = [
                ("ms", 1),
                ("s", 1000),
                ("m", 60000),
                ("h", 3_600_000),
                ("d", 86_400_000),
                ("w", 604_800_000),
                ("y", 31_536_000_000),
            ]
            .into_iter()
            .find(|(s, _)| self.text[self.pos..].starts_with(s))
            .ok_or_else(|| self.bad())?;
            if k >= last {
                return Err(self.bad());
            }
            last = k;
            self.pos += u.len();
            total = n
                .checked_mul(k)
                .and_then(|v| total.checked_add(v))
                .ok_or_else(|| self.bad())?;
        }
        if total == 0 {
            return Err(error(
                "PROMQL_DURATION",
                [self.pos, self.pos],
                "use a positive duration with a unit",
            ));
        }
        Ok(total)
    }
    fn list(&mut self) -> Result<Vec<String>> {
        self.need("(")?;
        let mut labels = vec![];
        while !self.take(")") {
            let w = self.word();
            if w.is_empty() {
                return Err(self.bad());
            }
            labels.push(w);
            if !self.take(",") {
                self.need(")")?;
                break;
            }
        }
        Ok(labels)
    }
    fn group(&mut self, n: &mut Node, words: &[&str]) -> Result<()> {
        if let Some(w) = self.keyword(words) {
            n.grouping = Some(w);
            n.labels = self.list()?;
        }
        Ok(())
    }
    fn push(&mut self, mut n: Node, start: usize) -> Result<usize> {
        let i = self.nodes.len();
        if i >= MAX_NODES {
            return Err(error(
                "METRIC_SIZE",
                [start, self.pos],
                "use at most 128 nodes",
            ));
        }
        n.span = [start, self.pos];
        self.nodes.push(n);
        Ok(i)
    }
    fn expr(&mut self, min: u8, depth: usize) -> Result<usize> {
        if depth >= MAX_DEPTH {
            return Err(error(
                "METRIC_DEPTH",
                [self.pos, self.pos],
                "reduce nesting",
            ));
        }
        self.rest();
        let start = self.pos;
        let mut lhs = self.atom(depth + 1)?;
        loop {
            let save = self.pos;
            let op = if let Some(w) = self.keyword(&["and", "or", "unless"]) {
                w
            } else if let Some(s) = BINARY[..12].iter().rev().find(|s| self.take(s)) {
                (*s).into()
            } else {
                break;
            };
            let prec = match op.as_str() {
                "or" => 1,
                "and" | "unless" => 2,
                "+" | "-" => 4,
                "*" | "/" | "%" => 5,
                "^" => 6,
                _ => 3,
            };
            if prec < min {
                self.pos = save;
                break;
            }
            let mut n = Node {
                op,
                boolean: self.keyword(&["bool"]).is_some(),
                ..Node::default()
            };
            self.group(&mut n, &["on", "ignoring"])?;
            n.side = self.keyword(&["group_left", "group_right"]);
            if n.side.is_some() && self.rest().starts_with('(') {
                n.include = self.list()?;
            }
            let rhs = self.expr(prec + u8::from(prec != 6), depth + 1)?;
            n.args = vec![lhs, rhs];
            lhs = self.push(n, start)?;
        }
        Ok(lhs)
    }
    fn atom(&mut self, d: usize) -> Result<usize> {
        self.rest();
        let start = self.pos;
        if self.take("-") {
            let a = self.push(
                Node {
                    op: "literal".into(),
                    number: Some(-1.),
                    ..Node::default()
                },
                start,
            )?;
            let b = self.expr(6, d)?;
            return self.push(
                Node {
                    op: "*".into(),
                    args: vec![a, b],
                    ..Node::default()
                },
                start,
            );
        }
        if self.take("+") {
            return self.expr(6, d);
        }
        let mut direct = false;
        let mut id = if self.take("(") {
            let i = self.expr(1, d)?;
            self.need(")")?;
            i
        } else if self
            .rest()
            .starts_with(|c: char| c.is_ascii_digit() || c == '.')
        {
            let mut prev = 0;
            for b in self.text[start..].bytes() {
                if !(b.is_ascii_digit()
                    || matches!(b, b'.' | b'e' | b'E')
                    || matches!(prev, b'e' | b'E') && matches!(b, b'+' | b'-'))
                {
                    break;
                }
                prev = b;
                self.pos += 1;
            }
            let x = self.text[start..self.pos].parse().map_err(|_| self.bad())?;
            self.push(
                Node {
                    op: "literal".into(),
                    number: Some(x),
                    ..Node::default()
                },
                start,
            )?
        } else {
            let mut n = Node {
                op: self.word(),
                ..Node::default()
            };
            let agg = AGG.contains(&n.op.as_str());
            if agg {
                self.group(&mut n, &["by", "without"])?;
            }
            if !n.op.is_empty() && self.take("(") {
                if matches!(n.op.as_str(), "literal" | "select" | "subquery") {
                    return Err(self.bad());
                }
                if !self.take(")") {
                    loop {
                        if !n.args.is_empty()
                            && matches!(n.op.as_str(), "label_join" | "label_replace")
                        {
                            n.strings.push(self.string()?);
                        } else {
                            n.args.push(self.expr(1, d)?);
                        }
                        if self.take(")") {
                            break;
                        }
                        self.need(",")?;
                    }
                }
                if agg && n.grouping.is_none() {
                    self.group(&mut n, &["by", "without"])?;
                }
            } else {
                if n.grouping.is_some() {
                    return Err(self.bad());
                }
                if !n.op.is_empty() {
                    n.matchers.push(Matcher {
                        key: "__name__".into(),
                        op: "=".into(),
                        value: n.op,
                    });
                }
                n.op = "select".into();
                direct = true;
                if self.take("{") {
                    while !self.take("}") {
                        let quoted = self.rest().starts_with('"');
                        let key = if quoted { self.string()? } else { self.word() };
                        if quoted
                            && n.matchers.is_empty()
                            && !key.is_empty()
                            && self.rest().starts_with([',', '}'])
                        {
                            n.matchers.push(Matcher {
                                key: "__name__".into(),
                                op: "=".into(),
                                value: key,
                            });
                            if self.take(",") {
                                continue;
                            }
                            self.need("}")?;
                            break;
                        }
                        let op = ["=~", "!~", "!=", "="]
                            .into_iter()
                            .find(|s| self.take(s))
                            .ok_or_else(|| self.bad())?;
                        let value = self.string()?;
                        n.matchers.push(Matcher {
                            key,
                            op: op.into(),
                            value,
                        });
                        if !self.take(",") {
                            self.need("}")?;
                            break;
                        }
                    }
                } else if n.matchers.is_empty() {
                    return Err(self.bad());
                }
            }
            self.push(n, start)?
        };
        while self.take("[") {
            let window_ms = self.duration()?;
            if self.take(":") {
                let resolution_ms = self.duration()?;
                id = self.push(
                    Node {
                        op: "subquery".into(),
                        args: vec![id],
                        window_ms,
                        resolution_ms,
                        ..Node::default()
                    },
                    start,
                )?;
            } else if direct {
                self.nodes[id].window_ms = window_ms;
            } else {
                return Err(self.bad());
            }
            self.need("]")?;
            direct = false;
        }
        if self.keyword(&["offset"]).is_some() {
            if !matches!(self.nodes[id].op.as_str(), "select" | "subquery")
                || self.nodes[id].offset_ms > 0
            {
                return Err(self.bad());
            }
            let ms = self.duration()?;
            self.nodes[id].offset_ms = ms;
        }
        self.nodes[id].span[1] = self.pos;
        Ok(id)
    }
}
