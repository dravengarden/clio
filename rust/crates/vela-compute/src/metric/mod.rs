//! `MetricPlanV1` is in topological order. The last node is the result.
//! Time inputs are epoch milliseconds. Sample selection retains nanosecond precision.
use regex::{Regex, RegexBuilder};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use vela_core::raw::{Kind, Series, Temporality};
mod cost;
pub use cost::*;
mod data;
pub use data::*;
mod eval;
pub use eval::*;
mod histogram;
pub type LabelSet = BTreeMap<String, String>;
pub const AGG: &[&str] = &[
    "sum", "avg", "min", "max", "group", "count", "topk", "bottomk", "stddev", "stdvar", "quantile",
];
pub const BINARY: &[&str] = &[
    "+", "-", "*", "/", "%", "^", "==", "!=", ">", "<", ">=", "<=", "and", "or", "unless",
];
pub const COUNTER: &[&str] = &["rate", "irate", "increase", "resets"];
pub const GAUGE: &[&str] = &["delta", "idelta", "deriv", "predict_linear"];
pub const ROLLUP: &[&str] = &[
    "changes",
    "sum_over_time",
    "avg_over_time",
    "min_over_time",
    "max_over_time",
    "last_over_time",
    "count_over_time",
    "present_over_time",
    "stddev_over_time",
    "stdvar_over_time",
    "quantile_over_time",
    "absent_over_time",
];
pub const FUNCTIONS: &[&str] = &[
    "absent",
    "abs",
    "ceil",
    "floor",
    "round",
    "time",
    "timestamp",
    "vector",
    "scalar",
    "clamp",
    "clamp_min",
    "clamp_max",
    "label_replace",
    "label_join",
    "histogram_count",
    "histogram_sum",
    "histogram_fraction",
    "histogram_quantile",
];
pub const MAX_DEPTH: usize = 32;
pub const MAX_NODES: usize = 128;
pub const MAX_MS: u64 = u64::MAX / 1_000_000;
pub const MAX_WINDOW: u64 = 366 * 86_400_000;

#[derive(Debug, Serialize)]
pub struct Error {
    pub code: &'static str,
    pub span: [usize; 2],
    pub suggestion: &'static str,
    pub estimate: Option<u64>,
    pub limit: Option<u64>,
}
pub type Result<T> = std::result::Result<T, Error>;
#[must_use]
pub fn error(code: &'static str, span: [usize; 2], suggestion: &'static str) -> Error {
    Error {
        code,
        span,
        suggestion,
        estimate: None,
        limit: None,
    }
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Matcher {
    pub key: String,
    pub op: String,
    pub value: String,
}
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Node {
    pub op: String,
    pub args: Vec<usize>,
    pub number: Option<f64>,
    pub matchers: Vec<Matcher>,
    pub strings: Vec<String>,
    pub grouping: Option<String>,
    pub labels: Vec<String>,
    pub side: Option<String>,
    pub include: Vec<String>,
    pub boolean: bool,
    pub window_ms: u64,
    pub resolution_ms: u64,
    pub offset_ms: u64,
    pub kind: Option<Kind>,
    pub unit: Option<String>,
    #[serde(skip)]
    pub span: [usize; 2],
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MetricPlanV1 {
    pub version: u8,
    pub nodes: Vec<Node>,
    #[serde(default = "lookback")]
    pub lookback_ms: u64,
    #[serde(default)]
    pub limits: MetricLimits,
}
fn lookback() -> u64 {
    300_000
}
impl MetricPlanV1 {
    #[must_use]
    pub fn new(nodes: Vec<Node>) -> Self {
        Self {
            version: 1,
            nodes,
            lookback_ms: lookback(),
            limits: MetricLimits::default(),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub enum Shape {
    Scalar,
    InstantVector,
    RangeVector,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub enum Element {
    Unknown,
    Number,
    Gauge,
    Counter,
    Delta,
    Histogram(Temporality),
}
#[derive(Debug, Clone, Serialize)]
pub struct MetricType {
    pub shape: Shape,
    pub element: Element,
    pub unit: Option<String>,
}
fn element(k: Kind) -> Element {
    match k {
        Kind::Gauge
        | Kind::Sum {
            temporality: Temporality::Cumulative,
            monotonic: false,
        } => Element::Gauge,
        Kind::Sum {
            temporality: Temporality::Cumulative,
            ..
        } => Element::Counter,
        Kind::Sum { .. } => Element::Delta,
        Kind::Explicit(t) | Kind::Exponential(t) => Element::Histogram(t),
    }
}
pub struct Checked {
    pub plan: MetricPlanV1,
    pub types: Vec<MetricType>,
    patterns: BTreeMap<(usize, usize), Regex>,
}
fn label(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= 255
        && s.bytes()
            .enumerate()
            .all(|(i, b)| b.is_ascii_alphabetic() || b == b'_' || i > 0 && b.is_ascii_digit())
}
fn pattern(s: &str, span: [usize; 2]) -> Result<Regex> {
    RegexBuilder::new(&format!("\\A(?:{s})\\z"))
        .size_limit(65536)
        .dfa_size_limit(65536)
        .nest_limit(24)
        .build()
        .map_err(|_| {
            error(
                "METRIC_REGEX",
                span,
                "simplify the anchored regular expression",
            )
        })
}
impl MetricPlanV1 {
    pub fn check(self) -> Result<Checked> {
        if self.version != 1
            || self.nodes.is_empty()
            || self.nodes.len() > MAX_NODES
            || !(1..=MAX_WINDOW).contains(&self.lookback_ms)
            || serde_json::to_vec(&self).map_or(true, |v| v.len() > crate::MAX_PLAN)
        {
            return Err(error(
                "METRIC_PLAN",
                [0, 0],
                "use version 1, bounded lookback and 1..128 nodes within 64 KiB",
            ));
        }
        let mut depths = vec![];
        let mut patterns = BTreeMap::new();
        let mut used = BTreeSet::new();
        for (i, n) in self.nodes.iter().enumerate() {
            let op = n.op.as_str();
            let bad = || {
                error(
                    "METRIC_SYNTAX",
                    n.span,
                    "check operator arguments, label names and modifiers",
                )
            };
            if n.args.iter().any(|a| *a >= i) {
                return Err(error("METRIC_DAG", n.span, "reference earlier nodes only"));
            }
            used.extend(n.args.iter().copied());
            let depth = 1 + n.args.iter().map(|a| depths[*a]).max().unwrap_or(0);
            if depth > MAX_DEPTH {
                return Err(error("METRIC_DEPTH", n.span, "reduce nesting"));
            }
            depths.push(depth);
            let binary = BINARY.contains(&op);
            let agg = AGG.contains(&op);
            let selector = op == "select";
            let sub = op == "subquery";
            let strings = n.strings.len();
            if !(selector
                || sub
                || binary
                || agg
                || op == "literal"
                || FUNCTIONS.contains(&op)
                || COUNTER.contains(&op)
                || GAUGE.contains(&op)
                || ROLLUP.contains(&op))
            {
                return Err(error(
                    "METRIC_UNSUPPORTED",
                    n.span,
                    "choose a published metric operator",
                ));
            }
            let arity = match op {
                "literal" | "select" | "time" => 0,
                "round" if n.args.len() == 1 => 1,
                "clamp" | "histogram_fraction" => 3,
                "round" | "clamp_min" | "clamp_max" | "predict_linear" | "topk" | "bottomk"
                | "quantile" | "quantile_over_time" | "histogram_quantile" => 2,
                _ if binary => 2,
                _ => 1,
            };
            if n.args.len() != arity
                || n.number.is_some() != (op == "literal")
                || n.number.is_some_and(|x| !x.is_finite())
                || !selector && (!n.matchers.is_empty() || n.kind.is_some() || n.unit.is_some())
                || sub != (n.resolution_ms > 0)
                || sub && n.window_ms == 0
                || !(selector || sub) && (n.window_ms > 0 || n.offset_ms > 0)
                || [n.window_ms, n.resolution_ms, n.offset_ms]
                    .into_iter()
                    .any(|d| d > MAX_WINDOW)
                || n.boolean && !matches!(op, "==" | "!=" | ">" | "<" | ">=" | "<=")
                || n.grouping.as_deref().is_some_and(|g| {
                    !(agg && matches!(g, "by" | "without")
                        || binary && matches!(g, "on" | "ignoring"))
                })
                || n.grouping.is_none() && !n.labels.is_empty()
                || n.side.as_deref().is_some_and(|s| {
                    !binary
                        || matches!(op, "and" | "or" | "unless")
                        || !matches!(s, "group_left" | "group_right")
                })
                || n.side.is_none() && !n.include.is_empty()
                || n.grouping.as_deref() == Some("on")
                    && n.labels.iter().any(|k| n.include.contains(k))
                || [&n.labels, &n.include].iter().any(|v| {
                    v.iter().any(|s| !label(s))
                        || v.iter().collect::<BTreeSet<_>>().len() != v.len()
                })
                || n.strings.iter().any(|s| s.len() > 1024)
            {
                return Err(bad());
            }
            match op {
                "label_replace" if strings == 4 && label(&n.strings[0]) && label(&n.strings[2]) => {
                    patterns.insert((i, 0), pattern(&n.strings[3], n.span)?);
                }
                "label_join"
                    if strings >= 3
                        && label(&n.strings[0])
                        && n.strings[2..].iter().all(|s| label(s)) => {}
                "label_replace" | "label_join" => return Err(bad()),
                _ if strings > 0 => return Err(bad()),
                _ => {}
            }
            if selector {
                let mut bounded = false;
                for (j, m) in n.matchers.iter().enumerate() {
                    if m.key.len() > 255 || !m.key.split('.').all(label) || m.value.len() > 1024 {
                        return Err(bad());
                    }
                    bounded |= match m.op.as_str() {
                        "=" => !m.value.is_empty(),
                        "!=" => m.value.is_empty(),
                        "=~" | "!~" => {
                            let re = pattern(&m.value, n.span)?;
                            let empty = re.is_match("");
                            patterns.insert((i, j), re);
                            empty == (m.op == "!~")
                        }
                        _ => return Err(bad()),
                    };
                }
                if !bounded {
                    return Err(error(
                        "METRIC_UNBOUNDED",
                        n.span,
                        "require a metric name or matcher excluding the empty string",
                    ));
                }
            }
        }
        if used.len() + 1 != self.nodes.len() {
            return Err(error("METRIC_DAG", [0, 0], "remove unreachable nodes"));
        }
        let mut c = Checked {
            plan: self,
            types: vec![],
            patterns,
        };
        c.types = c.infer(&BTreeMap::new())?;
        Ok(c)
    }
}

impl Checked {
    #[must_use]
    pub fn matches(&self, i: usize, l: &LabelSet) -> bool {
        self.plan.nodes[i]
            .matchers
            .iter()
            .enumerate()
            .all(|(j, m)| self.accepts((i, j), l.get(&m.key).map_or("", String::as_str)))
    }
    /// Whether one matcher of a selector accepts a label value.
    fn accepts(&self, (i, j): (usize, usize), v: &str) -> bool {
        let m = &self.plan.nodes[i].matchers[j];
        match m.op.as_str() {
            "=" => v == m.value,
            "!=" => v != m.value,
            _ => self.patterns[&(i, j)].is_match(v) == (m.op == "=~"),
        }
    }
    fn infer(&self, catalog: &BTreeMap<usize, (Kind, String)>) -> Result<Vec<MetricType>> {
        use Element::{Histogram, Number, Unknown};
        use Shape::{InstantVector as I, RangeVector as R, Scalar};
        let mut types: Vec<MetricType> = vec![];
        for (i, n) in self.plan.nodes.iter().enumerate() {
            let op = n.op.as_str();
            let bad = || {
                error(
                    "METRIC_TYPE",
                    n.span,
                    "check scalar/vector arguments, counter kind, unit and temporality",
                )
            };
            let args: Vec<_> = n.args.iter().map(|a| &types[*a]).collect();
            let shapes: Vec<_> = args.iter().map(|a| a.shape).collect();
            let mut t = MetricType {
                shape: I,
                element: Number,
                unit: None,
            };
            if op == "select" {
                if n.window_ms > 0 {
                    t.shape = R;
                }
                t.element = n.kind.map_or(Unknown, element);
                t.unit.clone_from(&n.unit);
                if let Some((k, u)) = catalog.get(&i) {
                    if n.kind.is_some_and(|x| x != *k) || n.unit.as_ref().is_some_and(|x| x != u) {
                        return Err(bad());
                    }
                    t.element = element(*k);
                    t.unit = Some(u.clone());
                }
            } else if matches!(op, "literal" | "time") {
                t.shape = Scalar;
            } else if op == "subquery" {
                if shapes != [I] {
                    return Err(bad());
                }
                t = args[0].clone();
                t.shape = R;
            } else if BINARY.contains(&op) {
                let (a, b) = (args[0], args[1]);
                let set = matches!(op, "and" | "or" | "unless");
                if shapes.contains(&R)
                    || shapes.contains(&Scalar) && (set || n.grouping.is_some() || n.side.is_some())
                    || !set && args.iter().any(|a| matches!(a.element, Histogram(_)))
                {
                    return Err(bad());
                }
                if shapes == [Scalar, Scalar] {
                    t.shape = Scalar;
                    if BINARY[6..12].contains(&op) && !n.boolean {
                        return Err(bad());
                    }
                }
                if shapes == [I, I]
                    && !set
                    && !matches!(op, "*" | "/" | "^")
                    && (a.unit.is_some() && b.unit.is_some() && a.unit != b.unit
                        || matches!(
                            (a.element, b.element),
                            (Element::Counter, Element::Delta) | (Element::Delta, Element::Counter)
                        ))
                {
                    return Err(bad());
                }
                if set {
                    t = a.clone();
                } else if !n.boolean {
                    t.unit = match op {
                        "/" if b.unit.is_some() => None,
                        "*" if b.unit.is_some() && a.unit.is_some() => None,
                        _ => a.unit.clone().or_else(|| b.unit.clone()),
                    }
                }
            } else {
                let range = COUNTER.contains(&op) || GAUGE.contains(&op) || ROLLUP.contains(&op);
                let v = if matches!(
                    op,
                    "topk"
                        | "bottomk"
                        | "quantile"
                        | "quantile_over_time"
                        | "histogram_quantile"
                        | "histogram_fraction"
                ) {
                    args.len() - 1
                } else {
                    0
                };
                let a = args[v];
                for (j, s) in shapes.iter().enumerate() {
                    if *s
                        != if j != v || op == "vector" {
                            Scalar
                        } else if range {
                            R
                        } else {
                            I
                        }
                    {
                        return Err(bad());
                    }
                }
                if op == "scalar" {
                    t.shape = Scalar;
                }
                if COUNTER.contains(&op)
                    && !matches!(
                        a.element,
                        Unknown | Element::Counter | Histogram(Temporality::Cumulative)
                    )
                    || GAUGE.contains(&op)
                        && !matches!(a.element, Unknown | Element::Gauge | Number)
                    || matches!(
                        op,
                        "histogram_count" | "histogram_sum" | "histogram_fraction"
                    ) && !matches!(a.element, Unknown | Histogram(_))
                    || matches!(a.element, Histogram(_))
                        && !matches!(
                            op,
                            "sum"
                                | "avg"
                                | "count"
                                | "group"
                                | "rate"
                                | "irate"
                                | "resets"
                                | "increase"
                                | "histogram_sum"
                                | "histogram_count"
                                | "histogram_fraction"
                                | "histogram_quantile"
                                | "absent"
                                | "absent_over_time"
                                | "present_over_time"
                                | "count_over_time"
                                | "last_over_time"
                                | "timestamp"
                                | "label_join"
                                | "label_replace"
                        )
                {
                    return Err(bad());
                }
                if matches!(
                    op,
                    "label_join" | "label_replace" | "last_over_time" | "topk" | "bottomk"
                ) {
                    t.element = a.element;
                }
                if a.element == Unknown
                    && matches!(op, "sum" | "avg" | "increase" | "rate" | "irate")
                {
                    t.element = Unknown;
                }
                if matches!(a.element, Histogram(_))
                    && matches!(op, "sum" | "avg" | "increase" | "rate" | "irate")
                {
                    t.element = Histogram(Temporality::Delta);
                }
                if !matches!(
                    op,
                    "count"
                        | "group"
                        | "timestamp"
                        | "absent"
                        | "absent_over_time"
                        | "present_over_time"
                        | "count_over_time"
                        | "resets"
                        | "changes"
                        | "histogram_count"
                        | "histogram_fraction"
                ) {
                    t.unit.clone_from(&a.unit);
                    if matches!(op, "rate" | "irate" | "deriv") {
                        t.unit = t.unit.map(|u| format!("{u}/s"));
                    }
                }
            }
            types.push(t);
        }
        Ok(types)
    }
}

#[cfg(test)]
mod tests {
    use super::{Bounds, Dataset, Grid, MetricPlanV1};
    use crate::{EXHAUSTED, Limits, Pacer};
    use serde_json::json;
    use vela_core::Coverage;
    fn plan(nodes: &serde_json::Value) -> MetricPlanV1 {
        serde_json::from_value(json!({"version":1,"nodes":nodes})).unwrap()
    }
    #[test]
    fn dag_and_metadata() {
        let select = json!({"op":"select","kind":"Gauge","unit":"s","matchers":[{"key":"__name__","op":"=","value":"x"}]});
        let mut other = select.clone();
        other["unit"] = json!("B");
        let mut range = select.clone();
        range["window_ms"] = json!(1000);
        for nodes in [
            json!([{"op":"abs","args":[0]}]),
            json!([select,other,{"op":"+","args":[0,1]}]),
            json!([range,{"op":"rate","args":[0]}]),
            json!([select, other]),
        ] {
            assert!(plan(&nodes).check().is_err());
        }
        let schema: serde_json::Value =
            serde_json::from_str(include_str!("../../../../../contracts/metric-plan-v1.json"))
                .unwrap();
        serde_json::from_value::<MetricPlanV1>(schema["examples"][0].clone())
            .unwrap()
            .check()
            .unwrap();
    }
    #[test]
    fn inclusive_nested_cost_and_wall() {
        let mut p = plan(
            &json!([{"op":"time"},{"op":"vector","args":[0]},{"op":"subquery","args":[1],"window_ms":5000,"resolution_ms":1000},{"op":"count_over_time","args":[2]}]),
        );
        let grid = Grid {
            from_ms: 5000,
            to_ms: 7001,
            step_ms: 1000,
        };
        let cost = p
            .clone()
            .check()
            .unwrap()
            .admit(grid, Bounds::default(), 1 << 20)
            .unwrap();
        assert_eq!(cost.steps, 3);
        assert_eq!(cost.nodes, [15, 15, 3, 3]);
        p.limits.max_evaluation_steps = 35;
        let e = p
            .clone()
            .check()
            .unwrap()
            .admit(grid, Bounds::default(), 1 << 20)
            .unwrap_err();
        assert_eq!(
            (e.code, e.estimate, e.limit),
            ("max_evaluation_steps", Some(36), Some(35))
        );
        p.limits.max_evaluation_steps = 36;
        let pace = Pacer::new(
            Limits {
                max_wall_ms: Some(0),
                ..Limits::default()
            }
            .resolve()
            .unwrap(),
            false,
        );
        let out = p
            .check()
            .unwrap()
            .run(grid, &Dataset::default(), &pace)
            .unwrap();
        assert_eq!(out.coverage, Coverage::Partial);
        assert!(out.reasons.contains(EXHAUSTED));
    }
}
