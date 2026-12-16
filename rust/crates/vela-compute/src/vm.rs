#![allow(clippy::many_single_char_names)] // Scalar operands and register indices.
use crate::{MAX_TEXT, RowSlots, Type};
use serde::Serialize;
use serde_json::Value;
use std::sync::Arc;

pub type SlotId = u16;
#[derive(Debug, Clone, PartialEq, PartialOrd, serde::Deserialize, Serialize)]
#[serde(untagged)]
pub enum Scalar {
    Bool(bool),
    Int(i64),
    Double(f64),
    String(Arc<str>),
    Bytes(Arc<str>),
    Timestamp(#[serde(serialize_with = "serialize_time")] i128),
    Duration(#[serde(serialize_with = "serialize_time")] i128),
    Missing,
    Invalid,
    Excluded,
    Error,
}
// Nanoseconds across the full timestamp domain exceed JSON's portable
// integer range. Use decimal strings consistently for time results.
fn serialize_time<T: serde::Serializer>(n: &i128, s: T) -> Result<T::Ok, T::Error> {
    s.collect_str(n)
}
impl Scalar {
    #[must_use]
    pub fn text(s: &str) -> Self {
        if s.len() > MAX_TEXT {
            Self::Invalid
        } else {
            Self::String(s.into())
        }
    }
    #[must_use]
    pub fn from_json(v: &Value) -> Self {
        match v {
            Value::Bool(x) => Self::Bool(*x),
            Value::String(s) => Self::text(s),
            Value::Number(n) if n.is_f64() => Self::Double(n.as_f64().unwrap()),
            Value::Number(n) => n.as_i64().map_or(Self::Invalid, Self::Int),
            _ => Self::Invalid,
        }
    }
    #[must_use]
    pub fn typed(self, ty: Type) -> Self {
        match (ty, self) {
            (Type::Bytes, Self::String(s)) => Self::Bytes(s),
            (Type::Duration, Self::Int(n)) => Self::Duration(i128::from(n)),
            (Type::Timestamp, Self::Int(n)) => Self::Timestamp(i128::from(n)),
            (_, s) if s.ty() == Some(ty) => s,
            _ => Self::Invalid,
        }
    }
    #[must_use]
    pub fn ty(&self) -> Option<Type> {
        Some(match self {
            Self::Bool(_) => Type::Bool,
            Self::Int(_) => Type::Int,
            Self::Double(_) => Type::Double,
            Self::String(_) => Type::String,
            Self::Bytes(_) => Type::Bytes,
            Self::Timestamp(_) => Type::Timestamp,
            Self::Duration(_) => Type::Duration,
            _ => return None,
        })
    }
}

#[derive(Debug, Clone, Copy, Serialize, PartialEq, Eq)]
pub enum Code {
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
    Add,
    Sub,
    Mul,
    Div,
    Mod,
    And,
    Or,
    Not,
    Neg,
    Double,
    Size,
    Starts,
    Ends,
    Contains,
    Bytes,
}
use Code as C;
use Scalar as S;
fn compare(c: C, a: &S, b: &S) -> S {
    S::Bool(match c {
        C::Eq => a == b,
        C::Ne => a != b,
        C::Lt => a < b,
        C::Le => a <= b,
        C::Gt => a > b,
        C::Ge => a >= b,
        _ => return S::Error,
    })
}
fn time(n: i128, stamp: bool) -> S {
    if stamp && (-62_135_596_800_000_000_000..253_402_300_800_000_000_000).contains(&n) {
        S::Timestamp(n)
    } else if !stamp && n.abs() <= 315_576_000_000_999_999_999 {
        S::Duration(n)
    } else {
        S::Error
    }
}
fn apply(c: C, a: &S, b: &S) -> S {
    match (c, a, b) {
        (C::And, S::Bool(false), _) | (C::And, _, S::Bool(false)) => S::Bool(false),
        (C::Or, S::Bool(true), _) | (C::Or, _, S::Bool(true)) => S::Bool(true),
        (_, S::Excluded, _) | (_, _, S::Excluded) => S::Excluded,
        _ if a.ty().is_none() || b.ty().is_none() => S::Error,
        (C::And | C::Or, _, _) | (C::Double, S::Double(_), _) => a.clone(),
        (C::Not, S::Bool(x), _) => S::Bool(!x),
        (C::Neg, S::Int(x), _) => x.checked_neg().map_or(S::Error, S::Int),
        (C::Neg, S::Double(x), _) => S::Double(-x),
        (C::Double, S::Int(x), _) => S::Double(*x as f64),
        (C::Size, S::String(s), _) => S::Int(i64::try_from(s.chars().count()).unwrap()),
        (C::Size, S::Bytes(s), _) => S::Int(i64::try_from(s.len()).unwrap()),
        (C::Bytes, S::String(s), _) => S::Bytes(s.clone()),
        (C::Starts, S::String(s), S::String(t)) => S::Bool(s.starts_with(&**t)),
        (C::Ends, S::String(s), S::String(t)) => S::Bool(s.ends_with(&**t)),
        (C::Contains, S::String(s), S::String(t)) => S::Bool(s.contains(&**t)),
        (C::Eq | C::Ne | C::Lt | C::Le | C::Gt | C::Ge, _, _) => compare(c, a, b),
        (C::Add, S::Timestamp(x), S::Duration(y)) | (C::Add, S::Duration(y), S::Timestamp(x)) => {
            time(x + y, true)
        }
        (C::Sub, S::Timestamp(x), S::Duration(y)) => time(x - y, true),
        (C::Sub, S::Timestamp(x), S::Timestamp(y)) | (C::Sub, S::Duration(x), S::Duration(y)) => {
            time(x - y, false)
        }
        (C::Add, S::Duration(x), S::Duration(y)) => time(x + y, false),
        (_, S::Int(x), S::Int(y)) => match c {
            C::Add => x.checked_add(*y),
            C::Sub => x.checked_sub(*y),
            C::Mul => x.checked_mul(*y),
            C::Div => x.checked_div(*y),
            C::Mod if *y == -1 => Some(0),
            C::Mod => x.checked_rem(*y),
            _ => None,
        }
        .map_or(S::Error, S::Int),
        (_, S::Double(x), S::Double(y)) => S::Double(match c {
            C::Add => x + y,
            C::Sub => x - y,
            C::Mul => x * y,
            C::Div => x / y,
            _ => return S::Error,
        }),
        _ => S::Error,
    }
}
#[derive(Debug, Serialize)]
pub enum Instruction {
    Load(SlotId),
    Present(SlotId),
    Const(S),
    Apply(C, u16, u16),
    Choose(u16, u16, u16),
}
#[derive(Debug, Serialize)]
pub struct Test(pub SlotId, pub C, pub S);
#[derive(Debug, Serialize)]
pub struct Program {
    pub ty: Type,
    pub code: Vec<Instruction>,
    pub tests: Vec<Test>,
    pub dependencies: u64,
}
#[derive(Default)]
pub struct Registers(Vec<S>);
impl Program {
    #[must_use]
    pub fn lower(ty: Type, code: Vec<Instruction>) -> Self {
        use Instruction::{Apply, Const, Load};
        fn specialize(i: usize, code: &[Instruction], tests: &mut Vec<Test>) -> bool {
            match code[i] {
                Apply(C::And, a, b) => {
                    specialize(a as usize, code, tests) && specialize(b as usize, code, tests)
                }
                Apply(c @ (C::Eq | C::Ne | C::Lt | C::Le | C::Gt | C::Ge), a, b) => {
                    if let (Load(slot), Const(v)) = (&code[a as usize], &code[b as usize]) {
                        tests.push(Test(*slot, c, v.clone()));
                        true
                    } else {
                        false
                    }
                }
                _ => false,
            }
        }
        let mut tests = vec![];
        if !specialize(code.len() - 1, &code, &mut tests) {
            tests.clear();
        }
        let dependencies = code.iter().fold(0, |mask, ins| match ins {
            Instruction::Load(i) | Instruction::Present(i) => {
                mask | 1_u64.checked_shl(u32::from(*i)).unwrap_or(0)
            }
            _ => mask,
        });
        Self {
            ty,
            code,
            tests,
            dependencies,
        }
    }
    pub fn eval(&self, row: &RowSlots, regs: &mut Registers) -> S {
        self.eval_bound(row, regs, 0)
    }
    pub(crate) fn eval_bound(&self, row: &RowSlots, regs: &mut Registers, missing: u64) -> S {
        if !self.tests.is_empty() {
            let mut value = S::Bool(true);
            for Test(id, c, b) in &self.tests {
                let a = &row.0[*id as usize];
                if a.ty().is_none() {
                    value = apply(C::And, &value, &apply(*c, a, b));
                } else if compare(*c, a, b) == S::Bool(false) {
                    return S::Bool(false);
                }
            }
            return value;
        }
        regs.0.clear();
        for op in &self.code {
            let r = |i: u16| &regs.0[i as usize];
            let v = match *op {
                Instruction::Load(id) => row.0[id as usize].clone(),
                Instruction::Present(id) => {
                    S::Bool(missing & (1_u64 << id) == 0 && row.0[id as usize] != S::Missing)
                }
                Instruction::Const(ref v) => v.clone(),
                Instruction::Apply(c, a, b) => apply(c, r(a), r(b)),
                Instruction::Choose(p, a, b) => match r(p) {
                    S::Bool(true) => r(a),
                    S::Bool(false) => r(b),
                    v => v,
                }
                .clone(),
            };
            regs.0.push(v);
        }
        regs.0.pop().unwrap()
    }
}
