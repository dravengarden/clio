//! Memory- and depth-bounded JSON deserializer into [`serde_json::Value`].
//!
//! Enforces a hard heap byte budget and nesting depth *during* deserialization
//! before allocating strings, arrays, or maps, preventing small JSON payloads
//! from expanding into an unbounded `Value` tree.

use crate::DecodeError;
use serde::de::{self, DeserializeSeed, MapAccess, SeqAccess, Visitor};
use serde_json::{Map, Number, Value};
use std::fmt;

/// Maximum JSON structural nesting depth accepted for OTLP/JSON payloads.
pub const MAX_JSON_DEPTH: usize = 128;

const BUDGET_EXCEEDED_MARKER: &str = "__clio_json_budget_exceeded__";

/// Parse a JSON document into a [`Value`] while enforcing `max_bytes` of
/// estimated heap footprint and `max_depth` of nesting before allocations occur.
pub fn parse_json_bounded(
    input: &str,
    max_bytes: usize,
    max_depth: usize,
) -> Result<Value, DecodeError> {
    let mut remaining = max_bytes;
    let mut de = serde_json::Deserializer::from_str(input);
    let seed = BoundedValueSeed {
        remaining: &mut remaining,
        depth: 0,
        max_depth,
    };
    let val = seed.deserialize(&mut de).map_err(|e| {
        let msg = e.to_string();
        if msg.contains(BUDGET_EXCEEDED_MARKER) {
            DecodeError::TooLarge
        } else {
            DecodeError::Json(msg)
        }
    })?;
    de.end().map_err(|e| DecodeError::Json(e.to_string()))?;
    Ok(val)
}

fn charge<E: de::Error>(remaining: &mut usize, bytes: usize) -> Result<(), E> {
    if bytes > *remaining {
        *remaining = 0;
        return Err(E::custom(BUDGET_EXCEEDED_MARKER));
    }
    *remaining -= bytes;
    Ok(())
}

struct BoundedKeySeed<'a> {
    remaining: &'a mut usize,
}

impl<'de> DeserializeSeed<'de> for BoundedKeySeed<'_> {
    type Value = String;

    fn deserialize<D>(self, deserializer: D) -> Result<Self::Value, D::Error>
    where
        D: de::Deserializer<'de>,
    {
        struct KeyVisitor<'a> {
            remaining: &'a mut usize,
        }

        impl Visitor<'_> for KeyVisitor<'_> {
            type Value = String;

            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("a JSON object key string")
            }

            fn visit_str<E: de::Error>(self, v: &str) -> Result<Self::Value, E> {
                charge(self.remaining, 24_usize.saturating_add(v.len()))?;
                Ok(v.to_owned())
            }

            fn visit_string<E: de::Error>(self, v: String) -> Result<Self::Value, E> {
                charge(self.remaining, 24_usize.saturating_add(v.len()))?;
                Ok(v)
            }
        }

        deserializer.deserialize_string(KeyVisitor {
            remaining: self.remaining,
        })
    }
}

struct BoundedValueSeed<'a> {
    remaining: &'a mut usize,
    depth: usize,
    max_depth: usize,
}

impl<'de> DeserializeSeed<'de> for BoundedValueSeed<'_> {
    type Value = Value;

    fn deserialize<D>(self, deserializer: D) -> Result<Self::Value, D::Error>
    where
        D: de::Deserializer<'de>,
    {
        deserializer.deserialize_any(BoundedValueVisitor {
            remaining: self.remaining,
            depth: self.depth,
            max_depth: self.max_depth,
        })
    }
}

struct BoundedValueVisitor<'a> {
    remaining: &'a mut usize,
    depth: usize,
    max_depth: usize,
}

impl<'de> Visitor<'de> for BoundedValueVisitor<'_> {
    type Value = Value;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("any valid JSON value")
    }

    fn visit_bool<E: de::Error>(self, v: bool) -> Result<Value, E> {
        charge(self.remaining, 16)?;
        Ok(Value::Bool(v))
    }

    fn visit_i64<E: de::Error>(self, v: i64) -> Result<Value, E> {
        charge(self.remaining, 16)?;
        Ok(Value::Number(Number::from(v)))
    }

    fn visit_u64<E: de::Error>(self, v: u64) -> Result<Value, E> {
        charge(self.remaining, 16)?;
        Ok(Value::Number(Number::from(v)))
    }

    fn visit_f64<E: de::Error>(self, v: f64) -> Result<Value, E> {
        charge(self.remaining, 16)?;
        Number::from_f64(v)
            .map(Value::Number)
            .ok_or_else(|| E::custom("non-finite JSON number"))
    }

    fn visit_str<E: de::Error>(self, v: &str) -> Result<Value, E> {
        charge(self.remaining, 24_usize.saturating_add(v.len()))?;
        Ok(Value::String(v.to_owned()))
    }

    fn visit_string<E: de::Error>(self, v: String) -> Result<Value, E> {
        charge(self.remaining, 24_usize.saturating_add(v.len()))?;
        Ok(Value::String(v))
    }

    fn visit_none<E: de::Error>(self) -> Result<Value, E> {
        charge(self.remaining, 16)?;
        Ok(Value::Null)
    }

    fn visit_unit<E: de::Error>(self) -> Result<Value, E> {
        charge(self.remaining, 16)?;
        Ok(Value::Null)
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Value, A::Error> {
        if self.depth >= self.max_depth {
            return Err(de::Error::custom("JSON nesting depth exceeded"));
        }
        let slot_size = std::mem::size_of::<Value>();
        charge(self.remaining, std::mem::size_of::<Vec<Value>>())?;
        let mut vec = Vec::new();
        let mut cap = 0_usize;
        while let Some(elem) = seq.next_element_seed(BoundedValueSeed {
            remaining: self.remaining,
            depth: self.depth + 1,
            max_depth: self.max_depth,
        })? {
            if vec.len() == cap {
                let next_cap = if cap == 0 { 4 } else { cap.saturating_mul(2) };
                let delta = next_cap.saturating_sub(cap);
                charge(self.remaining, delta.saturating_mul(slot_size))?;
                vec.reserve_exact(delta);
                cap = next_cap;
            }
            vec.push(elem);
        }
        Ok(Value::Array(vec))
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Value, A::Error> {
        if self.depth >= self.max_depth {
            return Err(de::Error::custom("JSON nesting depth exceeded"));
        }
        charge(self.remaining, 48)?;
        let entry_overhead = std::mem::size_of::<(String, Value)>().saturating_add(48);
        let mut obj = Map::new();
        while let Some(key) = map.next_key_seed(BoundedKeySeed {
            remaining: self.remaining,
        })? {
            charge(self.remaining, entry_overhead)?;
            let val = map.next_value_seed(BoundedValueSeed {
                remaining: self.remaining,
                depth: self.depth + 1,
                max_depth: self.max_depth,
            })?;
            if obj.insert(key, val).is_some() {
                return Err(de::Error::custom("duplicate JSON object key"));
            }
        }
        Ok(Value::Object(obj))
    }
}
