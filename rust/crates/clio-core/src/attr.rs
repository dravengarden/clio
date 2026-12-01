//! Typed attributes, resources, and events for the logging API.
//!
//! Attribute values are a closed set (string, integer, float, bool, bytes,
//! arrays of these) so a log call cannot carry an arbitrary object. Typed
//! events declare their name, severity, and attributes once, as a type.

use crate::{Definition, Severity};
use serde::ser::{SerializeMap, SerializeSeq};
use serde::{Serialize, Serializer};
use serde_json::{Map, Value as Json};
use std::borrow::Cow;

/// Deepest array nesting accepted in an attribute value (the same limit in
/// every SDK).
pub const MAX_ATTR_DEPTH: usize = 8;

/// An attribute value. Integers are signed 64-bit; wider unsigned values have
/// no implicit conversion, so out-of-range values cannot be clamped silently.
#[derive(Debug, Clone, PartialEq)]
pub enum AttrValue {
    Str(Cow<'static, str>),
    Int(i64),
    Float(f64),
    Bool(bool),
    Bytes(Vec<u8>),
    Array(Vec<AttrValue>),
}

impl From<&'static str> for AttrValue {
    fn from(v: &'static str) -> Self {
        Self::Str(Cow::Borrowed(v))
    }
}
impl From<String> for AttrValue {
    fn from(v: String) -> Self {
        Self::Str(Cow::Owned(v))
    }
}
impl From<i64> for AttrValue {
    fn from(v: i64) -> Self {
        Self::Int(v)
    }
}
impl From<i32> for AttrValue {
    fn from(v: i32) -> Self {
        Self::Int(i64::from(v))
    }
}
impl From<u32> for AttrValue {
    fn from(v: u32) -> Self {
        Self::Int(i64::from(v))
    }
}
impl From<u16> for AttrValue {
    fn from(v: u16) -> Self {
        Self::Int(i64::from(v))
    }
}
impl From<f64> for AttrValue {
    fn from(v: f64) -> Self {
        Self::Float(v)
    }
}
impl From<f32> for AttrValue {
    fn from(v: f32) -> Self {
        Self::Float(f64::from(v))
    }
}
impl From<bool> for AttrValue {
    fn from(v: bool) -> Self {
        Self::Bool(v)
    }
}
impl<T: Into<AttrValue>> From<Vec<T>> for AttrValue {
    fn from(v: Vec<T>) -> Self {
        Self::Array(v.into_iter().map(Into::into).collect())
    }
}

impl AttrValue {
    /// Whether array nesting stays within [`MAX_ATTR_DEPTH`].
    #[must_use]
    pub fn depth_ok(&self) -> bool {
        fn depth(v: &AttrValue, d: usize) -> bool {
            match v {
                AttrValue::Array(items) => {
                    d < MAX_ATTR_DEPTH && items.iter().all(|i| depth(i, d + 1))
                }
                _ => true,
            }
        }
        depth(self, 0)
    }
}

const B64: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";

fn base64(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len().div_ceil(3) * 4);
    for chunk in bytes.chunks(3) {
        let b = [
            chunk[0],
            chunk.get(1).copied().unwrap_or(0),
            chunk.get(2).copied().unwrap_or(0),
        ];
        let n = (u32::from(b[0]) << 16) | (u32::from(b[1]) << 8) | u32::from(b[2]);
        for i in 0..4 {
            if i <= chunk.len() {
                out.push(B64[((n >> (18 - 6 * i)) & 63) as usize] as char);
            } else {
                out.push('=');
            }
        }
    }
    out
}

/// Serialized per data model §3: natural JSON, with `{"@t":"f64"}` for
/// non-finite floats and `{"@t":"bytes"}` (base64) for bytes.
impl Serialize for AttrValue {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        match self {
            Self::Str(v) => s.serialize_str(v),
            Self::Int(v) => s.serialize_i64(*v),
            Self::Float(v) if v.is_finite() => s.serialize_f64(*v),
            Self::Float(v) => {
                let text = if v.is_nan() {
                    "NaN"
                } else if *v > 0.0 {
                    "Infinity"
                } else {
                    "-Infinity"
                };
                let mut m = s.serialize_map(Some(2))?;
                m.serialize_entry("@t", "f64")?;
                m.serialize_entry("v", text)?;
                m.end()
            }
            Self::Bool(v) => s.serialize_bool(*v),
            Self::Bytes(v) => {
                let mut m = s.serialize_map(Some(2))?;
                m.serialize_entry("@t", "bytes")?;
                m.serialize_entry("v", &base64(v))?;
                m.end()
            }
            Self::Array(items) => {
                let mut seq = s.serialize_seq(Some(items.len()))?;
                for item in items {
                    seq.serialize_element(item)?;
                }
                seq.end()
            }
        }
    }
}

/// One attribute: a key and a typed value. Later attributes with the same
/// key replace earlier ones.
#[derive(Debug, Clone, PartialEq)]
pub struct Attr {
    pub key: Cow<'static, str>,
    pub value: AttrValue,
}

impl Attr {
    pub fn new(key: impl Into<Cow<'static, str>>, value: impl Into<AttrValue>) -> Self {
        Self {
            key: key.into(),
            value: value.into(),
        }
    }
    pub fn str(key: impl Into<Cow<'static, str>>, value: impl Into<String>) -> Self {
        Self::new(key, AttrValue::Str(Cow::Owned(value.into())))
    }
    pub fn int(key: impl Into<Cow<'static, str>>, value: i64) -> Self {
        Self::new(key, AttrValue::Int(value))
    }
    pub fn float(key: impl Into<Cow<'static, str>>, value: f64) -> Self {
        Self::new(key, AttrValue::Float(value))
    }
    pub fn bool(key: impl Into<Cow<'static, str>>, value: bool) -> Self {
        Self::new(key, AttrValue::Bool(value))
    }
    pub fn bytes(key: impl Into<Cow<'static, str>>, value: Vec<u8>) -> Self {
        Self::new(key, AttrValue::Bytes(value))
    }
}

/// Attributes serialized as one JSON object (later keys win).
pub struct AttrMap<'a>(pub &'a [Attr]);

impl Serialize for AttrMap<'_> {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        let mut m = s.serialize_map(None)?;
        for (i, attr) in self.0.iter().enumerate() {
            // Skip a key that a later attribute replaces.
            if !self.0[i + 1..].iter().any(|later| later.key == attr.key) {
                m.serialize_entry(attr.key.as_ref(), &attr.value)?;
            }
        }
        m.end()
    }
}

fn to_json_map(attrs: &[Attr]) -> Map<String, Json> {
    attrs
        .iter()
        .map(|a| {
            (
                a.key.to_string(),
                serde_json::to_value(&a.value).unwrap_or(Json::Null),
            )
        })
        .collect()
}

/// Who is logging: the service (`OTel` `service.name`), other resource
/// attributes, and an optional instrumentation scope. Registered once per
/// logger; written once per file, not per record.
#[derive(Debug, Clone, PartialEq)]
pub struct Resource {
    pub service: String,
    pub attributes: Vec<Attr>,
    pub scope: Option<String>,
}

impl Resource {
    #[must_use]
    pub fn service(name: impl Into<String>) -> Self {
        Self {
            service: name.into(),
            attributes: Vec::new(),
            scope: None,
        }
    }

    /// Add a resource attribute (for example `host.name`).
    #[must_use]
    pub fn attr(mut self, key: impl Into<Cow<'static, str>>, value: impl Into<AttrValue>) -> Self {
        self.attributes.push(Attr::new(key, value));
        self
    }

    /// The same resource with an instrumentation scope.
    #[must_use]
    pub fn scope(mut self, name: impl Into<String>) -> Self {
        self.scope = Some(name.into());
        self
    }

    /// The stored definition.
    #[must_use]
    pub fn definition(&self) -> Definition {
        let mut attrs = to_json_map(&self.attributes);
        attrs.insert("service.name".into(), Json::from(self.service.as_str()));
        let mut resource = Map::new();
        resource.insert("attributes".into(), Json::Object(attrs));
        let scope = self.scope.as_ref().map(|name| {
            let mut scope = Map::new();
            scope.insert("name".into(), Json::from(name.as_str()));
            scope
        });
        Definition {
            resource: Some(resource),
            scope,
            ..Definition::default()
        }
    }
}

/// A typed event: a type whose name, severity, and attributes are fixed by
/// its definition, so every place that logs it agrees.
///
/// ```
/// use clio_core::{Attr, LogEvent, Severity};
/// struct UpstreamTimeout { route: &'static str, latency_ms: i64 }
/// impl LogEvent for UpstreamTimeout {
///     const NAME: &'static str = "http.upstream_timeout";
///     const SEVERITY: Severity = Severity::Error;
///     fn attrs(&self) -> Vec<Attr> {
///         vec![Attr::str("http.route", self.route), Attr::int("latency_ms", self.latency_ms)]
///     }
/// }
/// ```
pub trait LogEvent {
    /// `OTel` `event_name`, e.g. `http.upstream_timeout`.
    const NAME: &'static str;
    const SEVERITY: Severity;
    fn attrs(&self) -> Vec<Attr>;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn values_serialize_per_the_data_model() {
        let attrs = [
            Attr::str("s", "x"),
            Attr::int("i", 7),
            Attr::float("f", 1.0),
            Attr::float("nan", f64::NAN),
            Attr::bool("b", true),
            Attr::bytes("raw", vec![0, 1, 2, 3]),
            Attr::new("list", vec![1_i64, 2]),
            Attr::int("i", 8),
        ];
        let json = serde_json::to_string(&AttrMap(&attrs)).unwrap();
        assert_eq!(
            json,
            r#"{"s":"x","f":1.0,"nan":{"@t":"f64","v":"NaN"},"b":true,"raw":{"@t":"bytes","v":"AAECAw=="},"list":[1,2],"i":8}"#
        );
        assert_eq!(base64(b"ab"), "YWI=");
        assert_eq!(base64(b"a"), "YQ==");
    }

    #[test]
    fn resources_become_definitions() {
        let def = Resource::service("api")
            .attr("host.name", "node-1")
            .scope("http")
            .definition();
        assert_eq!(def.service_name(), Some("api"));
        assert_eq!(def.scope.unwrap()["name"], "http");
    }
}
