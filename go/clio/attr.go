package clio

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"math"
	"strconv"
	"unicode/utf8"
)

// valueKind tags an AttrValue.
type valueKind uint8

const (
	kindString valueKind = iota + 1
	kindInt
	kindFloat
	kindBool
	kindBytes
	kindArray
)

// AttrValue is a typed attribute value: string, int64, float64, bool, bytes,
// or an array of these. Build one with StringValue, IntValue, FloatValue,
// BoolValue, BytesValue, or ArrayValue; the zero value is invalid and is
// dropped.
type AttrValue struct {
	kind  valueKind
	str   string
	num   int64
	float float64
	bytes []byte
	array []AttrValue
}

func StringValue(v string) AttrValue      { return AttrValue{kind: kindString, str: v} }
func IntValue(v int64) AttrValue          { return AttrValue{kind: kindInt, num: v} }
func FloatValue(v float64) AttrValue      { return AttrValue{kind: kindFloat, float: v} }
func BoolValue(v bool) AttrValue          { return AttrValue{kind: kindBool, num: boolInt(v)} }
func BytesValue(v []byte) AttrValue       { return AttrValue{kind: kindBytes, bytes: v} }
func ArrayValue(v ...AttrValue) AttrValue { return AttrValue{kind: kindArray, array: v} }

func boolInt(b bool) int64 {
	if b {
		return 1
	}
	return 0
}

// MaxAttrDepth is the deepest array nesting accepted (the same in every SDK).
const MaxAttrDepth = 8

// valid reports whether the value (and every array element) was built with
// a constructor, holds valid UTF-8 text, and nests at most MaxAttrDepth deep.
func (v AttrValue) valid() bool { return v.validAt(0) }

func (v AttrValue) validAt(depth int) bool {
	switch v.kind {
	case 0:
		return false
	case kindString:
		return utf8.ValidString(v.str)
	case kindArray:
		if depth >= MaxAttrDepth {
			return false
		}
		for _, e := range v.array {
			if !e.validAt(depth + 1) {
				return false
			}
		}
	}
	return true
}

// appendJSON writes the value per data model §3: natural JSON, with
// {"@t":"f64"} for non-finite floats and {"@t":"bytes"} (base64) for bytes.
func (v AttrValue) appendJSON(b []byte) []byte {
	switch v.kind {
	case kindString:
		s, _ := json.Marshal(v.str)
		return append(b, s...)
	case kindInt:
		return strconv.AppendInt(b, v.num, 10)
	case kindFloat:
		f := v.float
		switch {
		case math.IsNaN(f):
			return append(b, `{"@t":"f64","v":"NaN"}`...)
		case math.IsInf(f, 1):
			return append(b, `{"@t":"f64","v":"Infinity"}`...)
		case math.IsInf(f, -1):
			return append(b, `{"@t":"f64","v":"-Infinity"}`...)
		}
		out := strconv.AppendFloat(b, f, 'g', -1, 64)
		// Keep the float type visible: 1 is written as 1.0.
		if !bytes.ContainsAny(out[len(b):], ".eEn") {
			out = append(out, ".0"...)
		}
		return out
	case kindBool:
		return strconv.AppendBool(b, v.num == 1)
	case kindBytes:
		b = append(b, `{"@t":"bytes","v":"`...)
		b = append(b, base64.StdEncoding.EncodeToString(v.bytes)...)
		return append(b, `"}`...)
	case kindArray:
		b = append(b, '[')
		for i, e := range v.array {
			if i > 0 {
				b = append(b, ',')
			}
			b = e.appendJSON(b)
		}
		return append(b, ']')
	}
	return append(b, "null"...)
}

// Attr is one attribute: a key and a typed value. Later attributes with the
// same key replace earlier ones.
type Attr struct {
	Key   string
	Value AttrValue
}

func String(key, v string) Attr             { return Attr{key, StringValue(v)} }
func Int(key string, v int) Attr            { return Attr{key, IntValue(int64(v))} }
func Int64(key string, v int64) Attr        { return Attr{key, IntValue(v)} }
func Float(key string, v float64) Attr      { return Attr{key, FloatValue(v)} }
func Bool(key string, v bool) Attr          { return Attr{key, BoolValue(v)} }
func Bytes(key string, v []byte) Attr       { return Attr{key, BytesValue(v)} }
func Array(key string, v ...AttrValue) Attr { return Attr{key, ArrayValue(v...)} }

// appendAttrs writes attributes as one JSON object (later keys win) and
// reports whether every value was valid.
func appendAttrs(b []byte, attrs []Attr) ([]byte, bool) {
	b = append(b, '{')
	first := true
	for i, a := range attrs {
		if !a.Value.valid() || !utf8.ValidString(a.Key) {
			return b, false
		}
		replaced := false
		for _, later := range attrs[i+1:] {
			if later.Key == a.Key {
				replaced = true
				break
			}
		}
		if replaced {
			continue
		}
		if !first {
			b = append(b, ',')
		}
		first = false
		k, _ := json.Marshal(a.Key)
		b = append(b, k...)
		b = append(b, ':')
		b = a.Value.appendJSON(b)
	}
	return append(b, '}'), true
}

// Resource says who is logging: the service (OTel service.name), other
// resource attributes, and an optional instrumentation scope. It is
// registered once per Logger and written once per file, not per record.
type Resource struct {
	Service    string
	Attributes []Attr
	Scope      string
}

// definitionJSON is the stored resource/scope definition body.
func (r Resource) definitionJSON() ([]byte, bool) {
	if r.Service == "" || !utf8.ValidString(r.Service) || !utf8.ValidString(r.Scope) {
		return nil, false
	}
	// service.name always comes from Service (it is written last, and later
	// keys win), so an attribute can never change the service identity.
	attrs := append(append([]Attr{}, r.Attributes...), String("service.name", r.Service))
	b := []byte(`{"resource":{"attributes":`)
	b, ok := appendAttrs(b, attrs)
	if !ok {
		return nil, false
	}
	b = append(b, '}')
	if r.Scope != "" {
		name, _ := json.Marshal(r.Scope)
		b = append(b, `,"scope":{"name":`...)
		b = append(b, name...)
		b = append(b, '}')
	}
	return append(b, '}'), true
}

// LogEvent is a typed event: a type whose name, severity, and attributes are
// fixed by its definition, so every place that logs it agrees.
//
//	type UpstreamTimeout struct{ Route string; LatencyMs int64 }
//	func (UpstreamTimeout) EventName() string       { return "http.upstream_timeout" }
//	func (UpstreamTimeout) EventSeverity() Severity { return clio.SeverityError }
//	func (e UpstreamTimeout) EventAttrs() []clio.Attr {
//		return []clio.Attr{clio.String("http.route", e.Route), clio.Int64("latency_ms", e.LatencyMs)}
//	}
type LogEvent interface {
	EventName() string
	EventSeverity() Severity
	EventAttrs() []Attr
}
