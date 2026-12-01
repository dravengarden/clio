package clio

import (
	"encoding/json"
	"reflect"
	"strconv"
	"time"
	"unicode/utf8"
)

// Logger logs on behalf of one registered Resource. Create it with
// Sink.Logger; it is safe for concurrent use and cheap to copy by pointer.
// Every call is non-blocking and returns false when the record was dropped
// (counted in SinkStats).
type Logger struct {
	sink     *Sink
	resource Resource
	def      *definition
}

// Logger registers a resource once and returns a logger for it. A resource
// with an invalid attribute value yields a logger whose records are dropped.
func (s *Sink) Logger(r Resource) *Logger {
	// Snapshot the attributes: later changes by the caller must not reach
	// this logger or loggers derived from it with Scope.
	// Validate before copying: validation is depth-bounded, so a cyclic or
	// over-deep value is rejected instead of being cloned forever.
	for _, a := range r.Attributes {
		if !a.Value.valid() {
			return &Logger{sink: s, resource: Resource{}, def: nil}
		}
	}
	r.Attributes = cloneAttrs(r.Attributes)
	return &Logger{sink: s, resource: r, def: newDefinition(r)}
}

// Scope returns a logger for the same resource with an instrumentation scope
// (for example a package or library name).
func (l *Logger) Scope(name string) *Logger {
	r := l.resource
	r.Scope = name
	return l.sink.Logger(r)
}

func (l *Logger) Trace(body string, attrs ...Attr) bool { return l.Log(SeverityTrace, body, attrs...) }
func (l *Logger) Debug(body string, attrs ...Attr) bool { return l.Log(SeverityDebug, body, attrs...) }
func (l *Logger) Info(body string, attrs ...Attr) bool  { return l.Log(SeverityInfo, body, attrs...) }
func (l *Logger) Warn(body string, attrs ...Attr) bool  { return l.Log(SeverityWarning, body, attrs...) }
func (l *Logger) Error(body string, attrs ...Attr) bool { return l.Log(SeverityError, body, attrs...) }
func (l *Logger) Fatal(body string, attrs ...Attr) bool {
	return l.Log(SeverityCritical, body, attrs...)
}

// Log logs with an explicit severity; an unknown severity drops the record.
func (l *Logger) Log(sev Severity, body string, attrs ...Attr) bool {
	return l.emit(sev, body, attrs, "")
}

// Event logs a typed event; its name, severity, and attributes come from e.
// A nil event or an empty name drops the record.
func (l *Logger) Event(e LogEvent) (ok bool) {
	if e == nil || isNilValue(e) || !l.sink.admit() {
		l.sink.dropped.Add(1)
		return false
	}
	// A typed nil (for example a nil *MyEvent) or a panicking method must not
	// escape a log call.
	defer func() {
		if recover() != nil {
			l.sink.dropped.Add(1)
			ok = false
		}
	}()
	name := e.EventName()
	if name == "" || !utf8.ValidString(name) {
		l.sink.dropped.Add(1)
		return false
	}
	return l.emit(e.EventSeverity(), "", e.EventAttrs(), name)
}

// isNilValue reports a typed nil (for example a nil *MyEvent) held in an
// interface.
func isNilValue(v any) bool {
	rv := reflect.ValueOf(v)
	switch rv.Kind() {
	case reflect.Pointer, reflect.Map, reflect.Slice, reflect.Interface, reflect.Func, reflect.Chan:
		return rv.IsNil()
	}
	return false
}

// cloneAttrs copies attributes deeply (byte and array storage included), so
// later changes by the caller cannot reach a registered resource.
func cloneAttrs(attrs []Attr) []Attr {
	out := make([]Attr, len(attrs))
	for i, a := range attrs {
		out[i] = Attr{Key: a.Key, Value: cloneValue(a.Value)}
	}
	return out
}

func cloneValue(v AttrValue) AttrValue {
	switch v.kind {
	case kindBytes:
		v.bytes = append([]byte(nil), v.bytes...)
	case kindArray:
		items := make([]AttrValue, len(v.array))
		for i, e := range v.array {
			items[i] = cloneValue(e)
		}
		v.array = items
	}
	return v
}

func knownSeverity(s Severity) bool {
	switch s {
	case SeverityTrace, SeverityDebug, SeverityInfo, SeverityWarning, SeverityError, SeverityCritical:
		return true
	}
	return false
}

func (l *Logger) emit(sev Severity, body string, attrs []Attr, event string) bool {
	if l.def == nil || !knownSeverity(sev) || !utf8.ValidString(body) || !l.sink.admit() {
		l.sink.dropped.Add(1)
		return false
	}
	now := uint64(time.Now().UnixNano())
	b := make([]byte, 0, 256)
	b = append(b, `{"time_unix_nano":`...)
	b = strconv.AppendUint(b, now, 10)
	b = append(b, `,"received_unix_nano":`...)
	b = strconv.AppendUint(b, now, 10)
	b = append(b, `,"severity_number":`...)
	b = strconv.AppendUint(b, uint64(SeverityNumber(sev)), 10)
	if body != "" {
		text, _ := json.Marshal(body)
		b = append(b, `,"body":`...)
		b = append(b, text...)
	}
	if len(attrs) > 0 {
		var ok bool
		b = append(b, `,"attributes":`...)
		if b, ok = appendAttrs(b, attrs); !ok {
			l.sink.dropped.Add(1)
			return false
		}
	}
	if event != "" {
		name, _ := json.Marshal(event)
		b = append(b, `,"event_name":`...)
		b = append(b, name...)
	}
	b = append(b, '}')
	return l.sink.enqueue(l.def, b)
}

// SeverityNumber maps a Clio severity to the canonical OTel severity number.
func SeverityNumber(s Severity) uint8 {
	switch s {
	case SeverityTrace:
		return 1
	case SeverityDebug:
		return 5
	case SeverityWarning:
		return 13
	case SeverityError:
		return 17
	case SeverityCritical:
		return 21
	default:
		return 9
	}
}

// definition is a registered resource, encoded once.
type definition struct {
	body []byte // JSON object without the clio_def/id prefix
}

func newDefinition(r Resource) *definition {
	body, ok := r.definitionJSON()
	if !ok {
		return nil
	}
	return &definition{body: body}
}
