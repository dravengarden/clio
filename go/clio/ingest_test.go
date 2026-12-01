package clio

import (
	"context"
	"encoding/json"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"
)

type upstreamTimeout struct {
	Route     string
	LatencyMs int64
}

func (upstreamTimeout) EventName() string       { return "http.upstream_timeout" }
func (upstreamTimeout) EventSeverity() Severity { return SeverityError }
func (e upstreamTimeout) EventAttrs() []Attr {
	return []Attr{String("http.route", e.Route), Int64("latency_ms", e.LatencyMs)}
}

func TestAttrValuesEncodePerTheDataModel(t *testing.T) {
	b, ok := appendAttrs(nil, []Attr{
		String("s", "x"), Int("i", 7), Float("f", 1), Float("nan", math.NaN()),
		Bool("b", true), Bytes("raw", []byte{0, 1, 2, 3}), Array("list", IntValue(1), IntValue(2)), Int("i", 8),
	})
	want := `{"s":"x","f":1.0,"nan":{"@t":"f64","v":"NaN"},"b":true,"raw":{"@t":"bytes","v":"AAECAw=="},"list":[1,2],"i":8}`
	if !ok || string(b) != want {
		t.Fatalf("got %s ok=%v", b, ok)
	}
	if _, ok := appendAttrs(nil, []Attr{{Key: "zero"}}); ok {
		t.Fatal("a zero AttrValue must be rejected")
	}
}

// TestLoggerRoundTrip needs the clio CLI: set CLIO_BIN (just check does).
func TestLoggerRoundTrip(t *testing.T) {
	bin := os.Getenv("CLIO_BIN")
	if bin == "" {
		t.Skip("CLIO_BIN not set")
	}
	stream := filepath.Join(t.TempDir(), "stream")
	sink, err := Open(SinkOptions{Stream: stream, Binary: bin, FlushInterval: 50 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	api := sink.Logger(Resource{Service: "api", Attributes: []Attr{String("host.name", "node-1")}})
	worker := sink.Logger(Resource{Service: "worker"})
	for i := 0; i < 10; i++ {
		if !api.Error("upstream timeout", Int("i", i)) || !worker.Info("tick") {
			t.Fatal("dropped")
		}
	}
	if !api.Event(upstreamTimeout{Route: "/v1", LatencyMs: 900}) || !api.Scope("http").Info("scoped") {
		t.Fatal("dropped")
	}
	if api.Info("bad", Attr{Key: "zero"}) {
		t.Fatal("an invalid attribute must drop the record")
	}
	if err := sink.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	st := sink.Stats()
	if st.Enqueued != 22 || st.Dropped != 1 || st.BatchesOK == 0 || st.BatchesFailed != 0 || st.BatchesUnknown != 0 {
		t.Fatalf("stats %+v", st)
	}
	out, err := exec.Command(bin, "query", "--dir", stream, "--filter", "service = 'api' and resource.host.name = 'node-1'", "--json", "--limit", "100").Output()
	if err != nil {
		t.Fatalf("query: %v", err)
	}
	var res struct {
		Coverage string `json:"coverage"`
		Records  []struct {
			Code   string         `json:"code"`
			Fields map[string]any `json:"fields"`
		} `json:"records"`
	}
	if err := json.Unmarshal(out, &res); err != nil {
		t.Fatal(err)
	}
	if res.Coverage != "complete" || len(res.Records) != 12 {
		t.Fatalf("coverage=%s records=%d", res.Coverage, len(res.Records))
	}
	if res.Records[10].Code != "http.upstream_timeout" || res.Records[11].Fields["scope.name"] != "http" {
		t.Fatalf("event/scope not recorded: %+v", res.Records[10:])
	}
}

func TestOpenChecksVersion(t *testing.T) {
	if !versionLess("0.1.9", "0.2.0") || versionLess("0.2.0", "0.2.0") || versionLess("1.0.0-rc1", "0.2.0") {
		t.Fatal("versionLess")
	}
	if _, err := Open(SinkOptions{Stream: t.TempDir(), Binary: "/nonexistent/clio"}); err == nil {
		t.Fatal("expected a missing binary to fail")
	}
}

func TestConcurrentLogAndCloseNeverPanics(t *testing.T) {
	bin := os.Getenv("CLIO_BIN")
	if bin == "" {
		t.Skip("CLIO_BIN not set")
	}
	sink, err := Open(SinkOptions{Stream: filepath.Join(t.TempDir(), "s"), Binary: bin})
	if err != nil {
		t.Fatal(err)
	}
	log := sink.Logger(Resource{Service: "x"})
	done := make(chan struct{})
	for g := 0; g < 4; g++ {
		go func() {
			for {
				select {
				case <-done:
					return
				default:
					log.Info("x")
				}
			}
		}()
	}
	time.Sleep(20 * time.Millisecond)
	if err := sink.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	close(done)
	if sink.Stats().Enqueued == 0 {
		t.Fatal("nothing enqueued")
	}
}

func TestInvalidInputIsRejected(t *testing.T) {
	nested := IntValue(1)
	for i := 0; i < MaxAttrDepth+1; i++ {
		nested = ArrayValue(nested)
	}
	if _, ok := appendAttrs(nil, []Attr{{Key: "deep", Value: nested}}); ok {
		t.Fatal("over-deep arrays must be rejected")
	}
	if _, ok := appendAttrs(nil, []Attr{String("bad", "\xff")}); ok {
		t.Fatal("invalid UTF-8 must be rejected")
	}
	body, ok := Resource{Service: "api", Attributes: []Attr{Int("service.name", 7)}}.definitionJSON()
	if !ok || string(body) != `{"resource":{"attributes":{"service.name":"api"}}}` {
		t.Fatalf("service.name must come from Service: %s", body)
	}
	if _, ok := (Resource{}).definitionJSON(); ok {
		t.Fatal("an empty service must be rejected")
	}
	if knownSeverity("warn") {
		t.Fatal("unknown severities must be rejected")
	}
}

func TestTypedNilEventIsDropped(t *testing.T) {
	sink := &Sink{opts: SinkOptions{MaxQueuedBytes: 1 << 20, MaxRecordBytes: 1 << 16}, queue: make(chan queued, 4)}
	log := sink.Logger(Resource{Service: "api"})
	var nilEvent *upstreamTimeoutPtr
	if log.Event(nilEvent) {
		t.Fatal("a typed nil event must be dropped")
	}
	if sink.Stats().Dropped != 1 {
		t.Fatalf("dropped=%d", sink.Stats().Dropped)
	}
}

type upstreamTimeoutPtr struct{ Route string }

func (e *upstreamTimeoutPtr) EventName() string     { return "x." + e.Route }
func (*upstreamTimeoutPtr) EventSeverity() Severity { return SeverityError }
func (e *upstreamTimeoutPtr) EventAttrs() []Attr    { return []Attr{String("r", e.Route)} }

func TestCyclicResourceIsRejectedNotCloned(t *testing.T) {
	items := []AttrValue{IntValue(1)}
	v := ArrayValue(items...)
	v.array[0] = v // a cycle: the value contains itself
	sink := &Sink{opts: SinkOptions{MaxQueuedBytes: 1 << 20, MaxRecordBytes: 1 << 16}, queue: make(chan queued, 4)}
	log := sink.Logger(Resource{Service: "api", Attributes: []Attr{{Key: "c", Value: v}}})
	if log.Info("x") {
		t.Fatal("a cyclic resource must be rejected")
	}
}
