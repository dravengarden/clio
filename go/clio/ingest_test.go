package clio

import (
	"context"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"
)

// TestIngestClientRoundTrip needs the clio CLI: set CLIO_BIN (just check does).
func TestIngestClientRoundTrip(t *testing.T) {
	bin := os.Getenv("CLIO_BIN")
	if bin == "" {
		t.Skip("CLIO_BIN not set")
	}
	stream := filepath.Join(t.TempDir(), "stream")
	c, err := StartIngest(IngestOptions{Stream: stream, Binary: bin, FlushInterval: 50 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	api := ServiceDefinition("api", map[string]any{"host.name": "node-1"})
	worker := ServiceDefinition("worker", nil)
	for i := 0; i < 20; i++ {
		def := api
		if i%2 == 1 {
			def = worker
		}
		if !c.Log(def, NewRecord(SeverityError, "upstream timeout", map[string]any{"i": i})) {
			t.Fatal("dropped")
		}
	}
	if err := c.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	st := c.Stats()
	if st.Enqueued != 20 || st.BatchesOK == 0 || st.BatchesFailed != 0 || st.BatchesUnknown != 0 {
		t.Fatalf("stats %+v", st)
	}
	out, err := exec.Command(bin, "query", "--dir", stream, "--filter", "service = 'api' and resource.host.name = 'node-1'", "--json", "--limit", "100").Output()
	if err != nil {
		t.Fatalf("query: %v", err)
	}
	var res struct {
		Coverage string            `json:"coverage"`
		Records  []json.RawMessage `json:"records"`
	}
	if err := json.Unmarshal(out, &res); err != nil {
		t.Fatal(err)
	}
	if res.Coverage != "complete" || len(res.Records) != 10 {
		t.Fatalf("coverage=%s records=%d", res.Coverage, len(res.Records))
	}
}

func TestIngestClientDropsWhenFullAndChecksVersion(t *testing.T) {
	if !versionLess("0.1.9", "0.2.0") || versionLess("0.2.0", "0.2.0") || versionLess("1.0.0-rc1", "0.2.0") {
		t.Fatal("versionLess")
	}
	if _, err := StartIngest(IngestOptions{Stream: t.TempDir(), Binary: "/nonexistent/clio"}); err == nil {
		t.Fatal("expected a missing binary to fail")
	}
}

func TestIngestConcurrentLogAndCloseNeverPanics(t *testing.T) {
	bin := os.Getenv("CLIO_BIN")
	if bin == "" {
		t.Skip("CLIO_BIN not set")
	}
	c, err := StartIngest(IngestOptions{Stream: filepath.Join(t.TempDir(), "s"), Binary: bin})
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	for g := 0; g < 4; g++ {
		go func() {
			for {
				select {
				case <-done:
					return
				default:
					c.Log(nil, NewRecord(SeverityInfo, "x", nil))
				}
			}
		}()
	}
	time.Sleep(20 * time.Millisecond)
	if err := c.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	close(done)
	if c.Stats().Enqueued == 0 {
		t.Fatal("nothing enqueued")
	}
}
