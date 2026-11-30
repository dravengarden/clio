package clio

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os/exec"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// Definition is a resource/scope definition shared by many records (data
// model §5). Share one *Definition per resource; the client writes it once
// per batch.
type Definition struct {
	Resource          map[string]any `json:"resource,omitempty"`
	ResourceSchemaURL string         `json:"resource_schema_url,omitempty"`
	Scope             map[string]any `json:"scope,omitempty"`
	ScopeSchemaURL    string         `json:"scope_schema_url,omitempty"`
}

// ServiceDefinition returns a definition with `service.name` and optional
// extra resource attributes.
func ServiceDefinition(service string, attrs map[string]any) *Definition {
	all := map[string]any{"service.name": service}
	for k, v := range attrs {
		all[k] = v
	}
	return &Definition{Resource: map[string]any{"attributes": all}}
}

// RecordV2 is one log record in the OTel log data model (data model §4).
// Zero values are omitted; ReceivedUnixNano is filled by the client.
type RecordV2 struct {
	TimeUnixNano         uint64         `json:"time_unix_nano,omitempty"`
	ObservedTimeUnixNano uint64         `json:"observed_time_unix_nano,omitempty"`
	ReceivedUnixNano     uint64         `json:"received_unix_nano"`
	SeverityNumber       uint8          `json:"severity_number,omitempty"`
	SeverityText         string         `json:"severity_text,omitempty"`
	Body                 any            `json:"body,omitempty"`
	Attributes           map[string]any `json:"attributes,omitempty"`
	TraceID              string         `json:"trace_id,omitempty"`
	SpanID               string         `json:"span_id,omitempty"`
	Flags                uint32         `json:"flags,omitempty"`
	EventName            string         `json:"event_name,omitempty"`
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

// NewRecord builds a record with the current time, a severity, a body, and
// attributes.
func NewRecord(sev Severity, body string, attrs map[string]any) RecordV2 {
	return RecordV2{
		TimeUnixNano:   uint64(time.Now().UnixNano()),
		SeverityNumber: SeverityNumber(sev),
		SeverityText:   strings.ToUpper(string(sev)),
		Body:           body,
		Attributes:     attrs,
	}
}

// IngestOptions configures an IngestClient.
type IngestOptions struct {
	// Stream is the directory `clio ingest` owns (required).
	Stream string
	// Binary is the clio CLI (default "clio" on PATH).
	Binary string
	// MaxQueuedBytes bounds memory held for records not yet sent (default 8 MiB).
	MaxQueuedBytes int64
	// MaxRecordBytes drops larger records (default 256 KiB).
	MaxRecordBytes int
	// FlushInterval is the longest a record waits before being sent (default 1s).
	FlushInterval time.Duration
	// MaxBatchLines caps records per batch (default 1000).
	MaxBatchLines int
	// CloseTimeout bounds how long Close waits for replies (default 2s).
	CloseTimeout time.Duration
}

// IngestStats are best-effort delivery counters.
type IngestStats struct {
	Enqueued       uint64 `json:"enqueued"`
	Dropped        uint64 `json:"dropped"`
	BatchesOK      uint64 `json:"batches_ok"`
	BatchesFailed  uint64 `json:"batches_failed"`
	BatchesUnknown uint64 `json:"batches_unknown"`
	Restarts       uint64 `json:"restarts"`
}

type queued struct {
	def  *Definition
	line []byte
}

// IngestClient sends records to a `clio ingest` child process (storage §9).
// Log never blocks and never performs I/O; a background goroutine writes
// batches and reads replies. Delivery is best effort: records are dropped
// and counted when the queue is full or the child is unavailable.
type IngestClient struct {
	opts   IngestOptions
	queue  chan queued
	bytes  atomic.Int64
	closed atomic.Bool
	stop   chan struct{}
	done   chan struct{}
	// current child, so Close can kill it when the pipe is stuck.
	current atomic.Pointer[child]
	// expired is set when the shutdown deadline passed: no child is started
	// any more, and what remains is dropped.
	expired atomic.Bool

	enqueued, dropped, ok, failed, unknown, restarts atomic.Uint64
}

// MinCLIVersion is the oldest clio CLI with the ingest batch protocol.
const MinCLIVersion = "0.2.0"

// StartIngest checks the CLI version and starts the background sender.
func StartIngest(opts IngestOptions) (*IngestClient, error) {
	if opts.Stream == "" {
		return nil, errors.New("clio: IngestOptions.Stream is required")
	}
	if opts.Binary == "" {
		opts.Binary = "clio"
	}
	if opts.MaxQueuedBytes <= 0 {
		opts.MaxQueuedBytes = 8 << 20
	}
	if opts.MaxRecordBytes <= 0 {
		opts.MaxRecordBytes = 256 << 10
	}
	if opts.FlushInterval <= 0 {
		opts.FlushInterval = time.Second
	}
	if opts.MaxBatchLines <= 0 {
		opts.MaxBatchLines = 1000
	}
	// The receiver keeps at most 4096 definitions per batch.
	if opts.MaxBatchLines > 4000 {
		opts.MaxBatchLines = 4000
	}
	if opts.CloseTimeout <= 0 {
		opts.CloseTimeout = 2 * time.Second
	}
	if err := checkCLIVersion(opts.Binary); err != nil {
		return nil, err
	}
	c := &IngestClient{
		opts:  opts,
		queue: make(chan queued, 65536),
		stop:  make(chan struct{}),
		done:  make(chan struct{}),
	}
	go c.run()
	return c, nil
}

func checkCLIVersion(binary string) error {
	out, err := exec.Command(binary, "--version").Output()
	if err != nil {
		return fmt.Errorf("clio: cannot run %q: %w", binary, err)
	}
	fields := strings.Fields(string(out))
	if len(fields) == 0 {
		return fmt.Errorf("clio: unexpected version output %q", out)
	}
	if versionLess(fields[len(fields)-1], MinCLIVersion) {
		return fmt.Errorf("clio: CLI %s is older than %s", fields[len(fields)-1], MinCLIVersion)
	}
	return nil
}

// versionLess compares dotted numeric versions (pre-release suffixes ignored).
func versionLess(a, b string) bool {
	pa, pb := strings.Split(strings.SplitN(a, "-", 2)[0], "."), strings.Split(b, ".")
	for i := 0; i < 3; i++ {
		var x, y int
		if i < len(pa) {
			fmt.Sscanf(pa[i], "%d", &x)
		}
		if i < len(pb) {
			fmt.Sscanf(pb[i], "%d", &y)
		}
		if x != y {
			return x < y
		}
	}
	return false
}

// Log enqueues a record with its definition (nil for none). It returns false
// when the record was dropped.
func (c *IngestClient) Log(def *Definition, rec RecordV2) bool {
	if c.closed.Load() || c.bytes.Load() >= c.opts.MaxQueuedBytes {
		c.dropped.Add(1)
		return false
	}
	if rec.ReceivedUnixNano == 0 {
		rec.ReceivedUnixNano = uint64(time.Now().UnixNano())
	}
	line, err := json.Marshal(rec)
	if err != nil || len(line) > c.opts.MaxRecordBytes {
		c.dropped.Add(1)
		return false
	}
	n := int64(len(line))
	if c.bytes.Add(n) > c.opts.MaxQueuedBytes {
		c.bytes.Add(-n)
		c.dropped.Add(1)
		return false
	}
	select {
	case c.queue <- queued{def: def, line: line}:
		c.enqueued.Add(1)
		return true
	default:
		c.bytes.Add(-n)
		c.dropped.Add(1)
		return false
	}
}

// Stats returns a snapshot of the delivery counters.
func (c *IngestClient) Stats() IngestStats {
	return IngestStats{
		Enqueued:       c.enqueued.Load(),
		Dropped:        c.dropped.Load(),
		BatchesOK:      c.ok.Load(),
		BatchesFailed:  c.failed.Load(),
		BatchesUnknown: c.unknown.Load(),
		Restarts:       c.restarts.Load(),
	}
}

// Close stops accepting records, sends what is queued, and waits up to
// CloseTimeout (or ctx) for the child to answer and exit. A child that stops
// reading is killed when CloseTimeout expires; its pending batches count as
// unknown.
func (c *IngestClient) Close(ctx context.Context) error {
	if c.closed.Swap(true) {
		return nil
	}
	// The queue is never closed: a concurrent Log must not send on a closed
	// channel. The sender drains what is queued after stop.
	close(c.stop)
	// One shutdown deadline, independent of the caller's context.
	kill := time.AfterFunc(c.opts.CloseTimeout, func() {
		c.expired.Store(true)
		if ch := c.current.Load(); ch != nil && ch.cmd.Process != nil {
			_ = ch.cmd.Process.Kill()
		}
	})
	go func() {
		<-c.done
		kill.Stop()
	}()
	select {
	case <-c.done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// child is one running `clio ingest` process.
type child struct {
	cmd     *exec.Cmd
	stdin   io.WriteCloser
	w       *bufio.Writer
	mu      sync.Mutex
	pending map[uint64]int // batch seq → records
	exited  chan struct{}
}

func (c *IngestClient) spawn() (*child, error) {
	cmd := exec.Command(c.opts.Binary, "ingest", "--stream", c.opts.Stream, "--format", "ndjson")
	stdin, err := cmd.StdinPipe()
	if err != nil {
		return nil, err
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return nil, err
	}
	if err := cmd.Start(); err != nil {
		return nil, err
	}
	ch := &child{
		cmd:     cmd,
		stdin:   stdin,
		w:       bufio.NewWriterSize(stdin, 256<<10),
		pending: map[uint64]int{},
		exited:  make(chan struct{}),
	}
	go func() {
		sc := bufio.NewScanner(stdout)
		sc.Buffer(make([]byte, 64<<10), 1<<20)
		for sc.Scan() {
			var reply struct {
				Batch uint64 `json:"batch"`
				OK    bool   `json:"ok"`
			}
			if json.Unmarshal(sc.Bytes(), &reply) != nil {
				continue
			}
			ch.mu.Lock()
			_, known := ch.pending[reply.Batch]
			delete(ch.pending, reply.Batch)
			ch.mu.Unlock()
			if !known {
				continue
			}
			if reply.OK {
				c.ok.Add(1)
			} else {
				c.failed.Add(1)
			}
		}
		_ = cmd.Wait()
		ch.mu.Lock()
		c.unknown.Add(uint64(len(ch.pending)))
		ch.pending = map[uint64]int{}
		ch.mu.Unlock()
		close(ch.exited)
	}()
	return ch, nil
}

func (ch *child) alive() bool {
	select {
	case <-ch.exited:
		return false
	default:
		return true
	}
}

func (c *IngestClient) run() {
	defer close(c.done)
	var (
		ch       *child
		seq      uint64
		batch    []queued
		starts   []time.Time
		ticker   = time.NewTicker(c.opts.FlushInterval)
		draining bool
	)
	defer ticker.Stop()
	// ensureChild restarts the child at most 3 times per minute.
	ensureChild := func() bool {
		if ch != nil && ch.alive() {
			return true
		}
		if c.expired.Load() {
			return false
		}
		now := time.Now()
		recent := starts[:0]
		for _, t := range starts {
			if now.Sub(t) < time.Minute {
				recent = append(recent, t)
			}
		}
		starts = recent
		if len(starts) >= 3 {
			return false
		}
		if ch != nil {
			c.restarts.Add(1)
		}
		starts = append(starts, now)
		next, err := c.spawn()
		if err != nil {
			return false
		}
		ch = next
		c.current.Store(ch)
		// The deadline may have fired while the child was starting.
		if c.expired.Load() {
			_ = ch.cmd.Process.Kill()
			return false
		}
		return true
	}
	send := func() {
		if len(batch) == 0 {
			return
		}
		records := batch
		batch = nil
		var size int64
		for _, q := range records {
			size += int64(len(q.line))
		}
		defer c.bytes.Add(-size)
		if !ensureChild() {
			c.dropped.Add(uint64(len(records)))
			return
		}
		// Batch-local definition ids, by identity. A definition that cannot
		// be encoded drops its records (counted) instead of losing metadata.
		ids := map[*Definition]int{}
		bad := map[*Definition]bool{}
		var defs [][]byte
		kept := records[:0:0]
		for _, q := range records {
			if q.def != nil && !bad[q.def] {
				if _, ok := ids[q.def]; !ok {
					body, err := json.Marshal(q.def)
					if err != nil {
						bad[q.def] = true
					} else {
						defs = append(defs, body)
						ids[q.def] = len(defs)
					}
				}
			}
			if q.def != nil && bad[q.def] {
				c.dropped.Add(1)
				continue
			}
			kept = append(kept, q)
		}
		records = kept
		if len(records) == 0 {
			return
		}
		seq++
		ch.mu.Lock()
		ch.pending[seq] = len(records)
		ch.mu.Unlock()
		w := ch.w
		fmt.Fprintf(w, `{"batch":%d,"lines":%d}`+"\n", seq, len(defs)+len(records))
		for i, body := range defs {
			fmt.Fprintf(w, `{"clio_def":"res","id":%d`, i+1)
			if len(body) > 2 {
				w.WriteByte(',')
				w.Write(body[1 : len(body)-1])
			}
			w.WriteString("}\n")
		}
		for _, q := range records {
			line := q.line
			if id, ok := ids[q.def]; ok && q.def != nil {
				w.Write(line[:len(line)-1])
				fmt.Fprintf(w, `,"res":%d}`, id)
			} else {
				w.Write(line)
			}
			w.WriteByte('\n')
		}
		if err := w.Flush(); err != nil {
			// The child is gone: this batch's outcome is unknown.
			_ = ch.stdin.Close()
			ch.mu.Lock()
			if _, ok := ch.pending[seq]; ok {
				delete(ch.pending, seq)
				c.unknown.Add(1)
			}
			ch.mu.Unlock()
		}
	}
	for !draining {
		select {
		case q := <-c.queue:
			batch = append(batch, q)
			if len(batch) >= c.opts.MaxBatchLines {
				send()
			}
		case <-ticker.C:
			send()
		case <-c.stop:
			draining = true
		}
	}
	// Drain what was admitted before Close.
	for more := true; more; {
		select {
		case q := <-c.queue:
			batch = append(batch, q)
			if len(batch) >= c.opts.MaxBatchLines {
				send()
			}
		default:
			more = false
		}
	}
	send()
	if ch != nil {
		_ = ch.stdin.Close()
		select {
		case <-ch.exited:
		case <-time.After(c.opts.CloseTimeout):
			_ = ch.cmd.Process.Kill()
			<-ch.exited
		}
	}
}
