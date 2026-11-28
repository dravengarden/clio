// Package clio provides zero-dependency Go contracts, validation, secret redaction,
// storm-protection budgets, extensible observability interfaces, and HTTP/Unix-socket
// event-v1 transports.
package clio

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

const ContractVersion = 1

type Tier string

const (
	TierL0 Tier = "L0"
	TierL1 Tier = "L1"
	TierL2 Tier = "L2"
	TierL3 Tier = "L3"
)

type Kind string

const (
	KindAlert      Kind = "alert"
	KindIncident   Kind = "incident"
	KindChange     Kind = "change"
	KindDeployment Kind = "deployment"
	KindDigest     Kind = "digest"
	KindHealth     Kind = "health"
)

type Severity string

const (
	SeverityTrace    Severity = "trace"
	SeverityDebug    Severity = "debug"
	SeverityInfo     Severity = "info"
	SeverityWarning  Severity = "warning"
	SeverityError    Severity = "error"
	SeverityCritical Severity = "critical"
)

type TriagePolicy string

const (
	TriageNone        TriagePolicy = "none"
	TriageAiFirst     TriagePolicy = "ai_first"
	TriageHumanDirect TriagePolicy = "human_direct"
)

type Action struct {
	Label string `json:"label"`
	URL   string `json:"url"`
}

type EvidenceHint struct {
	Kind    string  `json:"kind"`
	Locator *string `json:"locator,omitempty"`
	Query   *string `json:"query,omitempty"`
}

type EvidenceRef struct {
	Machine    string         `json:"machine"`
	Service    *string        `json:"service,omitempty"`
	Unit       *string        `json:"unit,omitempty"`
	EvidenceID *string        `json:"evidence_id,omitempty"`
	Scope      *string        `json:"scope,omitempty"`
	WindowMs   [2]uint64      `json:"window_ms"`
	Hints      []EvidenceHint `json:"hints,omitempty"`
}

type Event struct {
	Version      int               `json:"version"`
	ID           string            `json:"id"`
	EpisodeKey   *string           `json:"episode_key,omitempty"`
	Source       string            `json:"source"`
	Machine      *string           `json:"machine,omitempty"`
	Tier         Tier              `json:"tier"`
	Kind         Kind              `json:"kind"`
	Severity     Severity          `json:"severity"`
	TriagePolicy TriagePolicy      `json:"triage_policy,omitempty"`
	Title        string            `json:"title"`
	Body         string            `json:"body"`
	TargetURL    *string           `json:"target_url,omitempty"`
	Labels       map[string]string `json:"labels,omitempty"`
	Actions      []Action          `json:"actions,omitempty"`
	EvidenceRef  *EvidenceRef      `json:"evidence_ref,omitempty"`
	Attrs        map[string]any    `json:"attrs,omitempty"`
	CreatedAt    string            `json:"created_at"`
}

type Verdict struct {
	Version             int      `json:"version"`
	EpisodeID           string   `json:"episode_id"`
	DispatchID          *string  `json:"dispatch_id,omitempty"`
	Verdict             string   `json:"verdict"`
	Summary             string   `json:"summary"`
	ActionsTaken        []string `json:"actions_taken,omitempty"`
	RecommendedNextStep *string  `json:"recommended_next_step,omitempty"`
	SessionURL          *string  `json:"session_url,omitempty"`
	SourcesChecked      []string `json:"sources_checked,omitempty"`
	CreatedAt           string   `json:"created_at"`
}

type Record struct {
	TsMs    uint64         `json:"ts_ms"`
	ID      *string        `json:"id,omitempty"`
	Level   Severity       `json:"level"`
	Service string         `json:"service"`
	Code    *string        `json:"code,omitempty"`
	TraceID *string        `json:"trace_id,omitempty"`
	Msg     string         `json:"msg"`
	Fields  map[string]any `json:"fields,omitempty"`
}

func validURL(u string) bool {
	return (strings.HasPrefix(u, "https://") || strings.HasPrefix(u, "http://")) && len(u) <= 1024
}

func (e *EvidenceRef) Validate() error {
	if strings.TrimSpace(e.Machine) == "" || len(e.Machine) > 128 {
		return errors.New("evidence_ref.machine must be non-empty")
	}
	if e.WindowMs[0] > e.WindowMs[1] {
		return errors.New("evidence_ref.window_ms start must be <= end")
	}
	if len(e.Hints) > 16 {
		return errors.New("too many evidence_ref.hints")
	}
	for _, h := range e.Hints {
		if strings.TrimSpace(h.Kind) == "" || len(h.Kind) > 64 {
			return errors.New("evidence_ref.hints[].kind must be non-empty")
		}
	}
	return nil
}

func (e *Event) Validate() error {
	if e.Version != ContractVersion {
		return fmt.Errorf("unsupported version %d", e.Version)
	}
	if len(strings.TrimSpace(e.ID)) < 8 || len(e.ID) > 128 {
		return errors.New("invalid id")
	}
	if strings.TrimSpace(e.Source) == "" || len(e.Source) > 128 {
		return errors.New("invalid source")
	}
	switch e.Tier {
	case TierL0, TierL1, TierL2, TierL3:
	default:
		return errors.New("invalid tier")
	}
	switch e.Kind {
	case KindAlert, KindIncident, KindChange, KindDeployment, KindDigest, KindHealth:
	default:
		return errors.New("invalid kind")
	}
	switch e.Severity {
	case SeverityTrace, SeverityDebug, SeverityInfo, SeverityWarning, SeverityError, SeverityCritical:
	default:
		return errors.New("invalid severity")
	}
	if strings.TrimSpace(e.Title) == "" || len(e.Title) > 256 {
		return errors.New("invalid title")
	}
	if strings.TrimSpace(e.Body) == "" || len(e.Body) > 4096 {
		return errors.New("invalid body")
	}
	if strings.TrimSpace(e.CreatedAt) == "" || len(e.CreatedAt) > 64 {
		return errors.New("invalid created_at")
	}
	if e.TargetURL != nil && !validURL(*e.TargetURL) {
		return errors.New("invalid target_url")
	}
	if len(e.Actions) > 8 {
		return errors.New("too many actions")
	}
	for _, a := range e.Actions {
		if strings.TrimSpace(a.Label) == "" || !validURL(a.URL) {
			return errors.New("invalid action")
		}
	}
	if e.EvidenceRef != nil {
		if err := e.EvidenceRef.Validate(); err != nil {
			return err
		}
	}
	return nil
}

func (v *Verdict) Validate() error {
	if v.Version != ContractVersion {
		return fmt.Errorf("unsupported version %d", v.Version)
	}
	if strings.TrimSpace(v.EpisodeID) == "" || len(v.EpisodeID) > 128 {
		return errors.New("invalid episode_id")
	}
	switch v.Verdict {
	case "resolved_by_ai", "suppress_noise", "escalate_human", "needs_approval":
	default:
		return errors.New("invalid verdict")
	}
	if strings.TrimSpace(v.Summary) == "" || len(v.Summary) > 2048 {
		return errors.New("invalid summary")
	}
	if strings.TrimSpace(v.CreatedAt) == "" {
		return errors.New("invalid created_at")
	}
	if v.SessionURL != nil && !validURL(*v.SessionURL) {
		return errors.New("invalid session_url")
	}
	return nil
}

// StripURLUserinfo redacts credentials embedded in http(s) URLs.
func StripURLUserinfo(raw string) string {
	for _, scheme := range []string{"https://", "http://"} {
		if strings.HasPrefix(raw, scheme) {
			rest := raw[len(scheme):]
			end := strings.IndexAny(rest, "/?#")
			if end == -1 {
				end = len(rest)
			}
			auth := rest[:end]
			if at := strings.LastIndex(auth, "@"); at >= 0 {
				return scheme + "[REDACTED]@" + rest[at+1:]
			}
		}
	}
	return raw
}

// Redact removes common secrets, bearer tokens, and URL credentials from log/event strings.
func Redact(input string) string {
	fields := strings.Fields(input)
	for i := 0; i < len(fields); i++ {
		if strings.EqualFold(fields[i], "bearer") && i+1 < len(fields) && len(fields[i+1]) >= 10 {
			fields[i+1] = "[REDACTED]"
			i++
			continue
		}
		tok := fields[i]
		if strings.HasPrefix(tok, "http://") || strings.HasPrefix(tok, "https://") {
			fields[i] = StripURLUserinfo(tok)
			continue
		}
		trimmed := strings.Trim(tok, `"'(),;`)
		redacted := false
		for _, pfx := range []string{"sk-", "ghp_", "gho_", "ghu_", "ghs_", "github_pat_", "xoxb-", "xoxp-", "AKIA"} {
			if strings.HasPrefix(trimmed, pfx) && len(trimmed) >= len(pfx)+12 {
				fields[i] = "[REDACTED]"
				redacted = true
				break
			}
		}
		if redacted {
			continue
		}
		for _, sep := range []string{"=", ":"} {
			if k, v, ok := strings.Cut(tok, sep); ok {
				lk := strings.ToLower(k)
				if (strings.Contains(lk, "token") || strings.Contains(lk, "secret") || strings.Contains(lk, "password") || strings.Contains(lk, "api_key") || strings.Contains(lk, "apikey")) && len(strings.Trim(v, `"'(),;`)) >= 6 {
					fields[i] = k + sep + "[REDACTED]"
					break
				}
			}
		}
	}
	return strings.Join(fields, " ")
}

type BudgetDecision string

const (
	BudgetAllow         BudgetDecision = "allow"
	BudgetDeduplicated  BudgetDecision = "deduplicated"
	BudgetQuotaExceeded BudgetDecision = "quota_exceeded"
)

// EpisodeBudget guards outbound event sinks against alert storms.
type EpisodeBudget struct {
	mu          sync.Mutex
	cooldownMs  uint64
	windowMs    uint64
	maxWrites   uint64
	windowStart uint64
	writes      uint64
	seen        map[string]uint64
}

func NewEpisodeBudget(cooldownMs, windowMs, maxWrites uint64) *EpisodeBudget {
	if windowMs == 0 {
		windowMs = 1
	}
	return &EpisodeBudget{
		cooldownMs: cooldownMs,
		windowMs:   windowMs,
		maxWrites:  maxWrites,
		seen:       make(map[string]uint64),
	}
}

func (b *EpisodeBudget) Admit(episodeKey string, nowMs uint64) BudgetDecision {
	b.mu.Lock()
	defer b.mu.Unlock()
	if nowMs-b.windowStart >= b.windowMs {
		b.windowStart = nowMs
		b.writes = 0
		for k, ts := range b.seen {
			if nowMs-ts >= b.cooldownMs {
				delete(b.seen, k)
			}
		}
	}
	if prev, ok := b.seen[episodeKey]; ok && nowMs-prev < b.cooldownMs {
		return BudgetDeduplicated
	}
	if b.writes >= b.maxWrites {
		return BudgetQuotaExceeded
	}
	b.writes++
	b.seen[episodeKey] = nowMs
	return BudgetAllow
}

// LocalSink is the extensible write-side port for local log storage.
type LocalSink interface {
	WriteRecord(rec Record) error
	Flush() error
}

// EventTransport is the extensible outbound delivery port for event-v1 envelopes.
type EventTransport interface {
	SendEvent(ctx context.Context, ev Event) error
}

// HTTPTransport posts event-v1 JSON to any HTTP webhook or Hermes ingress endpoint.
type HTTPTransport struct {
	Endpoint    string
	BearerToken string
	Client      *http.Client
}

func (t *HTTPTransport) SendEvent(ctx context.Context, ev Event) error {
	ev.Title = Redact(ev.Title)
	ev.Body = Redact(ev.Body)
	if err := ev.Validate(); err != nil {
		return err
	}
	payload, err := json.Marshal(ev)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, t.Endpoint, bytes.NewReader(payload))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Idempotency-Key", ev.ID)
	if t.BearerToken != "" {
		req.Header.Set("Authorization", "Bearer "+t.BearerToken)
	}
	client := t.Client
	if client == nil {
		client = &http.Client{Timeout: 5 * time.Second}
	}
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("event receiver returned HTTP %d", resp.StatusCode)
	}
	return nil
}

// UnixSocketTransport sends newline-delimited event-v1 JSON over a local Unix socket.
type UnixSocketTransport struct {
	SocketPath string
	Timeout    time.Duration
}

func (t *UnixSocketTransport) SendEvent(ctx context.Context, ev Event) error {
	ev.Title = Redact(ev.Title)
	ev.Body = Redact(ev.Body)
	if err := ev.Validate(); err != nil {
		return err
	}
	timeout := t.Timeout
	if timeout == 0 {
		timeout = 5 * time.Second
	}
	dialer := net.Dialer{Timeout: timeout}
	conn, err := dialer.DialContext(ctx, "unix", t.SocketPath)
	if err != nil {
		return err
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(timeout))
	payload, err := json.Marshal(ev)
	if err != nil {
		return err
	}
	payload = append(payload, '\n')
	if _, err := conn.Write(payload); err != nil {
		return err
	}
	line, err := bufio.NewReader(conn).ReadBytes('\n')
	if err != nil {
		return err
	}
	var ack struct {
		Accepted bool `json:"accepted"`
	}
	if err := json.Unmarshal(line, &ack); err != nil || !ack.Accepted {
		return fmt.Errorf("receiver rejected event: %s", strings.TrimSpace(string(line)))
	}
	return nil
}

// AppendWriter appends Clio NDJSON records directly to `active.jsonl` compatible with `clio` CLI.
type AppendWriter struct {
	mu   sync.Mutex
	path string
	file *os.File
	buf  *bufio.Writer
}

func OpenAppendWriter(dir string) (*AppendWriter, error) {
	if err := os.MkdirAll(dir, 0o750); err != nil {
		return nil, err
	}
	p := filepath.Join(dir, "active.jsonl")
	f, err := os.OpenFile(p, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		return nil, err
	}
	return &AppendWriter{path: p, file: f, buf: bufio.NewWriterSize(f, 16*1024)}, nil
}

func (w *AppendWriter) WriteRecord(rec Record) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	b, err := json.Marshal(rec)
	if err != nil {
		return err
	}
	if _, err := w.buf.Write(b); err != nil {
		return err
	}
	return w.buf.WriteByte('\n')
}

func (w *AppendWriter) Flush() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.buf.Flush()
}

func (w *AppendWriter) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if err := w.buf.Flush(); err != nil {
		_ = w.file.Close()
		return err
	}
	return w.file.Close()
}
