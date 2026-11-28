package clio

import (
	"bufio"
	"context"
	"encoding/json"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func loadFixture(t *testing.T, name string) []byte {
	t.Helper()
	b, err := os.ReadFile(filepath.Join("..", "..", "contracts", "fixtures", name))
	if err != nil {
		t.Fatalf("read fixture %s: %v", name, err)
	}
	return b
}

func TestSharedFixtures(t *testing.T) {
	var okEv Event
	if err := json.Unmarshal(loadFixture(t, "valid-event-critical.json"), &okEv); err != nil {
		t.Fatal(err)
	}
	if err := okEv.Validate(); err != nil {
		t.Fatalf("expected valid event, got %v", err)
	}

	var badEv Event
	if err := json.Unmarshal(loadFixture(t, "invalid-event-empty-title.json"), &badEv); err != nil {
		t.Fatal(err)
	}
	if err := badEv.Validate(); err == nil {
		t.Fatal("expected invalid title error")
	}

	var v Verdict
	if err := json.Unmarshal(loadFixture(t, "valid-verdict.json"), &v); err != nil {
		t.Fatal(err)
	}
	if err := v.Validate(); err != nil {
		t.Fatalf("expected valid verdict, got %v", err)
	}
}

func TestRedactAndBudget(t *testing.T) {
	clean := Redact("Bearer secretvalue123456 api_key=sk-1234567890abcdef https://u:p@example.com/a")
	if strings.Contains(clean, "secretvalue123456") || strings.Contains(clean, "sk-1234567890abcdef") || strings.Contains(clean, "u:p@") {
		t.Fatalf("leak in redacted string: %s", clean)
	}
	b := NewEpisodeBudget(60_000, 3_600_000, 1)
	if got := b.Admit("ep1", 1000); got != BudgetAllow {
		t.Fatalf("expected allow, got %s", got)
	}
	if got := b.Admit("ep1", 2000); got != BudgetDeduplicated {
		t.Fatalf("expected deduplicated, got %s", got)
	}
	if got := b.Admit("ep2", 3000); got != BudgetQuotaExceeded {
		t.Fatalf("expected quota_exceeded, got %s", got)
	}
}

func TestUnixSocketTransport(t *testing.T) {
	sock := filepath.Join(t.TempDir(), "clio.sock")
	ln, err := net.Listen("unix", sock)
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	go func() {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		_, _ = bufio.NewReader(conn).ReadBytes('\n')
		_, _ = conn.Write([]byte("{\"accepted\":true}\n"))
	}()

	var ev Event
	if err := json.Unmarshal(loadFixture(t, "valid-event-critical.json"), &ev); err != nil {
		t.Fatal(err)
	}
	tx := &UnixSocketTransport{SocketPath: sock}
	if err := tx.SendEvent(context.Background(), ev); err != nil {
		t.Fatalf("send failed: %v", err)
	}
}
