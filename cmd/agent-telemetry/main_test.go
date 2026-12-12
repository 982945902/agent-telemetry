package main

import (
	"bytes"
	"context"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"agent-telemetry/internal/sources"
	"agent-telemetry/internal/store"
	"agent-telemetry/internal/wire"
)

func TestOfflineReplay(t *testing.T) {
	path := filepath.Join(t.TempDir(), "events.db")
	ctx := context.Background()
	db, err := store.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	var events []wire.Event
	for i := 1; i <= 260; i++ {
		events = append(events, wire.Event{Schema: "1.0.0", Observation: sources.Observation{Source: "omp", ID: fmt.Sprint(i), RunID: "id", Name: "run.started", At: time.Now().UTC()}})
	}
	if err = db.Commit(ctx, events, nil); err != nil {
		t.Fatal(err)
	}
	if err = db.Close(); err != nil {
		t.Fatal(err)
	}
	var b bytes.Buffer
	run := func(args ...string) error {
		b.Reset()
		return execute(ctx, append([]string{"replay", "--db", path}, args...), &b)
	}
	if err := run("--run", "id", "--through", "259", "--after", "1"); err != nil || bytes.Count(b.Bytes(), []byte("\n")) != 258 || !strings.HasPrefix(b.String(), `{"seq":2,`) || strings.Contains(b.String(), `"seq":260,`) {
		t.Fatal("unexpected range", err)
	}
	if err := run("--limit", "1", "--after", "259"); err != nil || !strings.HasPrefix(b.String(), `{"seq":260,`) {
		t.Fatal("resume", err)
	}
	if err := run("--source", "other"); err != nil || b.Len() != 0 {
		t.Fatal("filter", err)
	}
	if err := run("--through", "262"); err == nil {
		t.Fatal("truncated snapshot accepted")
	}
}
