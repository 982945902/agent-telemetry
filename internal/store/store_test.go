package store

import (
	"context"
	"math"
	"path/filepath"
	"testing"
	"time"

	"agent-telemetry/internal/sources"
	"agent-telemetry/internal/wire"
)

func TestCursorRollbackRestartAndFrozenReplay(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "journal #1.sqlite")
	db, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	event := func(id string) wire.Event {
		return wire.Event{Observation: sources.Observation{ID: id, Name: "run.started", Source: "omp", RunID: "a", At: time.Now().UTC(), Data: map[string]any{}}, Schema: "1.0.0"}
	}
	cp := &Checkpoint{Source: "omp", Cursor: "2", State: "ok"}
	rows := []wire.Event{event("1"), event("2")}
	if err = db.Commit(ctx, rows, cp); err != nil {
		t.Fatal(err)
	}
	bad := event("broken")
	bad.Data["n"] = math.NaN()
	cp.Cursor = "4"
	if err = db.Commit(ctx, []wire.Event{event("3"), bad}, cp); err == nil {
		t.Fatal("partly invalid page committed")
	}
	if err = db.Close(); err != nil {
		t.Fatal(err)
	}
	db, err = Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if cursor, err := db.Cursor(ctx, "omp"); err != nil || cursor != "2" {
		t.Fatal(cursor, err)
	}
	if err = db.Commit(ctx, rows, nil); err != nil {
		t.Fatal(err)
	}
	reader, err := ReadOnly(path)
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	page, err := reader.Page(ctx, Filter{Limit: 1})
	if err != nil || !page.More || page.Through != 2 || page.Next != 1 || len(page.Items) != 1 {
		t.Fatal(page, err)
	}
	if err = db.Commit(ctx, []wire.Event{event("3")}, nil); err != nil {
		t.Fatal(err)
	}
	next, err := reader.Page(ctx, Filter{Limit: 10, Through: page.Through, After: page.Next})
	if err != nil || next.More || next.Next != 2 || len(next.Items) != 1 || next.Items[0].Seq != 2 {
		t.Fatal(next, err)
	}
	blank, err := reader.Page(ctx, Filter{Limit: 1, Run: "missing"})
	if err != nil || blank.More || blank.Next != 3 || len(blank.Items) != 0 {
		t.Fatal(blank, err)
	}
	status, err := reader.Status(ctx)
	if err != nil || len(status) != 1 || status[0].Duplicates != 2 || status[0].Accepted != 3 {
		t.Fatal(status, err)
	}
}
