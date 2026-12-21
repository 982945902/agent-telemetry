package collector

import (
	"context"
	"database/sql"
	"encoding/json"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"agent-telemetry/internal/store"
	"agent-telemetry/internal/wire"
)

func TestLockedJournalRecovery(t *testing.T) {
	path := filepath.Join(t.TempDir(), "events.sqlite")
	db, err := store.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctl, err := sql.Open("sqlite3", path)
	if err != nil {
		t.Fatal(err)
	}
	defer ctl.Close()
	lock, err := ctl.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer lock.Rollback()
	if _, err = lock.Exec(`DELETE FROM events WHERE 0`); err != nil {
		t.Fatal(err)
	}
	q, err := openQueue(path + ".retry")
	if err != nil {
		t.Fatal(err)
	}
	defer q.db.Close()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	req := httptest.NewRequest("POST", "http://127.0.0.1:17321/v1/logs", strings.NewReader(sample)).WithContext(ctx)
	req.Header.Set("Content-Type", "application/json")
	resp := httptest.NewRecorder()
	handler(db, q).ServeHTTP(resp, req)
	if resp.Code != 200 || q.pending.Load() != 1 {
		t.Fatalf("locked admission: %d pending=%d", resp.Code, q.pending.Load())
	}
	var raw string
	if err = q.db.QueryRow(`SELECT body FROM pending`).Scan(&raw); err != nil || strings.Contains(raw, "SECRET") {
		t.Fatalf("projection failed: %v", err)
	}
	events, _, err := wire.Decode(strings.NewReader(sample))
	if err != nil {
		t.Fatal(err)
	}
	if err = q.enqueue(events); err != nil || q.pending.Load() != 1 {
		t.Fatalf("duplicate: %v pending=%d", err, q.pending.Load())
	}
	if err = lock.Rollback(); err != nil {
		t.Fatal(err)
	}
	if err = q.db.Close(); err != nil {
		t.Fatal(err)
	}
	h, stop, err := DurableHandler(db, path)
	if err != nil {
		t.Fatal(err)
	}
	defer stop()
	deadline := time.After(3 * time.Second)
	tick := time.NewTicker(10 * time.Millisecond)
	defer tick.Stop()
	for {
		select {
		case <-deadline:
			t.Fatal("queue did not recover after restart")
		case <-tick.C:
		}
		r := httptest.NewRecorder()
		h.ServeHTTP(r, httptest.NewRequest("GET", "http://127.0.0.1:17321/health", nil))
		var health struct {
			Through int            `json:"through"`
			Queue   map[string]int `json:"retry_queue"`
		}
		if err = json.Unmarshal(r.Body.Bytes(), &health); err != nil {
			t.Fatal(err)
		}
		if health.Through == 1 && health.Queue["pending_batches"] == 0 && health.Queue["replayed_since_start"] == 1 {
			break
		}
	}
}

func TestRetryCommitBeforeDelete(t *testing.T) {
	dir := t.TempDir()
	db, err := store.Open(filepath.Join(dir, "events"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	q, err := openQueue(filepath.Join(dir, "retry"))
	if err != nil {
		t.Fatal(err)
	}
	defer q.db.Close()
	events, _, err := wire.Decode(strings.NewReader(sample))
	if err != nil {
		t.Fatal(err)
	}
	if err = q.enqueue(events); err != nil {
		t.Fatal(err)
	}
	if _, err = q.db.Exec(`CREATE TRIGGER deny_delete BEFORE DELETE ON pending BEGIN SELECT RAISE(ABORT,'locked'); END`); err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if err = q.drainOne(ctx, db); err == nil || q.pending.Load() != 1 {
		t.Fatal("lost batch after failed deletion")
	}
	if n, err := db.HighWater(ctx); err != nil || n != 1 {
		t.Fatal(n, err)
	}
	if _, err = q.db.Exec(`DROP TRIGGER deny_delete`); err != nil {
		t.Fatal(err)
	}
	if err = q.drainOne(ctx, db); err != nil || q.pending.Load() != 0 {
		t.Fatal(err)
	}
	if n, err := db.HighWater(ctx); err != nil || n != 1 {
		t.Fatal(n, err)
	}
}
