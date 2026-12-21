package collector

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"fmt"
	"log"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"

	"github.com/mattn/go-sqlite3"

	"agent-telemetry/internal/store"
	"agent-telemetry/internal/wire"
)

const sample = `{"resourceLogs":[{"resource":{"attributes":[{"key":"service.name","value":{"stringValue":"demo"}},{"key":"private","value":{"stringValue":"SECRET"}}]},"scopeLogs":[{"logRecords":[{"eventName":"run.started","timeUnixNano":"1761111111000000000","body":{"stringValue":"SECRET"},"attributes":[{"key":"agent.event.id","value":{"stringValue":"evt-1"}},{"key":"agent.schema.version","value":{"stringValue":"1.2.0"}},{"key":"agent.data.future","value":{"stringValue":"SECRET"}},{"key":"agent.data.model","value":{"stringValue":"small"}}]}]}]}]}`

func TestReceiverProjectionAndBoundary(t *testing.T) {
	db, err := store.Open(filepath.Join(t.TempDir(), "journal.sqlite"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	h := Handler(db)
	send := func(path, body, host, origin, ctype string, want int) string {
		t.Helper()
		method := "POST"
		if body == "" {
			method = "GET"
		}
		req := httptest.NewRequest(method, "http://127.0.0.1:17321"+path, strings.NewReader(body))
		if host != "" {
			req.Host = host
		}
		req.Header.Set("Origin", origin)
		req.Header.Set("Content-Type", ctype)
		resp := httptest.NewRecorder()
		h.ServeHTTP(resp, req)
		if resp.Code != want {
			t.Fatalf("%s: %d instead of %d", path, resp.Code, want)
		}
		return resp.Body.String()
	}
	for _, body := range []string{"{}", sample + "{}", strings.Replace(sample, "1.2.0", "2.0.0", 1), strings.Replace(sample, "1.2.0", "1.0.0", 1), strings.Replace(sample, "run.started", "tool.executed", 1)} {
		send("/v1/logs", body, "", "", "application/json", 400)
	}
	send("/v1/logs", sample, "", "", "text/plain", 415)
	send("/v1/logs", strings.Repeat("x", maxBody+1), "", "", "application/json", 413)
	send("/v1/logs", sample, "", "https://example.org", "application/json", 403)
	send("/v1/events", "", "example.org:17321", "", "", 403)
	send("/v1/logs", sample, "", "", "application/json", 200)
	result := send("/v1/events?source=demo&limit=1", "", "", "", "", 200)
	if strings.Contains(result, "SECRET") || strings.Contains(result, "future") || !strings.Contains(result, `"model":"small"`) {
		t.Fatalf("privacy projection: %s", result)
	}
	for _, q := range []string{"?limit=513", "?after=2&through=1", "?run=bad%20id", "?limit=1&limit=2", "?typo=1"} {
		send("/v1/events"+q, "", "", "", "", 400)
	}
	var status struct {
		Through  int            `json:"through"`
		Counters map[string]int `json:"since_start"`
	}
	if err := json.Unmarshal([]byte(send("/health", "", "", "", "", 200)), &status); err != nil || status.Through != 1 || status.Counters["rejected_batches"] != 7 || status.Counters["ignored_fields"] != 1 {
		t.Fatal(status, err)
	}
	if n, err := db.HighWater(context.Background()); n != 1 || err != nil {
		t.Fatal(n, err)
	}
}

func TestWriteFailureDiagnosticsAndReplay(t *testing.T) {
	path := filepath.Join(t.TempDir(), "journal.sqlite")
	db, err := store.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	h := Handler(db)
	var logs bytes.Buffer
	originalOutput := log.Writer()
	log.SetOutput(&logs)
	t.Cleanup(func() { log.SetOutput(originalOutput) })

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	send := func(ctx context.Context, body string, want int) {
		t.Helper()
		req := httptest.NewRequest("POST", "http://127.0.0.1:17321/v1/logs", strings.NewReader(body)).WithContext(ctx)
		req.Header.Set("Content-Type", "application/json")
		resp := httptest.NewRecorder()
		h.ServeHTTP(resp, req)
		if resp.Code != want {
			t.Fatalf("got %d, want %d", resp.Code, want)
		}
	}
	missing := strings.Replace(sample, "evt-1", "evt-2", 1)
	control, err := sql.Open("sqlite3", path)
	if err != nil {
		t.Fatal(err)
	}
	defer control.Close()
	if _, err := control.Exec(`CREATE TRIGGER deny_insert BEFORE INSERT ON events BEGIN SELECT RAISE(ABORT, 'blocked'); END`); err != nil {
		t.Fatal(err)
	}
	send(context.Background(), sample, 503)
	send(context.Background(), missing, 503)
	if _, err := control.Exec(`DROP TRIGGER deny_insert`); err != nil {
		t.Fatal(err)
	}
	send(ctx, sample, 200)
	send(context.Background(), sample, 200) // lost acknowledgement retry

	// Failed IDs stay correlatable, and neither the event contents nor raw
	// IDs are copied to the collector log.
	logged := logs.String()
	for _, id := range []string{"evt-1", "evt-2"} {
		key := fmt.Sprintf("%x", sha256.Sum256([]byte("demo\x00"+id)))
		if !strings.Contains(logged, "event_keys="+key) || strings.Contains(logged, id) {
			t.Fatalf("missing or unredacted failure identity: %s", logged)
		}
	}
	if strings.Count(logged, "reason=sqlite_19") != 2 || strings.Contains(logged, "SECRET") {
		t.Fatalf("unexpected diagnostics: %s", logged)
	}

	resp := httptest.NewRecorder()
	h.ServeHTTP(resp, httptest.NewRequest("GET", "http://127.0.0.1:17321/health", nil))
	var status struct {
		Through  int               `json:"through"`
		Counters map[string]uint64 `json:"since_start"`
		Reasons  map[string]uint64 `json:"write_failure_reasons"`
	}
	if err := json.Unmarshal(resp.Body.Bytes(), &status); err != nil || status.Through != 1 || status.Counters["write_failures"] != 2 || status.Reasons["sqlite_19"] != 2 {
		t.Fatal(status, err)
	}
	page, err := db.Page(context.Background(), store.Filter{Limit: 10})
	if err != nil || len(page.Items) != 1 {
		t.Fatal(page, err)
	}
	var event wire.Event
	if err := json.Unmarshal(page.Items[0].Event, &event); err != nil || event.ID != "evt-1" || event.Source != "demo" {
		t.Fatal(event, err)
	}
}

func TestFailureReason(t *testing.T) {
	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	for _, tc := range []struct {
		ctx    context.Context
		err    error
		reason string
		code   int
	}{
		{canceled, sql.ErrTxDone, "context_canceled", 0},
		{context.Background(), context.DeadlineExceeded, "context_deadline_exceeded", 0},
		{context.Background(), sqlite3.Error{Code: sqlite3.ErrBusy, ExtendedCode: sqlite3.ErrBusySnapshot}, "sqlite_5", int(sqlite3.ErrBusySnapshot)},
		{context.Background(), sqlite3.Error{Code: sqlite3.ErrFull}, "sqlite_13", 0},
	} {
		reason, code := failureReason(tc.ctx, tc.err)
		if reason != tc.reason || code != tc.code {
			t.Errorf("%v: got %s/%d, want %s/%d", tc.err, reason, code, tc.reason, tc.code)
		}
	}
}
