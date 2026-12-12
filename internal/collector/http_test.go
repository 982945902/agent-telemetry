package collector

import (
	"context"
	"encoding/json"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"

	"agent-telemetry/internal/store"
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
