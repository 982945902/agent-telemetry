package telemetry_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	telemetry "agent-telemetry/sdk/go"
)

const (
	traceID = "4bf92f3577b34da6a3ce929d0e0e4736"
	spanID  = "00f067aa0ba902b7"
	parent  = "00-" + traceID + "-" + spanID + "-01"
)

func client(t *testing.T, cfg telemetry.Config) *telemetry.Client {
	t.Helper()
	c, err := telemetry.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close(context.Background()) })
	return c
}

func tool() map[string]any {
	return map[string]any{"tool": "read", "duration_ms": 12, "ok": true}
}

type attr struct {
	Key   string
	Value map[string]any
}

func checkAttrs(t *testing.T, attrs []attr, want map[string]any) {
	t.Helper()
	for _, a := range attrs {
		v, ok := want[a.Key]
		kind := "stringValue"
		switch v.(type) {
		case bool:
			kind = "boolValue"
		case float64:
			kind = "doubleValue"
		}
		if a.Key == "agent.data.duration_ms" {
			kind = "intValue"
		}
		if !ok || len(a.Value) != 1 || a.Value[kind] != v {
			t.Errorf("unexpected attribute %v", a)
		}
		delete(want, a.Key)
	}
	if len(want) != 0 {
		t.Errorf("missing attributes %v", want)
	}
}

func TestWireAndRetry(t *testing.T) {
	t.Setenv("AGENT_TELEMETRY_ENDPOINT", "http://invalid.example/")
	var mu sync.Mutex
	var first []byte
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "POST" || r.URL.Path != "/v1/logs" || r.Header.Get("Content-Type") != "application/json" {
			t.Error("invalid OTLP request")
		}
		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Error(err)
		}
		mu.Lock()
		defer mu.Unlock()
		if calls.Add(1) == 1 {
			first = body
			w.WriteHeader(503)
			return
		}
		if !bytes.Equal(first, body) {
			t.Error("retry changed the payload")
		}
		io.WriteString(w, "{}")
	}))
	defer server.Close()
	c := client(t, telemetry.Config{Component: "example", Endpoint: server.URL + "/v1/logs", InstanceID: "i1", ConfigHash: "sha256:abc"})
	ctx := telemetry.WithRun(context.Background(), "cross-lang", "fixture")
	ctx = telemetry.WithEventID(telemetry.WithParentRun(ctx, "outer"), "event1")
	ctx = telemetry.WithTraceParent(ctx, parent)
	data := tool()
	if !c.Event(ctx, "tool.executed", data) {
		t.Fatal("event rejected")
	}
	data["tool"] = "changed"
	if err := c.Flush(ctx); err != nil || calls.Load() != 2 || c.Dropped() != 0 {
		t.Fatalf("flush %v, attempts %d, dropped %d", err, calls.Load(), c.Dropped())
	}
	mu.Lock()
	defer mu.Unlock()
	var doc struct {
		ResourceLogs []struct {
			Resource  struct{ Attributes []attr }
			ScopeLogs []struct {
				Scope      struct{ Name, Version string }
				LogRecords []struct {
					TimeUnixNano, EventName, TraceID, SpanID string
					Attributes                               []attr
				}
			}
		}
	}
	if err := json.Unmarshal(first, &doc); err != nil || len(doc.ResourceLogs) != 1 || len(doc.ResourceLogs[0].ScopeLogs) != 1 {
		t.Fatalf("bad envelope %v", err)
	}
	resource := doc.ResourceLogs[0]
	checkAttrs(t, resource.Resource.Attributes, map[string]any{
		"service.name": "example", "service.version": "unknown", "service.instance.id": "i1", "agent.config.hash": "sha256:abc",
	})
	s := resource.ScopeLogs[0]
	if s.Scope.Name != "agent-telemetry.go" || s.Scope.Version != "1.1.0" || len(s.LogRecords) != 1 {
		t.Fatal("bad scope")
	}
	r := s.LogRecords[0]
	if ns, err := strconv.ParseInt(r.TimeUnixNano, 10, 64); err != nil || ns <= 0 || r.TraceID != traceID || r.SpanID != spanID || r.EventName != "tool.executed" {
		t.Fatal("bad log record")
	}
	checkAttrs(t, r.Attributes, map[string]any{
		"agent.event.id": "event1", "agent.schema.version": telemetry.SchemaVersion, "agent.run.id": "cross-lang",
		"agent.parent_run.id": "outer", "agent.session.id": "fixture", "agent.data.tool": "read",
		"agent.data.duration_ms": "12", "agent.data.ok": true,
	})
}

func TestRejectUnsafeEvents(t *testing.T) {
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		body, _ := io.ReadAll(r.Body)
		if len(regexp.MustCompile(`"stringValue":"[0-9a-f]{32}"`).FindAll(body, -1)) != 2 ||
			!bytes.Contains(body, []byte(`"boolValue":false`)) || !bytes.Contains(body, []byte(`"doubleValue":0`)) {
			t.Error("missing automatic IDs or zero-valued fields")
		}
		io.WriteString(w, "{}")
	}))
	defer server.Close()
	t.Setenv("AGENT_TELEMETRY_ENDPOINT", server.URL)
	c := client(t, telemetry.Config{Component: "test"})
	ctx := context.Background()
	var rejected uint64
	reject := func(ctx context.Context, name string, fields map[string]any) {
		t.Helper()
		if c.Event(ctx, name, fields) {
			t.Error("accepted invalid input")
		}
		rejected++
	}
	for _, v := range []any{nil, "12", true, -1, 0.25, uint64(1 << 53), math.Inf(1), math.NaN()} {
		data := tool()
		data["duration_ms"] = v
		reject(ctx, "tool.executed", data)
	}
	data := tool()
	data["prompt"] = true
	reject(ctx, "tool.executed", data)
	delete(data, "ok")
	reject(ctx, "tool.executed", data)
	reject(ctx, "tool.executed", nil)
	data = tool()
	data["tool"] = "/private/file"
	reject(ctx, "tool.executed", data)
	reject(ctx, "unknown.event", nil)
	reject(ctx, "experimental.", nil)
	reject(ctx, "experimental.metric", map[string]any{"name": "read"})
	reject(ctx, "experimental.metric", map[string]any{"bad.key": false})
	many := map[string]any{}
	for i := range 33 {
		many["k"+strconv.Itoa(i)] = i
	}
	reject(ctx, "experimental.metric", many)
	for _, header := range []string{"", "ff" + parent[2:], strings.ToUpper(parent), parent + "-extra", parent[:53] + "zz",
		strings.Replace(parent, traceID, strings.Repeat("0", 32), 1), strings.Replace(parent, spanID, strings.Repeat("0", 16), 1)} {
		reject(telemetry.WithTraceParent(ctx, header), "tool.executed", tool())
	}
	reject(telemetry.WithTrace(ctx, "", spanID), "tool.executed", tool())
	reject(telemetry.WithEventID(ctx, "private value"), "tool.executed", tool())
	reject(telemetry.WithRun(ctx, "run", "bad/session"), "tool.executed", tool())
	if !c.Event(telemetry.WithTrace(ctx, traceID, ""), "experimental.metric", map[string]any{"ok": false, "x": 0.0}) {
		t.Fatal("valid metric rejected")
	}
	if err := c.Close(ctx); err != nil || calls.Load() != 1 || c.Dropped() != rejected {
		t.Fatalf("close %v, calls %d, dropped %d", err, calls.Load(), c.Dropped())
	}
}

func TestLoopbackOnly(t *testing.T) {
	for _, endpoint := range []string{"http://localhost", "http://127.0.0.2", "https://127.0.0.1", "http://127.0.0.1:65536", "http://::1", "http://[::1%25zone]", "http://127.0.0.1@remote", "http://secret@127.0.0.1", "http://127.0.0.1/?secret"} {
		c, err := telemetry.New(telemetry.Config{Component: "test", Endpoint: endpoint})
		if err == nil {
			c.Close(context.Background())
			t.Error("accepted unsafe endpoint")
		} else if strings.Contains(err.Error(), "secret") {
			t.Error("reported sensitive configuration")
		}
	}
	client(t, telemetry.Config{Component: "test", Endpoint: "http://[::1]:17321/v1/logs"})
}

func TestNoRedirectOrPermanentRetry(t *testing.T) {
	for _, status := range []int{307, 400, 500, 200} {
		var calls atomic.Int32
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			calls.Add(1)
			w.Header().Set("Location", "/other")
			w.WriteHeader(status)
			io.WriteString(w, `{"partialSuccess":{"rejectedLogRecords":"1","errorMessage":"private"}}`)
		}))
		c := client(t, telemetry.Config{Component: "test", Endpoint: server.URL})
		ctx := context.Background()
		c.Event(ctx, "tool.executed", tool())
		err := c.Close(ctx)
		server.Close()
		if !errors.Is(err, telemetry.ErrExport) || calls.Load() != 1 || c.Dropped() != 1 {
			t.Errorf("status %d, error %v, requests %d, dropped %d", status, err, calls.Load(), c.Dropped())
		}
	}
}

func TestQueueAndCancellation(t *testing.T) {
	started := make(chan struct{}, 1)
	release := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		started <- struct{}{}
		<-release
		io.WriteString(w, "{}")
	}))
	defer server.Close()
	defer close(release)
	c := client(t, telemetry.Config{Component: "test", Endpoint: server.URL, QueueSize: 1})
	ctx := context.Background()
	emit := func() bool { return c.Event(ctx, "tool.executed", tool()) }
	if !emit() {
		t.Fatal("first event rejected")
	}
	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("export did not start")
	}
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if c.Flush(cancelled) != context.Canceled || !emit() || emit() {
		t.Fatal("flush blocked, closed the client or exceeded queue capacity")
	}
	if c.Close(cancelled) != context.Canceled || emit() || c.Close(ctx) != telemetry.ErrExport || c.Dropped() != 4 {
		t.Fatalf("incorrect shutdown or loss accounting, dropped %d", c.Dropped())
	}
}

func TestConcurrentShutdown(t *testing.T) {
	var delivered atomic.Uint64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		delivered.Add(uint64(bytes.Count(body, []byte(`"eventName":"tool.executed"`))))
		io.WriteString(w, "{}")
	}))
	defer server.Close()
	c := client(t, telemetry.Config{Component: "test", Endpoint: server.URL})
	ctx := context.Background()
	data := tool()
	c.Event(ctx, "tool.executed", data)
	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 20 {
				c.Event(ctx, "tool.executed", data)
			}
			if c.Flush(ctx) != nil || c.Close(ctx) != nil {
				t.Error("shutdown failed")
			}
		}()
	}
	wg.Wait()
	if delivered.Load() == 0 || delivered.Load()+c.Dropped() != 161 {
		t.Fatalf("delivered %d, dropped %d", delivered.Load(), c.Dropped())
	}
}
