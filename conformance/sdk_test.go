package conformance

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"sync/atomic"
	"testing"
	"time"

	"agent-telemetry/internal/collector"
	"agent-telemetry/internal/store"
	"agent-telemetry/internal/wire"
	telemetry "agent-telemetry/sdk/go"
)

// Send identical observations through the actual language transports and collector.
func TestSDKRoundTrip(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	db, err := store.Open(filepath.Join(t.TempDir(), "journal.sqlite"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	server := httptest.NewServer(collector.Handler(db))
	defer server.Close()
	endpoint := server.URL + "/v1/logs"
	const trace = "0123456789abcdef0123456789abcdef"
	const span = "1234567812345678"
	const header = "00-" + trace + "-" + span + "-01"
	c, err := telemetry.New(telemetry.Config{Component: "go", Endpoint: endpoint, Version: "build1", ConfigHash: "config1"})
	if err != nil {
		t.Fatal(err)
	}
	run := telemetry.WithTraceParent(telemetry.WithRun(ctx, "cross-lang", "fixture"), header)
	run = telemetry.WithEventID(telemetry.WithParentRun(run, "root"), "once")
	data := map[string]any{"tool": "read", "duration_ms": 12, "ok": true}
	for range 2 {
		if !c.Event(run, telemetry.EventToolExecuted, data) {
			t.Fatal("go rejected valid record")
		}
	}
	if err := c.Close(ctx); err != nil || c.Dropped() != 0 {
		t.Fatalf("Go export: %v, lost %d", err, c.Dropped())
	}
	for _, args := range [][]string{
		{"node", "--input-type=module", "-e", `
import { createTelemetry, parseTraceParent } from './sdk/typescript/index.mjs'
import assert from 'node:assert/strict'
const client = createTelemetry({component:'typescript',version:'build1',configHash:'config1'})
const h = process.env.TRACEPARENT
for (const bad of [h+'-extra',h.replace(/^00/,'ff'),h.replace(/-\w{16}-01$/, '-0000000000000000-01')]) assert.equal(parseTraceParent(bad),undefined)
for (let i=0;i<2;i++) assert(client.event('tool.executed',{tool:'read',duration_ms:12,ok:true},
 {runId:'cross-lang',sessionId:'fixture',parentRunId:'root',eventId:'once',...parseTraceParent(h)}))
await client.close()
assert.equal(client.dropped,0)`},
		{"python3", "-B", "-c", `
from agent_telemetry import Telemetry, parse_traceparent
import os
client=Telemetry('python',version='build1',config_hash='config1')
h=os.environ['TRACEPARENT']
for bad in [h+'-extra','ff'+h[2:],h[:36]+'0'*16+h[52:]]:
    assert parse_traceparent(bad) is None
for _ in range(2):
    assert client.event('tool.executed',{'tool':'read','duration_ms':12,'ok':True},run_id='cross-lang',session_id='fixture',parent_run_id='root',event_id='once',**parse_traceparent(h))
assert client.close() and client.sent==2 and client.dropped==0`},
	} {
		cmd := exec.CommandContext(ctx, args[0], args[1:]...)
		cmd.Dir = ".."
		cmd.Env = append(os.Environ(), "PYTHONPATH=sdk/python", "AGENT_TELEMETRY_ENDPOINT="+endpoint, "TRACEPARENT="+header)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("%s: %v %s", args[0], err, out)
		}
	}
	p, err := db.Page(ctx, store.Filter{Run: "cross-lang", Session: "fixture", Limit: 10})
	if err != nil || len(p.Items) != 3 {
		t.Fatalf("round trip: %v, got %d", err, len(p.Items))
	}
	data["duration_ms"] = float64(12)
	for i, lang := range []string{"go", "typescript", "python"} {
		var e wire.Event
		if err := json.Unmarshal(p.Items[i].Event, &e); err != nil {
			t.Fatal(err)
		}
		if e.Name != "tool.executed" || e.Source != lang || e.ID != "once" || e.Scope != "agent-telemetry."+lang || e.InstanceID == "" || e.ConfigHash != "config1" || e.Version != "build1" || e.ParentRunID != "root" || e.TraceID != trace || e.SpanID != span || !reflect.DeepEqual(e.Data, data) {
			t.Fatalf("%s readback %+v", lang, e)
		}
	}
	list, err := db.Status(ctx)
	if err != nil || len(list) != 3 {
		t.Fatal(list, err)
	}
	for _, s := range list {
		if s.Accepted != 1 || s.Duplicates != 1 {
			t.Fatal(s)
		}
	}
}

func TestTypeScriptSDKCollectorRetry(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	db, err := store.Open(filepath.Join(t.TempDir(), "journal.sqlite"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	h := collector.Handler(db)
	var calls atomic.Int32
	failed := make(chan struct{}, 3)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if req.Method == http.MethodPost && calls.Add(1) != 2 {
			// Simulate a collector stalled before its write. Read the complete
			// batch and wait for the SDK's real transport timeout and disconnect.
			body, err := io.ReadAll(req.Body)
			if err != nil {
				t.Error(err)
				return
			}
			select {
			case <-req.Context().Done():
			case <-ctx.Done():
				t.Error("client did not cancel the stalled request")
				return
			}
			req.Body = io.NopCloser(bytes.NewReader(body))
			defer func() { failed <- struct{}{} }()
		}
		h.ServeHTTP(w, req)
	}))
	defer server.Close()
	cmd := exec.CommandContext(ctx, "node", "--input-type=module", "-e", `
import { createTelemetry } from './sdk/typescript/index.mjs'
import assert from 'node:assert/strict'
const client = createTelemetry({component:'typescript',timeoutMs:500})
assert(client.event('run.started', {}, {eventId:'recovered'}))
await client.flush()
assert.equal(client.dropped,0)
assert(client.event('run.started', {}, {eventId:'missing'}))
await client.close()
assert.equal(client.dropped,1)`)
	cmd.Dir = ".."
	cmd.Env = append(os.Environ(), "AGENT_TELEMETRY_ENDPOINT="+server.URL+"/v1/logs")
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("TypeScript retry: %v %s", err, out)
	}
	if calls.Load() != 4 {
		t.Fatalf("got %d attempts, want 4", calls.Load())
	}
	for range 3 {
		select {
		case <-failed:
		case <-ctx.Done():
			t.Fatal("stalled requests did not finish")
		}
	}
	resp, err := http.Get(server.URL + "/health")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var status struct {
		Counters map[string]uint64 `json:"since_start"`
		Reasons  map[string]uint64 `json:"write_failure_reasons"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&status); err != nil || status.Counters["write_failures"] != 0 || len(status.Reasons) != 0 {
		t.Fatal(status, err)
	}
	page, err := db.Page(ctx, store.Filter{Source: "typescript", Limit: 10})
	if err != nil || len(page.Items) != 2 {
		t.Fatal(page, err)
	}
	// Even when the client exhausts both attempts, a decoded batch can
	// still have committed. Verify both IDs and deduplication in the journal.
	seen := map[string]int{}
	for _, item := range page.Items {
		var event wire.Event
		if err := json.Unmarshal(item.Event, &event); err != nil {
			t.Fatal(err)
		}
		seen[event.ID]++
	}
	if seen["recovered"] != 1 || seen["missing"] != 1 {
		t.Fatal(seen)
	}
}
