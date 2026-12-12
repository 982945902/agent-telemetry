package sources

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"
	"time"
)

func parsedFileLine(t *testing.T, source, line string) Observation {
	t.Helper()
	o, ok, err := ParseLine(source, []byte(line))
	if err != nil || !ok || o.Source != source || o.ID != "" {
		t.Fatalf("unexpected parse result %+v, %t, %v", o, ok, err)
	}
	b, err := json.Marshal(o)
	if err != nil || strings.Contains(string(b), "PRIVATE") {
		t.Fatalf("unsafe projection %s, %v", b, err)
	}
	return o
}

func TestFileJevTaskRating(t *testing.T) {
	task := parsedFileLine(t, "jev", `{"at":"2026-07-09T08:51:03.512Z","what":"task","id":"task-1","mode":"on","kind":"explore","path":"reuse","stop":"stop","adaptive":false,"trial":{"scope":"PRIVATE","outcomes":{"route":"skip","delegate":"hit","PRIVATE":"skip"}},"ms":94,"tools":2,"toolErrors":0,"modelCalls":3,"input":12,"output":13,"cacheRead":4,"cacheWrite":5,"jev":27,"delegate":43}`)
	want := map[string]any{
		"mode": "on", "kind": "explore", "path": "reuse", "stop": "stop", "adaptive": false,
		"duration_ms": int64(94), "tools": int64(2), "tool_errors": int64(0), "model_calls": int64(3),
		"input_tokens": int64(12), "output_tokens": int64(13), "cache_read": int64(4), "cache_write": int64(5),
		"jev_tokens": int64(27), "delegate_tokens": int64(43), "route_outcome": "skip", "delegate_outcome": "hit",
	}
	if task.Name != "jev.task" || task.RunID != "jev.task-1" || task.SessionID != "" || !task.At.Equal(time.Date(2026, 7, 9, 8, 51, 3, 512000000, time.UTC)) || !reflect.DeepEqual(task.Data, want) {
		t.Fatalf("task = %+v", task)
	}
	rating := parsedFileLine(t, "jev", `{"what":"rating","id":"task-1","rating":"fail","reason":"PRIVATE"}`)
	if rating.Name != "jev.rating" || rating.RunID != task.RunID || !rating.At.IsZero() || rating.Data["rating"] != "fail" {
		t.Fatalf("rating = %+v", rating)
	}
	for _, id := range []string{"PRIVATE / free text", strings.Repeat("a", 128)} {
		a := parsedFileLine(t, "jev", `{"what":"task","id":"`+id+`","ms":1}`)
		b := parsedFileLine(t, "jev", `{"what":"rating","id":"`+id+`","rating":"pass"}`)
		if a.RunID != b.RunID || !strings.HasPrefix(a.RunID, "jev.sha256.") || len(a.RunID) > 128 {
			t.Fatalf("task/rating join failed %q %q", a.RunID, b.RunID)
		}
	}
}

func TestFileJevCalls(t *testing.T) {
	call := parsedFileLine(t, "jev", `{"what":"route","ms":17,"sessionId":"sess-a","questions":2,"tokens":43,"strategy":"full","availableTools":25,"answers":{"PRIVATE":{"choice":"PRIVATE"}}}`)
	if call.Name != "jev.call" || call.SessionID != "sess-a" || call.RunID != "" || call.Data["operation"] != "route" || call.Data["tokens"] != int64(43) || call.Data["ok"] != true || call.Data["available_tools"] != int64(25) {
		t.Fatalf("route = %+v", call)
	}
	failed := parsedFileLine(t, "jev", `{"what":"prefetch","ms":0,"questions":4,"candidates":13,"searchMs":1,"stateBytes":120,"error":"PRIVATE","errorName":"PRIVATE"}`)
	if failed.Data["ok"] != false || failed.Data["search_ms"] != int64(1) || failed.Data["tokens"] != nil {
		t.Fatalf("prefetch = %+v", failed)
	}
	delegated := parsedFileLine(t, "jev", `{"what":"delegate","ms":12,"tracked":true,"tokens":{"total":55},"tools":["PRIVATE"],"assistantMessages":2}`)
	if delegated.Data["tokens"] != int64(55) || delegated.Data["tracked"] != true || delegated.Data["assistant_messages"] != int64(2) {
		t.Fatalf("delegate = %+v", delegated)
	}
}

func TestFileFoldportFormats(t *testing.T) {
	offers := parsedFileLine(t, "foldport", `2026/12/07 18:10:00 INFO foldport history offers issued request_id=r1 batch_id=r1 session=s1 profile=PRIVATE group="PRIVATE session=PRIVATE" offer_ids="[PRIVATE o2]"`)
	if offers.Name != "foldport.offers_issued" || offers.SessionID != "s1" || offers.Data["offers"] != int64(2) || offers.Data["request_id"] != "r1" || !offers.At.Equal(time.Date(2026, 12, 7, 18, 10, 0, 0, time.Local)) {
		t.Fatalf("offers = %+v", offers)
	}
	jsonOffers := parsedFileLine(t, "foldport", `{"msg":"foldport history offers issued","request_id":"r1","session":"s1","offer_ids":["o1","PRIVATE"]}`)
	if !reflect.DeepEqual(offers.Data, jsonOffers.Data) {
		t.Fatalf("JSON offers = %+v", jsonOffers)
	}
	summary := parsedFileLine(t, "foldport", `time=2026-12-07T18:15:00.000+08:00 level=INFO msg="foldport submitted summary batch applied" session=s1 reason=pressure folds=11 summary="PRIVATE \"session=PRIVATE\""`)
	if summary.Name != "foldport.summary_applied" || summary.Data["folds"] != int64(11) || summary.Data["reason"] != "pressure" || !summary.At.Equal(time.Date(2026, 12, 7, 10, 15, 0, 0, time.UTC)) {
		t.Fatalf("summary = %+v", summary)
	}
	provider := parsedFileLine(t, "foldport", `2026/12/07 18:10:05 INFO foldport provider call operation=tool_output_trim provider=magpie model=group/PRIVATE result=inline_fallback elapsed=200.1ms`)
	jsonProvider := parsedFileLine(t, "foldport", `{"time":"2026-12-07T18:10:05Z","msg":"foldport provider call","operation":"tool_output_trim","provider":"magpie","model":"group/PRIVATE","result":"inline_fallback","elapsed":200100000}`)
	if provider.Name != "foldport.provider_call" || !reflect.DeepEqual(provider.Data, jsonProvider.Data) || provider.Data["duration_ms"] != int64(200) || provider.Data["result"] != "inline_fallback" {
		t.Fatalf("provider = %+v, JSON = %+v", provider, jsonProvider)
	}
	for _, line := range []string{
		`2026/12/07 18:10:05 INFO foldport provider call operation=relay provider=magpie model=group/PRIVATE status=502`,
		`{"msg":"foldport provider call","operation":"relay","provider":"magpie","model":"group/PRIVATE","status":502}`,
	} {
		relay := parsedFileLine(t, "foldport", line)
		if relay.Name != "foldport.provider_call" || relay.Data["operation"] != "relay" || relay.Data["result"] != "http_502" || relay.Data["duration_ms"] != nil {
			t.Fatalf("unexpected relay outcome %+v", relay)
		}
	}
	restart := parsedFileLine(t, "foldport", `2026/12/07 18:19:30 Foldport listening on PRIVATE (net/http)`)
	if restart.Name != "foldport.started" || len(restart.Data) != 0 {
		t.Fatalf("restart = %+v", restart)
	}
}

func TestFileMagpieUsage(t *testing.T) {
	usage := parsedFileLine(t, "magpie", `{"t":"2026-12-07T18:10:05Z","agent":"omp","provider":"codex","req":"group/PRIVATE","served":"gpt-6","session":"PRIVATE / session","in":13,"out":2,"cache_read":400,"up_bytes":200,"plain_bytes":500,"ws":false,"status":200,"message":"PRIVATE"}`)
	if usage.Name != "magpie.usage" || usage.Data["channel"] != "main" || usage.Data["model"] != "gpt-6" || usage.Data["input_tokens"] != int64(13) || usage.Data["cache_read"] != int64(400) || usage.Data["ws"] != false || usage.At.IsZero() {
		t.Fatalf("usage = %+v", usage)
	}
	linked := parsedFileLine(t, "jev", `{"what":"result","sessionId":"PRIVATE / session","ms":9,"tokens":12}`)
	if linked.SessionID != usage.SessionID || !strings.HasPrefix(usage.SessionID, "sha256.") {
		t.Fatalf("session join failed %q %q", linked.SessionID, usage.SessionID)
	}
	side := parsedFileLine(t, "magpie", `{"agent":"omp","session":"omp-side-recap-0123456789abcdef0123456789abcdef0123456789abcdef","req":"small","out":5}`)
	if side.Data["channel"] != "side" || side.Data["purpose"] != "recap" || side.Data["model"] != "small" {
		t.Fatalf("side request = %+v", side)
	}
}

func TestFileIgnoredAndMalformed(t *testing.T) {
	for _, tc := range []struct {
		source, line string
		malformed    bool
	}{
		{"jev", "\n", false},
		{"jev", `{"what":"prefetch_skip","error":"PRIVATE"}`, false},
		{"jev", `{"what":"PRIVATE","ms":1,"tokens":2}`, false},
		{"foldport", `2026/12/07 18:15:00 INFO unrelated operation=history_summary`, false},
		{"foldport", `level=ERROR msg="unrelated" payload="foldport history offers issued"`, false},
		{"magpie", `{"unrelated":true}`, false},
		{"jev", `{"what":"task","id":"PRIVATE","ms":-1}`, true},
		{"jev", `{"what":"task","id":"a","ms":1,"input":9007199254740992}`, true},
		{"jev", `{"what":"rating","rating":"pass"}`, true},
		{"jev", `{"what":"rating","id":"a","rating":"PRIVATE"}`, true},
		{"jev", `{"what":"verify","ms":1,"tokens":"5"}`, true},
		{"jev", `{"what":"result","ms":1,"tokens":2} {}`, true},
		{"foldport", `INFO foldport history offers issued offer_ids="[PRIVATE]`, true},
		{"foldport", `INFO foldport submitted summary batch applied session=s1 folds=bad`, true},
		{"foldport", `INFO foldport provider call operation=history_summary result=original elapsed=-2ns`, true},
		{"foldport", `INFO foldport provider call operation=relay status=PRIVATE`, true},
		{"foldport", `INFO foldport provider call operation=relay status=600`, true},
		{"foldport", `INFO foldport provider call operation=relay result=generated`, true},
		{"foldport", `{"msg":"foldport history offers issued","offer_ids":[null]}`, true},
		{"magpie", `{"t":"PRIVATE","in":5}`, true},
		{"magpie", `{"in":1.5}`, true},
		{"magpie", `{"in":1,"ws":"false"}`, true},
		{"magpie", `{"t":"PRIVATE"`, true},
	} {
		o, ok, err := ParseLine(tc.source, []byte(tc.line))
		if ok || !reflect.DeepEqual(o, Observation{}) || (err != nil) != tc.malformed || (err != nil && strings.Contains(err.Error(), "PRIVATE")) {
			t.Errorf("%s %s produced %+v, %t, %v", tc.source, tc.line, o, ok, err)
		}
	}
}
