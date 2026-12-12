package sources

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"
)

var (
	errFileRecord = errors.New("malformed telemetry record")
	fileToken     = regexp.MustCompile(`^[a-zA-Z0-9_][a-zA-Z0-9._:-]{0,127}$`)
)

// ParseLine projects one producer record onto an explicit set of telemetry fields.
// Never expose parser errors containing input. Event identity belongs to the tailer.
func ParseLine(source string, line []byte) (Observation, bool, error) {
	line = bytes.TrimSpace(line)
	if len(line) == 0 {
		return Observation{}, false, nil
	}
	r := fileRecord{Observation: Observation{Source: source, Data: make(map[string]any)}}
	if source == "foldport" && line[0] != '{' {
		if !r.foldText(string(line)) {
			return Observation{}, false, nil
		}
	} else {
		dec := json.NewDecoder(bytes.NewReader(line))
		dec.UseNumber()
		if dec.Decode(&r.fields) != nil || r.fields == nil || dec.InputOffset() != int64(len(line)) {
			return Observation{}, false, errFileRecord
		}
	}
	switch source {
	case "jev":
		r.jev()
	case "foldport":
		r.foldport()
	case "magpie":
		r.magpie()
	default:
		return Observation{}, false, errors.New("unknown telemetry file source")
	}
	if r.invalid {
		return Observation{}, false, errFileRecord
	}
	if r.Name == "" {
		return Observation{}, false, nil
	}
	return r.Observation, true, nil
}

// Accumulate validation failures and discard the entire projection on any error.
type fileRecord struct {
	Observation
	fields  map[string]any
	invalid bool
}

func (r *fileRecord) text(key string) string {
	v, exists := r.fields[key]
	s, ok := v.(string)
	if exists && !ok {
		r.invalid = true
	}
	return s
}

func (r *fileRecord) timestamp(key string) {
	if _, exists := r.fields[key]; exists {
		at, err := time.Parse(time.RFC3339Nano, r.text(key))
		if err != nil {
			r.invalid = true
		}
		r.At = at
	}
}

func fileID(s string) string {
	if s == "" || fileToken.MatchString(s) {
		return s
	}
	return fileHash(s)
}

func fileHash(s string) string {
	sum := sha256.Sum256([]byte(s))
	return "sha256." + hex.EncodeToString(sum[:])
}

func (r *fileRecord) label(name, value string) {
	if value != "" {
		r.Data[name] = fileID(value)
	}
}

func (r *fileRecord) enum(name, value string, allowed ...string) {
	if value == "" {
		return
	}
	if !slices.Contains(allowed, value) {
		r.invalid = true
		return
	}
	r.Data[name] = value
}

func (r *fileRecord) flag(key string) {
	if v, exists := r.fields[key]; exists {
		b, ok := v.(bool)
		if !ok {
			r.invalid = true
		}
		r.Data[key] = b
	}
}

func (r *fileRecord) count(key, name string) {
	v, exists := r.fields[key]
	if !exists {
		return
	}
	n, ok := v.(json.Number)
	i, err := n.Int64()
	if !ok || err != nil || i < 0 || i > 9007199254740991 {
		r.invalid = true
		return
	}
	r.Data[name] = i
}

func (r *fileRecord) jev() {
	what := r.text("what")
	switch what {
	case "task", "rating":
		id := r.text("id")
		if id == "" {
			r.invalid = true
		}
		if len(id) > 128-len("jev.") || !fileToken.MatchString(id) {
			id = fileHash(id)
		}
		r.RunID = "jev." + id
		r.Name = "jev." + what
		if what == "rating" {
			r.enum("rating", r.text("rating"), "pass", "fail")
			if r.Data["rating"] == nil {
				r.invalid = true
			}
		} else {
			r.jevTask()
		}
	case "route", "prefetch", "delegate", "grep_rank", "search_rank", "executor_step", "tool_search", "tool_call", "result", "verify":
		r.Name = "jev.call"
		r.Data["operation"] = what
		_, failed := r.fields["error"]
		_, named := r.fields["errorName"]
		if failed {
			r.text("error")
		}
		if named {
			r.text("errorName")
		}
		r.Data["ok"] = !failed && !named
		// Delegate success records contain SessionStats.tokens instead of a scalar.
		if tokens, ok := r.fields["tokens"].(map[string]any); ok && what == "delegate" {
			r.fields["tokens"] = tokens["total"]
		}
		r.count("tokens", "tokens")
		if !failed && !named && r.Data["tokens"] == nil {
			r.invalid = true
		}
		r.count("questions", "questions")
		r.count("files", "files")
		r.count("candidates", "candidates")
		r.count("searchMs", "search_ms")
		r.count("stateBytes", "state_bytes")
		r.count("availableTools", "available_tools")
		r.count("assistantMessages", "assistant_messages")
		r.flag("tracked")
		r.enum("strategy", r.text("strategy"), "compact", "full")
	default:
		return
	}
	if what != "rating" {
		r.count("ms", "duration_ms")
		if r.Data["duration_ms"] == nil {
			r.invalid = true
		}
	}
	r.SessionID = fileID(r.text("sessionId"))
	r.timestamp("at")
}

func (r *fileRecord) jevTask() {
	r.enum("mode", r.text("mode"), "on", "log", "off")
	r.enum("kind", r.text("kind"), "answer", "explore", "change", "run", "unclear", "unknown")
	r.enum("path", r.text("path"), "direct", "route", "prefetch", "delegate", "reuse")
	r.enum("stop", r.text("stop"), "unknown", "stop", "length", "toolUse", "error", "aborted")
	r.flag("adaptive")
	r.count("modelCalls", "model_calls")
	r.count("tools", "tools")
	r.count("toolErrors", "tool_errors")
	r.count("input", "input_tokens")
	r.count("output", "output_tokens")
	r.count("cacheRead", "cache_read")
	r.count("cacheWrite", "cache_write")
	r.count("jev", "jev_tokens")
	r.count("delegate", "delegate_tokens")
	trial, _ := r.fields["trial"].(map[string]any)
	outcomes, _ := trial["outcomes"].(map[string]any)
	for _, stage := range []string{"route", "prefetch", "delegate"} {
		if v, exists := outcomes[stage]; exists {
			outcome, ok := v.(string)
			if !ok || outcome == "" {
				r.invalid = true
			}
			r.enum(stage+"_outcome", outcome, "hit", "miss", "skip")
		}
	}
}

func (r *fileRecord) magpie() {
	r.count("in", "input_tokens")
	r.count("out", "output_tokens")
	r.count("cache_read", "cache_read")
	r.count("cache_write", "cache_write")
	r.count("up_bytes", "up_bytes")
	r.count("plain_bytes", "plain_bytes")
	r.count("status", "status")
	if len(r.Data) == 0 {
		return
	}
	r.Name = "magpie.usage"
	r.timestamp("t")
	r.flag("ws")
	agent, session, req := r.text("agent"), r.text("session"), r.text("req")
	r.SessionID = fileID(session)
	r.label("agent", agent)
	r.label("provider", r.text("provider"))
	r.label("requested_model", req)
	model := r.text("served")
	if model == "" {
		model = req
	}
	r.label("model", model)
	r.Data["channel"] = "other"
	if agent == "omp" && session != "" {
		switch {
		case strings.HasPrefix(session, "omp-side-"):
			r.Data["channel"] = "side"
			r.Data["purpose"] = "unknown"
			for _, purpose := range []string{"composer-prediction", "recap", "task-completion-probe", "other"} {
				if key, ok := strings.CutPrefix(session, "omp-side-"+purpose+"-"); ok && len(key) == 48 && strings.Trim(key, "0123456789abcdef") == "" {
					r.Data["purpose"] = purpose
					break
				}
			}
		case strings.HasPrefix(session, "omp-advisor-"):
			r.Data["channel"] = "advisor"
		default:
			r.Data["channel"] = "main"
		}
	} else if agent == "omp" || agent == "Go-http-client" {
		lower := strings.ToLower(req)
		if strings.Contains(lower, "foldport") || strings.Contains(lower, "jev") {
			r.Data["channel"] = "aux"
		} else if agent == "omp" {
			r.Data["channel"] = "side"
			r.Data["purpose"] = "unknown"
		}
	}
}

const (
	foldOffers   = "foldport history offers issued"
	foldSummary  = "foldport submitted summary batch applied"
	foldProvider = "foldport provider call"
	foldStart    = "Foldport listening on "
)

// foldText accepts both log/slog's default handler (local log prefix and bare
// message) and TextHandler (key=value including msg). Consume whole quoted
// values so a field-looking substring in an unrelated value cannot be matched.
func (r *fileRecord) foldText(line string) bool {
	r.fields = make(map[string]any)
	if !strings.HasPrefix(line, "time=") && !strings.HasPrefix(line, "level=") && !strings.HasPrefix(line, "msg=") {
		var stamp string
		if len(line) > 10 && line[4] == '/' && line[7] == '/' {
			date, rest, _ := strings.Cut(line, " ")
			clock, rest, _ := strings.Cut(rest, " ")
			stamp, line = date+" "+clock, rest
		}
		line = strings.TrimPrefix(line, "INFO ")
		if strings.HasPrefix(line, foldStart) {
			r.fields["msg"], line = foldStart, ""
		} else {
			for _, msg := range []string{foldOffers, foldSummary, foldProvider} {
				if line == msg || strings.HasPrefix(line, msg+" ") {
					r.fields["msg"], line = msg, line[len(msg):]
					break
				}
			}
		}
		if r.fields["msg"] == nil {
			return false
		}
		if stamp != "" {
			at, err := time.ParseInLocation("2006/01/02 15:04:05", stamp, time.Local)
			r.At, r.invalid = at, err != nil
		}
	}
	for line = strings.TrimSpace(line); line != ""; line = strings.TrimSpace(line) {
		key, rest, ok := strings.Cut(line, "=")
		if !ok || key == "" || strings.ContainsAny(key, " \t") {
			r.invalid = true
			break
		}
		var value string
		if strings.HasPrefix(rest, `"`) {
			quoted, err := strconv.QuotedPrefix(rest)
			if err != nil {
				r.invalid = true
				break
			}
			value, err = strconv.Unquote(quoted)
			if err != nil {
				r.invalid = true
				break
			}
			line = rest[len(quoted):]
			if line != "" && line[0] != ' ' && line[0] != '\t' {
				r.invalid = true
				break
			}
		} else {
			value, line, _ = strings.Cut(rest, " ")
		}
		if key == "folds" || key == "status" {
			r.fields[key] = json.Number(value)
		} else {
			r.fields[key] = value
		}
	}
	return true
}

func (r *fileRecord) foldport() {
	msg := r.text("msg")
	switch {
	case strings.HasPrefix(msg, foldStart):
		r.Name = "foldport.started"
	case msg == foldOffers:
		r.Name = "foldport.offers_issued"
		switch ids := r.fields["offer_ids"].(type) {
		case []any:
			for _, id := range ids {
				if s, ok := id.(string); !ok || s == "" {
					r.invalid = true
				}
			}
			r.Data["offers"] = int64(len(ids))
		case string:
			if !strings.HasPrefix(ids, "[") || !strings.HasSuffix(ids, "]") {
				r.invalid = true
				return
			}
			r.Data["offers"] = int64(len(strings.Fields(ids[1 : len(ids)-1])))
		default:
			r.invalid = true
		}
	case msg == foldSummary:
		r.Name = "foldport.summary_applied"
		r.count("folds", "folds")
		if r.Data["folds"] == nil {
			r.invalid = true
		}
		r.enum("reason", r.text("reason"), "pressure", "max_delay", "window_unknown", "turn_boundary", "immediate", "compaction")
	case msg == foldProvider:
		r.Name = "foldport.provider_call"
		operation := r.text("operation")
		if operation == "relay" {
			// The gateway logs HTTP response headers. A 200 does not imply a completed stream.
			status, ok := r.fields["status"].(json.Number)
			code, err := status.Int64()
			if !ok || err != nil || code < 100 || code > 599 || len(status) != 3 {
				r.invalid = true
				return
			}
			r.Data["operation"] = operation
			r.Data["result"] = "http_" + status.String()
		} else {
			r.enum("operation", operation, "history_summary", "tool_output_trim", "jev_first_view", "planner")
			r.enum("result", r.text("result"), "generated", "original", "inline_fallback", "trimmed", "ranges", "inline", "selected", "model", "model-partial", "fallback", "cancelled")
		}
		if r.Data["operation"] == nil || r.Data["result"] == nil {
			r.invalid = true
		}
		r.label("provider", r.text("provider"))
		r.label("model", r.text("model"))
		if elapsed, ok := r.fields["elapsed"]; ok {
			var d time.Duration
			var err error
			switch v := elapsed.(type) {
			case json.Number: // slog.JSONHandler encodes durations as nanoseconds.
				var ns int64
				ns, err = v.Int64()
				d = time.Duration(ns)
			case string:
				d, err = time.ParseDuration(v)
			default:
				r.invalid = true
			}
			if err != nil || d < 0 {
				r.invalid = true
			}
			r.Data["duration_ms"] = d.Milliseconds()
		}
	default:
		return
	}
	r.timestamp("time")
	if r.Name != "foldport.started" {
		r.SessionID = fileID(r.text("session"))
		r.label("request_id", r.text("request_id"))
	}
}
