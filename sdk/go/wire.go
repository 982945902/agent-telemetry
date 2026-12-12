package telemetry

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"math"
	"reflect"
	"regexp"
	"strconv"
	"strings"
	"time"
)

var (
	tokenPattern = regexp.MustCompile(`^[a-zA-Z0-9_][a-zA-Z0-9._:-]{0,127}$`)
	eventPattern = regexp.MustCompile(`^[a-z][a-z0-9_]*(\.[a-z][a-z0-9_]*)+$`)
	fieldPattern = regexp.MustCompile(`^[a-z][a-z0-9_]{0,62}$`)
)

func token(s string) bool {
	return len(s) <= 128 && tokenPattern.MatchString(s)
}

func randomID() (string, error) {
	var id [16]byte
	if _, err := rand.Read(id[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(id[:]), nil
}

type attribute struct {
	Key   string `json:"key"`
	Value scalar `json:"value"`
}

// OTLP AnyValue is a oneof. Interfaces preserve false and zero while omitting unset fields.
type scalar struct {
	String string `json:"stringValue,omitempty"`
	Int    string `json:"intValue,omitempty"`
	Double any    `json:"doubleValue,omitempty"`
	Bool   any    `json:"boolValue,omitempty"`
}

func text(key, value string) attribute {
	return attribute{Key: key, Value: scalar{String: value}}
}

type logRecord struct {
	Time       string      `json:"timeUnixNano"`
	Name       string      `json:"eventName"`
	TraceID    string      `json:"traceId,omitempty"`
	SpanID     string      `json:"spanId,omitempty"`
	Attributes []attribute `json:"attributes"`
}

func resourceAttributes(cfg Config) []attribute {
	attrs := []attribute{
		text("service.name", cfg.Component),
		text("service.version", cfg.Version),
		text("service.instance.id", cfg.InstanceID),
	}
	if cfg.ConfigHash != "" {
		attrs = append(attrs, text("agent.config.hash", cfg.ConfigHash))
	}
	return attrs
}

func encodeBatch(resource []attribute, records []logRecord) ([]byte, error) {
	type object = map[string]any
	return json.Marshal(object{"resourceLogs": []object{{
		"resource": object{"attributes": resource},
		"scopeLogs": []object{{
			"scope":      object{"name": "agent-telemetry.go", "version": "1.1.0"},
			"logRecords": records,
		}},
	}}})
}

func makeRecord(ids correlation, name string, fields map[string]any) (logRecord, bool) {
	if ids.invalidTrace || len(name) > 96 || !eventPattern.MatchString(name) {
		return logRecord{}, false
	}
	spec, known := events[name]
	if known {
		if len(fields) < len(spec.Required) || len(fields) > len(spec.Required)+len(spec.Optional) {
			return logRecord{}, false
		}
		for key := range spec.Required {
			if _, ok := fields[key]; !ok {
				return logRecord{}, false
			}
		}
	} else if !strings.HasPrefix(name, "experimental.") || len(fields) > 32 {
		return logRecord{}, false
	}

	attrs := make([]attribute, 0, len(fields)+5)
	for _, pair := range [...]attribute{
		text("agent.run.id", ids.run),
		text("agent.session.id", ids.session),
		text("agent.parent_run.id", ids.parent),
	} {
		if pair.Value.String != "" {
			if !token(pair.Value.String) {
				return logRecord{}, false
			}
			attrs = append(attrs, pair)
		}
	}
	for key, raw := range fields {
		if len(key) > 63 || !fieldPattern.MatchString(key) {
			return logRecord{}, false
		}
		kind := "experimental"
		if known {
			kind = spec.Required[key]
			if kind == "" {
				kind = spec.Optional[key]
			}
		}
		v, ok := fieldValue(kind, raw)
		if !ok {
			return logRecord{}, false
		}
		attrs = append(attrs, attribute{Key: "agent.data." + key, Value: v})
	}
	if ids.event == "" {
		var err error
		ids.event, err = randomID()
		if err != nil {
			return logRecord{}, false
		}
	} else if !token(ids.event) {
		return logRecord{}, false
	}
	attrs = append(attrs, text("agent.event.id", ids.event), text("agent.schema.version", SchemaVersion))
	return logRecord{
		Time:       strconv.FormatInt(time.Now().UnixNano(), 10),
		Name:       name,
		TraceID:    ids.trace,
		SpanID:     ids.span,
		Attributes: attrs,
	}, true
}

// Extract primitives only, including named Go types. Never invoke caller-supplied marshalers.
func fieldValue(kind string, raw any) (scalar, bool) {
	v := reflect.ValueOf(raw)
	var n float64
	switch v.Kind() {
	case reflect.String:
		return scalar{String: v.String()}, kind == "token" && token(v.String())
	case reflect.Bool:
		return scalar{Bool: v.Bool()}, kind == "bool" || kind == "experimental"
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		n = float64(v.Int())
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		n = float64(v.Uint())
	case reflect.Float32, reflect.Float64:
		n = v.Float()
		if kind == "experimental" {
			kind = "number"
		}
	default:
		return scalar{}, false
	}
	if n < 0 || math.IsNaN(n) || math.IsInf(n, 0) {
		return scalar{}, false
	}
	switch kind {
	case "number":
		return scalar{Double: n}, true
	case "count", "experimental":
		if n <= 1<<53-1 && n == math.Trunc(n) {
			return scalar{Int: strconv.FormatInt(int64(n), 10)}, true
		}
	}
	return scalar{}, false
}
