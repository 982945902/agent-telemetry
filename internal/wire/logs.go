// Package wire reads the Agent Telemetry profile of OTLP/HTTP JSON logs.
package wire

import (
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"strconv"
	"strings"
	"time"

	"agent-telemetry/internal/sources"
	"agent-telemetry/spec"
)

const MaxBatch = 512

var invalid = errors.New("invalid telemetry record")

type Event struct {
	sources.Observation
	Schema      string `json:"schema"`
	Scope       string `json:"scope,omitempty"`
	SDK         string `json:"sdk_version,omitempty"`
	TraceID     string `json:"trace_id,omitempty"`
	SpanID      string `json:"span_id,omitempty"`
	ParentRunID string `json:"parent_run_id,omitempty"`
}

func validHex(s string, n int) bool {
	if len(s) != n || strings.Trim(s, "0") == "" || strings.ToLower(s) != s {
		return false
	}
	_, err := hex.DecodeString(s)
	return err == nil
}
func (e Event) Validate() (int, error) {
	if !spec.Token(e.Source) || !spec.Token(e.ID) || e.At.IsZero() || e.At.Unix() <= 0 {
		return 0, invalid
	}
	for _, s := range []string{e.Version, e.InstanceID, e.SessionID, e.RunID, e.ConfigHash, e.ParentRunID, e.Scope, e.SDK} {
		if s != "" && !spec.Token(s) {
			return 0, invalid
		}
	}
	if e.TraceID != "" && !validHex(e.TraceID, 32) || e.SpanID != "" && (e.TraceID == "" || !validHex(e.SpanID, 16)) {
		return 0, invalid
	}
	return spec.Validate(e.Name, e.Schema, e.Data)
}

type attribute struct {
	Key   string `json:"key"`
	Value struct {
		Str    *string      `json:"stringValue"`
		Int    *json.Number `json:"intValue"`
		Bool   *bool        `json:"boolValue"`
		Double *float64     `json:"doubleValue"`
	} `json:"value"`
}

func (a attribute) scalar() (any, error) {
	var v any
	x := a.Value
	if x.Str != nil {
		v = *x.Str
	}
	if x.Int != nil {
		if v != nil {
			return nil, invalid
		}
		i, err := x.Int.Int64()
		if err != nil {
			return nil, invalid
		}
		v = i
	}
	if x.Bool != nil {
		if v != nil {
			return nil, invalid
		}
		v = *x.Bool
	}
	if x.Double != nil {
		if v != nil {
			return nil, invalid
		}
		v = *x.Double
	}
	if v == nil {
		return nil, invalid
	}
	return v, nil
}

type record struct {
	Time  string      `json:"timeUnixNano"`
	Name  string      `json:"eventName"`
	Trace string      `json:"traceId"`
	Span  string      `json:"spanId"`
	Attrs []attribute `json:"attributes"`
}
type request struct {
	ResourceLogs []struct {
		Resource struct {
			Attrs []attribute `json:"attributes"`
		} `json:"resource"`
		ScopeLogs []struct {
			Scope struct {
				Name    string `json:"name"`
				Version string `json:"version"`
			} `json:"scope"`
			Records []record `json:"logRecords"`
		} `json:"scopeLogs"`
	} `json:"resourceLogs"`
}

func decodeFields(e *Event, attrs []attribute, resource bool) error {
	for _, a := range attrs {
		var target *string
		if resource {
			switch a.Key {
			case "service.name":
				target = &e.Source
			case "service.version":
				target = &e.Version
			case "service.instance.id":
				target = &e.InstanceID
			case "agent.config.hash":
				target = &e.ConfigHash
			default:
				continue
			}
		} else {
			switch a.Key {
			case "agent.event.id":
				target = &e.ID
			case "agent.schema.version":
				target = &e.Schema
			case "agent.run.id":
				target = &e.RunID
			case "agent.session.id":
				target = &e.SessionID
			case "agent.parent_run.id":
				target = &e.ParentRunID
			default:
				k, ok := strings.CutPrefix(a.Key, "agent.data.")
				if !ok {
					continue
				}
				if _, dup := e.Data[k]; dup {
					return invalid
				}
				val, err := a.scalar()
				if err != nil {
					return invalid
				}
				e.Data[k] = val
				continue
			}
		}
		val, err := a.scalar()
		s, ok := val.(string)
		if err != nil || !ok || *target != "" || s == "" {
			return invalid
		}
		*target = s
	}
	return nil
}

// Decode projects only declared identifiers and typed fields. OTLP body, arbitrary
// resource attributes and producer diagnostics never reach the event journal.
func Decode(r io.Reader) (events []Event, ignored int, err error) {
	var in request
	d := json.NewDecoder(r)
	if d.Decode(&in) != nil || d.Decode(&struct{}{}) != io.EOF {
		return nil, 0, invalid
	}
	for _, rs := range in.ResourceLogs {
		var base Event
		if decodeFields(&base, rs.Resource.Attrs, true) != nil {
			return nil, 0, invalid
		}
		for _, ss := range rs.ScopeLogs {
			for _, lr := range ss.Records {
				ns, parseErr := strconv.ParseInt(lr.Time, 10, 64)
				if parseErr != nil || ns <= 0 || len(events) >= MaxBatch {
					return nil, 0, invalid
				}
				e := base
				e.At = time.Unix(0, ns).UTC()
				e.Name = lr.Name
				e.TraceID = lr.Trace
				e.SpanID = lr.Span
				e.Scope = ss.Scope.Name
				e.SDK = ss.Scope.Version
				e.Data = make(map[string]any)
				if decodeFields(&e, lr.Attrs, false) != nil {
					return nil, 0, invalid
				}
				n, err := e.Validate()
				if err != nil {
					return nil, 0, err
				}
				ignored += n
				events = append(events, e)
			}
		}
	}
	if len(events) == 0 {
		return nil, 0, invalid
	}
	return events, ignored, nil
}
