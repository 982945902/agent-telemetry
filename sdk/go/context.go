package telemetry

import (
	"context"
	"strings"
)

type correlationKey struct{}

type correlation struct {
	run, session, parent, event string
	trace, span                 string
	invalidTrace                bool
}

func fromContext(ctx context.Context) correlation {
	if ctx == nil {
		return correlation{}
	}
	ids, _ := ctx.Value(correlationKey{}).(correlation)
	return ids
}

func (ids correlation) with(ctx context.Context) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, correlationKey{}, ids)
}

// WithRun attaches optional run and session IDs to subsequent events.
func WithRun(ctx context.Context, runID, sessionID string) context.Context {
	ids := fromContext(ctx)
	ids.run, ids.session = runID, sessionID
	return ids.with(ctx)
}

// WithParentRun identifies the run that launched this run.
func WithParentRun(ctx context.Context, parentRunID string) context.Context {
	ids := fromContext(ctx)
	ids.parent = parentRunID
	return ids.with(ctx)
}

// WithEventID supplies a stable ID for one logical event. An empty ID restores automatic IDs.
func WithEventID(ctx context.Context, eventID string) context.Context {
	ids := fromContext(ctx)
	ids.event = eventID
	return ids.with(ctx)
}

// WithTrace attaches a lowercase trace ID and optional span ID. Invalid IDs cause Event to drop.
func WithTrace(ctx context.Context, traceID, spanID string) context.Context {
	ids := fromContext(ctx)
	ids.trace, ids.span = traceID, spanID
	ids.invalidTrace = (traceID != "" && !validID(traceID, 32)) ||
		(spanID != "" && (traceID == "" || !validID(spanID, 16)))
	return ids.with(ctx)
}

// WithTraceParent correlates logs with the incoming W3C traceparent span.
// It does not start a span or change sampling. A malformed header causes Event to drop.
func WithTraceParent(ctx context.Context, header string) context.Context {
	if validTraceParent(header) {
		return WithTrace(ctx, header[3:35], header[36:52])
	}
	ids := fromContext(ctx)
	ids.trace, ids.span, ids.invalidTrace = "", "", true
	return ids.with(ctx)
}

func validTraceParent(s string) bool {
	if len(s) < 55 || s[2] != '-' || s[35] != '-' || s[52] != '-' ||
		s[:2] == "ff" || !lowerHex(s[:2]) || !lowerHex(s[53:55]) ||
		!validID(s[3:35], 32) || !validID(s[36:52], 16) {
		return false
	}
	// Later versions may append fields after a separator. Never export those fields.
	if len(s) == 55 {
		return true
	}
	if s[:2] == "00" || s[55] != '-' || len(s) == 56 {
		return false
	}
	for _, ch := range s[56:] {
		if ch < '!' || ch > '~' || ch == ',' {
			return false
		}
	}
	return true
}

func validID(s string, size int) bool {
	return len(s) == size && lowerHex(s) && strings.Trim(s, "0") != ""
}

func lowerHex(s string) bool {
	for i := range s {
		if !(s[i] >= '0' && s[i] <= '9' || s[i] >= 'a' && s[i] <= 'f') {
			return false
		}
	}
	return true
}
