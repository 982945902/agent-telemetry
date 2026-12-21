// Package collector exposes a loopback-only OTLP/JSON receiver and a bounded replay API.
package collector

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"log"
	"maps"
	"mime"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/mattn/go-sqlite3"

	"agent-telemetry/internal/store"
	"agent-telemetry/internal/wire"
	"agent-telemetry/spec"
)

const Version = "1.1.0"
const maxBody = 2 << 20

type receiver struct {
	db                      *store.Store
	pending                 chan struct{}
	rejected, ignored, busy atomic.Uint64
	failureMu               sync.Mutex
	failureReasons          map[string]uint64
	retry                   *retryQueue
}

func Handler(db *store.Store) http.Handler {
	return handler(db, nil)
}

func handler(db *store.Store, retry *retryQueue) http.Handler {
	r := &receiver{db: db, pending: make(chan struct{}, 8), failureReasons: make(map[string]uint64), retry: retry}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/logs", r.logs)
	mux.HandleFunc("GET /health", r.health)
	mux.HandleFunc("GET /v1/events", r.events)
	mux.HandleFunc("GET /v1/schema", func(w http.ResponseWriter, req *http.Request) {
		respond(w, 200, map[string]any{"version": spec.Version, "events": spec.Events})
	})
	return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("X-Content-Type-Options", "nosniff")
		host, _, err := net.SplitHostPort(req.Host)
		if err != nil || (host != "127.0.0.1" && host != "::1") || req.Header.Get("Origin") != "" || req.Header.Get("Sec-Fetch-Site") == "cross-site" {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		mux.ServeHTTP(w, req)
	})
}
func respond(w http.ResponseWriter, code int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(body)
}
func unavailable(w http.ResponseWriter) {
	respond(w, 503, map[string]string{"error": "store unavailable"})
}
// A canceled request can roll back its transaction before Commit observes the
// cancellation, in which case database/sql returns ErrTxDone.
func failureReason(ctx context.Context, err error) (string, int) {
	if errors.Is(err, sql.ErrTxDone) && ctx.Err() != nil {
		err = ctx.Err()
	}
	switch {
	case errors.Is(err, context.Canceled):
		return "context_canceled", 0
	case errors.Is(err, context.DeadlineExceeded):
		return "context_deadline_exceeded", 0
	}
	var sqliteErr sqlite3.Error
	if errors.As(err, &sqliteErr) {
		return "sqlite_" + strconv.Itoa(int(sqliteErr.Code)), int(sqliteErr.ExtendedCode)
	}
	return "other", 0
}

func (r *receiver) recordFailure(ctx context.Context, err error, events []wire.Event) {
	reason, extendedCode := failureReason(ctx, err)
	r.failureMu.Lock()
	r.failureReasons[reason]++
	r.failureMu.Unlock()
	// The journal deduplicates by (source, event ID). Record the same identity
	// as SHA-256(source + NUL + ID) so failed records can be reconciled against
	// later replay, including retries of already committed IDs, without logging IDs
	// or arbitrary producer data. A failed attempt alone does not prove loss.
	keys := make([]string, len(events))
	for i, event := range events {
		key := sha256.Sum256([]byte(event.Source + "\x00" + event.ID))
		keys[i] = hex.EncodeToString(key[:])
	}
	log.Printf("collector write failure reason=%s sqlite_extended_code=%d error_type=%T events=%d event_keys=%s", reason, extendedCode, err, len(events), strings.Join(keys, ","))
}

func (r *receiver) failureCounts() (uint64, map[string]uint64) {
	r.failureMu.Lock()
	defer r.failureMu.Unlock()
	var total uint64
	for _, count := range r.failureReasons {
		total += count
	}
	return total, maps.Clone(r.failureReasons)
}

func (r *receiver) logs(w http.ResponseWriter, req *http.Request) {
	select {
	case r.pending <- struct{}{}:
		defer func() { <-r.pending }()
	default:
		r.busy.Add(1)
		w.WriteHeader(429)
		return
	}
	typ, _, err := mime.ParseMediaType(req.Header.Get("Content-Type"))
	if err != nil || typ != "application/json" || req.Header.Get("Content-Encoding") != "" {
		r.rejected.Add(1)
		w.WriteHeader(415)
		return
	}
	if req.ContentLength > maxBody {
		r.rejected.Add(1)
		w.WriteHeader(413)
		return
	}
	events, ignored, err := wire.Decode(http.MaxBytesReader(w, req.Body, maxBody))
	if err != nil {
		r.rejected.Add(1)
		respond(w, 400, map[string]any{"code": 3, "message": "invalid Agent Telemetry batch"})
		return
	}
	// Once decoded, a complete batch can outlive the SDK's short HTTP
	// timeout. Retries use the same (source, event_id) unique key. Keep the
	// admission slot until commit and bound the wait to SQLite's busy timeout.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(req.Context()), writeTimeout)
	defer cancel()
	if err = r.db.Commit(ctx, events, nil); err != nil {
		r.recordFailure(ctx, err, events)
		if r.retry == nil || !transient(ctx, err) {
			unavailable(w)
			return
		}
		if err := r.retry.enqueue(events); err != nil {
			log.Printf("collector retry enqueue failed error_type=%T", err)
			unavailable(w)
			return
		}
	}
	r.ignored.Add(uint64(ignored))
	respond(w, 200, struct{}{})
}
func (r *receiver) health(w http.ResponseWriter, req *http.Request) {
	ctx := req.Context()
	list, err := r.db.Status(ctx)
	if err != nil {
		unavailable(w)
		return
	}
	seq, err := r.db.HighWater(ctx)
	if err != nil {
		unavailable(w)
		return
	}
	failures, reasons := r.failureCounts()
	var pending, recovered, failed int64
	if r.retry != nil {
		pending, recovered, failed = r.retry.pending.Load(), r.retry.recovered.Load(), r.retry.failed.Load()
	}
	respond(w, 200, map[string]any{"collector": Version, "schema": spec.Version, "through": seq, "sources": list,
		"since_start":           map[string]uint64{"rejected_batches": r.rejected.Load(), "ignored_fields": r.ignored.Load(), "write_failures": failures, "busy": r.busy.Load()},
		"write_failure_reasons": reasons,
		"retry_queue": map[string]int64{"pending_batches":pending,"replayed_since_start":recovered,"failed_replays_since_start":failed}})
}
func filter(q url.Values) (store.Filter, bool) {
	f := store.Filter{Limit: 100}
	for k, values := range q {
		if len(values) != 1 {
			return f, false
		}
		v := values[0]
		switch k {
		case "after", "through", "limit":
			n, err := strconv.ParseInt(v, 10, 64)
			if err != nil || n < 0 {
				return f, false
			}
			switch k {
			case "after":
				f.After = n
			case "through":
				f.Through = n
			case "limit":
				if n < 1 || n > wire.MaxBatch {
					return f, false
				}
				f.Limit = int(n)
			}
		case "source", "session", "run":
			if !spec.Token(v) {
				return f, false
			}
			switch k {
			case "source":
				f.Source = v
			case "run":
				f.Run = v
			case "session":
				f.Session = v
			}
		default:
			return f, false
		}
	}
	return f, f.Through == 0 || f.After <= f.Through
}
func (r *receiver) events(w http.ResponseWriter, req *http.Request) {
	q, err := url.ParseQuery(req.URL.RawQuery)
	f, ok := filter(q)
	if err != nil || !ok {
		respond(w, 400, map[string]string{"error": "invalid page selector"})
		return
	}
	page, err := r.db.Page(req.Context(), f)
	if err != nil {
		unavailable(w)
		return
	}
	respond(w, 200, page)
}
