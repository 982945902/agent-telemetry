package collector

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"log"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"github.com/mattn/go-sqlite3"

	"agent-telemetry/internal/store"
	"agent-telemetry/internal/wire"
)

const writeTimeout = 3 * time.Second

// Use a separate SQLite file so a locked journal cannot block admission.
// Only projected events reach this file, never the producer's raw request.
type retryQueue struct {
	db                         *sql.DB
	mu                         sync.Mutex
	wake                       chan struct{}
	pending, recovered, failed atomic.Int64
}

// DurableHandler retries transient journal failures across collector restarts.
// Call close after draining HTTP and before closing the journal.
func DurableHandler(journal *store.Store, path string) (http.Handler, func(), error) {
	q, err := openQueue(path + ".retry")
	if err != nil {
		return nil, nil, err
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		q.run(ctx, journal)
	}()
	return handler(journal, q), func() { cancel(); <-done; q.db.Close() }, nil
}

func openQueue(path string) (*retryQueue, error) {
	path, err := filepath.Abs(path)
	if err != nil {
		return nil, err
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return nil, err
	}
	if err = f.Close(); err != nil {
		return nil, err
	}
	u := url.URL{Scheme: "file", Path: path, RawQuery: "_busy_timeout=1000&_synchronous=FULL&_secure_delete=on"}
	db, err := sql.Open("sqlite3", u.String())
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	q := &retryQueue{db: db, wake: make(chan struct{}, 1)}
	var count int64
	if _, err = db.Exec(`CREATE TABLE IF NOT EXISTS pending(seq INTEGER PRIMARY KEY, digest BLOB UNIQUE NOT NULL, body BLOB NOT NULL)`); err == nil {
		err = db.QueryRow(`SELECT count(*) FROM pending`).Scan(&count)
	}
	if err != nil {
		db.Close()
		return nil, err
	}
	q.pending.Store(count)
	return q, nil
}

func transient(ctx context.Context, err error) bool {
	var e sqlite3.Error
	return errors.Is(err, context.DeadlineExceeded) || (ctx.Err() != nil && errors.Is(err, sql.ErrTxDone)) ||
		(errors.As(err, &e) && (e.Code == sqlite3.ErrBusy || e.Code == sqlite3.ErrLocked || e.Code == sqlite3.ErrInterrupt))
}

func (q *retryQueue) enqueue(events []wire.Event) error {
	body, err := json.Marshal(events)
	if err != nil {
		return err
	}
	digest := sha256.Sum256(body)
	q.mu.Lock()
	defer q.mu.Unlock()
	// Bound the backlog. A repeat of a queued batch is still accepted at capacity.
	res, err := q.db.Exec(`INSERT INTO pending(digest,body) SELECT ?,? WHERE (SELECT count(*) FROM pending)<4096 ON CONFLICT(digest) DO NOTHING`, digest[:], body)
	if err != nil {
		return err
	}
	if n, err := res.RowsAffected(); err != nil {
		return err
	} else if n != 0 {
		q.pending.Add(n)
	} else {
		var present int
		if err = q.db.QueryRow(`SELECT 1 FROM pending WHERE digest=?`, digest[:]).Scan(&present); err != nil {
			return err
		}
	}
	select {
	case q.wake <- struct{}{}:
	default:
	}
	return nil
}

func (q *retryQueue) drainOne(ctx context.Context, journal *store.Store) error {
	var seq int64
	var body []byte
	if err := q.db.QueryRowContext(ctx, `SELECT seq,body FROM pending ORDER BY seq LIMIT 1`).Scan(&seq, &body); err != nil {
		return err
	}
	var events []wire.Event
	if err := json.Unmarshal(body, &events); err != nil {
		return err
	}
	// A crash between commit and deletion repeats the original IDs. The
	// journal's unique (source,event_id) constraint makes that replay safe.
	if err := journal.Commit(ctx, events, nil); err != nil {
		return err
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	if _, err := q.db.ExecContext(ctx, `DELETE FROM pending WHERE seq=?`, seq); err != nil {
		return err
	}
	q.pending.Add(-1)
	q.recovered.Add(1)
	return nil
}

func (q *retryQueue) run(ctx context.Context, journal *store.Store) {
	delay := time.Second
	for ctx.Err() == nil {
		attempt, cancel := context.WithTimeout(ctx, writeTimeout)
		err := q.drainOne(attempt, journal)
		reason, _ := failureReason(attempt, err)
		cancel()
		if ctx.Err() != nil {
			return
		}
		if err == nil {
			delay = time.Second
			continue
		}
		if errors.Is(err, sql.ErrNoRows) {
			select {
			case <-ctx.Done():
				return
			case <-q.wake:
			}
			continue
		}
		q.failed.Add(1)
		log.Printf("collector retry delayed reason=%s delay=%s", reason, delay)
		select {
		case <-ctx.Done():
			return
		case <-time.After(delay):
		}
		delay = min(2*delay, 30*time.Second)
	}
}
