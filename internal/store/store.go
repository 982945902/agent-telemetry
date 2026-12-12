// Package store owns the append-only event log and crash-consistent source offsets.
package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"time"

	"agent-telemetry/internal/wire"
	_ "github.com/mattn/go-sqlite3"
)

type Store struct{ db *sql.DB }

func Open(path string) (*Store, error) {
	path, err := filepath.Abs(path)
	if err != nil {
		return nil, err
	}
	if err = os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		return nil, err
	}
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0600)
	if err != nil {
		return nil, err
	}
	if err = f.Close(); err != nil {
		return nil, err
	}
	u := url.URL{Scheme: "file", Path: path, RawQuery: "_busy_timeout=3000&_journal_mode=WAL&_synchronous=FULL"}
	db, err := sql.Open("sqlite3", u.String())
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	_, err = db.Exec(`CREATE TABLE IF NOT EXISTS events(
        seq INTEGER PRIMARY KEY, source TEXT NOT NULL, event_id TEXT NOT NULL,
        run TEXT NOT NULL, session TEXT NOT NULL, body BLOB NOT NULL,
        received INTEGER NOT NULL, UNIQUE(source,event_id));
        CREATE INDEX IF NOT EXISTS idx_source ON events(source,seq);
        CREATE INDEX IF NOT EXISTS idx_run ON events(run,seq);
        CREATE INDEX IF NOT EXISTS idx_session ON events(session,seq);
        CREATE TABLE IF NOT EXISTS sources(
          source TEXT PRIMARY KEY, cursor TEXT NOT NULL DEFAULT '', seen INTEGER NOT NULL DEFAULT 0,
          accepted INTEGER NOT NULL DEFAULT 0, duplicates INTEGER NOT NULL DEFAULT 0,
          rejected INTEGER NOT NULL DEFAULT 0, gaps INTEGER NOT NULL DEFAULT 0,
          last_event INTEGER NOT NULL DEFAULT 0, state TEXT NOT NULL);`)
	if err != nil {
		db.Close()
		return nil, err
	}
	return &Store{db}, nil
}
func (s *Store) Close() error { return s.db.Close() }
func (s *Store) Cursor(ctx context.Context, source string) (string, error) {
	var v string
	err := s.db.QueryRowContext(ctx, `SELECT cursor FROM sources WHERE source=?`, source).Scan(&v)
	if err == sql.ErrNoRows {
		return "", nil
	}
	return v, err
}

type Checkpoint struct {
	Source   string
	Cursor   string
	State    string
	Rejected int
	Gaps     int
}

// Commit records observations and their source position together. Retried pages
// are safe after either a lost HTTP acknowledgement or an interrupted reader.
func (s *Store) Commit(ctx context.Context, events []wire.Event, cp *Checkpoint) error {
	return s.commit(ctx, events, cp, nil)
}

// AppendMissing counts newly restored rows without presenting a historical
// scan as a healthy poll or duplicate deliveries from the live producer.
func (s *Store) AppendMissing(ctx context.Context, events []wire.Event) (int, error) {
	var inserted int
	if err := s.commit(ctx, events, nil, &inserted); err != nil {
		return 0, err
	}
	return inserted, nil
}

func (s *Store) commit(ctx context.Context, events []wire.Event, cp *Checkpoint, restored *int) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	now := time.Now().Unix()
	type delta struct{ added, dupes int }
	counts := make(map[string]delta)
	if len(events) > 0 {
		stmt, err := tx.PrepareContext(ctx, `INSERT INTO events(source,event_id,run,session,body,received) VALUES(?,?,?,?,?,?) ON CONFLICT(source,event_id) DO NOTHING`)
		if err != nil {
			return err
		}
		defer stmt.Close()
		for _, e := range events {
			b, err := json.Marshal(e)
			if err != nil {
				return err
			}
			res, err := stmt.ExecContext(ctx, e.Source, e.ID, e.RunID, e.SessionID, b, now)
			if err != nil {
				return err
			}
			n, err := res.RowsAffected()
			if err != nil {
				return err
			}
			c := counts[e.Source]
			if n == 1 {
				c.added++
			} else {
				c.dupes++
			}
			counts[e.Source] = c
		}
	}
	for source, c := range counts {
		if restored != nil {
			if c.added > 0 {
				_, err := tx.ExecContext(ctx, `UPDATE sources SET accepted=accepted+?,last_event=? WHERE source=?`, c.added, now, source)
				if err != nil {
					return err
				}
				*restored += c.added
			}
			continue
		}
		_, err = tx.ExecContext(ctx, `INSERT INTO sources(source,seen,accepted,duplicates,last_event,state) VALUES(?,?,?,?,?,'ok')
          ON CONFLICT(source) DO UPDATE SET seen=excluded.seen,accepted=accepted+excluded.accepted,
          duplicates=duplicates+excluded.duplicates,last_event=CASE WHEN excluded.accepted>0 THEN excluded.seen ELSE last_event END,state='ok'`, source, now, c.added, c.dupes, now)
		if err != nil {
			return err
		}
	}
	if cp != nil {
		_, err = tx.ExecContext(ctx, `INSERT INTO sources(source,cursor,seen,rejected,gaps,state) VALUES(?,?,?,?,?,?)
          ON CONFLICT(source) DO UPDATE SET cursor=excluded.cursor,seen=excluded.seen,rejected=rejected+excluded.rejected,
          gaps=gaps+excluded.gaps,state=excluded.state`, cp.Source, cp.Cursor, now, cp.Rejected, cp.Gaps, cp.State)
		if err != nil {
			return err
		}
	}
	return tx.Commit()
}

type SourceStatus struct {
	Name       string `json:"source"`
	State      string `json:"state"`
	LastPoll   int64  `json:"last_seen_unix"`
	LastEvent  int64  `json:"last_insert_unix"`
	Accepted   int64  `json:"accepted"`
	Duplicates int64  `json:"duplicates"`
	Rejected   int64  `json:"rejected"`
	Gaps       int64  `json:"gaps"`
}

func (s *Store) Status(ctx context.Context) ([]SourceStatus, error) {
	rows, err := s.db.QueryContext(ctx, "SELECT source,state,seen,last_event,accepted,duplicates,rejected,gaps FROM sources ORDER BY source")
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	list := []SourceStatus{}
	for rows.Next() {
		var v SourceStatus
		if err := rows.Scan(&v.Name, &v.State, &v.LastPoll, &v.LastEvent, &v.Accepted, &v.Duplicates, &v.Rejected, &v.Gaps); err != nil {
			return nil, err
		}
		list = append(list, v)
	}
	return list, rows.Err()
}

type Filter struct {
	After, Through       int64
	Limit                int
	Source, Run, Session string
}
type Item struct {
	Seq   int64           `json:"seq"`
	Event json.RawMessage `json:"event"`
}
type Page struct {
	Through int64  `json:"through"`
	Next    int64  `json:"next"`
	More    bool   `json:"more"`
	Items   []Item `json:"items"`
}

func (s *Store) HighWater(ctx context.Context) (int64, error) {
	var n int64
	err := s.db.QueryRowContext(ctx, "SELECT COALESCE(MAX(seq),0) FROM events").Scan(&n)
	return n, err
}
func (s *Store) Page(ctx context.Context, f Filter) (Page, error) {
	var p Page
	if f.Limit < 1 || f.Limit > wire.MaxBatch || f.After < 0 || f.Through < 0 {
		return p, fmt.Errorf("invalid page")
	}
	high, err := s.HighWater(ctx)
	if err != nil {
		return p, err
	}
	if f.Through == 0 || f.Through > high {
		f.Through = high
	}
	p.Through = f.Through
	p.Next = f.After
	p.Items = []Item{}
	q := "SELECT seq,body FROM events WHERE seq>? AND seq<=?"
	args := []any{f.After, f.Through}
	if f.Source != "" {
		q += " AND source=?"
		args = append(args, f.Source)
	}
	if f.Run != "" {
		q += " AND run=?"
		args = append(args, f.Run)
	}
	if f.Session != "" {
		q += " AND session=?"
		args = append(args, f.Session)
	}
	q += " ORDER BY seq LIMIT ?"
	args = append(args, f.Limit+1)
	rows, err := s.db.QueryContext(ctx, q, args...)
	if err != nil {
		return p, err
	}
	defer rows.Close()
	for rows.Next() {
		if len(p.Items) == f.Limit {
			p.More = true
			break
		}
		var item Item
		var body []byte
		if err := rows.Scan(&item.Seq, &body); err != nil {
			return p, err
		}
		item.Event = body
		p.Items = append(p.Items, item)
		p.Next = item.Seq
	}
	if !p.More && p.Through > p.Next {
		p.Next = p.Through
	}
	return p, rows.Err()
}
