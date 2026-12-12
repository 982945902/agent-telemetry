// Package watch runs isolated, read-only source readers. Every poll either
// advances its offset and commits the page, or commits neither.
package watch

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"syscall"
	"time"

	"agent-telemetry/internal/sources"
	"agent-telemetry/internal/store"
	"agent-telemetry/internal/wire"
	"agent-telemetry/spec"
)

const adapterVersion = "1.1.0"
const maxLine = 1 << 20
const maxLines = 256

type fileOffset struct {
	Identity string `json:"identity"`
	Offset   int64  `json:"offset"`
	Anchor   string `json:"anchor"`
	Skip     bool   `json:"skip,omitempty"`
}

func digest(b []byte) string { sum := sha256.Sum256(b); return hex.EncodeToString(sum[:]) }

// A short hash of bytes immediately before the offset also detects rapid
// copy-truncate-and-regrow when the inode and final size appear unchanged.
func anchor(f *os.File, pos int64) (string, error) {
	n := min(pos, 128)
	if n <= 0 {
		return "", nil
	}
	var b [128]byte
	if _, err := f.ReadAt(b[:n], pos-n); err != nil {
		return "", err
	}
	return digest(b[:n]), nil
}

type page struct {
	cursor         string
	events         []wire.Event
	gaps, rejected int
	more           bool
}

func (p *page) add(o sources.Observation) {
	e := wire.Event{Observation: o, Schema: spec.Version, Scope: "agent-telemetry.adapter", SDK: adapterVersion}
	if _, err := e.Validate(); err != nil {
		p.rejected++
		return
	}
	p.events = append(p.events, e)
}

func readFile(path, source, prev string, tail int64) (page, error) {
	return readWindow(path, source, prev, tail, nil)
}

// A historical read is bounded by an existing verified checkpoint, even while
// the producer appends and the live reader advances on a separate connection.
func readWindow(path, source, prev string, tail int64, stop *fileOffset) (page, error) {
	var p page
	f, err := os.Open(path)
	if err != nil {
		return p, err
	}
	defer f.Close()
	st, err := f.Stat()
	if err != nil {
		return p, err
	}
	sys, ok := st.Sys().(*syscall.Stat_t)
	if !st.Mode().IsRegular() || !ok {
		return p, errors.New("requires regular log file")
	}
	identity := fmt.Sprintf("%d:%d", sys.Dev, sys.Ino)
	end := st.Size()
	if stop != nil {
		if stop.Identity != identity || stop.Offset > end || stop.Offset < 0 {
			return p, errors.New("checkpoint belongs to a different or truncated log")
		}
		a, err := anchor(f, stop.Offset)
		if err != nil || a != stop.Anchor {
			return p, errors.New("log content changed since checkpoint")
		}
		end = stop.Offset
	}
	var cur fileOffset
	if prev != "" {
		if err = json.Unmarshal([]byte(prev), &cur); err != nil || cur.Offset < 0 {
			return p, errors.New("invalid source offset")
		}
		reset := cur.Identity != identity || end < cur.Offset
		if !reset {
			a, err := anchor(f, cur.Offset)
			if err != nil {
				return p, err
			}
			reset = a != cur.Anchor
		}
		if reset {
			if stop != nil {
				return p, errors.New("log changed during backfill")
			}
			cur = fileOffset{}
			p.gaps++
		}
	} else if tail >= 0 && end > tail {
		cur.Offset = end - tail
		var last [1]byte
		if _, err = f.ReadAt(last[:], cur.Offset-1); err != nil {
			return p, err
		}
		cur.Skip = last[0] != '\n'
	}
	cur.Identity = identity
	// Bound the page to the initial size. New writes are handled next time.
	reader := bufio.NewReaderSize(io.NewSectionReader(f, cur.Offset, end-cur.Offset), 32<<10)
	for i := 0; i < maxLines && cur.Offset < end; i++ {
		start := cur.Offset
		var line []byte
		for {
			chunk, readErr := reader.ReadSlice('\n')
			if readErr != nil && readErr != bufio.ErrBufferFull && readErr != io.EOF {
				return p, readErr
			}
			if !cur.Skip && len(line)+len(chunk) > maxLine {
				cur.Skip = true
				p.rejected++
			}
			if !cur.Skip {
				line = append(line, chunk...)
			}
			cur.Offset += int64(len(chunk))
			if readErr == bufio.ErrBufferFull && !cur.Skip {
				continue
			}
			if readErr == io.EOF {
				if !cur.Skip {
					cur.Offset = start
				}
				break
			}
			if cur.Skip {
				cur.Skip = readErr == bufio.ErrBufferFull
				break
			}
			o, keep, err := sources.ParseLine(source, bytes.TrimSpace(line))
			if err != nil {
				p.rejected++
				break
			}
			if !keep {
				break
			}
			o.Source = source
			if o.ID == "" {
				o.ID = digest([]byte(fmt.Sprintf("%s/%d/%s", identity, start, digest(line))))
			}
			if o.At.IsZero() {
				o.At = time.Now().UTC()
			}
			p.add(o)
			break
		}
		if cur.Offset == start {
			break
		}
		if i == maxLines-1 {
			p.more = cur.Offset < end
		}
	}
	if cur.Offset == 0 {
		cur.Anchor = ""
	} else if cur.Anchor, err = anchor(f, cur.Offset); err != nil {
		return p, err
	}
	b, err := json.Marshal(cur)
	p.cursor = string(b)
	return p, err
}

type BackfillResult struct {
	Inserted int `json:"inserted"`
	Existing int `json:"existing"`
	Rejected int `json:"rejected"`
}

// Backfill repairs the retained window after a parser upgrade. It cannot move
// a live cursor, reclassify accepted events or reset historical error counts.
func Backfill(ctx context.Context, db *store.Store, source, path string, tail int64) (BackfillResult, error) {
	var total BackfillResult
	checkpoint, err := db.Cursor(ctx, source)
	if err != nil {
		return total, err
	}
	var stop fileOffset
	if json.Unmarshal([]byte(checkpoint), &stop) != nil || stop.Identity == "" {
		return total, errors.New("no file checkpoint for this source")
	}
	var prev string
	for {
		if err := ctx.Err(); err != nil {
			return total, err
		}
		p, err := readWindow(path, source, prev, tail, &stop)
		if err != nil {
			return total, err
		}
		total.Rejected += p.rejected
		if len(p.events) > 0 {
			n, err := db.AppendMissing(ctx, p.events)
			if err != nil {
				return total, err
			}
			total.Inserted += n
			total.Existing += len(p.events) - n
		}
		if !p.more {
			return total, nil
		}
		prev = p.cursor
	}
}

type reader func(context.Context, string) (page, error)

func run(ctx context.Context, db *store.Store, source string, interval time.Duration, read reader) {
	var lastUpdate time.Time
	var state string
	for ctx.Err() == nil {
		cursor, err := db.Cursor(ctx, source)
		delay := interval
		if err == nil {
			p, readErr := read(ctx, cursor)
			cp := store.Checkpoint{Source: source, Cursor: p.cursor, Rejected: p.rejected, Gaps: p.gaps, State: "ok"}
			if readErr != nil {
				p = page{}
				cp = store.Checkpoint{Source: source, Cursor: cursor, State: "unavailable"}
				delay = max(interval, 10*time.Second)
			} else if p.rejected > 0 || p.gaps > 0 {
				cp.State = "partial"
			}
			if cp.Cursor != cursor || len(p.events) > 0 || state != cp.State || time.Since(lastUpdate) >= time.Minute || cp.Gaps+cp.Rejected > 0 {
				err = db.Commit(ctx, p.events, &cp)
				if err == nil {
					lastUpdate = time.Now()
					state = cp.State
				}
			}
			if err == nil && p.more {
				delay = 25 * time.Millisecond
			}
		}
		if err != nil {
			delay = 5 * time.Second
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(delay):
		}
	}
}
