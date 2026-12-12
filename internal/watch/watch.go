package watch

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"sync"
	"time"

	"agent-telemetry/internal/sources"
	"agent-telemetry/internal/store"
)

type Options struct {
	Jev, Foldport, Magpie string
	Streams               string
	Tail                  int64
	Interval              time.Duration
}

// Pick the most recently written launch log when a new Foldport profile appears.
func foldLog(pattern string) (string, error) {
	paths, err := filepath.Glob(pattern)
	if err != nil {
		return "", err
	}
	var path string
	var latest time.Time
	for _, candidate := range paths {
		st, err := os.Stat(candidate)
		if err == nil && st.Mode().IsRegular() && st.ModTime().After(latest) {
			latest = st.ModTime()
			path = candidate
		}
	}
	if path == "" {
		return "", os.ErrNotExist
	}
	return path, nil
}

// Readers run independently. A missing or restarting source never stalls the receiver.
func Start(ctx context.Context, db *store.Store, cfg Options) func() {
	var group sync.WaitGroup
	start := func(name string, interval time.Duration, read reader) {
		group.Add(1)
		go func() { defer group.Done(); run(ctx, db, name, interval, read) }()
	}
	for source, path := range map[string]string{"jev": cfg.Jev, "magpie": cfg.Magpie, "foldport": cfg.Foldport} {
		if path == "" {
			continue
		}
		start(source, cfg.Interval, func(_ context.Context, cursor string) (page, error) {
			selected := path
			if source == "foldport" {
				var err error
				selected, err = foldLog(path)
				if err != nil {
					return page{}, err
				}
			}
			return readFile(selected, source, cursor, cfg.Tail)
		})
	}
	if cfg.Streams != "" {
		for _, source := range []string{"intercom", "kata"} {
			start(source, max(cfg.Interval, 10*time.Second), func(ctx context.Context, cursor string) (page, error) {
				ctx, cancel := context.WithTimeout(ctx, 7*time.Second)
				defer cancel()
				args := []string{cfg.Streams, source, cursor}
				if source == "kata" {
					args = append(args, "*")
				}
				cmd := exec.CommandContext(ctx, "node", args...)
				cmd.WaitDelay = time.Second
				b, err := cmd.Output()
				if err != nil {
					return page{}, err
				}
				return parseStream(b, source, cursor)
			})
		}
	}
	return group.Wait
}

func parseStream(b []byte, source, prev string) (page, error) {
	var batch struct {
		Cursor string                `json:"cursor"`
		Reset  bool                  `json:"reset"`
		Events []sources.Observation `json:"events"`
	}
	if err := json.Unmarshal(b, &batch); err != nil {
		return page{}, err
	}
	offset, err := strconv.ParseUint(batch.Cursor, 10, 53)
	old, _ := strconv.ParseUint(prev, 10, 53)
	if err != nil || batch.Events == nil || len(batch.Events) > 100 || (!batch.Reset && (offset < old || (len(batch.Events) > 0 && offset == old))) {
		return page{}, errors.New("inconsistent stream position")
	}
	p := page{cursor: batch.Cursor, more: len(batch.Events) == 100 && batch.Cursor != prev}
	if batch.Reset {
		p.gaps++
	}
	for _, o := range batch.Events {
		if o.Source != source {
			p.rejected++
			continue
		}
		p.add(o)
	}
	return p, nil
}
