// Command agent-telemetry runs the local collector or reads its journal.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"syscall"
	"time"

	"agent-telemetry/internal/collector"
	"agent-telemetry/internal/store"
	"agent-telemetry/internal/watch"
	"agent-telemetry/spec"
)

const usage = `agent-telemetry
  serve   receive loopback OTLP/HTTP JSON logs, optionally watch local sources
  status  show live collector health, source counters and last ingestion times
  replay  export a frozen sequence range as NDJSON, or follow new events
  backfill  reparse a file up to its saved cursor and add missing events
  schema  print the registered event definitions
  version print collector and schema versions
Use agent-telemetry <command> -h for options.

Watch future events with agent-telemetry replay --follow --new
Use the through value from status to repeat a snapshot with replay --through N.
A consumer persists the last processed seq and resumes with replay --after N.
Backfill appends missing rows at new sequence numbers, preserving the original event time.
Use backfill --source foldport --file /path/to/foldport-launch.log after a parser upgrade.

The collector binds to 127.0.0.1 only. POST OTLP/HTTP JSON to /v1/logs.
GET /v1/schema lists the allowed fields. GET /v1/events pages by after and through.
Source counters are cumulative. A gap marks a reset or rotation. Historical
rejections remain counted after repair. Counts under since_start and
write_failure_reasons reset on restart. Each failed write logs its reason and
SHA-256 hashes of source + NUL + event ID to stderr for replay reconciliation.
A 200 acknowledges a journal commit or durable admission to the adjacent .retry
file during lock contention or timeout. Queued batches appear at new sequence
numbers after recovery. Check retry_queue.pending_batches before exporting.`

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	err := execute(ctx, os.Args[1:], os.Stdout)
	if err != nil && !errors.Is(err, flag.ErrHelp) && !errors.Is(err, context.Canceled) {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
func execute(ctx context.Context, args []string, out io.Writer) error {
	if len(args) == 0 || args[0] == "help" || args[0] == "-h" || args[0] == "--help" {
		fmt.Fprintln(out, usage)
		return nil
	}
	flags := flag.NewFlagSet(args[0], flag.ContinueOnError)
	parse := func() error {
		if err := flags.Parse(args[1:]); err != nil {
			return err
		}
		if flags.NArg() != 0 {
			return errors.New("unexpected positional arguments")
		}
		return nil
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return err
	}
	path := filepath.Join(home, ".local/share/agent-telemetry/events.sqlite")
	if args[0] == "serve" || args[0] == "replay" || args[0] == "backfill" {
		flags.StringVar(&path, "db", path, "SQLite event journal")
	}
	port := 17321
	if args[0] == "status" || args[0] == "serve" {
		flags.IntVar(&port, "port", port, "loopback port")
	}
	switch args[0] {
	case "version":
		if err := parse(); err != nil {
			return err
		}
		_, err = fmt.Fprintf(out, "collector %s, schema %s\n", collector.Version, spec.Version)
		return err
	case "schema":
		if err := parse(); err != nil {
			return err
		}
		return json.NewEncoder(out).Encode(map[string]any{"version": spec.Version, "events": spec.Events})
	case "serve":
		var opt watch.Options
		jev := os.Getenv("PI_JEV_BENCH_LOG")
		if jev == "" {
			jev = filepath.Join(home, ".jev-harness/log.jsonl")
		}
		watchFiles := flags.Bool("watch", false, "enable file sources, set individual paths to empty to disable")
		flags.StringVar(&opt.Jev, "jev", jev, "Jev log")
		flags.StringVar(&opt.Magpie, "magpie", filepath.Join(home, ".config/magpie/usage.jsonl"), "Magpie log")
		flags.StringVar(&opt.Foldport, "foldport", filepath.Join(home, ".local/share/foldport/omp-migration.*/foldport-launch.log"), "Foldport log or glob")
		flags.StringVar(&opt.Streams, "streams", "", "path to Node adapter for Intercom and local Kata (all projects)")
		flags.DurationVar(&opt.Interval, "interval", 3*time.Second, "file poll interval (streams use at least 10s)")
		flags.Int64Var(&opt.Tail, "initial-bytes", 1<<20, "bytes per file on first start, -1 reads from start")
		if err := parse(); err != nil {
			return err
		}
		if !*watchFiles {
			opt.Foldport = ""
			opt.Jev = ""
			opt.Magpie = ""
		}
		if port < 0 || port > 65535 || opt.Interval < time.Second || opt.Tail < -1 {
			return errors.New("invalid port, interval or initial byte count")
		}
		return serve(ctx, port, path, opt)
	case "status":
		if err := parse(); err != nil {
			return err
		}
		if port < 1 || port > 65535 {
			return errors.New("invalid port")
		}
		cli := &http.Client{Timeout: 4 * time.Second, Transport: &http.Transport{}, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
		req, err := http.NewRequestWithContext(ctx, "GET", "http://127.0.0.1:"+strconv.Itoa(port)+"/health", nil)
		if err != nil {
			return err
		}
		res, err := cli.Do(req)
		if err != nil {
			return err
		}
		defer res.Body.Close()
		if res.StatusCode != 200 {
			return fmt.Errorf("health check returned %d", res.StatusCode)
		}
		enc := json.NewEncoder(out)
		enc.SetIndent("", "  ")
		var report json.RawMessage
		if err = json.NewDecoder(io.LimitReader(res.Body, 4<<20)).Decode(&report); err != nil {
			return err
		}
		return enc.Encode(report)
	case "backfill":
		source := flags.String("source", "", "file source (foldport, jev, magpie)")
		file := flags.String("file", "", "specific log file matching the stored checkpoint")
		tail := flags.Int64("bytes", 1<<20, "bytes preceding the live checkpoint to reparse")
		if err := parse(); err != nil {
			return err
		}
		if (*source != "foldport" && *source != "jev" && *source != "magpie") || *file == "" || *tail < 1 {
			return errors.New("backfill requires --source, --file and a positive byte window")
		}
		if _, err := os.Stat(path); err != nil {
			return err
		}
		db, err := store.Open(path)
		if err != nil {
			return err
		}
		defer db.Close()
		stats, err := watch.Backfill(ctx, db, *source, *file, *tail)
		if err != nil {
			return err
		}
		return json.NewEncoder(out).Encode(stats)
	case "replay":
		var f store.Filter
		flags.Int64Var(&f.After, "after", 0, "exclusive sequence")
		flags.Int64Var(&f.Through, "through", 0, "inclusive snapshot high-water mark (0 freezes the current head)")
		flags.StringVar(&f.Source, "source", "", "source token")
		flags.StringVar(&f.Run, "run", "", "exact run ID")
		flags.StringVar(&f.Session, "session", "", "exact session ID")
		maxRows := flags.Int("limit", 0, "stop after this many events (0 means all)")
		live := flags.Bool("follow", false, "poll for new rows after the snapshot")
		newOnly := flags.Bool("new", false, "start at the current head, requires --follow")
		if err := parse(); err != nil {
			return err
		}
		if f.After < 0 || f.Through < 0 || *maxRows < 0 || f.Through > 0 && (f.After > f.Through || *live) || *newOnly && (!*live || f.After != 0) {
			return errors.New("invalid replay range")
		}
		for _, s := range []string{f.Source, f.Session, f.Run} {
			if s != "" && !spec.Token(s) {
				return errors.New("invalid filter")
			}
		}
		db, err := store.ReadOnly(path)
		if err != nil {
			return err
		}
		defer db.Close()
		head, err := db.HighWater(ctx)
		if err != nil {
			return err
		}
		if *newOnly {
			f.After = head
		}
		if f.After > head || f.Through > head {
			return errors.New("sequence beyond journal head")
		}
		return replay(ctx, db, f, *maxRows, *live, out)
	default:
		return errors.New(usage)
	}
}

func serve(ctx context.Context, port int, path string, opt watch.Options) error {
	listener, err := net.Listen("tcp4", "127.0.0.1:"+strconv.Itoa(port))
	if err != nil {
		return err
	}
	defer listener.Close()
	db, err := store.Open(path)
	if err != nil {
		return err
	}
	defer db.Close()
	workerCtx, cancel := context.WithCancel(ctx)
	wait := watch.Start(workerCtx, db, opt)
	defer func() { cancel(); wait() }()
	handler, closeHandler, err := collector.DurableHandler(db, path)
	if err != nil { return err }
	defer closeHandler()
	srv := &http.Server{Handler: handler, ReadHeaderTimeout: 3 * time.Second, ReadTimeout: 6 * time.Second, WriteTimeout: 10 * time.Second, IdleTimeout: 30 * time.Second, MaxHeaderBytes: 16 << 10}
	fmt.Fprintln(os.Stderr, "agent-telemetry", collector.Version, "listening on", listener.Addr())
	done := make(chan error, 1)
	go func() { done <- srv.Serve(listener) }()
	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		shutdown, stop := context.WithTimeout(context.Background(), 5*time.Second)
		defer stop()
		if err := srv.Shutdown(shutdown); err != nil {
			srv.Close()
			return err
		}
		return nil
	}
}
func replay(ctx context.Context, db *store.Store, f store.Filter, limit int, live bool, out io.Writer) error {
	enc := json.NewEncoder(out)
	for {
		f.Limit = 256
		if limit > 0 {
			f.Limit = min(f.Limit, limit)
		}
		page, err := db.Page(ctx, f)
		if err != nil {
			return err
		}
		for _, item := range page.Items {
			if err = enc.Encode(item); err != nil {
				return err
			}
		}
		if limit > 0 {
			limit -= len(page.Items)
			if limit == 0 {
				return nil
			}
		}
		f.After = page.Next
		f.Through = page.Through
		if page.More {
			continue
		}
		if !live {
			return nil
		}
		f.Through = 0
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Second):
		}
	}
}
