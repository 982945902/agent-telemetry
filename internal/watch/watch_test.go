package watch

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"agent-telemetry/internal/store"
)

func TestPartialLineRotationAndCopyTruncate(t *testing.T) {
	path := filepath.Join(t.TempDir(), "jev.jsonl")
	write := func(data string, appendMode bool) {
		t.Helper()
		flags := os.O_WRONLY | os.O_CREATE
		if appendMode {
			flags |= os.O_APPEND
		} else {
			flags |= os.O_TRUNC
		}
		f, err := os.OpenFile(path, flags, 0600)
		if err != nil {
			t.Fatal(err)
		}
		if _, err = f.WriteString(data); err != nil {
			t.Fatal(err)
		}
		if err = f.Close(); err != nil {
			t.Fatal(err)
		}
	}
	line := func(id string) string { return `{"what":"task","id":"` + id + `","ms":1}` + "\n" }
	var cursor string
	poll := func(want string, gaps, reject int) {
		t.Helper()
		p, err := readFile(path, "jev", cursor, -1)
		var got []string
		for _, e := range p.events {
			got = append(got, e.RunID)
		}
		if err != nil || p.gaps != gaps || p.rejected != reject || strings.Join(got, ",") != want {
			t.Fatalf("got %v, gaps=%d rejected=%d err=%v", got, p.gaps, p.rejected, err)
		}
		cursor = p.cursor
	}
	write(line("a")+line("b")[:10], false)
	poll("jev.a", 0, 0)
	poll("", 0, 0)
	write(line("b")[10:], true)
	poll("jev.b", 0, 0)
	write(line("replacement")+line("longer"), false)
	poll("jev.replacement,jev.longer", 1, 0)
	if err := os.Rename(path, path+".1"); err != nil {
		t.Fatal(err)
	}
	write(line("next"), false)
	poll("jev.next", 1, 0)
	write(strings.Repeat("x", maxLine+15), true)
	poll("", 0, 1)
	write("\n"+line("after"), true)
	poll("jev.after", 0, 0)
	cursor = ""
	p, err := readFile(path, "jev", "", int64(len(line("after"))+3))
	if err != nil || len(p.events) != 1 || p.events[0].RunID != "jev.after" || p.rejected != 0 {
		t.Fatalf("cold tail %+v, %v", p, err)
	}
}
func TestRepairOnlyBeforeCheckpoint(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	db, err := store.Open(filepath.Join(dir, "events.sqlite"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	path := filepath.Join(dir, "foldport.log")
	line := "2026/12/07 18:10:05 INFO foldport provider call operation=relay provider=magpie status=200\n"
	// Identical lines in different positions are distinct events. Leave the first
	// line outside the repair window and append one after the live checkpoint.
	data := strings.Repeat(line, maxLines+2)
	write := func(content string) {
		t.Helper()
		if err := os.WriteFile(path, []byte(content), 0600); err != nil {
			t.Fatal(err)
		}
	}
	write(data)
	p, err := readFile(path, "foldport", "", int64(len(line)))
	if err != nil || len(p.events) != 1 || p.events[0].Data["result"] != "http_200" {
		t.Fatal(p, err)
	}
	cp := &store.Checkpoint{Source: "foldport", Cursor: p.cursor, State: "unavailable", Rejected: maxLines + 1}
	if err := db.Commit(ctx, p.events, cp); err != nil {
		t.Fatal(err)
	}
	write(data + line)
	for _, expected := range []int{maxLines, 0} {
		got, err := Backfill(ctx, db, "foldport", path, int64(len(data)-len(line)+2))
		if err != nil || got.Inserted != expected || got.Existing != maxLines+1-expected || got.Rejected != 0 {
			t.Fatal(got, err)
		}
	}
	cursor, err := db.Cursor(ctx, "foldport")
	if err != nil || cursor != p.cursor {
		t.Fatal("moved live reader", err)
	}
	status, err := db.Status(ctx)
	if err != nil || len(status) != 1 || status[0].State != "unavailable" || status[0].Rejected != maxLines+1 || status[0].Accepted != maxLines+1 || status[0].Duplicates != 0 {
		t.Fatal(status, err)
	}
	next, err := readFile(path, "foldport", cursor, -1)
	if err != nil || len(next.events) != 1 || next.gaps != 0 {
		t.Fatal(next, err)
	}
	write(strings.ReplaceAll(data, "status=200", "status=504"))
	if _, err := Backfill(ctx, db, "foldport", path, int64(len(data))); err == nil {
		t.Fatal("imported bytes after truncate and regrowth")
	}
	if err := os.Rename(path, path+".old"); err != nil {
		t.Fatal(err)
	}
	write(data)
	if _, err := Backfill(ctx, db, "foldport", path, int64(len(data))); err == nil {
		t.Fatal("imported a different file with the same ending")
	}
}

func TestStreamResetIsolation(t *testing.T) {
	b := []byte(`{"cursor":"3","reset":true,"events":[{"source":"intercom","name":"intercom.delivery","id":"1:123","at":"2026-01-01T00:00:00Z","data":{"state":"host_accepted"}},{"source":"kata","name":"kata.issue.created"}]}`)
	p, err := parseStream(b, "intercom", "27")
	if err != nil || p.gaps != 1 || p.rejected != 1 || len(p.events) != 1 || p.cursor != "3" {
		t.Fatal(p, err)
	}
	if _, err = parseStream([]byte(`{"cursor":"3","reset":false,"events":[]}`), "intercom", "27"); err == nil {
		t.Fatal("silent cursor rewind")
	}
}
