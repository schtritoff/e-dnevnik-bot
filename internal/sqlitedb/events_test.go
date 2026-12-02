// SPDX-FileCopyrightText: 2026 schtritoff
// SPDX-License-Identifier: MIT

package sqlitedb

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/dkorunic/e-dnevnik-bot/internal/msgtypes"
)

// eventRow is one row of the events store, as --records writes it.
type eventRow struct {
	EventKey     []byte
	Username     string
	Subject      string
	Class        string
	Code         int
	Average      string
	Fields       string
	Descriptions string
	EventTime    sql.NullString
	FirstSeen    string
	LastSeen     string
}

// fetchEvent returns g's stored row, or nil when absent.
func fetchEvent(t *testing.T, db *Edb, key []byte) *eventRow {
	t.Helper()

	row := db.db.QueryRowContext(context.Background(), `
		SELECT event_key, username, subject, class, code, average,
		       fields, descriptions, event_time, first_seen, last_seen
		FROM events WHERE event_key = ?
	`, key)

	var e eventRow

	err := row.Scan(&e.EventKey, &e.Username, &e.Subject, &e.Class, &e.Code, &e.Average,
		&e.Fields, &e.Descriptions, &e.EventTime, &e.FirstSeen, &e.LastSeen)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}

	if err != nil {
		t.Fatalf("reading the events row failed: %v", err)
	}

	return &e
}

// kvFlagged reports whether the dedup flag exists for key, without flagging:
// CheckAndFlagTTL itself writes, so it cannot probe this.
func kvFlagged(t *testing.T, db *Edb, key []byte) bool {
	t.Helper()

	var one int

	err := db.db.QueryRowContext(context.Background(), "SELECT 1 FROM kv WHERE key = ?", key).Scan(&one)
	if errors.Is(err, sql.ErrNoRows) {
		return false
	}

	if err != nil {
		t.Fatalf("probing the flag failed: %v", err)
	}

	return true
}

func sampleGrade() msgtypes.Message {
	return msgtypes.Message{
		Code:         msgtypes.Grade,
		Username:     "jan.stritof@skole.hr",
		Subject:      "Hrvatski jezik",
		Fields:       []string{"2.12.", "Pismena provjera", "4", "Vrlo dobar"},
		Descriptions: []string{"Datum", "Vrsta", "Ocjena", "Bilješka"},
		Average:      "4.50",
	}
}

// TestCheckAndFlagRecordStoresEvent pins the --records contract: a new event's
// readable row commits with its dedup flag, in one transaction, with Croatian
// text intact and the average in its own column.
func TestCheckAndFlagRecordStoresEvent(t *testing.T) {
	t.Parallel()

	db, err := New(t.Context(), filepath.Join(t.TempDir(), "events.db.sqlite"))
	if err != nil {
		t.Fatalf("New() failed: %v", err)
	}

	defer db.Close() //nolint:errcheck

	ctx := context.Background()
	g := sampleGrade()
	key := hashContent(g.Username, g.Subject, g.Fields)

	found, err := db.CheckAndFlagRecord(ctx, g.Username, g.Subject, g.Fields, nil, EventRecord(g))
	if err != nil {
		t.Fatalf("CheckAndFlagRecord() failed: %v", err)
	}

	if found {
		t.Fatal("a new event counted as already seen")
	}

	// The same transaction: the flag must exist alongside the record.
	if !kvFlagged(t, db, key) {
		t.Fatal("the event was recorded but not flagged; the record must commit with the flag")
	}

	e := fetchEvent(t, db, key)
	if e == nil {
		t.Fatal("the events row was not stored")
	}

	if e.Username != g.Username || e.Subject != g.Subject {
		t.Errorf("stored username/subject = %q/%q, want %q/%q", e.Username, e.Subject, g.Username, g.Subject)
	}

	if e.Code != int(msgtypes.Grade) {
		t.Errorf("stored code = %d, want %d", e.Code, msgtypes.Grade)
	}

	if e.Average != g.Average {
		t.Errorf("stored average = %q, want %q in its own column", e.Average, g.Average)
	}

	var fields []string

	if err := json.Unmarshal([]byte(e.Fields), &fields); err != nil {
		t.Fatalf("stored fields are not JSON: %v", err)
	}

	if len(fields) != len(g.Fields) {
		t.Fatalf("stored fields = %v, want %v", fields, g.Fields)
	}

	for i := range g.Fields {
		if fields[i] != g.Fields[i] {
			t.Errorf("stored fields[%d] = %q, want %q — Croatian text must survive the round trip", i, fields[i], g.Fields[i])
		}
	}

	if e.EventTime.Valid {
		t.Errorf("stored event_time = %q, want NULL for an event with no portal timestamp", e.EventTime.String)
	}

	if e.FirstSeen == "" || e.LastSeen == "" {
		t.Error("stored first_seen/last_seen are empty")
	}
}

// An exam sets its portal timestamp; the record must carry it as RFC3339.
func TestEventRecordStoresExamTimestamp(t *testing.T) {
	t.Parallel()

	db, err := New(t.Context(), filepath.Join(t.TempDir(), "exam.db.sqlite"))
	if err != nil {
		t.Fatalf("New() failed: %v", err)
	}

	defer db.Close() //nolint:errcheck

	g := msgtypes.Message{
		Code:      msgtypes.Exam,
		Username:  "u",
		Subject:   "Matematika",
		Fields:    []string{"Matematika", "05.12.2026.", "Kontrolna vježba"},
		Timestamp: time.Date(2026, time.December, 5, 8, 0, 0, 0, time.UTC),
	}

	found, err := db.CheckAndFlagRecord(t.Context(), g.Username, g.Subject, g.Fields, nil, EventRecord(g))
	if err != nil || found {
		t.Fatalf("CheckAndFlagRecord() = %v, %v; want the event stored as new", found, err)
	}

	key := hashContent(g.Username, g.Subject, g.Fields)
	e := fetchEvent(t, db, key)
	if e == nil {
		t.Fatal("the events row was not stored")
	}

	want := g.Timestamp.UTC().Format(time.RFC3339)
	if !e.EventTime.Valid || e.EventTime.String != want {
		t.Errorf("stored event_time = %v, want %q", e.EventTime, want)
	}
}

// A failing record must leave the event unflagged — the record is a commitment
// the flag does not make alone — and a retry must then succeed end to end.
func TestCheckAndFlagRecordErrorLeavesEventUnflagged(t *testing.T) {
	t.Parallel()

	db, err := New(t.Context(), filepath.Join(t.TempDir(), "recorderr.db.sqlite"))
	if err != nil {
		t.Fatalf("New() failed: %v", err)
	}

	defer db.Close() //nolint:errcheck

	ctx := context.Background()
	g := sampleGrade()

	boom := errors.New("boom")

	if _, err := db.CheckAndFlagRecord(ctx, g.Username, g.Subject, g.Fields, nil,
		func(context.Context, *sql.Conn, []byte) error { return boom }); !errors.Is(err, boom) {
		t.Fatalf("failing record: err = %v, want boom", err)
	}

	key := hashContent(g.Username, g.Subject, g.Fields)

	if kvFlagged(t, db, key) {
		t.Fatal("the event was flagged despite the record failing; the retry would never store it")
	}

	found, err := db.CheckAndFlagRecord(ctx, g.Username, g.Subject, g.Fields, nil, EventRecord(g))
	if err != nil || found {
		t.Fatalf("retry after rollback: found = %v, err = %v, want the event stored as new", found, err)
	}

	if e := fetchEvent(t, db, hashContent(g.Username, g.Subject, g.Fields)); e == nil {
		t.Fatal("the retried event was not recorded")
	}
}

// An event seen under a class alias is not new, so it must not re-record: the
// original row is the same event, only the subject's class suffix differs.
func TestCheckAndFlagRecordAliasDoesNotRecord(t *testing.T) {
	t.Parallel()

	db, err := New(t.Context(), filepath.Join(t.TempDir(), "alias.db.sqlite"))
	if err != nil {
		t.Fatalf("New() failed: %v", err)
	}

	defer db.Close() //nolint:errcheck

	ctx := context.Background()

	multi := sampleGrade()
	multi.Subject = "Hrvatski jezik / 6.B"
	multi.Class = "6.B"

	if found, err := db.CheckAndFlagRecord(ctx, multi.Username, multi.Subject, multi.Fields, nil, EventRecord(multi)); err != nil || found {
		t.Fatalf("multi-class form: found = %v, err = %v, want stored as new", found, err)
	}

	recorded := false

	// The single-class form of the same event, with the multi-class form as
	// its alias.
	single := sampleGrade()
	single.Class = "6.B"

	found, err := db.CheckAndFlagRecord(ctx, single.Username, single.Subject, single.Fields, nil,
		func(context.Context, *sql.Conn, []byte) error {
			recorded = true

			return nil
		},
		Alias{SubBucket: multi.Subject, Target: multi.Fields})
	if err != nil || !found {
		t.Fatalf("aliased form: found = %v, err = %v, want seen through the alias", found, err)
	}

	if recorded {
		t.Error("the alias form re-recorded an event already stored under its other class form")
	}

	if e := fetchEvent(t, db, hashContent(multi.Username, multi.Subject, multi.Fields)); e == nil {
		t.Fatal("the original record is missing")
	}
}

// A dedup-TTL re-fire is the same identity seen again: the upsert must refresh
// last_seen and keep first_seen, not replace the row.
func TestEventRecordRefirePreservesFirstSeen(t *testing.T) {
	t.Parallel()

	db, err := New(t.Context(), filepath.Join(t.TempDir(), "refire.db.sqlite"))
	if err != nil {
		t.Fatalf("New() failed: %v", err)
	}

	defer db.Close() //nolint:errcheck

	ctx := context.Background()
	g := sampleGrade()
	key := hashContent(g.Username, g.Subject, g.Fields)

	if _, err := db.CheckAndFlagRecord(ctx, g.Username, g.Subject, g.Fields, nil, EventRecord(g)); err != nil {
		t.Fatalf("CheckAndFlagRecord() failed: %v", err)
	}

	// A first_seen from long ago, as an install that has run for a year would
	// have written it.
	if _, err := db.db.ExecContext(ctx,
		"UPDATE events SET first_seen = ? WHERE event_key = ?",
		"2025-12-02T08:00:00Z", key); err != nil {
		t.Fatalf("aging first_seen failed: %v", err)
	}

	// The dedup TTL expires: the event re-fires as new.
	if _, err := db.db.ExecContext(ctx, "DELETE FROM kv WHERE key = ?", key); err != nil {
		t.Fatalf("expiring the flag failed: %v", err)
	}

	if _, err := db.CheckAndFlagRecord(ctx, g.Username, g.Subject, g.Fields, nil, EventRecord(g)); err != nil {
		t.Fatalf("CheckAndFlagRecord() on refire failed: %v", err)
	}

	e := fetchEvent(t, db, key)
	if e == nil {
		t.Fatal("the refired event did not keep its row")
	}

	if e.FirstSeen != "2025-12-02T08:00:00Z" {
		t.Errorf("refire rewrote first_seen to %q; it must survive a re-fire", e.FirstSeen)
	}

	if e.LastSeen == e.FirstSeen {
		t.Errorf("refire left last_seen = %q; it must refresh", e.LastSeen)
	}
}

// The record path keeps the per-key exclusivity the flag path has: of many
// concurrent callers on one identity, exactly one may store it.
func TestCheckAndFlagRecordIsExclusivePerKey(t *testing.T) {
	t.Parallel()

	const goroutines = 16

	db, err := New(t.Context(), filepath.Join(t.TempDir(), "exclusive-record.db.sqlite"))
	if err != nil {
		t.Fatalf("New() failed: %v", err)
	}

	defer db.Close() //nolint:errcheck

	g := sampleGrade()
	key := hashContent(g.Username, g.Subject, g.Fields)

	var (
		start  = make(chan struct{})
		wg     sync.WaitGroup
		mu     sync.Mutex
		stored int
	)

	for range goroutines {
		wg.Go(func() {
			<-start

			found, err := db.CheckAndFlagRecord(context.Background(), g.Username, g.Subject, g.Fields, nil, EventRecord(g))

			mu.Lock()
			defer mu.Unlock()

			if err != nil {
				return
			}

			if !found {
				stored++
			}
		})
	}

	close(start)
	wg.Wait()

	if stored != 1 {
		t.Errorf("%d of %d concurrent callers stored the event, want exactly 1", stored, goroutines)
	}

	if e := fetchEvent(t, db, key); e == nil {
		t.Fatal("the event was not recorded at all")
	}
}
