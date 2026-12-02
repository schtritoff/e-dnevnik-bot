// SPDX-FileCopyrightText: 2026 schtritoff
// SPDX-License-Identifier: MIT

package main

import (
	"database/sql"
	"encoding/json"
	"path/filepath"
	"testing"

	"github.com/dkorunic/e-dnevnik-bot/internal/msgtypes"
	"github.com/dkorunic/e-dnevnik-bot/internal/sqlitedb"
)

// setRecords points the package-level flag at v for the duration of the test.
// Callers must not run in parallel — the pointer is process-global.
func setRecords(t *testing.T, v bool) {
	t.Helper()

	orig := records
	records = &v

	t.Cleanup(func() { records = orig })
}

// recordedEvent is one row of the events store --records writes.
type recordedEvent struct {
	Username string
	Subject  string
	Class    string
	Code     msgtypes.EventCode
	Fields   []string
}

// eventsRows reads every row of the events store, fields decoded.
func eventsRows(t *testing.T, path string) []recordedEvent {
	t.Helper()

	db, err := sql.Open("sqlite", path+".sqlite")
	if err != nil {
		t.Fatalf("sql.Open() failed: %v", err)
	}

	defer db.Close() //nolint:errcheck

	rows, err := db.Query(`SELECT username, subject, class, code, fields FROM events ORDER BY username, subject`)
	if err != nil {
		t.Fatalf("reading the events table failed: %v", err)
	}

	defer rows.Close() // read-only cursor cleanup

	var out []recordedEvent

	for rows.Next() {
		var (
			e      recordedEvent
			fields []byte
		)

		if err := rows.Scan(&e.Username, &e.Subject, &e.Class, &e.Code, &fields); err != nil {
			t.Fatalf("scanning an events row failed: %v", err)
		}

		if err := json.Unmarshal(fields, &e.Fields); err != nil {
			t.Fatalf("decoding stored fields failed: %v", err)
		}

		out = append(out, e)
	}

	return out
}

// TestMsgDedupRecordsOffStoresNothing pins the default: without --records the
// pipeline behaves exactly as before, and the events table stays empty.
// Not parallel: mutates package-level flag pointers.
func TestMsgDedupRecordsOffStoresNothing(t *testing.T) {
	setRelevancePeriod(t, 0)
	setReadingList(t, false)
	setRecords(t, false)

	path := filepath.Join(t.TempDir(), "records-off.db")

	eDB := openExistingDB(t, path)
	defer eDB.Close() //nolint:errcheck

	got := runDedup(t, t.Context(), eDB, grade("Matematika"))
	if len(got) != 1 {
		t.Fatalf("forwarded %d alerts, want the one new event", len(got))
	}

	if rows := eventsRows(t, path); len(rows) != 0 {
		t.Errorf("--records off stored %d events, want 0", len(rows))
	}
}

// TestMsgDedupRecordsStoresEverything: with --records on, a fresh install seeds
// silently but records its whole history, and a later new event is both alerted
// and recorded — the local copy of the portal grows with every scrape, so a
// later read needs no scrape. Not parallel: mutates package-level flag pointers.
func TestMsgDedupRecordsStoresEverything(t *testing.T) {
	setRelevancePeriod(t, 0)
	setReadingList(t, false)
	setRecords(t, true)

	path := filepath.Join(t.TempDir(), "records-on.db")

	history := []msgtypes.Message{grade("Matematika"), grade("Fizika"), grade("Kemija")}

	eDB, err := sqlitedb.New(t.Context(), path)
	if err != nil {
		t.Fatalf("sqlitedb.New() failed: %v", err)
	}

	if eDB.Existing() {
		t.Fatal("a brand-new database reported Existing()")
	}

	// First run: silent seeding, but every event recorded.
	if got := runDedup(t, t.Context(), eDB, history...); len(got) != 0 {
		t.Fatalf("first run forwarded %d alerts, want 0", len(got))
	}

	if err := eDB.Close(); err != nil {
		t.Fatalf("Close() failed: %v", err)
	}

	if rows := eventsRows(t, path); len(rows) != len(history) {
		t.Fatalf("first run recorded %d events, want the whole seeded history of %d", len(rows), len(history))
	}

	// Second run: a new event forwards and records.
	eDB, err = sqlitedb.New(t.Context(), path)
	if err != nil {
		t.Fatalf("sqlitedb.New() reopen failed: %v", err)
	}

	defer eDB.Close() //nolint:errcheck

	got := runDedup(t, t.Context(), eDB, grade("Biologija"))
	if len(got) != 1 || got[0].Subject != "Biologija" {
		t.Fatalf("second run forwarded %+v, want the one new event", got)
	}

	if rows := eventsRows(t, path); len(rows) != len(history)+1 {
		t.Errorf("second run left %d recorded events, want %d", len(rows), len(history)+1)
	}
}

// TestMsgDedupRecordsSuppressedEvents: the alert gates (--exams=false and
// friends) decide forwarding only. Suppressed events are part of the local copy,
// so they must be recorded too.
// Not parallel: mutates package-level flag pointers.
func TestMsgDedupRecordsSuppressedEvents(t *testing.T) {
	setRelevancePeriod(t, 0)
	setReadingList(t, false)
	setRecords(t, true)

	path := filepath.Join(t.TempDir(), "records-suppressed.db")

	eDB := openExistingDB(t, path)
	defer eDB.Close() //nolint:errcheck

	off := false
	orig := examAlerts
	examAlerts = &off

	defer func() { examAlerts = orig }()

	exam := msgtypes.Message{
		Code:     msgtypes.Exam,
		Username: "testuser",
		Subject:  "Matematika",
		Fields:   []string{"Matematika", "05.12.2026.", "Kontrolna vježba"},
	}

	if got := runDedup(t, t.Context(), eDB, exam); len(got) != 0 {
		t.Fatalf("--exams off forwarded %d alerts, want 0", len(got))
	}

	if rows := eventsRows(t, path); len(rows) != 1 || rows[0].Code != msgtypes.Exam {
		t.Errorf("suppressed exam stored %+v, want the one recorded event", rows)
	}
}
