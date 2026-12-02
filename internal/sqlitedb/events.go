// SPDX-FileCopyrightText: 2026 schtritoff
// SPDX-License-Identifier: MIT

package sqlitedb

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"time"

	"github.com/dkorunic/e-dnevnik-bot/internal/msgtypes"
)

// eventsSchema is the readable, SQL-queryable store of every scraped event,
// written by --records. Unlike the kv table it carries no expiry: the point is
// a permanent local copy of the portal, so a later read needs no scrape. The
// code column holds a msgtypes.EventCode ordinal — those are appended to, never
// reordered (a persisted format, like the CBOR queue), so a stored code keeps
// its meaning across upgrades.
const eventsSchema = `
	CREATE TABLE IF NOT EXISTS events (
		event_key BLOB PRIMARY KEY,
		username TEXT NOT NULL,
		subject TEXT NOT NULL,
		class TEXT,
		code INTEGER NOT NULL,
		average TEXT,
		fields TEXT NOT NULL,
		descriptions TEXT,
		event_time TEXT,
		first_seen TEXT NOT NULL,
		last_seen TEXT NOT NULL
	);
	CREATE INDEX IF NOT EXISTS idx_events_user_code ON events(username, code);
`

// RecordFunc stores one newly flagged event's readable record, keyed by key,
// the event's dedup identity, on conn — the transaction's own connection. It
// runs inside the flagging transaction, so an error leaves the event unflagged,
// like the row func's. Unlike the row func it writes through conn, but it must
// not open another connection: the write lock is held.
type RecordFunc func(ctx context.Context, conn *sql.Conn, key []byte) error

// EventRecord returns the RecordFunc that upserts g into the events table.
// Fields and Descriptions go in as JSON so SQLite's json functions can read
// them; pass g before withAverage appends its display row, since the average
// has a column of its own and the stored fields stay exactly the dedup
// identity. The first sighting writes the row; a later sighting under the same
// identity — the dedup TTL has expired and re-fired it — refreshes last_seen
// and keeps first_seen.
func EventRecord(g msgtypes.Message) RecordFunc {
	return func(ctx context.Context, conn *sql.Conn, key []byte) error {
		return storeEventRecord(ctx, conn, key, g, time.Now().UTC())
	}
}

// storeEventRecord upserts one event row inside the caller's transaction.
func storeEventRecord(ctx context.Context, conn *sql.Conn, key []byte, g msgtypes.Message, seen time.Time) error {
	fields, err := json.Marshal(g.Fields)
	if err != nil {
		return fmt.Errorf("could not encode event fields: %w", err)
	}

	descriptions, err := json.Marshal(g.Descriptions)
	if err != nil {
		return fmt.Errorf("could not encode event descriptions: %w", err)
	}

	// Scraper-set portal times only: grades and notes carry none, and their
	// date lives in Fields.
	eventTime := sql.NullString{Valid: !g.Timestamp.IsZero()}
	if eventTime.Valid {
		eventTime.String = g.Timestamp.UTC().Format(time.RFC3339)
	}

	seenAt := seen.Format(time.RFC3339)

	// The upsert, not INSERT OR REPLACE, is what keeps first_seen through a
	// dedup-TTL re-fire: the identity is the same event, only seen again.
	if _, err = conn.ExecContext(ctx, `
		INSERT INTO events (
			event_key, username, subject, class, code, average,
			fields, descriptions, event_time, first_seen, last_seen
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(event_key) DO UPDATE SET
			last_seen = excluded.last_seen
	`,
		key, g.Username, g.Subject, g.Class, g.Code, g.Average,
		string(fields), string(descriptions), eventTime, seenAt, seenAt,
	); err != nil {
		return fmt.Errorf("could not store event record: %w", err)
	}

	return nil
}
