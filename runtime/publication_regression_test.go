package runtime_test

import (
	"context"
	"database/sql"
	"testing"
	"time"

	"walrusd/lease"
	"walrusd/runtime"
	"walrusd/walrusderr"
)

func TestWarmReaderObservesMinimumTXID(t *testing.T) {
	desc := descriptor(t, "users/warm-reader")
	store := lease.NewMemoryStore()
	writer := openManifestTestRuntime(t, store, "writer", runtime.CompactionConfig{})
	reader := openManifestTestRuntime(t, store, "reader", runtime.CompactionConfig{})
	writePublishedSQL(t, writer, desc, "schema", `CREATE TABLE notes (id INTEGER PRIMARY KEY)`)

	readRows := func(minTXID string, want int) {
		t.Helper()
		ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
		defer cancel()
		var rows int
		if err := reader.WithReadAt(ctx, desc, minTXID, func(ctx context.Context, conn *sql.Conn) error {
			return conn.QueryRowContext(ctx, `SELECT count(*) FROM notes`).Scan(&rows)
		}); err != nil {
			t.Fatalf("read with minimum TXID %q: %v", minTXID, err)
		}
		if rows != want {
			t.Fatalf("read with minimum TXID %q returned %d rows, want %d", minTXID, rows, want)
		}
	}

	readRows("", 0)
	committed := writePublishedSQL(t, writer, desc, "insert", `INSERT INTO notes (id) VALUES (1)`)
	if committed.TXID == "" {
		t.Fatal("committed write returned no TXID")
	}
	readRows(committed.TXID, 1)
}

func TestWriteRejectsTransactionControlWithoutPartialEffects(t *testing.T) {
	ctx := t.Context()
	desc := descriptor(t, "users/atomic-control")
	store := lease.NewMemoryStore()
	writer := openManifestTestRuntime(t, store, "writer", runtime.CompactionConfig{})
	writePublishedSQL(t, writer, desc, "schema", `CREATE TABLE notes (id INTEGER PRIMARY KEY)`)

	_, err := writer.WithWriteContext(ctx, desc, "batch", func(ctx context.Context, conn *sql.Conn) error {
		if _, err := conn.ExecContext(ctx, `INSERT INTO notes (id) VALUES (1)`); err != nil {
			t.Errorf("first batch statement failed: %v", err)
			return err
		}
		_, err := conn.ExecContext(ctx, `SAVEPOINT caller_step`)
		return err
	})
	if got := walrusderr.ClassOf(err); got != walrusderr.ClassInvalidArgument {
		t.Fatalf("caller SAVEPOINT returned %v (class %q), want %q", err, got, walrusderr.ClassInvalidArgument)
	}

	reader := openManifestTestRuntime(t, store, "reader", runtime.CompactionConfig{})
	var rows int
	if err := reader.WithRead(ctx, desc, func(conn *sql.Conn) error {
		return conn.QueryRowContext(ctx, `SELECT count(*) FROM notes`).Scan(&rows)
	}); err != nil {
		t.Fatalf("read committed rows: %v", err)
	}
	if rows != 0 {
		t.Fatalf("rejected batch left %d durable rows, want 0", rows)
	}
}
