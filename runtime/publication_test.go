package runtime_test

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"walrusd/lease"
	"walrusd/litestream"
	"walrusd/runtime"
)

type publicationReplyStore struct {
	*lease.MemoryStore
	loseReply atomic.Bool
}

func (s *publicationReplyStore) ReplaceIfToken(ctx context.Context, key, expected string, body []byte) (string, error) {
	var before, after lease.Record
	old, _, _ := s.MemoryStore.Get(ctx, key)
	_ = json.Unmarshal(old, &before)
	_ = json.Unmarshal(body, &after)
	token, err := s.MemoryStore.ReplaceIfToken(ctx, key, expected, body)
	if err == nil && after.Head != before.Head && s.loseReply.CompareAndSwap(true, false) {
		return "", errors.New("publication response lost")
	}
	return token, err
}

func TestSelectedPublicationRecoversAfterLostReply(t *testing.T) {
	store := &publicationReplyStore{MemoryStore: lease.NewMemoryStore()}
	cfg := runtime.DefaultConfig()
	cfg.Compaction.Enabled = false
	cfg.RetryPolicy = runtime.RetryPolicy{}
	var advance atomic.Bool
	cfg.Lease.Now = func() time.Time {
		now := time.Now()
		if advance.Load() {
			return now.Add(2 * time.Minute)
		}
		return now
	}
	writer, err := runtime.New(store, "original", cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = writer.Close() })
	successor, err := runtime.New(store, "successor", cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = successor.Close() })
	d := runtime.DatabaseDescriptor{
		DatabaseID:  "users/takeover",
		Storage:     litestream.Profile{Provider: "file", FileRoot: t.TempDir()},
		Credentials: runtime.StaticCredentials{},
	}
	ctx := context.Background()
	if _, err := writer.WithWrite(ctx, d, "schema", func(conn *sql.Conn) error {
		_, err := conn.ExecContext(ctx, `CREATE TABLE notes (id INTEGER PRIMARY KEY)`)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	store.loseReply.Store(true)
	if _, err := writer.WithWrite(ctx, d, "save", func(conn *sql.Conn) error {
		_, err := conn.ExecContext(ctx, `INSERT INTO notes (id) VALUES (1)`)
		return err
	}); err == nil {
		t.Fatal("unconfirmed marker was acknowledged")
	}
	var count int
	if err := successor.WithRead(ctx, d, func(conn *sql.Conn) error {
		return conn.QueryRowContext(ctx, `SELECT count(*) FROM notes`).Scan(&count)
	}); err != nil || count != 0 {
		t.Fatalf("read before recovery = %d, %v; want old committed state", count, err)
	}
	advance.Store(true)
	res, err := successor.WithWrite(ctx, d, "save", func(*sql.Conn) error {
		return errors.New("already selected transaction was run again")
	})
	if err != nil || !res.Deduplicated {
		t.Fatalf("recovered write = %+v, %v; want the selected result", res, err)
	}
	if err := successor.WithReadAt(ctx, d, res.TXID, func(ctx context.Context, conn *sql.Conn) error {
		return conn.QueryRowContext(ctx, `SELECT count(*) FROM notes`).Scan(&count)
	}); err != nil || count != 1 {
		t.Fatalf("read after recovery = %d, %v; want one durable row", count, err)
	}
}

func TestWriteDoesNotWaitForCachedReader(t *testing.T) {
	rt := newTestRuntime(t, "read-isolation")
	t.Cleanup(func() { _ = rt.Close() })
	d := descriptor(t, "users/read-isolation")
	ctx := context.Background()
	if _, err := rt.WithWrite(ctx, d, "schema", func(conn *sql.Conn) error {
		_, err := conn.ExecContext(ctx, `CREATE TABLE notes (id INTEGER PRIMARY KEY)`)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	read := func(conn *sql.Conn) error {
		var count int
		return conn.QueryRowContext(ctx, `SELECT count(*) FROM notes`).Scan(&count)
	}
	if err := rt.WithRead(ctx, d, read); err != nil {
		t.Fatal(err)
	}
	started, release, finished := make(chan struct{}), make(chan struct{}), make(chan error, 1)
	readerDone := make(chan struct{})
	defer func() {
		close(release)
		<-readerDone
	}()
	go func() {
		defer close(readerDone)
		finished <- rt.WithRead(ctx, d, func(conn *sql.Conn) error {
			close(started)
			<-release
			return read(conn)
		})
	}()
	select {
	case <-started:
	case err := <-finished:
		t.Fatalf("read did not enter callback: %v", err)
	case <-time.After(2 * time.Second):
		t.Fatal("read did not start")
	}
	write := make(chan error, 1)
	go func() {
		_, err := rt.WithWrite(ctx, d, "save", func(conn *sql.Conn) error {
			_, err := conn.ExecContext(ctx, `INSERT INTO notes (id) VALUES (1)`)
			return err
		})
		write <- err
	}()
	select {
	case err := <-write:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("writer waited for an active cached reader")
	}
}
