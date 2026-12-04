package litestream

import (
	"context"
	"errors"
	"io"
	"testing"
	"time"

	ls "github.com/benbjohnson/litestream"
	"github.com/superfly/ltx"

	"walrusd/replica"
)

func TestSnapshotOnlyStagesAtFlushBarrier(t *testing.T) {
	for _, operation := range []string{"close", "canceled flush", "flush"} {
		t.Run(operation, func(t *testing.T) {
			d := snapshotTestDatabase(t)
			ctx := context.Background()
			view := d.View(&replica.Manifest{}, "flush-test")
			s := snapshotTestWrite(t, ctx, d, view)
			defer s.Close()
			want := 0
			switch operation {
			case "canceled flush":
				canceled, cancel := context.WithCancel(ctx)
				cancel()
				if err := s.DisableWrite(canceled); !errors.Is(err, context.Canceled) {
					t.Fatalf("canceled flush = %v", err)
				}
			case "flush":
				if err := s.DisableWrite(ctx); err != nil {
					t.Fatalf("flush: %v", err)
				}
				want = 1
			}
			_ = s.Close()
			if got := len(view.Staged()); got != want {
				t.Fatalf("staged %d LTX files, want %d", got, want)
			}
		})
	}
}

type stalledSnapshot struct{ ls.ReplicaClient }

func (stalledSnapshot) OpenLTXFile(ctx context.Context, _ int, _, _ ltx.TXID, _, _ int64) (io.ReadCloser, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}

func TestSnapshotOpenHonorsRequestDeadline(t *testing.T) {
	d := snapshotTestDatabase(t)
	view := d.View(&replica.Manifest{}, "deadline-test")
	s := snapshotTestWrite(t, context.Background(), d, view)
	if err := s.DisableWrite(context.Background()); err != nil {
		t.Fatalf("flush: %v", err)
	}
	if err := s.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	got, err := d.OpenReadSnapshot(ctx, "test", stalledSnapshot{view})
	if got != nil {
		_ = got.Close()
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("open = %v, want deadline exceeded", err)
	}
}

func snapshotTestDatabase(t *testing.T) *Database {
	t.Helper()
	d, err := NewBridge(DefaultConfig()).RegisterDatabase(t.Name(), "test/replica", Profile{Provider: "file", FileRoot: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = d.Close() })
	return d
}

func snapshotTestWrite(t *testing.T, ctx context.Context, d *Database, view *replica.View) *Session {
	t.Helper()
	s, err := d.OpenWriteSnapshot(ctx, "test", view)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	for _, sql := range []string{`BEGIN IMMEDIATE`, `CREATE TABLE notes (id INTEGER PRIMARY KEY)`, `COMMIT`} {
		if _, err := s.Exec(ctx, sql); err != nil {
			t.Fatal(err)
		}
	}
	return s
}
