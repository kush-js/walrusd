package runtime_test

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/benbjohnson/litestream/file"

	"walrusd/lease"
	"walrusd/replica"
	"walrusd/runtime"
)

func manifestTestRuntime(t *testing.T, compaction runtime.CompactionConfig) (*runtime.Runtime, runtime.DatabaseDescriptor, string) {
	t.Helper()
	desc := descriptor(t, "users/u1")
	desc.Storage.RootPrefix = "orgs/o1"
	rt := openManifestTestRuntime(t, lease.NewMemoryStore(), "manifest-test", compaction)
	return rt, desc, replicaFileRoot(t, desc)
}

func openManifestTestRuntime(t *testing.T, store lease.Store, owner string, compaction runtime.CompactionConfig) *runtime.Runtime {
	t.Helper()
	cfg := runtime.DefaultConfig()
	cfg.Litestream.WriteBufferRootPath = t.TempDir()
	cfg.Litestream.ReplicaCacheBytes = 0
	cfg.Litestream.LevelListingCacheTTL = 0
	cfg.Compaction = compaction
	rt, err := runtime.New(store, owner, cfg)
	if err != nil {
		t.Fatalf("new runtime: %v", err)
	}
	t.Cleanup(func() {
		if err := rt.Close(); err != nil {
			t.Errorf("close runtime: %v", err)
		}
	})
	return rt
}

func replicaFileRoot(t *testing.T, desc runtime.DatabaseDescriptor) string {
	t.Helper()
	db, err := desc.Identity()
	if err != nil {
		t.Fatalf("database identity: %v", err)
	}
	return filepath.Join(desc.Storage.FileRoot, filepath.FromSlash(db.ReplicaPrefix(desc.Storage.RootPrefix)))
}

func openManifestTestStore(t *testing.T, root string) replica.Store {
	t.Helper()
	store, err := replica.NewStore(replica.Config{Provider: "file", FileRoot: root})
	if err != nil {
		t.Fatalf("open replica object store: %v", err)
	}
	return store
}

func readManifest(t *testing.T, ctx context.Context, store replica.Store) *replica.Manifest {
	t.Helper()
	_, manifest, err := replica.LoadLatest(ctx, store)
	if err != nil {
		t.Fatalf("load committed manifest: %v", err)
	}
	if manifest == nil {
		t.Fatal("no committed manifest")
	}
	return manifest
}

func writePublishedSQL(t *testing.T, rt *runtime.Runtime, desc runtime.DatabaseDescriptor, key, query string, args ...any) runtime.WriteResult {
	t.Helper()
	result, err := rt.WithWriteContext(t.Context(), desc, key, func(ctx context.Context, conn *sql.Conn) error {
		_, err := conn.ExecContext(ctx, query, args...)
		return err
	})
	if err != nil {
		t.Fatalf("write %q: %v", key, err)
	}
	return result
}

func TestManifestCreatedUsedAndRebuilt(t *testing.T) {
	ctx := t.Context()
	source, desc, sourceRoot := manifestTestRuntime(t, runtime.CompactionConfig{})
	readNotes := func(rt *runtime.Runtime, desc runtime.DatabaseDescriptor, want string) {
		t.Helper()
		var got string
		if err := rt.WithRead(ctx, desc, func(conn *sql.Conn) error {
			return conn.QueryRowContext(ctx, `SELECT group_concat(body, ',') FROM (SELECT body FROM notes ORDER BY id)`).Scan(&got)
		}); err != nil {
			t.Fatalf("read notes: %v", err)
		}
		if got != want {
			t.Fatalf("notes = %q, want %q", got, want)
		}
	}

	writePublishedSQL(t, source, desc, "schema", `CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT)`)
	writePublishedSQL(t, source, desc, "first", `INSERT INTO notes (id, body) VALUES (1, 'one')`)
	seed := readManifest(t, ctx, openManifestTestStore(t, sourceRoot))
	if got := seed.MaxTXID(); got != 2 {
		t.Fatalf("seed manifest max TXID = %d, want 2", got)
	}
	readNotes(source, desc, "one")

	// Copy only the committed LTX bytes to their original Litestream paths.
	// This destination has no head or manifest and must read by legacy listing.
	legacyDesc := desc
	legacyDesc.Storage.FileRoot = t.TempDir()
	legacyRoot := replicaFileRoot(t, legacyDesc)
	legacyClient := file.NewReplicaClient(legacyRoot)
	for _, segment := range seed.Files {
		if segment.Object == "" {
			t.Fatalf("seed segment has no staged object: %+v", segment)
		}
		src, err := os.Open(filepath.Join(sourceRoot, filepath.FromSlash(segment.Object)))
		if err != nil {
			t.Fatalf("open seed segment %q: %v", segment.Object, err)
		}
		_, writeErr := legacyClient.WriteLTXFile(ctx, segment.Level, segment.MinTXID, segment.MaxTXID, src)
		if err := errors.Join(writeErr, src.Close()); err != nil {
			t.Fatalf("copy legacy segment %q: %v", segment.Object, err)
		}
	}

	legacy := openManifestTestRuntime(t, lease.NewMemoryStore(), "legacy-migration", runtime.CompactionConfig{})
	readNotes(legacy, legacyDesc, "one")
	writePublishedSQL(t, legacy, legacyDesc, "second", `INSERT INTO notes (id, body) VALUES (2, 'two')`)
	migrated := readManifest(t, ctx, openManifestTestStore(t, legacyRoot))
	if got, want := migrated.MaxTXID(), seed.MaxTXID()+1; got != want {
		t.Fatalf("migrated manifest max TXID = %d, want %d", got, want)
	}
	readNotes(legacy, legacyDesc, "one,two")
}

func TestCompactionUpdatesManifest(t *testing.T) {
	rt, desc, root := manifestTestRuntime(t, runtime.CompactionConfig{
		Enabled:   true,
		Interval:  1,
		Threshold: 2,
		Retention: time.Minute,
		Timeout:   10 * time.Second,
	})
	ctx := t.Context()
	store := openManifestTestStore(t, root)

	writePublishedSQL(t, rt, desc, "schema", `CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT)`)
	for id := 0; id < 6; id++ {
		writePublishedSQL(t, rt, desc, fmt.Sprintf("insert-%d", id), `INSERT INTO notes (id, body) VALUES (?, 'x')`, id)
	}

	var manifest *replica.Manifest
	deadline := time.Now().Add(10 * time.Second)
	for {
		manifest = readManifest(t, ctx, store)
		if len(manifest.Files) < 7 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("manifest still has %d files after compaction: metrics=%+v", len(manifest.Files), rt.MetricsTotal())
		}
		time.Sleep(50 * time.Millisecond)
	}

	if got := manifest.MaxTXID(); got != 7 {
		t.Fatalf("manifest max TXID = %d, want 7", got)
	}

	var rows int
	if err := rt.WithRead(ctx, desc, func(conn *sql.Conn) error {
		return conn.QueryRowContext(ctx, `SELECT count(*) FROM notes`).Scan(&rows)
	}); err != nil {
		t.Fatalf("read after compaction: %v", err)
	}
	if rows != 6 {
		t.Fatalf("rows after compaction = %d, want 6", rows)
	}
}
