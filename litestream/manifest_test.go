package litestream

import (
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/superfly/ltx"

	"walrusd/replica"
)

func TestDecodeLegacyManifest(t *testing.T) {
	manifest, err := decodeLegacyManifest([]byte(`{
		"version": 1,
		"files": [
			{"level": 0, "min_txid": 5, "max_txid": 6, "size": 20},
			{"level": 1, "min_txid": 1, "max_txid": 4, "size": 100}
		]
	}`))
	if err != nil {
		t.Fatalf("decode: %v", err)
	}
	want := []replica.File{
		{FileInfo: ltx.FileInfo{Level: 0, MinTXID: 5, MaxTXID: 6, Size: 20}},
		{FileInfo: ltx.FileInfo{Level: 1, MinTXID: 1, MaxTXID: 4, Size: 100}},
	}
	if len(manifest.Files) != len(want) || !slices.Contains(manifest.Files, want[0]) || !slices.Contains(manifest.Files, want[1]) {
		t.Fatalf("legacy files = %+v, want %+v", manifest.Files, want)
	}
	if got := manifest.MaxTXID(); got != 6 {
		t.Fatalf("legacy max TXID = %d, want 6", got)
	}
}

func TestManifestRejectsInvalidRanges(t *testing.T) {
	if _, err := decodeLegacyManifest([]byte(`{"version":1,"files":[{"level":0,"min_txid":5,"max_txid":4}]}`)); err == nil {
		t.Fatal("legacy decode accepted an inverted range")
	}
}

func TestCollectRetiredKeepsUnpublishedInputs(t *testing.T) {
	ctx := t.Context()
	root := t.TempDir()
	store, err := replica.NewStore(replica.Config{Provider: "file", FileRoot: root})
	if err != nil {
		t.Fatalf("open replica object store: %v", err)
	}
	const old, pending, active = "segments/old.ltx", "segments/pending.ltx", "segments/active.ltx"
	for _, key := range []string{old, pending, active} {
		if _, err := store.Put(ctx, key, strings.NewReader("fixture")); err != nil {
			t.Fatalf("seed %s: %v", key, err)
		}
	}

	// With zero retention, an input stops being needed only after the
	// replacement head has been marked, regardless of the input's age.
	cutoff := time.Unix(1_700_000_000, 0)
	manifest := &replica.Manifest{
		Files: []replica.File{{Object: active}},
		Retired: []replica.Retired{
			{File: replica.File{Object: old}, At: cutoff.Add(-time.Minute)},
			{File: replica.File{Object: pending, FileInfo: ltx.FileInfo{CreatedAt: cutoff.Add(-time.Hour)}}},
		},
	}
	db := Database{Objects: store}
	if err := db.CollectRetired(ctx, manifest, cutoff); err != nil {
		t.Fatalf("collect retired segments: %v", err)
	}

	if _, err := os.Stat(filepath.Join(root, old)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("collected segment still accessible: stat %s: %v", old, err)
	}
	for _, key := range []string{pending, active} {
		if _, err := os.Stat(filepath.Join(root, key)); err != nil {
			t.Fatalf("segment %s must remain readable: %v", key, err)
		}
	}
	if len(manifest.Retired) != 1 || manifest.Retired[0].File.Object != pending {
		t.Fatalf("remaining retired segments = %+v, want only %q", manifest.Retired, pending)
	}
}
