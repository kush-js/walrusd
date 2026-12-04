package litestream

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"time"

	ls "github.com/benbjohnson/litestream"
	"github.com/superfly/ltx"

	"walrusd/replica"
)

// LegacyManifest imports the original Litestream keys. Writers list the
// legacy chain once, including a tail left unindexed by a failed old PUT.
func (d *Database) LegacyManifest(ctx context.Context, forWrite bool) (*replica.Manifest, error) {
	if !forWrite {
		rc, err := d.Objects.Open(ctx, "manifest.json", 0, 0)
		if err == nil {
			data, readErr := io.ReadAll(io.LimitReader(rc, 16<<20))
			rc.Close()
			if readErr != nil {
				return nil, readErr
			}
			if manifest, decodeErr := decodeLegacyManifest(data); decodeErr == nil {
				return manifest, nil
			}
		} else if !errors.Is(err, os.ErrNotExist) {
			return nil, err
		}
	}
	return LegacyListing(ctx, d.client)
}

// LegacyListing imports LTX keys that predate fenced publication.
func LegacyListing(ctx context.Context, client ls.ReplicaClient) (*replica.Manifest, error) {
	var m replica.Manifest
	for level := 0; level <= ls.SnapshotLevel; level++ {
		itr, err := client.LTXFiles(ctx, level, 0, false)
		if err != nil {
			return nil, err
		}
		for itr.Next() {
			m.Files = append(m.Files, replica.File{FileInfo: *itr.Item()})
		}
		if err := errors.Join(itr.Err(), itr.Close()); err != nil {
			return nil, err
		}
	}
	return &m, nil
}

func decodeLegacyManifest(data []byte) (*replica.Manifest, error) {
	var old struct {
		Version int `json:"version"`
		Files   []struct {
			Level     int       `json:"level"`
			MinTXID   uint64    `json:"min_txid"`
			MaxTXID   uint64    `json:"max_txid"`
			Size      int64     `json:"size"`
			CreatedAt time.Time `json:"created_at"`
		} `json:"files"`
	}
	if err := json.Unmarshal(data, &old); err != nil {
		return nil, err
	}
	if old.Version != 1 {
		return nil, fmt.Errorf("litestream: unsupported legacy manifest version %d", old.Version)
	}
	m := &replica.Manifest{Files: make([]replica.File, 0, len(old.Files))}
	for _, f := range old.Files {
		if f.Level < 0 || f.Level > ls.SnapshotLevel || f.MinTXID == 0 || f.MinTXID > f.MaxTXID {
			return nil, fmt.Errorf("litestream: invalid legacy LTX range %d:%d-%d", f.Level, f.MinTXID, f.MaxTXID)
		}
		m.Files = append(m.Files, replica.File{FileInfo: ltx.FileInfo{
			Level: f.Level, MinTXID: ltx.TXID(f.MinTXID), MaxTXID: ltx.TXID(f.MaxTXID),
			Size: f.Size, CreatedAt: f.CreatedAt,
		}})
	}
	return m, nil
}

// View uses the same range and legacy clients across sessions of this VFS.
func (d *Database) View(m *replica.Manifest, attemptID string) *replica.View {
	return replica.NewView(d.Objects, d.client, m.Files, attemptID)
}

// CollectRetired deletes only the exact retired files in the current
// committed manifest. Call under the write lease. On success its records
// can be dropped from the next manifest.
func (d *Database) CollectRetired(ctx context.Context, m *replica.Manifest, cutoff time.Time) error {
	var legacy []*ltx.FileInfo
	var objects []string
	for i := range m.Retired {
		retired := &m.Retired[i]
		if retired.At.IsZero() || retired.At.After(cutoff) {
			continue
		}
		if retired.File.Object == "" {
			legacy = append(legacy, &retired.File.FileInfo)
		} else {
			objects = append(objects, retired.File.Object)
		}
	}
	if len(legacy) > 0 {
		if err := d.client.DeleteLTXFiles(ctx, legacy); err != nil {
			return err
		}
	}
	if len(objects) > 0 {
		if err := d.Objects.Delete(ctx, objects); err != nil {
			return err
		}
	}
	remaining := m.Retired[:0]
	for _, f := range m.Retired {
		if f.At.IsZero() || f.At.After(cutoff) {
			remaining = append(remaining, f)
		}
	}
	m.Retired = remaining
	return nil
}
