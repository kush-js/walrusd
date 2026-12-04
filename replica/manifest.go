// Package replica stores the immutable objects and published index of a replica.
package replica

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path"
	"strconv"
	"strings"
	"time"

	"github.com/superfly/ltx"
)

const (
	headPrefix       = "heads/"
	maxManifestBytes = 16 << 20
	snapshotLevel    = 9 // Litestream's on-disk level reserved for snapshots
)

// Head identifies the immutable manifest selected by the write lease. A head
// is visible to readers only after its marker exists in object storage.
type Head struct {
	Key        string
	ModifiedAt time.Time
}

// File locates one LTX segment. An empty Object is a pre-migration segment
// stored under Litestream's original level/TXID key.
type File struct {
	ltx.FileInfo
	Object string `json:"object,omitempty"`
}

// Retired records an exact, formerly active segment. At is set from the head
// marker's timestamp, not from the segment's creation time.
type Retired struct {
	File File      `json:"file"`
	At   time.Time `json:"at"`
}

// Manifest is the complete restore index at one publication.
type Manifest struct {
	Files   []File    `json:"files"`
	Retired []Retired `json:"retired,omitempty"`
}

func (m *Manifest) MaxTXID() ltx.TXID {
	var txid ltx.TXID
	for _, f := range m.Files {
		txid = max(txid, f.MaxTXID)
	}
	return txid
}

// Latest returns the first marker. Inverted sequence numbers make an ordered
// listing bounded even when many heads are awaiting retention cleanup.
func Latest(ctx context.Context, s Store) (Head, error) {
	objects, err := s.List(ctx, headPrefix, 1)
	if err != nil || len(objects) == 0 {
		return Head{}, err
	}
	h := Head{Key: objects[0].Key, ModifiedAt: objects[0].ModifiedAt}
	_, err = h.sequence()
	return h, err
}

func NextHead(parent Head, attemptID string) (Head, error) {
	sequence := uint64(0)
	if parent.Key != "" {
		var err error
		sequence, err = parent.sequence()
		if err != nil {
			return Head{}, err
		}
	}
	return Head{Key: fmt.Sprintf("%s%016x-%s", headPrefix, ^(sequence + 1), attemptID)}, nil
}

func (h Head) sequence() (uint64, error) {
	name, ok := strings.CutPrefix(h.Key, headPrefix)
	if !ok || len(name) != 53 || name[16] != '-' || strings.ContainsRune(name, '/') {
		return 0, fmt.Errorf("replica: invalid head key %q", h.Key)
	}
	seq, err := strconv.ParseUint(name[:16], 16, 64)
	if err != nil {
		return 0, fmt.Errorf("replica: invalid head sequence: %w", err)
	}
	return ^seq, nil
}

func (h Head) manifestKey() string { return "manifests/" + path.Base(h.Key) + ".json" }

func Save(ctx context.Context, s Store, head Head, manifest *Manifest) error {
	data, err := json.Marshal(manifest)
	if err != nil {
		return err
	}
	if len(data) > maxManifestBytes {
		return fmt.Errorf("replica: manifest exceeds %d bytes", maxManifestBytes)
	}
	_, err = s.Put(ctx, head.manifestKey(), bytes.NewReader(data))
	return err
}

func Load(ctx context.Context, s Store, head Head) (*Manifest, error) {
	if _, err := head.sequence(); err != nil {
		return nil, err
	}
	rc, err := s.Open(ctx, head.manifestKey(), 0, 0)
	if err != nil {
		return nil, err
	}
	defer rc.Close()
	data, err := io.ReadAll(io.LimitReader(rc, maxManifestBytes+1))
	if err != nil {
		return nil, err
	}
	if len(data) > maxManifestBytes {
		return nil, fmt.Errorf("replica: manifest exceeds %d bytes", maxManifestBytes)
	}
	var m Manifest
	if err := json.Unmarshal(data, &m); err != nil {
		return nil, fmt.Errorf("replica: decode manifest: %w", err)
	}
	for _, f := range m.Files {
		if f.Level < 0 || f.Level > snapshotLevel || f.MinTXID == 0 || f.MaxTXID < f.MinTXID {
			return nil, fmt.Errorf("replica: invalid LTX range %d:%s-%s", f.Level, f.MinTXID, f.MaxTXID)
		}
	}
	for i := range m.Retired {
		if m.Retired[i].At.IsZero() {
			m.Retired[i].At = head.ModifiedAt
		}
	}
	return &m, nil
}

// Publish writes only the marker for a head already selected by lease CAS.
// Repeating it on recovery publishes the same immutable manifest.
func Publish(ctx context.Context, s Store, head Head) error {
	_, err := s.Put(ctx, head.Key, strings.NewReader(""))
	return err
}

// PruneHeads removes superseded index documents after the reader grace
// period. LTX segments are retired and collected separately.
func PruneHeads(ctx context.Context, s Store, current Head, cutoff time.Time) error {
	objects, err := s.List(ctx, headPrefix, 0)
	if err != nil {
		return err
	}
	var remove []string
	for _, obj := range objects {
		if obj.Key <= current.Key || obj.ModifiedAt.After(cutoff) {
			continue
		}
		h := Head{Key: obj.Key}
		if _, err := h.sequence(); err != nil {
			return err
		}
		remove = append(remove, h.Key, h.manifestKey())
	}
	return s.Delete(ctx, remove)
}

// Discard removes an unpublished manifest and its staged segments. Do not
// call this after an ambiguous CAS result: the next holder may recover it.
func Discard(ctx context.Context, s Store, head Head, files []File) error {
	var keys []string
	if head.Key != "" {
		keys = append(keys, head.manifestKey())
	}
	for _, f := range files {
		keys = append(keys, f.Object)
	}
	return s.Delete(ctx, keys)
}

// LoadLatest retries a reader racing deletion of a superseded manifest.
func LoadLatest(ctx context.Context, s Store) (Head, *Manifest, error) {
	h, err := Latest(ctx, s)
	if err != nil || h.Key == "" {
		return h, nil, err
	}
	m, err := Load(ctx, s, h)
	if os.IsNotExist(err) {
		if latest, listErr := Latest(ctx, s); listErr == nil && latest.Key != "" && latest.Key < h.Key {
			h = latest
			m, err = Load(ctx, s, h)
		}
	}
	return h, m, err
}
