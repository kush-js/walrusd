package runtime

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"path/filepath"
	"time"

	"walrusd/lease"
	"walrusd/litestream"
	"walrusd/replica"
	"walrusd/walrusderr"
)

const leaseCleanupTimeout = 3 * time.Second

// A logical lease can serialize several separate storage profiles with the
// same database ID. Each needs its own recoverable publication pointer.
func publicationScope(d *litestream.Database) string {
	p := d.Profile
	identity, _ := json.Marshal([5]string{
		p.Provider, p.Endpoint, p.Bucket, d.ReplicaPrefix, filepath.Clean(p.FileRoot),
	})
	return fmt.Sprintf("%x", sha256.Sum256(identity))
}

func publicationHeads(held *lease.Held) (map[string]string, error) {
	heads := make(map[string]string)
	if raw := held.Head(); raw != "" {
		if err := json.Unmarshal([]byte(raw), &heads); err != nil {
			return nil, fmt.Errorf("runtime: decode lease publications: %w", err)
		}
	}
	return heads, nil
}

// publicationBase is used only while holding the write lease. A crash or
// lost response after CAS can leave a referenced manifest without a marker;
// the next writer mirrors that committed head before appending anything.
func publicationBase(ctx context.Context, d *litestream.Database, held *lease.Held) (replica.Head, *replica.Manifest, error) {
	latest, err := replica.Latest(ctx, d.Objects)
	if err != nil {
		return replica.Head{}, nil, err
	}
	heads, err := publicationHeads(held)
	if err != nil {
		return replica.Head{}, nil, err
	}
	if chosen := heads[publicationScope(d)]; chosen != "" && (latest.Key == "" || chosen < latest.Key) {
		head := replica.Head{Key: chosen}
		manifest, err := replica.Load(ctx, d.Objects, head)
		if err != nil {
			return replica.Head{}, nil, err
		}
		if err := replica.Publish(ctx, d.Objects, head); err != nil {
			return replica.Head{}, nil, err
		}
		head.ModifiedAt = time.Now().UTC()
		for i := range manifest.Retired {
			if manifest.Retired[i].At.IsZero() {
				manifest.Retired[i].At = head.ModifiedAt
			}
		}
		return head, manifest, nil
	}
	if latest.Key != "" {
		manifest, err := replica.Load(ctx, d.Objects, latest)
		return latest, manifest, err
	}
	manifest, err := d.LegacyManifest(ctx, true)
	return replica.Head{}, manifest, err
}

// publish stages the manifest, selects it with CAS, then makes it visible
// in object storage. Once CAS has been attempted the caller must preserve
// the candidate until the lease store confirms whether it was selected.
func (r *Runtime) publish(ctx context.Context, d *litestream.Database, held *lease.Held, head replica.Head, m *replica.Manifest) (attempted bool, err error) {
	heads, err := publicationHeads(held)
	if err != nil {
		return false, err
	}
	heads[publicationScope(d)] = head.Key
	data, err := json.Marshal(heads)
	if err != nil {
		return false, err
	}
	if err := replica.Save(ctx, d.Objects, head, m); err != nil {
		return false, walrusderr.Wrap(walrusderr.ClassFlushFailed, "stage manifest", err)
	}
	if err := r.leases.Publish(ctx, held, string(data)); err != nil {
		return true, err
	}
	if err := replica.Publish(ctx, d.Objects, head); err != nil {
		return true, walrusderr.Wrap(walrusderr.ClassFlushFailed, "publish manifest marker", err)
	}
	return true, nil
}

func releaseLease(manager *lease.Manager, held *lease.Held) {
	ctx, cancel := context.WithTimeout(context.Background(), leaseCleanupTimeout)
	defer cancel()
	_ = manager.Release(ctx, held)
}

func discardPublication(d *litestream.Database, head replica.Head, staged []replica.File) {
	if head.Key == "" && len(staged) == 0 {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), leaseCleanupTimeout)
	defer cancel()
	_ = replica.Discard(ctx, d.Objects, head, staged)
}
