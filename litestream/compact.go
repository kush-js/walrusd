package litestream

import (
	"context"
	"errors"
	"fmt"
	"slices"

	ls "github.com/benbjohnson/litestream"

	"walrusd/replica"
)

// Level 9 is reserved for full Litestream snapshots, not merged deltas.
const compactionTopLevel = 8

func ManifestNeedsCompaction(files []replica.File, threshold int) bool {
	threshold = max(1, threshold)
	var counts [compactionTopLevel]int
	for _, f := range files {
		if f.Level < compactionTopLevel {
			counts[f.Level]++
			if counts[f.Level] > threshold {
				return true
			}
		}
	}
	return false
}

// CompactSnapshot stages merges privately. Only after selecting a new
// manifest can the runtime retire any of the original segments.
func CompactSnapshot(ctx context.Context, view *replica.View, input []replica.File, threshold int) (added, removed, intermediate []replica.File, err error) {
	compactor := ls.NewCompactor(view, noOpLogger())
	for level := 1; level <= compactionTopLevel; level++ {
		itr, err := view.LTXFiles(ctx, level-1, 0, false)
		if err != nil {
			return nil, nil, nil, err
		}
		count := 0
		for count <= max(1, threshold) && itr.Next() {
			count++
		}
		if err := errors.Join(itr.Err(), itr.Close()); err != nil {
			return nil, nil, nil, err
		}
		if count <= max(1, threshold) {
			continue
		}
		if _, err := compactor.Compact(ctx, level); err != nil && !errors.Is(err, ls.ErrNoCompaction) {
			return nil, nil, nil, fmt.Errorf("litestream: compact level %d: %w", level, err)
		}
	}
	staged := view.Staged()
	covered := func(f replica.File) bool {
		return slices.ContainsFunc(staged, func(merge replica.File) bool {
			return merge.Level == f.Level+1 && merge.MinTXID <= f.MinTXID && f.MaxTXID <= merge.MaxTXID
		})
	}
	for _, f := range input {
		if covered(f) {
			removed = append(removed, f)
		}
	}
	for _, f := range staged {
		if covered(f) {
			intermediate = append(intermediate, f)
		} else {
			added = append(added, f)
		}
	}
	return added, removed, intermediate, nil
}

// ApplyCompaction preserves concurrent writes, and rejects a delta whose
// source files no longer match the committed restore plan.
func ApplyCompaction(m *replica.Manifest, added, removed []replica.File) bool {
	for _, source := range removed {
		if !slices.Contains(m.Files, source) {
			return false
		}
	}
	for _, f := range added {
		if slices.ContainsFunc(m.Files, func(current replica.File) bool {
			return current.Level == f.Level && current.MinTXID <= f.MaxTXID && f.MinTXID <= current.MaxTXID
		}) {
			return false
		}
	}
	m.Files = slices.DeleteFunc(m.Files, func(f replica.File) bool { return slices.Contains(removed, f) })
	m.Files = append(m.Files, added...)
	for _, f := range removed {
		m.Retired = append(m.Retired, replica.Retired{File: f})
	}
	return true
}
