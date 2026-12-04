package replica

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"sort"
	"sync"
	"time"

	"github.com/superfly/ltx"
)

type fileRange struct {
	level    int
	min, max ltx.TXID
}

func fileID(f File) fileRange { return fileRange{f.Level, f.MinTXID, f.MaxTXID} }

// Legacy reads delegate to the upstream client without linking SQLite into
// the object-store package.
type legacyReader interface {
	Type() string
	Init(context.Context) error
	OpenLTXFile(context.Context, int, ltx.TXID, ltx.TXID, int64, int64) (io.ReadCloser, error)
	SetLogger(*slog.Logger)
}

// View exposes one committed manifest to Litestream. Write-capable views
// append only to private object keys until the runtime publishes a new head.
type View struct {
	legacyReader
	store   Store
	attempt string

	writeMu sync.Mutex
	mu      sync.RWMutex
	levels  [snapshotLevel + 1][]*ltx.FileInfo
	keys    map[fileRange]string
	staged  []File
}

func NewView(s Store, legacy legacyReader, files []File, attemptID string) *View {
	v := &View{legacyReader: legacy, store: s, attempt: attemptID, keys: make(map[fileRange]string, len(files))}
	for i := range files {
		f := &files[i]
		v.levels[f.Level] = append(v.levels[f.Level], &f.FileInfo)
		v.keys[fileID(*f)] = f.Object
	}
	for _, level := range v.levels {
		sort.Sort(ltx.FileInfoSlice(level))
	}
	return v
}

func (v *View) LTXFiles(ctx context.Context, level int, seek ltx.TXID, _ bool) (ltx.FileIterator, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	v.mu.RLock()
	defer v.mu.RUnlock()
	if level < 0 || level >= len(v.levels) {
		return ltx.NewFileInfoSliceIterator(nil), nil
	}
	files := v.levels[level]
	i := sort.Search(len(files), func(i int) bool { return files[i].MinTXID >= seek })
	return ltx.NewFileInfoSliceIterator(files[i:]), nil
}

func (v *View) OpenLTXFile(ctx context.Context, level int, minTXID, maxTXID ltx.TXID, offset, size int64) (io.ReadCloser, error) {
	v.mu.RLock()
	key, ok := v.keys[fileRange{level, minTXID, maxTXID}]
	v.mu.RUnlock()
	if !ok {
		return nil, os.ErrNotExist
	}
	if key == "" {
		return v.legacyReader.OpenLTXFile(ctx, level, minTXID, maxTXID, offset, size)
	}
	return v.store.Open(ctx, key, offset, size)
}

func (v *View) WriteLTXFile(ctx context.Context, level int, minTXID, maxTXID ltx.TXID, r io.Reader) (*ltx.FileInfo, error) {
	if v.attempt == "" {
		return nil, errors.New("replica: read-only manifest")
	}
	id := fileRange{level, minTXID, maxTXID}
	v.writeMu.Lock()
	defer v.writeMu.Unlock()
	v.mu.RLock()
	_, exists := v.keys[id]
	v.mu.RUnlock()
	if exists {
		return nil, errors.New("replica: attempt already contains this LTX range")
	}
	key := fmt.Sprintf("segments/%s/%04x/%s", v.attempt, level, ltx.FormatFilename(minTXID, maxTXID))
	size, err := v.store.Put(ctx, key, r)
	if err != nil {
		return nil, err
	}
	f := File{FileInfo: ltx.FileInfo{Level: level, MinTXID: minTXID, MaxTXID: maxTXID, Size: size, CreatedAt: time.Now().UTC()}, Object: key}
	v.mu.Lock()
	defer v.mu.Unlock()
	v.staged = append(v.staged, f)
	info := &f.FileInfo
	// Iterators may still reference the old slice, so publish a new slice.
	files := append(append([]*ltx.FileInfo(nil), v.levels[level]...), info)
	sort.Sort(ltx.FileInfoSlice(files))
	v.levels[level] = files
	v.keys[id] = key
	return info, nil
}

func (v *View) Staged() []File {
	v.mu.RLock()
	defer v.mu.RUnlock()
	return v.staged
}

func (*View) DeleteLTXFiles(context.Context, []*ltx.FileInfo) error {
	return errors.New("replica: published segments can only be retired by manifest update")
}

func (*View) DeleteAll(context.Context) error {
	return errors.New("replica: cannot delete a manifest view")
}
