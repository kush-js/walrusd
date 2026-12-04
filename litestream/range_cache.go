package litestream

import (
	"bytes"
	"container/list"
	"context"
	"io"
	"sync"
	"time"

	litestream "github.com/benbjohnson/litestream"
	"github.com/superfly/ltx"
)

// Litestream re-reads every file in the replica chain on each VFS open: the
// header, the page index, and the trailer arrive as separate ranged GETs.
// WALrus now bounds the chain with compaction and indexes it in a durable
// manifest, but these caches remain available for callers that opt in.
//
// Cache the exact windows read from the replica. LTX files are normally
// immutable, but a retried flush can rewrite a TXID, so local mutations
// invalidate all windows for the affected files.
const defaultFileCacheBytes = 32 << 20

// Bound both a single captured response and all in-flight captures together.
const maxCachedRangeBytes = 128 << 10
const maxInFlightRangeBytes = 8 << 20

// defaultLevelListingTTL bounds how long a non-tail level's listing is
// trusted. The TTL is a backstop against an out-of-process compactor, and
// every in-process write/delete invalidates its level. Listing entries are
// metadata only — a few hundred bytes per database.
const defaultLevelListingTTL = 30 * time.Second

type fileKey struct {
	dbKey      string
	objectPath string // absolute immutable segment path, empty for legacy keys
	level      int
	minTXID    ltx.TXID
	maxTXID    ltx.TXID
}

type fileRange struct {
	offset int64
	size   int64
}

type fileEntry struct {
	key     fileKey
	window  fileRange
	reserve int64
	elem    *list.Element // nil until the response is cached
	data    []byte
}

// fileCache is a byte-bounded LRU of LTX ranges, shared by a bridge's clients.
type fileCache struct {
	mu       sync.Mutex
	order    list.List // front = most recently used
	entries  map[fileKey]map[fileRange]*fileEntry
	bytes    int64
	inFlight int64
	limit    int64
}

func newFileCache(limit int64) *fileCache {
	return &fileCache{
		entries: make(map[fileKey]map[fileRange]*fileEntry),
		limit:   limit,
	}
}

// getOrReserve returns a hit or reserves space for a streamed miss. If another
// reader is already filling this range or the budget is exhausted, the caller
// still streams from the replica, without retaining a copy.
func (c *fileCache) getOrReserve(key fileKey, window fileRange) ([]byte, *fileEntry) {
	reserve := min(c.limit, maxCachedRangeBytes)
	if reserve <= 0 || window.size > reserve {
		return nil, nil
	}
	if window.size > 0 {
		reserve = window.size
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	ranges := c.entries[key]
	if entry := ranges[window]; entry != nil {
		if entry.elem != nil {
			c.order.MoveToFront(entry.elem)
			return entry.data, nil
		}
		return nil, nil
	}
	// Don't evict resident entries for speculative fills: an open-ended
	// response may turn out to be too large or the caller may read only part.
	if reserve > min(c.limit, maxInFlightRangeBytes)-c.inFlight {
		return nil, nil
	}
	if ranges == nil {
		ranges = make(map[fileRange]*fileEntry)
		c.entries[key] = ranges
	}
	entry := &fileEntry{key: key, window: window, reserve: reserve}
	ranges[window] = entry
	c.inFlight += reserve
	return nil, entry
}

func (c *fileCache) finish(entry *fileEntry, data []byte) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.inFlight -= entry.reserve

	// An invalidation may have removed or replaced this reservation while
	// the replica was serving it. Never reinsert such a response.
	if c.entries[entry.key][entry.window] != entry {
		return
	}
	if len(data) == 0 {
		c.removeLocked(entry)
		return
	}

	entry.data = data
	entry.elem = c.order.PushFront(entry)
	c.bytes += int64(cap(data))
	for c.bytes > c.limit {
		c.removeLocked(c.order.Back().Value.(*fileEntry))
	}
}

func (c *fileCache) removeLocked(entry *fileEntry) {
	ranges := c.entries[entry.key]
	delete(ranges, entry.window)
	if len(ranges) == 0 {
		delete(c.entries, entry.key)
	}
	if entry.elem != nil {
		c.order.Remove(entry.elem)
		c.bytes -= int64(cap(entry.data))
	}
}

func (c *fileCache) drop(key fileKey) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.dropLocked(key)
}

func (c *fileCache) dropLocked(key fileKey) {
	for _, entry := range c.entries[key] {
		c.removeLocked(entry)
	}
}

func (c *fileCache) dropFiles(dbKey string, files []*ltx.FileInfo) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, file := range files {
		key := fileKey{dbKey: dbKey, level: file.Level, minTXID: file.MinTXID, maxTXID: file.MaxTXID}
		c.dropLocked(key)
	}
}

// dropDB removes all cached ranges and invalidates pending fills for a database.
func (c *fileCache) dropDB(dbKey string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for key := range c.entries {
		if key.dbKey == dbKey {
			c.dropLocked(key)
		}
	}
}

// cachingClient memoizes immutable LTX ranges and stable level listings in
// front of a replica client.
type cachingClient struct {
	litestream.ReplicaClient
	dbKey      string
	files      *fileCache    // nil = LTX file bytes are not cached
	listingTTL time.Duration // <= 0 = level listings are not cached
	listMu     sync.Mutex
	listings   map[int]listingEntry
	listEpoch  uint64
}

type listingEntry struct {
	infos []*ltx.FileInfo
	at    time.Time
}

func newCachingClient(inner litestream.ReplicaClient, dbKey string, files *fileCache, listingTTL time.Duration) *cachingClient {
	return &cachingClient{
		ReplicaClient: inner,
		dbKey:         dbKey,
		files:         files,
		listingTTL:    listingTTL,
		listings:      make(map[int]listingEntry),
	}
}

// LTXFiles serves levels 1..9 from a short-lived listing. CalcRestorePlan opens
// an iterator for every level on every VFS open; only level 0 (the live tail)
// changes in a non-compacting replica, so the other nine become one LIST per
// TTL instead of nine per open.
func (c *cachingClient) LTXFiles(ctx context.Context, level int, seek ltx.TXID, useMetadata bool) (ltx.FileIterator, error) {
	if level == 0 || c.listingTTL <= 0 {
		return c.ReplicaClient.LTXFiles(ctx, level, seek, useMetadata)
	}

	c.listMu.Lock()
	entry, ok := c.listings[level]
	epoch := c.listEpoch
	c.listMu.Unlock()
	if ok && time.Since(entry.at) < c.listingTTL {
		return ltx.NewFileInfoSliceIterator(filterFrom(entry.infos, seek)), nil
	}

	itr, err := c.ReplicaClient.LTXFiles(ctx, level, 0, useMetadata)
	if err != nil {
		return nil, err
	}
	defer itr.Close()

	infos := make([]*ltx.FileInfo, 0, 8)
	for itr.Next() {
		infos = append(infos, itr.Item())
	}
	if err := itr.Err(); err != nil {
		return nil, err
	}

	c.listMu.Lock()
	if c.listEpoch == epoch {
		c.listings[level] = listingEntry{infos: infos, at: time.Now()}
	}
	c.listMu.Unlock()
	return ltx.NewFileInfoSliceIterator(filterFrom(infos, seek)), nil
}

func filterFrom(infos []*ltx.FileInfo, seek ltx.TXID) []*ltx.FileInfo {
	if seek == 0 {
		return infos
	}
	filtered := make([]*ltx.FileInfo, 0, len(infos))
	for _, info := range infos {
		if info.MinTXID >= seek {
			filtered = append(filtered, info)
		}
	}
	return filtered
}

// DropListings forgets every cached level listing. Compaction rewrites levels
// behind the client's back, so it clears them before deciding what to merge.
func (c *cachingClient) DropListings() {
	c.listMu.Lock()
	clear(c.listings)
	c.listEpoch++
	c.listMu.Unlock()
}

func (c *cachingClient) dropLevel(level int) {
	if level == 0 || c.listingTTL <= 0 {
		return
	}
	c.listMu.Lock()
	delete(c.listings, level)
	c.listEpoch++
	c.listMu.Unlock()
}

// openRange caches a completed response for this exact object and range. A
// nil cache passes the original request and reader through untouched.
func (c *fileCache) openRange(ctx context.Context, key fileKey, offset, size int64, open func(context.Context, int64, int64) (io.ReadCloser, error)) (io.ReadCloser, error) {
	if c == nil {
		return open(ctx, offset, size)
	}
	window := fileRange{offset: offset, size: size}
	data, entry := c.getOrReserve(key, window)
	if data != nil {
		return io.NopCloser(bytes.NewReader(data)), nil
	}

	rc, err := open(ctx, offset, size)
	if entry == nil {
		return rc, err
	}
	if err != nil {
		c.finish(entry, nil)
		return rc, err
	}
	return &rangeCacheReader{ReadCloser: rc, cache: c, entry: entry}, nil
}

func (c *cachingClient) OpenLTXFile(ctx context.Context, level int, minTXID, maxTXID ltx.TXID, offset, size int64) (io.ReadCloser, error) {
	key := fileKey{dbKey: c.dbKey, level: level, minTXID: minTXID, maxTXID: maxTXID}
	return c.files.openRange(ctx, key, offset, size, func(ctx context.Context, offset, size int64) (io.ReadCloser, error) {
		return c.ReplicaClient.OpenLTXFile(ctx, level, minTXID, maxTXID, offset, size)
	})
}

// rangeCacheReader captures only bytes the caller reads. Close publishes a
// completed response, never a prefix or a response with a read/close error.
type rangeCacheReader struct {
	io.ReadCloser
	cache *fileCache
	mu    sync.Mutex
	entry *fileEntry
	data  []byte
	eof   bool
}

func (r *rangeCacheReader) Read(p []byte) (int, error) {
	n, err := r.ReadCloser.Read(p)
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.entry == nil {
		return n, err
	}

	limit := int(r.entry.reserve)
	if n > limit-len(r.data) || (err != nil && err != io.EOF) {
		r.finish(nil)
		return n, err
	}
	end := len(r.data) + n
	if end > cap(r.data) {
		// Grow lazily without exceeding the reservation (append could
		// overallocate). Charge the retained capacity to the LRU.
		data := make([]byte, len(r.data), min(limit, max(end, 2*cap(r.data))))
		copy(data, r.data)
		r.data = data
	}
	r.data = append(r.data, p[:n]...)
	r.eof = r.eof || err == io.EOF
	return n, err
}

func (r *rangeCacheReader) Close() error {
	err := r.ReadCloser.Close()
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.entry != nil {
		// A caller using io.ReadFull for a bounded range can read the whole
		// response without asking the upstream reader for EOF.
		if err == nil && (r.eof || int64(len(r.data)) == r.entry.window.size) {
			r.finish(r.data)
		} else {
			r.finish(nil)
		}
	}
	return err
}

func (r *rangeCacheReader) finish(data []byte) {
	cache, entry := r.cache, r.entry
	r.cache, r.entry, r.data = nil, nil, nil
	cache.finish(entry, data)
}

func (c *cachingClient) WriteLTXFile(ctx context.Context, level int, minTXID, maxTXID ltx.TXID, r io.Reader) (*ltx.FileInfo, error) {
	if c.files != nil {
		key := fileKey{dbKey: c.dbKey, level: level, minTXID: minTXID, maxTXID: maxTXID}
		c.files.drop(key)
		// Also discard fills that started while the old object was still
		// readable during the upload.
		defer c.files.drop(key)
	}
	c.dropLevel(level)
	defer c.dropLevel(level)

	// Preserve seek and ReaderAt capabilities for backends that can upload
	// without buffering, and don't capture an extra copy of streamed writes.
	info, err := c.ReplicaClient.WriteLTXFile(ctx, level, minTXID, maxTXID, r)
	if err != nil {
		// The VFS flush produces its LTX through a pipe. An early upload
		// failure must release the producer even if the replica stopped reading.
		if pipe, ok := r.(*io.PipeReader); ok {
			_ = pipe.CloseWithError(err)
		}
	}
	return info, err
}

func (c *cachingClient) DeleteLTXFiles(ctx context.Context, files []*ltx.FileInfo) error {
	if c.files != nil {
		c.files.dropFiles(c.dbKey, files)
		defer c.files.dropFiles(c.dbKey, files)
	}
	c.dropFileListings(files)
	defer c.dropFileListings(files)
	return c.ReplicaClient.DeleteLTXFiles(ctx, files)
}

func (c *cachingClient) dropFileListings(files []*ltx.FileInfo) {
	if c.listingTTL <= 0 {
		return
	}
	c.listMu.Lock()
	defer c.listMu.Unlock()
	var invalidated bool
	for _, file := range files {
		if file.Level != 0 {
			delete(c.listings, file.Level)
			invalidated = true
		}
	}
	if invalidated {
		c.listEpoch++
	}
}

func (c *cachingClient) DeleteAll(ctx context.Context) error {
	if c.files != nil {
		c.files.dropDB(c.dbKey)
		defer c.files.dropDB(c.dbKey)
	}
	c.DropListings()
	defer c.DropListings()
	return c.ReplicaClient.DeleteAll(ctx)
}
