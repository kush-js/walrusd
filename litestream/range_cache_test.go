package litestream

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	ls "github.com/benbjohnson/litestream"
	"github.com/superfly/ltx"
)

// fakeReplica is a minimal in-memory replica that stores raw LTX bytes
// without parsing them, so a test can use any payload.
type fakeReplica struct {
	mu         sync.Mutex
	objects    map[string][]byte
	lastWindow fileRange
	opens      atomic.Int64
	lists      atomic.Int64
	open       func(offset, size int64) (io.ReadCloser, error)
	write      func(io.Reader) (*ltx.FileInfo, error)
	afterList  func()
}

var _ ls.ReplicaClient = (*fakeReplica)(nil)

func newFakeReplica() *fakeReplica {
	return &fakeReplica{objects: make(map[string][]byte)}
}

func (f *fakeReplica) Type() string               { return "fake" }
func (f *fakeReplica) Init(context.Context) error { return nil }
func (f *fakeReplica) SetLogger(*slog.Logger)     {}

func (f *fakeReplica) key(level int, minTXID, maxTXID ltx.TXID) string {
	return fmt.Sprintf("%04d/%s", level, ltx.FormatFilename(minTXID, maxTXID))
}

func (f *fakeReplica) LTXFiles(_ context.Context, level int, seek ltx.TXID, _ bool) (ltx.FileIterator, error) {
	f.lists.Add(1)
	infos := make([]*ltx.FileInfo, 0)
	prefix := fmt.Sprintf("%04d/", level)
	f.mu.Lock()
	for key, data := range f.objects {
		name, ok := strings.CutPrefix(key, prefix)
		if !ok {
			continue
		}
		minTXID, maxTXID, err := ltx.ParseFilename(name)
		if err != nil || minTXID < seek {
			continue
		}
		infos = append(infos, &ltx.FileInfo{Level: level, MinTXID: minTXID, MaxTXID: maxTXID, Size: int64(len(data))})
	}
	f.mu.Unlock()
	sort.Sort(ltx.FileInfoSlice(infos))
	if f.afterList != nil {
		f.afterList()
	}
	return ltx.NewFileInfoSliceIterator(infos), nil
}

func (f *fakeReplica) OpenLTXFile(_ context.Context, level int, minTXID, maxTXID ltx.TXID, offset, size int64) (io.ReadCloser, error) {
	f.opens.Add(1)
	f.mu.Lock()
	f.lastWindow = fileRange{offset: offset, size: size}
	data, ok := f.objects[f.key(level, minTXID, maxTXID)]
	f.mu.Unlock()
	if f.open != nil {
		return f.open(offset, size)
	}
	if !ok {
		return nil, os.ErrNotExist
	}
	if offset >= int64(len(data)) {
		data = nil
	} else if offset > 0 {
		data = data[offset:]
	}
	if size > 0 && size < int64(len(data)) {
		data = data[:size]
	}
	return io.NopCloser(bytes.NewReader(data)), nil
}

func (f *fakeReplica) WriteLTXFile(_ context.Context, level int, minTXID, maxTXID ltx.TXID, r io.Reader) (*ltx.FileInfo, error) {
	if f.write != nil {
		return f.write(r)
	}
	data, err := io.ReadAll(r)
	if err != nil {
		return nil, err
	}
	f.mu.Lock()
	f.objects[f.key(level, minTXID, maxTXID)] = data
	f.mu.Unlock()
	return &ltx.FileInfo{Level: level, MinTXID: minTXID, MaxTXID: maxTXID, Size: int64(len(data))}, nil
}

func (f *fakeReplica) DeleteLTXFiles(_ context.Context, files []*ltx.FileInfo) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, file := range files {
		delete(f.objects, f.key(file.Level, file.MinTXID, file.MaxTXID))
	}
	return nil
}

func (f *fakeReplica) DeleteAll(context.Context) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.objects = make(map[string][]byte)
	return nil
}

func newTestCacheClient(t *testing.T) (*cachingClient, *fakeReplica) {
	t.Helper()
	return newTestCacheClientWith(t, newFileCache(1<<20), defaultLevelListingTTL)
}

func newTestCacheClientWith(t *testing.T, files *fileCache, listingTTL time.Duration) (*cachingClient, *fakeReplica) {
	t.Helper()
	inner := newFakeReplica()
	return newCachingClient(inner, "orgs/o1/users/u1", files, listingTTL), inner
}

func writeTestFile(t *testing.T, client ls.ReplicaClient, level int, min, max ltx.TXID, body []byte) {
	t.Helper()
	if _, err := client.WriteLTXFile(context.Background(), level, min, max, bytes.NewReader(body)); err != nil {
		t.Fatalf("write ltx file: %v", err)
	}
}

func readTestRange(t *testing.T, client ls.ReplicaClient, offset, size int64) []byte {
	t.Helper()
	rc, err := client.OpenLTXFile(t.Context(), 0, 1, 1, offset, size)
	if err != nil {
		t.Fatalf("open range (%d, %d): %v", offset, size, err)
	}
	return readTestBody(t, rc)
}

func readTestBody(t *testing.T, rc io.ReadCloser) []byte {
	t.Helper()
	data, err := io.ReadAll(rc)
	closeErr := rc.Close()
	if err != nil || closeErr != nil {
		t.Fatalf("read range: %v; close range: %v", err, closeErr)
	}
	return data
}

func TestCachingClient_ServesFileRangesFromCache(t *testing.T) {
	client, inner := newTestCacheClient(t)
	body := []byte("0123456789abcdef")
	writeTestFile(t, client, 0, 1, 1, body)

	// Uploads don't warm the cache. Each distinct request must reach the
	// replica unchanged on its first read and hit memory on its second.
	for i, window := range []fileRange{{offset: 4, size: 4}, {size: 4}, {offset: 8}, {}} {
		want := body[window.offset:]
		if window.size > 0 {
			want = want[:window.size]
		}
		first := readTestRange(t, client, window.offset, window.size)
		if got := inner.lastWindow; got != window {
			t.Fatalf("upstream request = %+v, want %+v", got, window)
		}
		second := readTestRange(t, client, window.offset, window.size)
		if !bytes.Equal(first, want) || !bytes.Equal(second, want) {
			t.Fatalf("range %+v = %q, then %q; want %q", window, first, second, want)
		}
		if got := inner.opens.Load(); got != int64(i+1) {
			t.Fatalf("OpenLTXFile calls = %d, want %d after range %+v", got, i+1, window)
		}
	}
}

func TestCachingClient_CachesRemoteFileOnFirstRead(t *testing.T) {
	client, inner := newTestCacheClient(t)
	ctx := context.Background()
	// Populate the replica behind the cache, as another instance would.
	if _, err := inner.WriteLTXFile(ctx, 0, 1, 1, bytes.NewReader([]byte("remote"))); err != nil {
		t.Fatalf("seed replica: %v", err)
	}

	for range 3 {
		rc, err := client.OpenLTXFile(ctx, 0, 1, 1, 0, 0)
		if err != nil {
			t.Fatalf("open ltx file: %v", err)
		}
		io.Copy(io.Discard, rc)
		rc.Close()
	}
	if got := inner.opens.Load(); got != 1 {
		t.Fatalf("OpenLTXFile calls = %d, want 1", got)
	}
}

func TestCachingClient_DeleteDropsFile(t *testing.T) {
	client, inner := newTestCacheClient(t)
	ctx := context.Background()
	writeTestFile(t, client, 0, 1, 1, []byte("gone soon"))
	readTestRange(t, client, 0, 0)

	if err := client.DeleteLTXFiles(ctx, []*ltx.FileInfo{{Level: 0, MinTXID: 1, MaxTXID: 1}}); err != nil {
		t.Fatalf("delete ltx files: %v", err)
	}
	if _, err := client.OpenLTXFile(ctx, 0, 1, 1, 0, 0); err == nil {
		t.Fatal("open after delete succeeded, want not-exist")
	}
	if got := inner.opens.Load(); got != 2 {
		t.Fatalf("OpenLTXFile calls = %d, want 2 (cache dropped)", got)
	}
}

func TestCachingClient_InvalidationRejectsInFlightRanges(t *testing.T) {
	for _, operation := range []string{"rewrite", "delete", "delete all", "drop database"} {
		t.Run(operation, func(t *testing.T) {
			client, inner := newTestCacheClient(t)
			ctx := t.Context()
			writeTestFile(t, inner, 0, 1, 1, []byte("old data"))
			rc, err := client.OpenLTXFile(ctx, 0, 1, 1, 4, 4)
			if err != nil {
				t.Fatalf("open old range: %v", err)
			}
			var first [1]byte
			if _, err := io.ReadFull(rc, first[:]); err != nil || first[0] != 'd' {
				t.Fatalf("read first old byte: %q, %v", first, err)
			}

			switch operation {
			case "rewrite":
				inner.write = func(r io.Reader) (*ltx.FileInfo, error) {
					// A read can finish while the overwrite is still in progress.
					if got := readTestRange(t, client, 4, 4); string(got) != "data" {
						t.Fatalf("range during overwrite = %q, want %q", got, "data")
					}
					inner.write = nil
					return inner.WriteLTXFile(ctx, 0, 1, 1, r)
				}
				writeTestFile(t, client, 0, 1, 1, []byte("new file"))
			case "delete":
				if err := client.DeleteLTXFiles(ctx, []*ltx.FileInfo{{Level: 0, MinTXID: 1, MaxTXID: 1}}); err != nil {
					t.Fatalf("delete file: %v", err)
				}
			case "delete all":
				if err := client.DeleteAll(ctx); err != nil {
					t.Fatalf("delete database: %v", err)
				}
			case "drop database":
				writeTestFile(t, inner, 0, 1, 1, []byte("new file"))
				client.files.dropDB(client.dbKey)
			}

			if got := readTestBody(t, rc); string(got) != "ata" {
				t.Fatalf("in-flight response changed: got %q, want %q", got, "ata")
			}
			if operation == "rewrite" || operation == "drop database" {
				if got := readTestRange(t, client, 4, 4); string(got) != "file" {
					t.Fatalf("range after invalidation = %q, want %q", got, "file")
				}
			} else {
				if rc, err := client.OpenLTXFile(ctx, 0, 1, 1, 4, 4); !errors.Is(err, os.ErrNotExist) {
					if rc != nil {
						rc.Close()
					}
					t.Fatalf("open deleted range: %v, want not-exist", err)
				}
			}
		})
	}
}

func TestCachingClient_BoundsConcurrentCaptures(t *testing.T) {
	client, inner := newTestCacheClientWith(t, newFileCache(4), 0)
	writeTestFile(t, inner, 0, 1, 1, []byte("abcdefgh"))
	rc, err := client.OpenLTXFile(t.Context(), 0, 1, 1, 0, 4)
	if err != nil {
		t.Fatalf("open first range: %v", err)
	}
	for range 2 {
		if got := readTestRange(t, client, 4, 4); string(got) != "efgh" {
			t.Fatalf("contending range = %q, want %q", got, "efgh")
		}
	}
	if got := inner.opens.Load(); got != 3 {
		t.Fatalf("OpenLTXFile calls with a full capture budget = %d, want 3", got)
	}
	if got := readTestBody(t, rc); string(got) != "abcd" {
		t.Fatalf("first range = %q, want %q", got, "abcd")
	}
	readTestRange(t, client, 0, 4) // The admitted fill hit.
	readTestRange(t, client, 4, 4) // The contending read did not warm the cache.
	readTestRange(t, client, 4, 4) // Capacity became available and the fill hit.
	if got := inner.opens.Load(); got != 4 {
		t.Fatalf("OpenLTXFile calls after the budget was released = %d, want 4", got)
	}
}

func TestCachingClient_EvictsLeastRecentlyUsedRangeByBytes(t *testing.T) {
	client, inner := newTestCacheClientWith(t, newFileCache(8), 0)
	writeTestFile(t, inner, 0, 1, 1, []byte("abcdefghijkl"))
	for _, step := range []struct {
		offset int64
		opens  int64
	}{{0, 1}, {4, 2}, {0, 2}, {8, 3}, {0, 3}, {4, 4}} {
		readTestRange(t, client, step.offset, 4)
		if got := inner.opens.Load(); got != step.opens {
			t.Fatalf("OpenLTXFile calls = %d after offset %d, want %d", got, step.offset, step.opens)
		}
	}
}

func TestCachingClient_CachesOnlyCompleteRanges(t *testing.T) {
	client, inner := newTestCacheClient(t)
	writeTestFile(t, inner, 0, 1, 1, []byte("abcdefgh"))
	for _, n := range []int{1, 4, 4} {
		rc, err := client.OpenLTXFile(t.Context(), 0, 1, 1, 4, 4)
		if err != nil {
			t.Fatalf("open range: %v", err)
		}
		var buf [4]byte
		_, err = io.ReadFull(rc, buf[:n])
		closeErr := rc.Close()
		if err != nil || closeErr != nil || string(buf[:n]) != "efgh"[:n] {
			t.Fatalf("read range = %q, %v; close error = %v", buf[:n], err, closeErr)
		}
	}
	if got := inner.opens.Load(); got != 2 {
		t.Fatalf("OpenLTXFile calls = %d, want 2 (only the full range is cached)", got)
	}
}

type cacheZeroData struct{}

func (cacheZeroData) ReadAt(p []byte, _ int64) (int, error) {
	clear(p)
	return len(p), nil
}

type trackedCacheBody struct {
	io.Reader
	closed bool
}

func (r *trackedCacheBody) Close() error {
	r.closed = true
	return nil
}

func TestCachingClient_StreamsOversizedReads(t *testing.T) {
	const size = maxCachedRangeBytes + 1
	for _, request := range []struct {
		name string
		size int64
	}{{"bounded", size}, {"open ended", 0}} {
		t.Run(request.name, func(t *testing.T) {
			client, inner := newTestCacheClient(t)
			var source *io.SectionReader
			var body *trackedCacheBody
			inner.open = func(offset, length int64) (io.ReadCloser, error) {
				if offset != 42 || length != request.size {
					t.Errorf("upstream range = (%d, %d), want (42, %d)", offset, length, request.size)
				}
				source = io.NewSectionReader(cacheZeroData{}, 0, size)
				body = &trackedCacheBody{Reader: source}
				return body, nil
			}

			for range 2 {
				rc, err := client.OpenLTXFile(t.Context(), 0, 1, 1, 42, request.size)
				if err != nil {
					t.Fatalf("open range: %v", err)
				}
				pos, _ := source.Seek(0, io.SeekCurrent)
				if pos != 0 || body.closed {
					rc.Close()
					t.Fatalf("open range consumed %d bytes or closed the upstream body", pos)
				}
				n, err := io.Copy(io.Discard, rc)
				if closeErr := rc.Close(); closeErr != nil || !body.closed {
					t.Fatalf("close did not close the upstream body: %v", closeErr)
				}
				if err != nil || n != size {
					t.Fatalf("streamed %d bytes, %v; want %d bytes", n, err, size)
				}
			}
			if inner.opens.Load() != 2 {
				t.Fatal("oversized response was cached")
			}
		})
	}
}

func TestCachingClient_StreamsOversizedWrites(t *testing.T) {
	const size = maxCachedRangeBytes + 1
	for _, seekable := range []bool{false, true} {
		name := "streaming"
		if seekable {
			name = "seekable"
		}
		t.Run(name, func(t *testing.T) {
			client, inner := newTestCacheClient(t)
			source := io.NewSectionReader(cacheZeroData{}, 0, size)
			var r io.Reader = source
			if !seekable {
				r = struct{ io.Reader }{source}
			}
			inner.write = func(r io.Reader) (*ltx.FileInfo, error) {
				if pos, _ := source.Seek(0, io.SeekCurrent); pos != 0 {
					t.Errorf("upload source consumed %d bytes before the replica write", pos)
				}
				if seekable {
					if _, ok := r.(interface {
						io.ReadSeeker
						io.ReaderAt
					}); !ok {
						t.Error("seekable upload lost random access")
					}
				}
				n, err := io.Copy(io.Discard, r)
				return &ltx.FileInfo{Size: n}, err
			}

			info, err := client.WriteLTXFile(t.Context(), 0, 1, 1, r)
			if err != nil || info.Size != size {
				t.Fatalf("upload returned %+v, %v; want %d bytes", info, err, size)
			}
		})
	}
}

func TestCachingClient_ListsTailEveryTimeAndStableLevelsOnce(t *testing.T) {
	client, inner := newTestCacheClient(t)
	ctx := context.Background()

	for range 3 {
		if _, err := client.LTXFiles(ctx, 0, 0, false); err != nil {
			t.Fatalf("list level 0: %v", err)
		}
		if _, err := client.LTXFiles(ctx, 9, 0, false); err != nil {
			t.Fatalf("list level 9: %v", err)
		}
	}

	// Three opens: the live tail is listed each time, the snapshot level once.
	if got := inner.lists.Load(); got != 4 {
		t.Fatalf("LTXFiles calls = %d, want 4 (3 tail + 1 snapshot)", got)
	}
}

func TestCachingClient_DoesNotRestoreInvalidatedListing(t *testing.T) {
	client, inner := newTestCacheClient(t)
	writeTestFile(t, inner, 9, 1, 1, []byte("old"))
	inner.afterList = func() {
		inner.afterList = nil
		writeTestFile(t, client, 9, 2, 2, []byte("new"))
	}
	// The first LIST's snapshot predates the write, but it arrives after
	// the write invalidates its level. The next caller needs a fresh LIST.
	for _, want := range []int{1, 2} {
		itr, err := client.LTXFiles(t.Context(), 9, 0, false)
		if err != nil {
			t.Fatalf("list level 9: %v", err)
		}
		var count int
		for itr.Next() {
			count++
		}
		if err := itr.Close(); err != nil || count != want {
			t.Fatalf("list level 9: %d files, %v; want %d files", count, err, want)
		}
	}
}

func TestCachingClient_FileCacheOffKeepsListingCache(t *testing.T) {
	client, inner := newTestCacheClientWith(t, nil, defaultLevelListingTTL)
	ctx := context.Background()
	if _, err := inner.WriteLTXFile(ctx, 0, 1, 1, bytes.NewReader([]byte("remote"))); err != nil {
		t.Fatalf("seed replica: %v", err)
	}

	for range 3 {
		rc, err := client.OpenLTXFile(ctx, 0, 1, 1, 0, 0)
		if err != nil {
			t.Fatalf("open ltx file: %v", err)
		}
		io.Copy(io.Discard, rc)
		rc.Close()
	}
	if got := inner.opens.Load(); got != 3 {
		t.Fatalf("OpenLTXFile calls = %d, want 3 with the file cache disabled", got)
	}

	for range 3 {
		if _, err := client.LTXFiles(ctx, 9, 0, false); err != nil {
			t.Fatalf("list level 9: %v", err)
		}
	}
	if got := inner.lists.Load(); got != 1 {
		t.Fatalf("LTXFiles calls = %d, want 1 with the listing cache enabled", got)
	}
}

func TestCachingClient_ListingCacheOffListsEveryTime(t *testing.T) {
	client, inner := newTestCacheClientWith(t, nil, 0)
	ctx := context.Background()

	for range 3 {
		if _, err := client.LTXFiles(ctx, 9, 0, false); err != nil {
			t.Fatalf("list level 9: %v", err)
		}
	}
	if got := inner.lists.Load(); got != 3 {
		t.Fatalf("LTXFiles calls = %d, want 3 with the listing cache disabled", got)
	}
}
