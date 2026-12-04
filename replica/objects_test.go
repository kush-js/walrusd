package replica

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestLocalStores(t *testing.T) {
	for _, provider := range []string{"file", "memory"} {
		t.Run(provider, func(t *testing.T) {
			ctx := t.Context()
			cfg := Config{Provider: provider, FileRoot: t.TempDir(), Prefix: t.Name()}
			writer, err := NewStore(cfg)
			if err != nil {
				t.Fatal(err)
			}
			reader, err := NewStore(cfg)
			if err != nil {
				t.Fatal(err)
			}
			keys := []string{"heads/a/marker", "heads/a-marker", "heads/a.marker", "other"}
			t.Cleanup(func() {
				if err := writer.Delete(context.Background(), keys); err != nil {
					t.Error(err)
				}
			})
			for _, key := range keys {
				data := []byte("0123456789")
				if n, err := writer.Put(ctx, key, bytes.NewReader(data)); err != nil || n != int64(len(data)) {
					t.Fatalf("put %q: got (%d, %v)", key, n, err)
				}
				data[0] = 'x'
			}
			for _, tc := range []struct {
				offset, size int64
				want         string
			}{{0, 0, "0123456789"}, {2, 3, "234"}, {8, -1, "89"}, {20, 5, ""}} {
				body, err := reader.Open(ctx, keys[0], tc.offset, tc.size)
				if err != nil {
					t.Fatal(err)
				}
				got, err := io.ReadAll(body)
				body.Close()
				if err != nil || string(got) != tc.want {
					t.Fatalf("range (%d, %d): got (%q, %v), want %q", tc.offset, tc.size, got, err, tc.want)
				}
			}
			objects, err := reader.List(ctx, "heads/", 2)
			if err != nil {
				t.Fatal(err)
			}
			var got []string
			for _, obj := range objects {
				got = append(got, obj.Key)
				if obj.ModifiedAt.IsZero() {
					t.Errorf("missing modified time for %q", obj.Key)
				}
			}
			if want := keys[1:3]; !slices.Equal(got, want) {
				t.Fatalf("list keys: got %v, want %v", got, want)
			}
			cfg.Prefix += "-other"
			other, err := NewStore(cfg)
			if err != nil {
				t.Fatal(err)
			}
			if objects, err := other.List(ctx, "heads/", 0); len(objects) != 0 || err != nil {
				t.Fatalf("namespace listing leaked objects: (%v, %v)", objects, err)
			}
			for range 2 {
				if err := writer.Delete(ctx, []string{keys[0], "heads", "other/missing"}); err != nil {
					t.Fatal(err)
				}
			}
			if body, err := reader.Open(ctx, keys[0], 2, 3); !errors.Is(err, os.ErrNotExist) {
				if body != nil {
					body.Close()
				}
				t.Fatalf("open deleted %q: got %v, want os.ErrNotExist", keys[0], err)
			}
		})
	}
}

type objectReaderFunc func([]byte) (int, error)

func (f objectReaderFunc) Read(p []byte) (int, error) { return f(p) }

func TestFileStoreHidesStagedObjects(t *testing.T) {
	ctx := t.Context()
	dir := t.TempDir()
	store, err := NewStore(Config{Provider: "file", FileRoot: dir, Prefix: "db"})
	if err != nil {
		t.Fatal(err)
	}
	const first = "heads/2"
	if _, err := store.Put(ctx, first, strings.NewReader("first")); err != nil {
		t.Fatal(err)
	}
	mtime := time.Date(2020, 2, 3, 4, 5, 6, 0, time.UTC)
	filename := filepath.Join(dir, "db", filepath.FromSlash(first))
	if err := os.Chtimes(filename, mtime, mtime); err != nil {
		t.Fatal(err)
	}
	putCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	const staged = "heads/1"
	_, err = store.Put(putCtx, staged, objectReaderFunc(func(p []byte) (int, error) {
		objects, err := store.List(ctx, "heads/", 0)
		if err != nil || len(objects) != 1 || objects[0].Key != first || !objects[0].ModifiedAt.Equal(mtime) {
			t.Fatalf("list during put: got (%v, %v), want only %q at %s", objects, err, first, mtime)
		}
		cancel()
		return copy(p, "staged"), io.EOF
	}))
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("put: got %v, want cancellation", err)
	}
	if body, err := store.Open(ctx, staged, 0, 0); !errors.Is(err, os.ErrNotExist) {
		if body != nil {
			body.Close()
		}
		t.Fatalf("cancelled write became visible: %v", err)
	}
}

func TestS3StoreListsOnlyRequestedPages(t *testing.T) {
	const modified = "2021-01-02T03:04:05Z"
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		if r.Method != http.MethodGet || strings.TrimSuffix(r.URL.Path, "/") != "/replicas" || q.Get("prefix") != "tenant/database/heads/" {
			http.Error(w, "unexpected list request", http.StatusBadRequest)
			return
		}
		var key, next string
		switch {
		case q.Get("continuation-token") == "" && q.Get("max-keys") == "2":
			key, next = "heads/0001", "next"
		case q.Get("continuation-token") == "next" && q.Get("max-keys") == "1":
			key, next = "heads/0002", "unexpected"
		default:
			http.Error(w, "unexpected list page", http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "application/xml")
		fmt.Fprintf(w, `<ListBucketResult><IsTruncated>true</IsTruncated><NextContinuationToken>%s</NextContinuationToken><Contents><Key>tenant/database/%s</Key><LastModified>%s</LastModified></Contents></ListBucketResult>`, next, key, modified)
	}))
	t.Cleanup(server.Close)
	store, err := NewStore(Config{
		Provider: "s3", Endpoint: server.URL, Region: "us-east-1", Bucket: "replicas", Prefix: "tenant/database",
		AccessKeyID: "test", SecretAccessKey: "test",
	})
	if err != nil {
		t.Fatal(err)
	}
	objects, err := store.List(t.Context(), "heads/", 2)
	if err != nil {
		t.Fatal(err)
	}
	wantTime, err := time.Parse(time.RFC3339, modified)
	if err != nil {
		t.Fatal(err)
	}
	want := []ObjectInfo{{Key: "heads/0001", ModifiedAt: wantTime}, {Key: "heads/0002", ModifiedAt: wantTime}}
	if !slices.EqualFunc(objects, want, func(a, b ObjectInfo) bool { return a.Key == b.Key && a.ModifiedAt.Equal(b.ModifiedAt) }) {
		t.Fatalf("listed %v, want %v", objects, want)
	}
}
