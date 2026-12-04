// Package replica provides raw object storage within a database's replica namespace.
package replica

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"math"
	"net/http"
	"os"
	"path"
	"slices"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/feature/s3/manager"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"
)

// Config identifies a provider and an already resolved replica namespace.
type Config struct {
	Provider, Endpoint, Region, Bucket, Prefix, FileRoot, AccessKeyID, SecretAccessKey string
}

// ObjectInfo describes a complete object relative to the replica namespace.
type ObjectInfo struct {
	Key        string
	ModifiedAt time.Time
}

// Store accesses objects by slash-relative keys. Put publishes a complete
// object atomically; callers are responsible for choosing immutable keys.
type Store interface {
	// Open reads up to size bytes from offset, or to EOF if size <= 0.
	// It returns os.ErrNotExist for missing objects.
	Open(ctx context.Context, key string, offset, size int64) (io.ReadCloser, error)
	Put(ctx context.Context, key string, r io.Reader) (size int64, err error)
	// Delete ignores missing keys.
	Delete(ctx context.Context, keys []string) error
	// List returns matching complete keys in lexical order. A limit <= 0 lists all.
	List(ctx context.Context, prefix string, limit int) ([]ObjectInfo, error)
}

// NewStore constructs a namespaced object store. S3 clients share one SDK
// configuration and uploader for the lifetime of the store.
func NewStore(cfg Config) (Store, error) {
	prefix := strings.TrimSuffix(cfg.Prefix, "/")
	if cfg.Prefix != "" && !relativePath(prefix) {
		return nil, fmt.Errorf("replica: invalid namespace %q: %w", cfg.Prefix, os.ErrInvalid)
	}
	if cfg.Provider == "file" {
		if cfg.FileRoot == "" {
			return nil, errors.New("replica: file provider requires FileRoot")
		}
		return &fileStore{dir: cfg.FileRoot, namespace: prefix}, nil
	}
	if prefix != "" {
		prefix += "/"
	}
	switch cfg.Provider {
	case "memory":
		return &memoryStore{namespace: prefix}, nil
	case "s3":
		return newS3Store(cfg, prefix)
	default:
		return nil, fmt.Errorf("replica: unsupported provider %q", cfg.Provider)
	}
}

const tempPrefix = ".walrus-object-"

func relativePath(name string) bool {
	return name != "." && fs.ValidPath(name) && !strings.ContainsAny(name, "\\\x00")
}

func objectKey(key string) bool {
	if !relativePath(key) {
		return false
	}
	for part := range strings.SplitSeq(key, "/") {
		if strings.HasPrefix(part, tempPrefix) {
			return false
		}
	}
	return true
}

func checkKey(ctx context.Context, key string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if !objectKey(key) {
		return fmt.Errorf("replica: invalid object key %q: %w", key, os.ErrInvalid)
	}
	return nil
}

func checkOpen(ctx context.Context, key string, offset int64) error {
	if offset < 0 {
		return fmt.Errorf("replica: negative object offset %d: %w", offset, os.ErrInvalid)
	}
	return checkKey(ctx, key)
}

func checkKeys(ctx context.Context, keys []string) error {
	for _, key := range keys {
		if err := checkKey(ctx, key); err != nil {
			return err
		}
	}
	return nil
}

// A caller can cancel between reads. The reader itself must support
// cancellation if it can block indefinitely inside Read.
type contextReader struct {
	ctx context.Context
	r   io.Reader
}

func (r contextReader) Read(p []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	return r.r.Read(p)
}

func withContext(ctx context.Context, r io.Reader) io.Reader {
	if ctx.Done() == nil {
		return r
	}
	return contextReader{ctx: ctx, r: r}
}

type readCloser struct {
	io.Reader
	io.Closer
}

type fileStore struct {
	dir       string
	namespace string
}

// Open the namespace relative to the configured root, then confine all
// object operations to the namespace even if the filesystem contains symlinks.
func (s *fileStore) root(create bool) (*os.Root, error) {
	if create {
		if err := os.MkdirAll(s.dir, 0o755); err != nil {
			return nil, err
		}
	}
	root, err := os.OpenRoot(s.dir)
	if err != nil || s.namespace == "" {
		return root, err
	}
	defer root.Close()
	if create {
		if err := root.MkdirAll(s.namespace, 0o755); err != nil {
			return nil, err
		}
	}
	return root.OpenRoot(s.namespace)
}

func missingFile(err error) bool {
	return errors.Is(err, os.ErrNotExist) || errors.Is(err, syscall.ENOTDIR)
}

func (s *fileStore) Open(ctx context.Context, key string, offset, size int64) (io.ReadCloser, error) {
	if err := checkOpen(ctx, key, offset); err != nil {
		return nil, err
	}
	root, err := s.root(false)
	if errors.Is(err, os.ErrNotExist) {
		return nil, os.ErrNotExist
	}
	if err != nil {
		return nil, err
	}
	defer root.Close()
	f, err := root.Open(key)
	if missingFile(err) {
		return nil, os.ErrNotExist
	}
	if err != nil {
		return nil, err
	}
	info, err := f.Stat()
	if err != nil {
		f.Close()
		return nil, err
	}
	if !info.Mode().IsRegular() {
		f.Close()
		return nil, os.ErrNotExist
	}
	if offset == 0 && size <= 0 && ctx.Done() == nil {
		return f, nil
	}
	var r io.Reader = f
	if offset != 0 || size > 0 {
		length := max(info.Size()-offset, 0)
		if size > 0 {
			length = min(length, size)
		}
		r = io.NewSectionReader(f, offset, length)
	}
	return readCloser{Reader: withContext(ctx, r), Closer: f}, nil
}

func (s *fileStore) Put(ctx context.Context, key string, r io.Reader) (int64, error) {
	if err := checkKey(ctx, key); err != nil {
		return 0, err
	}
	root, err := s.root(true)
	if err != nil {
		return 0, err
	}
	defer root.Close()
	dir := path.Dir(key)
	if dir != "." {
		if err := root.MkdirAll(dir, 0o755); err != nil {
			return 0, err
		}
	}
	tmpKey := path.Join(dir, tempPrefix+rand.Text())
	tmp, err := root.OpenFile(tmpKey, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return 0, err
	}
	defer func() {
		if tmp != nil {
			tmp.Close()
			root.Remove(tmpKey)
		}
	}()
	n, err := io.Copy(tmp, withContext(ctx, r))
	if err != nil {
		return n, err
	}
	if err := ctx.Err(); err != nil {
		return n, err
	}
	if err := tmp.Sync(); err != nil {
		return n, err
	}
	if err := tmp.Close(); err != nil {
		return n, err
	}
	if err := ctx.Err(); err != nil {
		return n, err
	}
	if err := root.Rename(tmpKey, key); err != nil {
		return n, err
	}
	tmp = nil
	return n, nil
}

func (s *fileStore) Delete(ctx context.Context, keys []string) error {
	if len(keys) == 0 {
		return nil
	}
	if err := checkKeys(ctx, keys); err != nil {
		return err
	}
	root, err := s.root(false)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	defer root.Close()
	for _, key := range keys {
		if err := ctx.Err(); err != nil {
			return err
		}
		info, err := root.Lstat(key)
		if missingFile(err) {
			continue
		}
		if err != nil {
			return err
		}
		if info.IsDir() {
			continue
		}
		if err := root.Remove(key); err != nil && !missingFile(err) {
			return err
		}
	}
	return nil
}

func (s *fileStore) List(ctx context.Context, prefix string, limit int) ([]ObjectInfo, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	root, err := s.root(false)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	defer root.Close()
	var objects []ObjectInfo
	if err := listDir(ctx, root, "", prefix, limit, &objects); err != nil {
		return nil, err
	}
	return objects, nil
}

func listDir(ctx context.Context, root *os.Root, dir, prefix string, limit int, objects *[]ObjectInfo) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	name := strings.TrimSuffix(dir, "/")
	if name == "" {
		name = "."
	}
	f, err := root.Open(name)
	if missingFile(err) {
		return nil
	}
	if err != nil {
		return err
	}
	entries, err := f.ReadDir(-1)
	f.Close()
	if err != nil {
		return err
	}
	// A directory contributes its slash to the order: a-1 precedes a/1.
	entryKey := func(e os.DirEntry) string {
		if e.IsDir() {
			return e.Name() + "/"
		}
		return e.Name()
	}
	slices.SortFunc(entries, func(a, b os.DirEntry) int { return strings.Compare(entryKey(a), entryKey(b)) })
	for _, entry := range entries {
		if err := ctx.Err(); err != nil {
			return err
		}
		if strings.HasPrefix(entry.Name(), tempPrefix) {
			continue
		}
		key := dir + entryKey(entry)
		if entry.IsDir() {
			if strings.HasPrefix(key, prefix) || strings.HasPrefix(prefix, key) {
				if err := listDir(ctx, root, key, prefix, limit, objects); err != nil {
					return err
				}
			}
		} else if entry.Type().IsRegular() && strings.HasPrefix(key, prefix) {
			info, err := root.Lstat(key)
			if missingFile(err) {
				continue // deleted after ReadDir
			}
			if err != nil {
				return err
			}
			if info.Mode().IsRegular() {
				*objects = append(*objects, ObjectInfo{Key: key, ModifiedAt: info.ModTime()})
			}
		}
		if limit > 0 && len(*objects) == limit {
			return nil
		}
	}
	return nil
}

type memoryStore struct{ namespace string }

type memoryObject struct {
	data       []byte
	modifiedAt time.Time
}

// Like the memory replica client, handles with the same namespace share data.
var memoryObjects = struct {
	sync.RWMutex
	objects map[string]memoryObject
}{objects: make(map[string]memoryObject)}

func (s *memoryStore) Open(ctx context.Context, key string, offset, size int64) (io.ReadCloser, error) {
	if err := checkOpen(ctx, key, offset); err != nil {
		return nil, err
	}
	fullKey := s.namespace + key
	memoryObjects.RLock()
	obj, ok := memoryObjects.objects[fullKey]
	memoryObjects.RUnlock()
	if !ok {
		return nil, os.ErrNotExist
	}
	start, end := min(offset, int64(len(obj.data))), int64(len(obj.data))
	if size > 0 && size < end-start {
		end = start + size
	}
	return io.NopCloser(withContext(ctx, bytes.NewReader(obj.data[start:end]))), nil
}

func (s *memoryStore) Put(ctx context.Context, key string, r io.Reader) (int64, error) {
	if err := checkKey(ctx, key); err != nil {
		return 0, err
	}
	data, err := io.ReadAll(withContext(ctx, r))
	if err != nil {
		return int64(len(data)), err
	}
	memoryObjects.Lock()
	defer memoryObjects.Unlock()
	if err := ctx.Err(); err != nil {
		return int64(len(data)), err
	}
	memoryObjects.objects[s.namespace+key] = memoryObject{data: data, modifiedAt: time.Now()}
	return int64(len(data)), nil
}

func (s *memoryStore) Delete(ctx context.Context, keys []string) error {
	if err := checkKeys(ctx, keys); err != nil {
		return err
	}
	memoryObjects.Lock()
	defer memoryObjects.Unlock()
	for _, key := range keys {
		if err := ctx.Err(); err != nil {
			return err
		}
		delete(memoryObjects.objects, s.namespace+key)
	}
	return nil
}

func (s *memoryStore) List(ctx context.Context, prefix string, limit int) ([]ObjectInfo, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	fullPrefix := s.namespace + prefix
	var objects []ObjectInfo
	memoryObjects.RLock()
	for fullKey, obj := range memoryObjects.objects {
		if err := ctx.Err(); err != nil {
			memoryObjects.RUnlock()
			return nil, err
		}
		if strings.HasPrefix(fullKey, fullPrefix) {
			key := fullKey[len(s.namespace):]
			if limit == 1 && len(objects) == 1 {
				if key < objects[0].Key {
					objects[0] = ObjectInfo{Key: key, ModifiedAt: obj.modifiedAt}
				}
			} else {
				objects = append(objects, ObjectInfo{Key: key, ModifiedAt: obj.modifiedAt})
			}
		}
	}
	memoryObjects.RUnlock()
	slices.SortFunc(objects, func(a, b ObjectInfo) int { return strings.Compare(a.Key, b.Key) })
	if limit > 0 && len(objects) > limit {
		objects = objects[:limit]
	}
	return objects, nil
}

type s3Store struct {
	client    *s3.Client
	uploader  *manager.Uploader
	bucket    string
	namespace string
}

func newS3Store(cfg Config, prefix string) (*s3Store, error) {
	if cfg.Bucket == "" {
		return nil, errors.New("replica: s3 provider requires Bucket")
	}
	options := []func(*awsconfig.LoadOptions) error{awsconfig.WithRegion(cfg.Region)}
	if cfg.AccessKeyID != "" || cfg.SecretAccessKey != "" {
		if cfg.AccessKeyID == "" || cfg.SecretAccessKey == "" {
			return nil, errors.New("replica: s3 static credentials require both access key and secret")
		}
		options = append(options, awsconfig.WithCredentialsProvider(
			credentials.NewStaticCredentialsProvider(cfg.AccessKeyID, cfg.SecretAccessKey, ""),
		))
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	awsCfg, err := awsconfig.LoadDefaultConfig(ctx, options...)
	if err != nil {
		return nil, fmt.Errorf("replica: load s3 config: %w", err)
	}
	if awsCfg.Region == "" {
		awsCfg.Region = "us-east-1"
	}
	client := s3.NewFromConfig(awsCfg, func(o *s3.Options) {
		if cfg.Endpoint == "" {
			return
		}
		endpoint := cfg.Endpoint
		if !strings.HasPrefix(endpoint, "http://") && !strings.HasPrefix(endpoint, "https://") {
			endpoint = "https://" + endpoint
		}
		o.BaseEndpoint = &endpoint
		o.UsePathStyle = true
		o.EndpointOptions.DisableHTTPS = strings.HasPrefix(endpoint, "http://")
		// S3-compatible endpoints may not support aws-chunked bodies.
		o.RequestChecksumCalculation = aws.RequestChecksumCalculationWhenRequired
		o.ResponseChecksumValidation = aws.ResponseChecksumValidationWhenRequired
	})
	uploader := manager.NewUploader(client, func(u *manager.Uploader) {
		u.Concurrency = 1
		if cfg.Endpoint != "" {
			u.RequestChecksumCalculation = aws.RequestChecksumCalculationWhenRequired
		}
	})
	return &s3Store{client: client, uploader: uploader, bucket: cfg.Bucket, namespace: prefix}, nil
}

func (s *s3Store) Open(ctx context.Context, key string, offset, size int64) (io.ReadCloser, error) {
	if err := checkOpen(ctx, key, offset); err != nil {
		return nil, err
	}
	fullKey := s.namespace + key
	input := s3.GetObjectInput{Bucket: &s.bucket, Key: &fullKey}
	if size > 0 {
		end := offset + min(size-1, math.MaxInt64-offset)
		input.Range = aws.String(fmt.Sprintf("bytes=%d-%d", offset, end))
	} else if offset > 0 {
		input.Range = aws.String(fmt.Sprintf("bytes=%d-", offset))
	}
	out, err := s.client.GetObject(ctx, &input)
	if err == nil {
		return out.Body, nil
	}
	var apiErr smithy.APIError
	if errors.As(err, &apiErr) {
		switch apiErr.ErrorCode() {
		case "NoSuchKey", "NotFound":
			return nil, os.ErrNotExist
		case "NoSuchBucket":
			return nil, err
		case "InvalidRange":
			return http.NoBody, nil
		}
	}
	var status interface{ HTTPStatusCode() int }
	if errors.As(err, &status) {
		switch status.HTTPStatusCode() {
		case http.StatusNotFound:
			return nil, os.ErrNotExist
		case http.StatusRequestedRangeNotSatisfiable:
			return http.NoBody, nil
		}
	}
	return nil, err
}

type countingReader struct {
	contextReader
	n int64
}

func (r *countingReader) Read(p []byte) (int, error) {
	n, err := r.contextReader.Read(p)
	r.n += int64(n)
	return n, err
}

// sizedBody preserves random access so multipart uploads can use sections
// rather than allocating part buffers when the source supports it.
func sizedBody(r io.Reader) (io.Reader, int64, error) {
	if r, ok := r.(*bytes.Reader); ok {
		size := int64(r.Len())
		if size <= manager.DefaultUploadPartSize {
			return r, size, nil
		}
		return io.NewSectionReader(r, r.Size()-size, size), size, nil
	}
	if rs, ok := r.(interface {
		io.ReaderAt
		io.Seeker
	}); ok {
		start, err := rs.Seek(0, io.SeekCurrent)
		if err == nil {
			end, err := rs.Seek(0, io.SeekEnd)
			if err != nil {
				return nil, 0, err
			}
			if _, err := rs.Seek(start, io.SeekStart); err != nil {
				return nil, 0, err
			}
			size := max(end-start, 0)
			// The uploader makes sections starting at zero, not at the
			// current seek position, so rebase the reader first.
			return io.NewSectionReader(rs, start, size), size, nil
		}
	}
	return r, -1, nil
}

func (s *s3Store) Put(ctx context.Context, key string, r io.Reader) (int64, error) {
	if err := checkKey(ctx, key); err != nil {
		return 0, err
	}
	body, size, err := sizedBody(r)
	if err != nil {
		return 0, err
	}
	fullKey := s.namespace + key
	input := s3.PutObjectInput{Bucket: &s.bucket, Key: &fullKey, Body: body}
	switch {
	case size < 0:
		counted := countingReader{contextReader: contextReader{ctx: ctx, r: r}}
		input.Body = &counted
		_, err := s.uploader.Upload(ctx, &input)
		return counted.n, err
	case size <= s.uploader.PartSize:
		input.ContentLength = &size
		if _, err := s.client.PutObject(ctx, &input); err != nil {
			return 0, err
		}
	default:
		if _, err := s.uploader.Upload(ctx, &input); err != nil {
			return 0, err
		}
	}
	return size, nil
}

const maxS3Keys = 1000

func (s *s3Store) Delete(ctx context.Context, keys []string) error {
	if len(keys) == 0 {
		return nil
	}
	if err := checkKeys(ctx, keys); err != nil {
		return err
	}
	batch := make([]types.ObjectIdentifier, min(maxS3Keys, len(keys)))
	for len(keys) > 0 {
		items := batch[:min(len(batch), len(keys))]
		for i := range items {
			items[i].Key = aws.String(s.namespace + keys[i])
		}
		out, err := s.client.DeleteObjects(ctx, &s3.DeleteObjectsInput{
			Bucket: &s.bucket,
			Delete: &types.Delete{Objects: items, Quiet: aws.Bool(true)},
		})
		if err != nil {
			return err
		}
		for _, failure := range out.Errors {
			code := aws.ToString(failure.Code)
			if code != "NoSuchKey" && code != "NotFound" {
				return fmt.Errorf("replica: s3 delete %q: %s: %s", aws.ToString(failure.Key), code, aws.ToString(failure.Message))
			}
		}
		keys = keys[len(items):]
	}
	return nil
}

func (s *s3Store) List(ctx context.Context, prefix string, limit int) ([]ObjectInfo, error) {
	var objects []ObjectInfo
	fullPrefix := s.namespace + prefix
	maxKeys := int32(maxS3Keys)
	input := s3.ListObjectsV2Input{Bucket: &s.bucket, Prefix: &fullPrefix, MaxKeys: &maxKeys}
	// General-purpose S3 buckets return keys in lexical order. Cap each
	// page by the remaining limit and stop before requesting another page.
	for {
		if limit > 0 {
			maxKeys = int32(min(maxS3Keys, limit-len(objects)))
		}
		page, err := s.client.ListObjectsV2(ctx, &input)
		if err != nil {
			return nil, err
		}
		for _, item := range page.Contents {
			key, ok := strings.CutPrefix(aws.ToString(item.Key), s.namespace)
			if !ok || !strings.HasPrefix(key, prefix) || !objectKey(key) {
				continue
			}
			objects = append(objects, ObjectInfo{Key: key, ModifiedAt: aws.ToTime(item.LastModified)})
			if limit > 0 && len(objects) == limit {
				return objects, nil
			}
		}
		if !aws.ToBool(page.IsTruncated) {
			return objects, nil
		}
		if next := aws.ToString(page.NextContinuationToken); next == "" || next == aws.ToString(input.ContinuationToken) {
			return nil, errors.New("replica: s3 list did not advance its continuation token")
		}
		input.ContinuationToken = page.NextContinuationToken
	}
}
