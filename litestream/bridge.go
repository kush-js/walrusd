package litestream

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"os"
	"strings"
	"sync"
	"time"

	ls "github.com/benbjohnson/litestream"
	"github.com/psanford/sqlite3vfs"

	"walrusd/replica"
)

// wrapperVFS delegates to a litestream VFS and captures each opened main-DB
// file so the runtime can drive the flush barrier on the exact file the
// SQLite connection uses (spec §8).
type wrapperVFS struct {
	client       ls.ReplicaClient
	inner        *ls.VFS
	openUnscoped func(string, sqlite3vfs.OpenFlag) (sqlite3vfs.File, sqlite3vfs.OpenFlag, error)

	fileMu sync.Mutex
	files  map[string]*ls.VFSFile // filename -> file

	sessMu   sync.Mutex
	sessions map[string]*vfsSession // filename -> session-scoped VFS

	tempMu         sync.Mutex
	bufferBase     string
	bufferRoot     string
	tempFiles      map[string]string
	activeFiles    int
	cleanupPending bool
	accountedBytes int64

	budget *tempBudget
}

func (w *wrapperVFS) Open(name string, flags sqlite3vfs.OpenFlag) (sqlite3vfs.File, sqlite3vfs.OpenFlag, error) {
	if w.isTempFlags(flags) {
		file, retFlags, err := w.openTempFile(name, flags)
		if err != nil {
			return nil, retFlags, err
		}
		return &limitedFile{File: file, vfs: w}, retFlags, nil
	}

	inner := w.inner
	var file sqlite3vfs.File
	var retFlags sqlite3vfs.OpenFlag
	var err error
	if sess := w.session(name); sess != nil {
		file, retFlags, err = sess.inner.Open(name, flags)
	} else if w.openUnscoped != nil && flags&sqlite3vfs.OpenMainDB != 0 {
		file, retFlags, err = w.openUnscoped(name, flags)
	} else {
		file, retFlags, err = inner.Open(name, flags)
	}
	if err != nil {
		return nil, retFlags, err
	}
	if flags&sqlite3vfs.OpenMainDB != 0 {
		if vf, ok := file.(*ls.VFSFile); ok {
			w.fileMu.Lock()
			w.files[name] = vf
			w.fileMu.Unlock()
			w.tempMu.Lock()
			w.activeFiles++
			w.tempMu.Unlock()
		}
		return &trackedFile{
			File: &limitedFile{File: file, vfs: w},
			vfs:  w,
		}, retFlags, nil
	}
	return &limitedFile{File: file, vfs: w}, retFlags, nil
}

func (w *wrapperVFS) Delete(name string, dirSync bool) error {
	if err := w.deleteTempFile(name); err == nil {
		return nil
	} else if err != errTempFileNotFound {
		return err
	}
	return w.inner.Delete(name, dirSync)
}

func (w *wrapperVFS) Access(name string, flags sqlite3vfs.AccessFlag) (bool, error) {
	if ok, err := w.accessTempFile(name); err == nil {
		return ok, nil
	} else if err != errTempFileNotFound {
		return false, err
	}
	return w.inner.Access(name, flags)
}
func (w *wrapperVFS) FullPathname(name string) string { return w.inner.FullPathname(name) }

// File returns the captured file for filename.
func (w *wrapperVFS) File(name string) (*ls.VFSFile, error) {
	w.fileMu.Lock()
	defer w.fileMu.Unlock()
	f, ok := w.files[name]
	if !ok {
		return nil, fmt.Errorf("litestream: no file captured for %q", name)
	}
	return f, nil
}

func (w *wrapperVFS) forgetFile(name string) {
	w.fileMu.Lock()
	delete(w.files, name)
	w.fileMu.Unlock()
}

// Database is one registered database VFS in this process.
type Database struct {
	Bridge        *Bridge
	VFSName       string  // name passed to ?vfs= in the DSN
	Key           string  // canonical database key
	ReplicaPrefix string  // object-store replica prefix
	Profile       Profile // trusted storage profile (credentials resolved)
	wrapper       *wrapperVFS
	client        ls.ReplicaClient // shared by the read and write VFS
	Objects       replica.Store

	writeMu      sync.Mutex
	writeVFSName string
	writeWrapper *wrapperVFS
}

// RegisterDatabase registers a unique VFS for one database replica.
func (b *Bridge) RegisterDatabase(dbKey, replicaPrefix string, p Profile) (*Database, error) {
	client, err := b.ReplicaClient(dbKey, replicaPrefix, p)
	if err != nil {
		return nil, err
	}
	shared := client
	if b.files != nil || b.listingTTL > 0 {
		shared = newCachingClient(client, dbKey, b.files, b.listingTTL)
	}
	objects, err := replica.NewStore(replica.Config{
		Provider: p.Provider, Prefix: replicaPrefix, FileRoot: p.FileRoot,
		Endpoint: p.Endpoint, Region: normalizeS3Region(p.Region), Bucket: p.Bucket,
		AccessKeyID: p.AccessKeyID, SecretAccessKey: p.SecretAccessKey,
	})
	if err != nil {
		return nil, err
	}
	if b.files != nil {
		objects = &cachedObjects{Store: objects, dbKey: dbKey, cache: b.files}
	}
	w := b.newWrapperVFS(shared, false)
	// The host can open a read DSN without a request-scoped Go session.
	name := fmt.Sprintf("walrusd_%d", globalVFSSeq.Add(1))
	if err := registerVFS(name, w); err != nil {
		return nil, fmt.Errorf("litestream: register vfs %s: %w", name, err)
	}
	d := &Database{Bridge: b, VFSName: name, Key: dbKey, ReplicaPrefix: replicaPrefix, Profile: p, wrapper: w, client: shared, Objects: objects}
	w.openUnscoped = d.openUnscopedRead
	return d, nil
}

func (d *Database) openUnscopedRead(name string, flags sqlite3vfs.OpenFlag) (sqlite3vfs.File, sqlite3vfs.OpenFlag, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	_, manifest, err := replica.LoadLatest(ctx, d.Objects)
	if err == nil && manifest == nil {
		manifest, err = d.LegacyManifest(ctx, false)
	}
	if err != nil {
		return nil, flags, err
	}
	if len(manifest.Files) == 0 {
		return nil, flags, sqlite3vfs.CantOpenError
	}
	view := d.View(manifest, "")
	if err := requireSnapshotStart(ctx, view); err != nil {
		return nil, flags, err
	}
	request := &sessionReplica{ReplicaClient: view}
	request.setRequest(ctx, false)
	defer request.clearRequest()
	inner := d.Bridge.newInnerVFS(request, false)
	inner.PollInterval = time.Duration(math.MaxInt64)
	return inner.Open(name, flags)
}

type cachedObjects struct {
	replica.Store
	dbKey string
	cache *fileCache
}

func (s *cachedObjects) Open(ctx context.Context, key string, offset, size int64) (io.ReadCloser, error) {
	if !strings.HasPrefix(key, "segments/") {
		return s.Store.Open(ctx, key, offset, size)
	}
	return s.cache.openRange(ctx, fileKey{dbKey: s.dbKey, objectPath: key}, offset, size, func(ctx context.Context, off, n int64) (io.ReadCloser, error) {
		return s.Store.Open(ctx, key, off, n)
	})
}

func (s *cachedObjects) Delete(ctx context.Context, keys []string) error {
	for _, key := range keys {
		if strings.HasPrefix(key, "segments/") {
			s.cache.drop(fileKey{dbKey: s.dbKey, objectPath: key})
		}
	}
	return s.Store.Delete(ctx, keys)
}

func (b *Bridge) newWrapperVFS(client ls.ReplicaClient, write bool) *wrapperVFS {
	return &wrapperVFS{
		client:     client,
		inner:      b.newInnerVFS(client, write),
		files:      make(map[string]*ls.VFSFile),
		sessions:   make(map[string]*vfsSession),
		tempFiles:  make(map[string]string),
		bufferBase: b.cfg.WriteBufferRootPath,
		budget:     b.buffers,
	}
}

// newInnerVFS builds one Litestream VFS with the runtime's settings. A
// session gets its own instance so its replica client can be backed by a
// per-request manifest without sharing state across requests.
func (b *Bridge) newInnerVFS(client ls.ReplicaClient, write bool) *ls.VFS {
	v := ls.NewVFS(client, noOpLogger())
	v.PollInterval = litestreamPollInterval
	v.CacheSize = b.cfg.VFSPageCacheBytes
	v.HydrationEnabled = b.cfg.HydrationEnabled
	v.WriteEnabled = write
	v.WriteSyncInterval = -1 // only the runtime's explicit flush may stage a write
	return v
}

// vfsSession owns one connection's restore view and request I/O scope.
type vfsSession struct {
	inner *ls.VFS
}

func (w *wrapperVFS) registerSession(name string, sess *vfsSession) {
	w.sessMu.Lock()
	w.sessions[name] = sess
	w.sessMu.Unlock()
}

func (w *wrapperVFS) unregisterSession(name string) {
	w.sessMu.Lock()
	delete(w.sessions, name)
	w.sessMu.Unlock()
}

func (w *wrapperVFS) session(name string) *vfsSession {
	w.sessMu.Lock()
	defer w.sessMu.Unlock()
	return w.sessions[name]
}

// ensureWriteVFS registers the database's write-capable VFS exactly once.
func (d *Database) ensureWriteVFS() (*wrapperVFS, error) {
	d.writeMu.Lock()
	defer d.writeMu.Unlock()
	if d.writeWrapper != nil {
		return d.writeWrapper, nil
	}
	w := d.Bridge.newWrapperVFS(d.client, true)
	name := fmt.Sprintf("walrusd_w%d", globalVFSSeq.Add(1))
	if err := registerVFS(name, w); err != nil {
		return nil, fmt.Errorf("litestream: register write vfs %s: %w", name, err)
	}
	d.writeVFSName = name
	d.writeWrapper = w
	return w, nil
}

// Close releases process-local files and process-global VFS registrations
// owned by this database.
func (d *Database) Close() error {
	var errs []error
	if d.wrapper != nil {
		if err := d.wrapper.discardBuffers(); err != nil {
			errs = append(errs, err)
		}
	}
	d.writeMu.Lock()
	w := d.writeWrapper
	writeVFSName := d.writeVFSName
	d.writeMu.Unlock()
	if w != nil {
		if err := w.discardBuffers(); err != nil {
			errs = append(errs, err)
		}
	}
	if err := unregisterVFS(d.VFSName); err != nil {
		errs = append(errs, err)
	}
	if writeVFSName != "" {
		if err := unregisterVFS(writeVFSName); err != nil {
			errs = append(errs, err)
		}
	}
	if d.Bridge.files != nil {
		d.Bridge.files.dropDB(d.Key)
	}
	return errors.Join(errs...)
}

// noOpLogger discards VFS logs; tenant data must never reach them (spec §13).
func noOpLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(debugWriter{}, &slog.HandlerOptions{Level: slog.LevelDebug}))
}

// debugWriter routes VFS internal logs to stderr when WALRUSD_VFS_DEBUG is
// set, else discards. VFS log lines contain only page/TXID metadata.
type debugWriter struct{}

func (debugWriter) Write(p []byte) (int, error) {
	if os.Getenv("WALRUSD_VFS_DEBUG") != "" {
		return os.Stderr.Write(p)
	}
	return len(p), nil
}

// discardBuffers removes this VFS instance's temp buffer files.
func (w *wrapperVFS) discardBuffers() error {
	w.tempMu.Lock()
	if w.activeFiles > 0 {
		w.cleanupPending = true
		w.tempMu.Unlock()
		return nil
	}
	root := w.bufferRoot
	w.bufferRoot = ""
	w.tempFiles = make(map[string]string)
	w.tempMu.Unlock()

	if w.budget != nil {
		w.budget.release(w)
	}
	if root == "" {
		return nil
	}
	if err := os.RemoveAll(root); err != nil {
		return fmt.Errorf("litestream: remove write buffer %s: %w", root, err)
	}
	return nil
}

// litestreamPollInterval is the replica polling cadence for read/write VFS
// instances. Kept small so reads observe fresh remote state quickly.
const litestreamPollInterval = 500 * time.Millisecond
