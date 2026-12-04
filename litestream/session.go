package litestream

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	ls "github.com/benbjohnson/litestream"
	_ "github.com/mattn/go-sqlite3" // registers the sqlite3 driver with VFS support
	"github.com/psanford/sqlite3vfs"
)

// Session is a SQLite connection over a fixed replica snapshot. It may serve
// multiple serialized reads, or one write transaction and its flush barrier.
type Session struct {
	dbVFS      *Database
	dbFileName string
	conn       *sql.Conn
	db         *sql.DB

	vfs     *wrapperVFS
	replica *sessionReplica

	mu      sync.Mutex
	writeOn bool
	closed  bool
}

var globalSessionSeq atomic.Uint64

// OpenReadSnapshot opens a read-only session over the selected replica view.
// The client must have a nonempty, restorable LTX chain.
func (d *Database) OpenReadSnapshot(ctx context.Context, dbName string, client ls.ReplicaClient) (*Session, error) {
	if err := requireSnapshotStart(ctx, client); err != nil {
		return nil, fmt.Errorf("litestream: open read snapshot: %w", err)
	}
	return d.openSnapshot(ctx, dbName, client, d.wrapper, d.VFSName, false)
}

// ReadDSN returns the SQLite DSN for the host's own SQLite connection to
// read this database through the shared litestream VFS (spec §9 read mode).
// The VFS is registered process-wide by the runtime, so any SQLite in the
// process opened with URI filenames (node:sqlite, the sqlite3 CLI, custom
// sqlite builds) can open it natively.
func (d *Database) ReadDSN(ctx context.Context, dbName string) string {
	return fmt.Sprintf("file:walrusd_%s.db?vfs=%s&mode=ro", sanitize(dbName), d.VFSName)
}

// Key identifies this session's database for the runtime's read-instance
// cache (spec §10).
func (s *Session) Key() string { return s.dbVFS.Key }

// HasLTX reports whether the replica holds any LTX files. A read-mode VFS
// open on a zero-LTX replica blocks forever in waitForRestorePlan, so
// callers must probe first and serve the empty-DB fast path instead.
//
// The probe reuses the database's own replica client behind the shared
// read VFS instead of constructing a fresh client per call: a fresh
// client pays for SDK config load, credential resolution, and a new
// HTTP connection on every read, which stalls under load.
//
// The probe checks level 0 (live tail) first, then the snapshot level:
// a healthy replica answers on the first LIST, and level-by-level listing
// keeps each LIST prefix-narrow instead of one broad recursive walk.
func (d *Database) HasLTX(ctx context.Context) (bool, error) {
	client := d.wrapper.client
	if err := client.Init(ctx); err != nil {
		return false, fmt.Errorf("litestream: init replica client: %w", err)
	}
	// Bound the probe: on an unreachable or pathologically slow replica the
	// LIST can stall past every caller deadline (the VFS open it guards is
	// uncancellable CGO), so cap it well inside the caller's budget and
	// report unavailability instead of hanging. Each level gets its own
	// timeout: a stalled first level must not consume the next level's
	// budget, and a fired deadline must not poison the next iterator (its
	// paginator shares the iterator context). The live tail answers a
	// healthy replica on the first LIST; the snapshot level is the second
	// candidate. Compaction (which writes deltas to levels 1..8) can leave
	// both empty while the database is non-empty, so the remaining levels
	// must be checked too. The iterator's context reaches the HTTP request,
	// so a stalled page is cancelled by this deadline rather than needing a
	// watchdog around Next.
	for _, level := range []int{0, ls.SnapshotLevel, 1, 2, 3, 4, 5, 6, 7, 8} {
		lctx, lcancel := context.WithTimeout(ctx, hasLTXProbeTimeout)
		itr, err := client.LTXFiles(lctx, level, 0, false)
		if err != nil {
			lcancel()
			return false, fmt.Errorf("litestream: list LTX files: %w", err)
		}
		has := itr.Next()
		iterErr := itr.Err()
		itr.Close()
		lcancel()
		if iterErr != nil {
			return false, fmt.Errorf("litestream: list LTX files: %w", iterErr)
		}
		if has {
			return true, nil
		}
	}
	return false, nil
}

// hasLTXProbeTimeout caps the empty-replica probe. Callers race the whole
// read against their own budget; this keeps the probe from consuming all
// of it on a stalled LIST.
const hasLTXProbeTimeout = 5 * time.Second

// OpenWriteSnapshot opens a writable session over the selected replica view
// while the caller holds the database lease. The client must stage uploads
// privately. Call DisableWrite after committing, or Close to discard the session.
func (d *Database) OpenWriteSnapshot(ctx context.Context, dbName string, client ls.ReplicaClient) (*Session, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	vfs, err := d.ensureWriteVFS()
	if err != nil {
		return nil, err
	}
	return d.openSnapshot(ctx, dbName, client, vfs, d.writeVFSName, true)
}

func (d *Database) openSnapshot(ctx context.Context, dbName string, client ls.ReplicaClient, vfs *wrapperVFS, vfsName string, write bool) (_ *Session, retErr error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	seq := globalSessionSeq.Add(1)
	name := fmt.Sprintf("walrusd_%s_%d.db", sanitize(dbName), seq)
	replica := &sessionReplica{ReplicaClient: client}
	inner := d.Bridge.newInnerVFS(replica, write)
	// The snapshot index never changes. Upstream still requires a positive
	// ticker interval, and treats a zero write interval as periodic sync.
	inner.PollInterval = time.Duration(math.MaxInt64)
	inner.WriteSyncInterval = -1

	params := "mode=ro&_query_only=1"
	if write {
		root, err := vfs.ensureBufferRoot()
		if err != nil {
			return nil, err
		}
		inner.WriteBufferPath = filepath.Join(root, fmt.Sprintf("write-buffer-%d", seq))
		params = "mode=rw"
	}

	vfs.registerSession(name, &vfsSession{inner: inner})
	s := &Session{dbVFS: d, dbFileName: name, vfs: vfs, replica: replica}
	defer func() {
		if retErr != nil {
			_ = s.Close()
		}
	}()

	db, err := sql.Open("sqlite3", fmt.Sprintf("file:%s?vfs=%s&%s", name, vfsName, params))
	if err != nil {
		return nil, fmt.Errorf("litestream: open snapshot: %w", err)
	}
	s.db = db
	db.SetMaxOpenConns(1)
	// The driver opens SQLite synchronously. Bind the request before xOpen
	// so restore planning and the initial object reads can be canceled.
	replica.setRequest(ctx, false)
	defer replica.clearRequest()
	s.conn, err = db.Conn(ctx)
	if ctxErr := ctx.Err(); ctxErr != nil {
		err = ctxErr
	}
	if err != nil {
		return nil, fmt.Errorf("litestream: conn: %w", err)
	}
	s.writeOn = write
	return s, nil
}

// TXID returns the position observed by this session's VFS file.
func (s *Session) TXID() (string, error) {
	file, err := s.vfs.File(s.dbFileName)
	if err != nil {
		return "", err
	}
	return file.Pos().TXID.String(), nil
}

// NextTXID returns the TXID this session's flush will write: the last
// synced TXID plus one. Valid only while the transaction is the session's
// only pending write (the runtime's contract: one write transaction per
// session, one flush at disable).
func (s *Session) NextTXID() (string, error) {
	file, err := s.vfs.File(s.dbFileName)
	if err != nil {
		return "", err
	}
	return (file.Pos().TXID + 1).String(), nil
}

// DisableWrite is the synchronous flush barrier on the same VFS file that
// ran the SQL transaction. Call only after committing: this stages dirty
// pages as a private LTX file and does not publish the replica snapshot.
func (s *Session) DisableWrite(ctx context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return errSessionClosed
	}
	if !s.writeOn {
		return errors.New("litestream: write mode not enabled on this session")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	file, err := s.vfs.File(s.dbFileName)
	if err != nil {
		return err
	}
	// The caller must have released its write lock before the barrier.
	// Otherwise upstream waits on its private context instead of ctx.
	if file.LockType() >= sqlite3vfs.LockReserved {
		return errors.New("litestream: flush barrier requires a completed transaction")
	}
	s.replica.setRequest(ctx, true)
	defer s.replica.clearRequest()
	if err := file.SetWriteEnabled(false); err != nil {
		return fmt.Errorf("litestream: flush barrier failed: %w", err)
	}
	s.writeOn = false
	return ctx.Err()
}

// Run executes fn on this session's dedicated connection and uses ctx for
// its replica I/O. fn must finish using the connection and any rows before
// returning, and must not re-enter the runtime.
func (s *Session) Run(ctx context.Context, fn func(*sql.Conn) error) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return errSessionClosed
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	s.replica.setRequest(ctx, false)
	defer s.replica.clearRequest()
	err := fn(s.conn)
	if ctxErr := ctx.Err(); ctxErr != nil {
		return ctxErr
	}
	return err
}

// Exec runs a statement on this session's dedicated connection.
func (s *Session) Exec(ctx context.Context, query string, args ...any) (sql.Result, error) {
	var result sql.Result
	err := s.Run(ctx, func(conn *sql.Conn) error {
		var err error
		result, err = conn.ExecContext(ctx, query, args...)
		return err
	})
	return result, err
}

// Close discards local state without uploading. If write mode is still
// enabled it also reports that no flush barrier succeeded.
func (s *Session) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil
	}
	s.closed = true
	// The upstream VFS attempts a final sync on dirty close. Reject it even
	// before it builds an LTX stream; only DisableWrite authorizes uploads.
	s.replica.close()

	var errs []error
	if s.writeOn {
		errs = append(errs, errors.New("litestream: session closed with write mode still enabled (flush barrier skipped)"))
	}
	if s.conn != nil {
		if err := s.conn.Close(); err != nil {
			errs = append(errs, err)
		}
		s.conn = nil
	}
	if s.db != nil {
		if err := s.db.Close(); err != nil {
			errs = append(errs, err)
		}
		s.db = nil
	}
	s.vfs.forgetFile(s.dbFileName)
	s.vfs.unregisterSession(s.dbFileName)
	if err := s.vfs.discardBuffers(); err != nil {
		errs = append(errs, err)
	}
	return errors.Join(errs...)
}
