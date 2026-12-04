package runtime

import (
	"container/list"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/mattn/go-sqlite3"

	"walrusd/cache"
	"walrusd/identity"
	"walrusd/lease"
	"walrusd/litestream"
	"walrusd/observability"
	"walrusd/replica"
	"walrusd/walrusderr"
)

// Config is the runtime configuration (spec §16).
type Config struct {
	Lease               lease.Config
	Litestream          litestream.Config
	RequestTimeout      time.Duration // 20s
	RetryPolicy         RetryPolicy   // outer WithWrite retry policy
	ReadInstanceIdleTTL time.Duration
	MaxReadInstances    int
	MaxTempWriteBuffer  int64
	Compaction          CompactionConfig
	// MaxReadResultBytes caps the JSON size of one read's rows. A runaway
	// query must fail cleanly instead of OOM-ing the process. <= 0
	// disables the cap.
	MaxReadResultBytes int64
	// RequireFlushBeforeRelease must stay true (spec §16 durability); the
	// runtime rejects configuration that disables it.
	RequireFlushBeforeRelease bool
}

// CompactionConfig keeps active restore plans small. Segments are only
// collected after a newer fenced manifest has retired them.
type CompactionConfig struct {
	Enabled bool
	// Interval is retained for configuration compatibility. Compaction is
	// now triggered by durable manifest level counts after every write, not
	// by a resident-entry write counter (which reset whenever the database's
	// VFS was evicted).
	Interval  int
	Threshold int           // files per level that trigger a merge
	Retention time.Duration // age before merged sources are deleted
	Timeout   time.Duration // bound on one compaction pass
	// Workers is the number of background compaction passes this process may
	// run concurrently. Each pass works on a different database (the
	// per-database compaction lease serializes same-database passes).
	Workers int
}

// DefaultConfig returns the starting configuration from spec §16.
func DefaultConfig() Config {
	return Config{
		Lease:               lease.DefaultConfig(),
		Litestream:          litestream.DefaultConfig(),
		RequestTimeout:      20 * time.Second,
		RetryPolicy:         DefaultRetryPolicy(),
		ReadInstanceIdleTTL: 60 * time.Second,
		MaxReadInstances:    200,
		MaxTempWriteBuffer:  268435456,
		MaxReadResultBytes:  67108864,
		Compaction: CompactionConfig{
			Enabled:   true,
			Interval:  8,
			Threshold: 8,
			Retention: 10 * time.Minute,
			Timeout:   30 * time.Second,
			Workers:   4,
		},
		RequireFlushBeforeRelease: true,
	}
}

// Runtime is the walrusd runtime surface (spec §11).
type Runtime struct {
	cfg              Config
	bridge           *litestream.Bridge
	leases           *lease.Manager
	compactionLeases *lease.Manager
	reads            *cache.Cache
	metrics          *observability.Registry
	localLeases      bool

	compactCh      chan compactionJob
	compactCancel  context.CancelFunc
	compactWG      sync.WaitGroup
	compactPasses  atomic.Int64
	compactPending sync.Map // database key -> one queued/running pass

	mu      sync.Mutex
	dbs     map[string]*list.Element // database key -> registered VFS
	dbOrder *list.List               // front = most recently used
	dbLimit int
	closed  bool
}

// compactionJob carries only the trusted descriptor and identity. No page or
// row data is queued; the worker reads the durable manifest from storage.
type compactionJob struct {
	descriptor DatabaseDescriptor
	id         identity.DatabaseID
	key        string // registered database key, for pending dedup
}

type databaseEntry struct {
	key       string
	vfs       *litestream.Database
	refs      int
	evicted   bool
	readEpoch atomic.Uint64
}

// New validates configuration (spec §16: reject settings that release a
// lease without a confirmed flush) and builds the runtime. Leases live in
// store (Redis/Valkey for shared deployments, memory for dev/tests);
// object storage needs no conditional-write support.
func New(store lease.Store, owner string, cfg Config) (*Runtime, error) {
	if !cfg.RequireFlushBeforeRelease {
		return nil, walrusderr.New(walrusderr.ClassConfigurationInvalid,
			"require_flush_before_release must be true")
	}
	if cfg.Lease.Duration <= cfg.ClockSkew()+cfg.RequestTimeout {
		return nil, walrusderr.New(walrusderr.ClassConfigurationInvalid,
			"lease duration must exceed request timeout + flush time + skew allowance")
	}
	lsCfg := cfg.Litestream
	lsCfg.MaxTempWriteBuffer = cfg.MaxTempWriteBuffer
	dbLimit := cfg.MaxReadInstances
	if dbLimit <= 0 {
		dbLimit = 64
	}
	compactionCfg := cfg.Lease
	if min := cfg.Compaction.Timeout + cfg.Lease.ClockSkewAllowance + 2*time.Second; compactionCfg.Duration < min {
		compactionCfg.Duration = min
	}
	_, localLeases := store.(*lease.MemoryStore)
	rt := &Runtime{
		cfg:              cfg,
		bridge:           litestream.NewBridge(lsCfg),
		leases:           lease.NewManager(store, owner, cfg.Lease, nil),
		compactionLeases: lease.NewManager(store, owner, compactionCfg, nil),
		reads:            cache.New(cfg.MaxReadInstances, cfg.ReadInstanceIdleTTL),
		metrics:          observability.NewRegistry(),
		localLeases:      localLeases,
		dbs:              make(map[string]*list.Element),
		dbOrder:          list.New(),
		dbLimit:          dbLimit,
	}
	rt.reads.SetObserver(rt.readInstanceAdded, rt.readInstanceRemoved)
	if cfg.Compaction.Enabled {
		ctx, cancel := context.WithCancel(context.Background())
		rt.compactCancel = cancel
		rt.compactCh = make(chan compactionJob, 256)
		workers := cfg.Compaction.Workers
		if workers <= 0 {
			workers = 4
		}
		for i := 0; i < workers; i++ {
			rt.compactWG.Add(1)
			go rt.compactionLoop(ctx)
		}
	}
	return rt, nil
}

func (c Config) ClockSkew() time.Duration { return c.Lease.ClockSkewAllowance }

// MetricsSnapshot returns a copy of the current per-database metrics keyed
// by the privacy-safe database hash (spec §14).
func (r *Runtime) MetricsSnapshot() map[uint64]observability.Metrics {
	return r.metrics.Snapshot()
}

// MetricsTotal returns the process-wide sum of all current metrics.
func (r *Runtime) MetricsTotal() observability.Metrics {
	return r.metrics.Total()
}

func (r *Runtime) readInstanceAdded(inst cache.ReadInstance) {
	session, ok := inst.(*cachedReadSession)
	if !ok {
		return
	}
	r.metrics.Record(session.metricsID, func(m *observability.Metrics) {
		m.ActiveReadInstances++
	})
}

func (r *Runtime) readInstanceRemoved(inst cache.ReadInstance) {
	session, ok := inst.(*cachedReadSession)
	if !ok {
		return
	}
	r.metrics.Record(session.metricsID, func(m *observability.Metrics) {
		if m.ActiveReadInstances > 0 {
			m.ActiveReadInstances--
		}
		m.ReadCacheEvictions++
	})
}

// database registers (once per process) the VFS for a descriptor.
func (r *Runtime) database(d DatabaseDescriptor, db identity.DatabaseID) (*databaseEntry, error) {
	keyID, secret, err := d.Credentials.AccessKey()
	if err != nil {
		return nil, walrusderr.Wrap(walrusderr.ClassConfigurationInvalid, "resolve credentials", err)
	}
	profile := d.Storage
	profile.AccessKeyID = keyID
	profile.SecretAccessKey = secret

	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return nil, walrusderr.New(walrusderr.ClassRemoteUnavailable, "runtime is closed")
	}
	// Key by identity AND storage profile: same database_id against a
	// different bucket/prefix/endpoint/file-root is a different replica.
	// Credentials are excluded so rotation reuses the VFS; a profile
	// change registers a new VFS instead of writing through a stale
	// replica client.
	key := db.String() + "|" + profile.Provider + "|" + profile.Endpoint + "|" + profile.Region + "|" + profile.Bucket + "|" + profile.RootPrefix + "|" + profile.FileRoot
	if el, ok := r.dbs[key]; ok {
		r.dbOrder.MoveToFront(el)
		entry := el.Value.(*databaseEntry)
		entry.refs++
		r.mu.Unlock()
		return entry, nil
	}
	vfs, err := r.bridge.RegisterDatabase(key, db.ReplicaPrefix(profile.RootPrefix), profile)
	if err != nil {
		r.mu.Unlock()
		return nil, walrusderr.Wrap(walrusderr.ClassConfigurationInvalid, "register vfs", err)
	}
	entry := &databaseEntry{key: key, vfs: vfs, refs: 1}
	el := r.dbOrder.PushFront(entry)
	r.dbs[key] = el
	var evicted []*databaseEntry
	for len(r.dbs) > r.dbLimit {
		oldest := r.dbOrder.Back()
		if oldest == nil {
			break
		}
		entry := oldest.Value.(*databaseEntry)
		delete(r.dbs, entry.key)
		r.dbOrder.Remove(oldest)
		entry.evicted = true
		if entry.refs == 0 {
			evicted = append(evicted, entry)
		}
	}
	r.mu.Unlock()
	for _, entry := range evicted {
		_ = r.teardownDatabase(entry)
	}
	return entry, nil
}

// releaseDatabase drops a caller's reference and tears the entry down if it
// was evicted while the caller was using it.
func (r *Runtime) releaseDatabase(entry *databaseEntry) {
	r.mu.Lock()
	if entry.refs <= 0 {
		r.mu.Unlock()
		panic("runtime: database entry released without a reference")
	}
	entry.refs--
	shouldClose := entry.evicted && entry.refs == 0
	r.mu.Unlock()
	if shouldClose {
		_ = r.teardownDatabase(entry)
	}
}

// teardownDatabase drains the cached read session before unregistering the
// VFS names. The session close waits for an in-flight run to finish, which
// guarantees no connection still owns either VFS.
func (r *Runtime) teardownDatabase(entry *databaseEntry) error {
	if r.reads != nil {
		r.reads.Evict(entry.key)
	}
	return entry.vfs.Close()
}

// Close releases cached read sessions and database-owned temporary files.
func (r *Runtime) Close() error {
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return nil
	}
	r.closed = true
	if r.compactCancel != nil {
		r.compactCancel()
	}
	var dbs []*databaseEntry
	for el := r.dbOrder.Front(); el != nil; el = el.Next() {
		entry := el.Value.(*databaseEntry)
		entry.evicted = true
		if entry.refs == 0 {
			dbs = append(dbs, entry)
		}
	}
	r.dbs = make(map[string]*list.Element)
	r.dbOrder.Init()
	r.mu.Unlock()

	var errs []error
	if r.reads != nil {
		if err := r.reads.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	for _, entry := range dbs {
		if err := r.teardownDatabase(entry); err != nil {
			errs = append(errs, err)
		}
	}
	r.compactWG.Wait()
	return errors.Join(errs...)
}

// ReadDSN registers (once per process) the read VFS for the descriptor's
// database and returns a SQLite DSN the HOST's own SQLite (e.g. node:sqlite,
// which enables SQLite's URI filenames) can open natively in litestream read
// mode: reads stream LTX pages straight from object storage through the shared
// VFS. The DSN is read-only; writes must go through WithWrite (spec §8).
func (r *Runtime) ReadDSN(ctx context.Context, d DatabaseDescriptor) (_ string, retErr error) {
	db, err := d.Identity()
	if err != nil {
		return "", walrusderr.Wrap(walrusderr.ClassInvalidArgument, "database id", err)
	}
	defer func() { retErr = walrusderr.WithDatabase(retErr, db.String()) }()
	entry, err := r.database(d, db)
	if err != nil {
		return "", err
	}
	defer r.releaseDatabase(entry)
	return entry.vfs.ReadDSN(ctx, db.ID), nil
}

// WriteResult carries the remote TXID observed after a successful write for
// read-after-write consistency (spec §9).
type WriteResult struct {
	TXID string
	// Deduplicated is true when a prior attempt with the same idempotency
	// key already committed; the recorded result was returned instead.
	Deduplicated bool
}

// WithWrite executes one serialized mutation with the exact sequence from
// spec §8:
//
//	acquire lease -> run and commit SQLite transaction -> stage LTX and
//	manifest -> select the manifest by lease CAS -> publish its durable
//	marker -> release lease -> acknowledge.
//
// Retryable failures repeat the whole operation with the same idempotency
// key. On any failure from acquisition through flush it never reports
// success, never releases with a stale token, and discards the write session.
func (r *Runtime) WithWrite(ctx context.Context, d DatabaseDescriptor, idempotencyKey string, fn func(*sql.Conn) error) (WriteResult, error) {
	if fn == nil {
		return WriteResult{}, walrusderr.New(walrusderr.ClassInvalidArgument, "write callback is required")
	}
	return r.WithWriteContext(ctx, d, idempotencyKey, func(_ context.Context, conn *sql.Conn) error {
		return fn(conn)
	})
}

// WithWriteContext passes the effective attempt deadline to the SQL callback.
func (r *Runtime) WithWriteContext(ctx context.Context, d DatabaseDescriptor, idempotencyKey string, fn func(context.Context, *sql.Conn) error) (_ WriteResult, retErr error) {
	var zero WriteResult
	if idempotencyKey == "" {
		return zero, walrusderr.New(walrusderr.ClassInvalidArgument, "idempotency key is required for mutations")
	}
	if fn == nil {
		return zero, walrusderr.New(walrusderr.ClassInvalidArgument, "write callback is required")
	}
	db, err := d.Identity()
	if err != nil {
		return zero, walrusderr.Wrap(walrusderr.ClassInvalidArgument, "database id", err)
	}
	dbKey := db.String()
	defer func() { retErr = walrusderr.WithDatabase(retErr, dbKey) }()
	policy := r.cfg.RetryPolicy.withDefaults()
	start := time.Now()

	// The retry budget bounds the whole operation; RequestTimeout bounds each
	// individual attempt so a blocked acquire/transaction/flush cannot pin a
	// caller for the entire retry window.
	budgetCtx := ctx
	var budgetDeadline time.Time
	if policy.MaxTotal > 0 {
		budgetDeadline = start.Add(policy.MaxTotal)
		if deadline, ok := budgetCtx.Deadline(); !ok || budgetDeadline.Before(deadline) {
			var cancelBudget context.CancelFunc
			budgetCtx, cancelBudget = context.WithDeadline(budgetCtx, budgetDeadline)
			defer cancelBudget()
		}
	}

	for retry := 0; ; retry++ {
		attemptCtx := budgetCtx
		var cancelAttempt context.CancelFunc
		if r.cfg.RequestTimeout > 0 {
			attemptCtx, cancelAttempt = context.WithTimeout(budgetCtx, r.cfg.RequestTimeout)
		}
		res, err := r.withWriteAttempt(attemptCtx, db, d, idempotencyKey, fn)
		if cancelAttempt != nil {
			cancelAttempt()
		}
		if err == nil {
			return res, nil
		}
		if ctx.Err() != nil {
			return zero, ctx.Err()
		}
		if budgetCtx.Err() != nil {
			if isRetryableWrite(err) {
				return zero, err
			}
			if errors.Is(err, context.DeadlineExceeded) {
				return zero, walrusderr.Busy("write retry budget exhausted", 0)
			}
		}
		if policy.MaxTotal <= 0 || !isRetryableWrite(err) {
			return zero, err
		}

		delay := policy.delay(retry+1, err)
		if delay <= 0 {
			return zero, err
		}
		if !budgetDeadline.IsZero() {
			remaining := time.Until(budgetDeadline)
			if remaining <= 0 {
				return zero, err
			}
			if delay > remaining {
				delay = remaining
			}
		}

		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return zero, ctx.Err()
		case <-budgetCtx.Done():
			timer.Stop()
			return zero, err
		case <-timer.C:
		}
		if !budgetDeadline.IsZero() && !time.Now().Before(budgetDeadline) {
			return zero, err
		}
		r.metrics.Record(dbKey, func(m *observability.Metrics) { m.WriteRetries++ })
	}
}

func (r *Runtime) withWriteAttempt(ctx context.Context, db identity.DatabaseID, d DatabaseDescriptor, idempotencyKey string, fn func(context.Context, *sql.Conn) error) (WriteResult, error) {
	var zero WriteResult
	if d.Storage.Provider == "s3" && r.localLeases {
		return zero, walrusderr.New(walrusderr.ClassConfigurationInvalid, "S3 writes require a shared lease store")
	}
	entry, err := r.database(d, db)
	if err != nil {
		return zero, err
	}
	defer r.releaseDatabase(entry)
	vfs := entry.vfs
	dbKey := db.String()
	held, err := r.leases.Acquire(ctx, db, d.Storage.RootPrefix)
	if err != nil {
		r.metrics.Record(dbKey, func(m *observability.Metrics) {
			if walrusderr.ClassOf(err) == walrusderr.ClassBusy {
				m.LeaseBusyRetries++
			} else if walrusderr.ClassOf(err) == walrusderr.ClassLeaseConflict {
				m.LeaseCASConflicts++
			}
		})
		return zero, err
	}
	r.metrics.Record(dbKey, func(m *observability.Metrics) {
		m.LeaseAcquireAttempts++
		m.LeaseAcquireSucceeded++
	})

	var session *litestream.Session
	var view *replica.View
	var head replica.Head
	attemptedPublication := false
	finish := func() error {
		_ = session.Close()
		session = nil
		err := r.leases.Release(ctx, held)
		held = nil
		if err != nil {
			if walrusderr.ClassOf(err) == walrusderr.ClassLeaseConflict {
				r.metrics.Record(dbKey, func(m *observability.Metrics) { m.LeaseReleaseConflicts++ })
			}
			return err
		}
		r.metrics.Record(dbKey, func(m *observability.Metrics) { m.LeaseReleased++ })
		return nil
	}
	defer func() {
		if session != nil {
			_ = session.Close()
		}
		if !attemptedPublication && view != nil {
			discardPublication(vfs, head, view.Staged())
		}
		if held != nil {
			if attemptedPublication {
				r.leases.Abandon(held)
			} else {
				releaseLease(r.leases, held)
			}
		}
	}()

	base, manifest, err := publicationBase(ctx, vfs, held)
	if err != nil {
		return zero, walrusderr.Wrap(walrusderr.ClassRemoteUnavailable, "resolve committed manifest", err)
	}
	attemptID := held.LeaseID()
	view = vfs.View(manifest, attemptID)
	session, err = vfs.OpenWriteSnapshot(ctx, db.ID, view)
	if err != nil {
		return zero, wrapSessionOpenError("open write session", err)
	}
	if _, err := session.Exec(ctx, `BEGIN IMMEDIATE`); err != nil {
		return zero, walrusderr.Wrap(classifySQLError(err), "begin write transaction", err)
	}
	inTransaction := true
	defer func() {
		if inTransaction && session != nil {
			ctx, cancel := context.WithTimeout(context.Background(), leaseCleanupTimeout)
			defer cancel()
			_, _ = session.Exec(ctx, `ROLLBACK`)
		}
	}()

	var existingTXID string
	if err := session.Run(ctx, func(conn *sql.Conn) error {
		var err error
		existingTXID, err = lookupIdempotent(ctx, conn, idempotencyKey)
		return err
	}); err != nil {
		return zero, err
	}
	if existingTXID != "" {
		if _, err := session.Exec(ctx, `ROLLBACK`); err != nil {
			return zero, walrusderr.Wrap(classifySQLError(err), "rollback deduplicated transaction", err)
		}
		inTransaction = false
		r.metrics.Record(dbKey, func(m *observability.Metrics) { m.IdempotencyDedupeHits++ })
		if err := finish(); err != nil {
			return zero, err
		}
		return WriteResult{TXID: existingTXID, Deduplicated: true}, nil
	}

	if err := session.Run(ctx, func(conn *sql.Conn) error { return runMutation(ctx, conn, fn) }); err != nil {
		r.metrics.Record(dbKey, func(m *observability.Metrics) { m.WriteTransactionFailures++ })
		return zero, walrusderr.Wrap(classifySQLError(err), "transaction failed", err)
	}
	r.metrics.Record(dbKey, func(m *observability.Metrics) { m.WriteTransactions++ })
	if err := ctx.Err(); err != nil {
		return zero, walrusderr.Wrap(walrusderr.ClassBusy, "write attempt exceeded its deadline; transaction rolled back", err)
	}
	nextTXID, err := session.NextTXID()
	if err != nil {
		return zero, walrusderr.Wrap(classifySQLError(err), "compute next TXID", err)
	}
	if err := session.Run(ctx, func(conn *sql.Conn) error {
		return recordIdempotent(ctx, conn, idempotencyKey, nextTXID)
	}); err != nil {
		return zero, err
	}
	if r.leaseStale(held) {
		return zero, walrusderr.New(walrusderr.ClassLeaseConflict, "lease expired before flush")
	}
	if _, err := session.Exec(ctx, `COMMIT`); err != nil {
		return zero, walrusderr.Wrap(walrusderr.ClassFlushFailed, "commit not confirmed", err)
	}
	inTransaction = false

	flushStart := time.Now()
	if err := session.DisableWrite(ctx); err != nil {
		r.metrics.Record(dbKey, func(m *observability.Metrics) { m.FlushFailures++ })
		return zero, walrusderr.Wrap(walrusderr.ClassFlushFailed, "stage LTX flush", err)
	}
	txid, err := session.TXID()
	if err != nil {
		return zero, walrusderr.Wrap(walrusderr.ClassFlushFailed, "read TXID after flush", err)
	}
	if txid != nextTXID {
		return zero, walrusderr.New(walrusderr.ClassFlushFailed, fmt.Sprintf("flushed TXID %s does not match recorded TXID %s", txid, nextTXID))
	}
	head, err = replica.NextHead(base, attemptID)
	if err != nil {
		return zero, walrusderr.Wrap(walrusderr.ClassFlushFailed, "allocate manifest generation", err)
	}
	manifest.Files = append(manifest.Files, view.Staged()...)
	attemptedPublication, err = r.publish(ctx, vfs, held, head, manifest)
	if err != nil {
		r.metrics.Record(dbKey, func(m *observability.Metrics) {
			m.FlushFailures++
			if attemptedPublication {
				m.IdempotencyAmbiguousOutcomes++
			}
		})
		return zero, err
	}
	r.metrics.Record(dbKey, func(m *observability.Metrics) {
		m.FlushSuccesses++
		m.FlushDurationMicros += uint64(time.Since(flushStart).Microseconds())
	})
	// A generation bump invalidates local sessions without waiting for a
	// reader to finish while the distributed lease is still held.
	entry.readEpoch.Add(1)
	if err := finish(); err != nil {
		return zero, err
	}
	r.enqueueCompaction(d, db, entry.key, manifest)
	return WriteResult{TXID: txid}, nil
}

func runMutation(ctx context.Context, conn *sql.Conn, fn func(context.Context, *sql.Conn) error) error {
	if err := conn.Raw(func(driverConn any) error {
		driverConn.(*sqlite3.SQLiteConn).RegisterAuthorizer(func(op int, name, value, _ string) int {
			switch op {
			case sqlite3.SQLITE_TRANSACTION, sqlite3.SQLITE_SAVEPOINT, sqlite3.SQLITE_ATTACH, sqlite3.SQLITE_DETACH:
				return sqlite3.SQLITE_DENY
			case sqlite3.SQLITE_PRAGMA:
				name = strings.ToLower(name)
				if value != "" && (name == "locking_mode" || strings.HasPrefix(name, "litestream_")) {
					return sqlite3.SQLITE_DENY
				}
			}
			return sqlite3.SQLITE_OK
		})
		return nil
	}); err != nil {
		return err
	}
	defer conn.Raw(func(driverConn any) error {
		driverConn.(*sqlite3.SQLiteConn).RegisterAuthorizer(nil)
		return nil
	})
	if err := fn(ctx, conn); err != nil {
		return err
	}
	return conn.Raw(func(driverConn any) error {
		if driverConn.(*sqlite3.SQLiteConn).AutoCommit() {
			return walrusderr.New(walrusderr.ClassInvalidArgument, "write callback ended the runtime transaction")
		}
		return nil
	})
}

// The next write re-checks a full queue. Only one job per replica is pending
// at once, even if its manifest is still above the threshold.
func (r *Runtime) enqueueCompaction(d DatabaseDescriptor, db identity.DatabaseID, dbKey string, manifest *replica.Manifest) {
	if r.compactCh == nil || !r.cfg.Compaction.Enabled {
		return
	}
	if !litestream.ManifestNeedsCompaction(manifest.Files, r.cfg.Compaction.Threshold) {
		cutoff := r.retirementCutoff()
		due := false
		for _, f := range manifest.Retired {
			if !f.At.IsZero() && !f.At.After(cutoff) {
				due = true
				break
			}
		}
		if !due {
			return
		}
	}
	if _, loaded := r.compactPending.LoadOrStore(dbKey, struct{}{}); loaded {
		return
	}
	select {
	case r.compactCh <- compactionJob{descriptor: d, id: db, key: dbKey}:
	default:
		r.compactPending.Delete(dbKey)
	}
}

func (r *Runtime) compactionLoop(ctx context.Context) {
	defer r.compactWG.Done()
	for {
		select {
		case <-ctx.Done():
			return
		case job, ok := <-r.compactCh:
			if !ok {
				return
			}
			r.runCompaction(ctx, job)
		}
	}
}

// runCompaction stages merges outside the write lease. Publication and
// retired-file selection use the same fence as normal writes.
func (r *Runtime) runCompaction(parent context.Context, job compactionJob) {
	defer r.compactPending.Delete(job.key)
	timeout := r.cfg.Compaction.Timeout
	if timeout <= 0 {
		timeout = 30 * time.Second
	}
	ctx, cancel := context.WithTimeout(parent, timeout)
	defer cancel()

	entry, err := r.database(job.descriptor, job.id)
	if err != nil {
		return
	}
	defer r.releaseDatabase(entry)
	vfs := entry.vfs
	key := job.id.LeaseKey(job.descriptor.Storage.RootPrefix) + ":compact"
	compactHeld, err := r.compactionLeases.AcquireKey(ctx, job.id, key)
	if err != nil {
		return
	}
	defer releaseLease(r.compactionLeases, compactHeld)

	_, manifest, err := replica.LoadLatest(ctx, vfs.Objects)
	if err != nil || manifest == nil {
		return
	}
	view := vfs.View(manifest, compactHeld.LeaseID())
	var next replica.Head
	attemptedPublication := false
	defer func() {
		if !attemptedPublication {
			discardPublication(vfs, next, view.Staged())
		}
	}()
	dbKey := job.id.String()
	added, removed, intermediate, err := litestream.CompactSnapshot(ctx, view, manifest.Files, r.cfg.Compaction.Threshold)
	if err != nil {
		r.metrics.Record(dbKey, func(m *observability.Metrics) { m.CompactionFailures++ })
		return
	}
	discardPublication(vfs, replica.Head{}, intermediate)
	if len(added) == 0 && len(manifest.Retired) == 0 {
		return
	}

	writeHeld, err := r.leases.Acquire(ctx, job.id, job.descriptor.Storage.RootPrefix)
	if err != nil {
		return
	}
	published := false
	defer func() {
		if attemptedPublication && !published {
			r.leases.Abandon(writeHeld)
		} else {
			releaseLease(r.leases, writeHeld)
		}
	}()

	head, base, err := publicationBase(ctx, vfs, writeHeld)
	if err != nil {
		r.metrics.Record(dbKey, func(m *observability.Metrics) { m.CompactionFailures++ })
		return
	}
	// Readers may have opened this snapshot immediately before supersession.
	// Do not collect its files while such a request can still be running.
	cutoff := r.retirementCutoff()
	before := len(base.Retired)
	if err := vfs.CollectRetired(ctx, base, cutoff); err != nil {
		r.metrics.Record(dbKey, func(m *observability.Metrics) { m.CompactionFailures++ })
	}
	if !litestream.ApplyCompaction(base, added, removed) || (len(added) == 0 && len(base.Retired) == before) {
		// Run head cleanup even when no further collection is needed.
		if r.compactPasses.Add(1)%16 == 0 {
			_ = replica.PruneHeads(ctx, vfs.Objects, head, cutoff)
		}
		return
	}
	next, err = replica.NextHead(head, writeHeld.LeaseID())
	if err != nil {
		return
	}
	attemptedPublication, err = r.publish(ctx, vfs, writeHeld, next, base)
	if err != nil {
		r.metrics.Record(dbKey, func(m *observability.Metrics) { m.CompactionFailures++ })
		return
	}
	published = true
	entry.readEpoch.Add(1)
	if len(added) > 0 {
		r.metrics.Record(dbKey, func(m *observability.Metrics) {
			m.Compactions++
			m.CompactedLevels += uint64(len(added))
		})
	}
	if r.compactPasses.Add(1)%16 == 0 {
		_ = replica.PruneHeads(ctx, vfs.Objects, next, cutoff)
	}
}

func (r *Runtime) retirementCutoff() time.Time {
	retention := max(r.cfg.Compaction.Retention, r.cfg.RequestTimeout+readRefreshInterval+r.cfg.ClockSkew())
	return time.Now().Add(-retention)
}

// leaseStale reports whether the held lease already ran past its expiry
// (minus clock-skew allowance), or renewal observed it lost. Flushing or
// releasing now would risk forking the LTX chain under a successor owner.
func (r *Runtime) leaseStale(held *lease.Held) bool {
	if held == nil || held.Lost() {
		return true
	}
	return !time.Now().Before(held.ExpiresAt().Add(-r.cfg.Lease.ClockSkewAllowance))
}
