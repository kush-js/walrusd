package runtime

import (
	"context"
	"database/sql"
	"errors"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/superfly/ltx"

	"walrusd/litestream"
	"walrusd/observability"
	"walrusd/replica"
	"walrusd/walrusderr"
)

const readRefreshInterval = 500 * time.Millisecond

var errReadSessionClosed = errors.New("runtime: cached read session closed")

type cachedReadSession struct {
	session   *litestream.Session
	metricsID string
	head      string
	txid      ltx.TXID
	epoch     uint64
	checkedAt atomic.Int64

	gate   chan struct{}
	closed bool // protected by gate
}

func (s *cachedReadSession) Key() string { return s.session.Key() }

func (s *cachedReadSession) Close() error {
	s.gate <- struct{}{}
	defer func() { <-s.gate }()
	return s.closeLocked()
}

func (s *cachedReadSession) closeLocked() error {
	if s.closed {
		return nil
	}
	s.closed = true
	return s.session.Close()
}

func (s *cachedReadSession) run(ctx context.Context, fn func(context.Context, *sql.Conn) error) error {
	select {
	case s.gate <- struct{}{}:
		defer func() { <-s.gate }()
	case <-ctx.Done():
		return ctx.Err()
	}
	if s.closed {
		return errReadSessionClosed
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	err := s.session.Run(ctx, func(conn *sql.Conn) error { return fn(ctx, conn) })
	if err != nil {
		_ = s.closeLocked()
	}
	return err
}

func (r *Runtime) WithRead(ctx context.Context, d DatabaseDescriptor, fn func(*sql.Conn) error) error {
	if fn == nil {
		return walrusderr.New(walrusderr.ClassInvalidArgument, "read callback is required")
	}
	return r.WithReadAt(ctx, d, "", func(_ context.Context, conn *sql.Conn) error { return fn(conn) })
}

// WithReadAt runs fn against a committed snapshot at or beyond minTXID, a
// hexadecimal TXID returned by WithWrite. An empty minTXID accepts the
// current cached generation subject to bounded freshness checks.
func (r *Runtime) WithReadAt(ctx context.Context, d DatabaseDescriptor, minTXID string, fn func(context.Context, *sql.Conn) error) (err error) {
	if fn == nil {
		return walrusderr.New(walrusderr.ClassInvalidArgument, "read callback is required")
	}
	var minimum uint64
	if minTXID != "" {
		minimum, err = strconv.ParseUint(minTXID, 16, 64)
		if err != nil {
			return walrusderr.New(walrusderr.ClassInvalidArgument, "minimum TXID must be hexadecimal")
		}
	}
	db, err := d.Identity()
	if err != nil {
		return walrusderr.Wrap(walrusderr.ClassInvalidArgument, "database id", err)
	}
	metricsID := db.String()
	defer func() {
		if err != nil {
			r.metrics.Record(metricsID, func(m *observability.Metrics) { m.ReadFailures++ })
			err = walrusderr.WithDatabase(err, metricsID)
		}
	}()
	if r.cfg.RequestTimeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, r.cfg.RequestTimeout)
		defer cancel()
	}
	entry, err := r.database(d, db)
	if err != nil {
		return err
	}
	defer r.releaseDatabase(entry)
	vfs := entry.vfs
	epoch := entry.readEpoch.Load()
	checkedAt := time.Now().UnixNano()
	if inst, ok := r.reads.Get(vfs.Key); ok {
		cached := inst.(*cachedReadSession)
		if cached.epoch == epoch && uint64(cached.txid) >= minimum {
			age := time.Duration(checkedAt - cached.checkedAt.Load())
			fresh := age >= 0 && age < readRefreshInterval
			if !fresh && cached.head != "" {
				head, err := replica.Latest(ctx, vfs.Objects)
				if err != nil {
					return walrusderr.Wrap(walrusderr.ClassRemoteUnavailable, "check committed manifest", err)
				}
				fresh = head.Key == cached.head
				if fresh {
					cached.checkedAt.Store(checkedAt)
				}
			}
			if fresh {
				r.metrics.Record(metricsID, func(m *observability.Metrics) { m.ReadCacheHits++ })
				if err := cached.run(ctx, fn); !errors.Is(err, errReadSessionClosed) {
					if err != nil && ctx.Err() == nil {
						r.reads.Evict(vfs.Key)
					}
					return readError(err)
				}
			}
		}
	}

	for {
		checkedAt = time.Now().UnixNano()
		head, manifest, err := replica.LoadLatest(ctx, vfs.Objects)
		if err == nil && manifest == nil {
			manifest, err = vfs.LegacyManifest(ctx, false)
		}
		if err != nil {
			return walrusderr.Wrap(walrusderr.ClassRemoteUnavailable, "read committed manifest", err)
		}
		txid := manifest.MaxTXID()
		if uint64(txid) < minimum {
			timer := time.NewTimer(100 * time.Millisecond)
			select {
			case <-ctx.Done():
				timer.Stop()
				return walrusderr.Wrap(walrusderr.ClassBusy, "minimum TXID not yet committed", ctx.Err())
			case <-timer.C:
				continue
			}
		}
		if len(manifest.Files) == 0 {
			return withEmptyRead(ctx, fn)
		}
		session, err := vfs.OpenReadSnapshot(ctx, db.ID, vfs.View(manifest, ""))
		if err != nil {
			return wrapSessionOpenError("open read session", err)
		}
		r.metrics.Record(metricsID, func(m *observability.Metrics) { m.ReadOpens++ })
		cached := &cachedReadSession{session: session, metricsID: metricsID, head: head.Key, txid: txid, epoch: epoch, gate: make(chan struct{}, 1)}
		cached.checkedAt.Store(checkedAt)
		if err := cached.run(ctx, fn); err != nil {
			_ = cached.Close()
			return readError(err)
		}
		if epoch == entry.readEpoch.Load() {
			r.reads.Put(cached)
		} else {
			_ = cached.Close()
		}
		return nil
	}
}

func readError(err error) error {
	if err == nil || walrusderr.ClassOf(err) != "" {
		return err
	}
	return walrusderr.Wrap(classifySQLError(err), "read failed", err)
}

func withEmptyRead(ctx context.Context, fn func(context.Context, *sql.Conn) error) error {
	mem, err := sql.Open("sqlite3", ":memory:")
	if err != nil {
		return wrapSessionOpenError("open empty read session", err)
	}
	defer mem.Close()
	conn, err := mem.Conn(ctx)
	if err != nil {
		return wrapSessionOpenError("open empty read session", err)
	}
	defer conn.Close()
	if _, err := conn.ExecContext(ctx, `PRAGMA query_only=ON`); err != nil {
		return wrapSessionOpenError("open empty read session", err)
	}
	return readError(fn(ctx, conn))
}
