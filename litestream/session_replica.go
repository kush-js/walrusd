package litestream

import (
	"context"
	"errors"
	"io"
	"sync"

	ls "github.com/benbjohnson/litestream"
	"github.com/superfly/ltx"
)

var (
	errSessionClosed         = errors.New("litestream: session is closed")
	errFlushNotAuthorized    = errors.New("litestream: LTX upload outside the flush barrier")
	errSnapshotRangeCanceled = errors.New("litestream: snapshot range request canceled")
)

// sessionReplica gives Litestream's VFS the active SQLite request context. The
// VFS supplies its own lifetime context, which starts at Background.
type sessionReplica struct {
	ls.ReplicaClient

	mu         sync.Mutex
	ctx        context.Context
	cancel     context.CancelFunc
	stopSource func() bool
	flush      bool
	closed     bool
}

// Requests on one session are serialized by the open path or Session.mu.
func (r *sessionReplica) setRequest(ctx context.Context, flush bool) {
	r.mu.Lock()
	r.ctx, r.flush = ctx, flush
	r.mu.Unlock()
}

func (r *sessionReplica) clearRequest() {
	r.mu.Lock()
	if r.cancel != nil {
		r.stopSource()
		r.cancel()
		r.cancel, r.stopSource = nil, nil
	}
	r.ctx, r.flush = nil, false
	r.mu.Unlock()
}

func (r *sessionReplica) close() {
	r.mu.Lock()
	r.closed = true
	r.mu.Unlock()
}

func (r *sessionReplica) requestContext(source context.Context) (context.Context, bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return nil, false, errSessionClosed
	}
	if err := source.Err(); err != nil {
		return nil, false, err
	}
	if r.ctx == nil {
		return source, false, nil
	}
	if err := r.ctx.Err(); err != nil {
		return nil, false, err
	}
	// Link the VFS lifetime once per request, only if it performs replica I/O.
	// The resulting context stays live while an LTX reader is being consumed.
	if r.cancel == nil && source.Done() != nil {
		r.ctx, r.cancel = context.WithCancel(r.ctx)
		r.stopSource = context.AfterFunc(source, r.cancel)
	}
	return r.ctx, r.flush, nil
}

func (r *sessionReplica) LTXFiles(source context.Context, level int, seek ltx.TXID, useMetadata bool) (ltx.FileIterator, error) {
	ctx, _, err := r.requestContext(source)
	if err != nil {
		return nil, err
	}
	return r.ReplicaClient.LTXFiles(ctx, level, seek, useMetadata)
}

func (r *sessionReplica) OpenLTXFile(source context.Context, level int, minTXID, maxTXID ltx.TXID, offset, size int64) (io.ReadCloser, error) {
	ctx, _, err := r.requestContext(source)
	if err != nil {
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return nil, errSnapshotRangeCanceled
		}
		return nil, err
	}
	reader, err := r.ReplicaClient.OpenLTXFile(ctx, level, minTXID, maxTXID, offset, size)
	if err != nil && ctx.Err() != nil {
		// Litestream retries context errors against its still-live VFS context.
		// Open and Run return the actual deadline/cancellation to the caller.
		return nil, errSnapshotRangeCanceled
	}
	return reader, err
}

func (r *sessionReplica) WriteLTXFile(source context.Context, level int, minTXID, maxTXID ltx.TXID, body io.Reader) (_ *ltx.FileInfo, retErr error) {
	if pipe, ok := body.(*io.PipeReader); ok {
		// Litestream's encoder can be waiting to write when we reject a flush
		// or the upload returns early. Litestream doesn't close this reader.
		defer func() { _ = pipe.CloseWithError(retErr) }()
	}
	ctx, flush, err := r.requestContext(source)
	if err != nil {
		return nil, err
	}
	if !flush {
		return nil, errFlushNotAuthorized
	}
	return r.ReplicaClient.WriteLTXFile(ctx, level, minTXID, maxTXID, body)
}

// requireSnapshotStart prevents the upstream read VFS from waiting for files
// that cannot appear in a frozen snapshot. A snapshot-level file or a delta
// starting at TXID 1 is enough for its planner to start; it checks later gaps.
func requireSnapshotStart(ctx context.Context, client ls.ReplicaClient) error {
	for level := ls.SnapshotLevel; level >= 0; level-- {
		if err := ctx.Err(); err != nil {
			return err
		}
		itr, err := client.LTXFiles(ctx, level, 0, false)
		if err != nil {
			return err
		}
		found := itr.Next() && (level == ls.SnapshotLevel || itr.Item().MinTXID == 1)
		if err := errors.Join(itr.Err(), itr.Close()); err != nil {
			return err
		}
		if found {
			return nil
		}
	}
	return ls.ErrTxNotAvailable
}
