// Package lease implements the Redis/Valkey-backed lease (spec §7): CAS
// acquisition, release, expiry takeover, and bounded jittered retry. The
// store's fencing token is the CAS authority; epoch is
// diagnostics/generation bookkeeping only.
package lease

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"sync"
	"time"

	"walrusd/identity"
	"walrusd/walrusderr"
)

// FormatVersion is the lease record format (spec §7.1).
const FormatVersion = 1

// leaseStoreTimeout bounds individual operations outside the acquire budget.
const leaseStoreTimeout = 3 * time.Second

// State is the lease state.
type State string

const (
	StateHeld     State = "held"
	StateReleased State = "released"
)

// Record is the lease.json object (spec §7.1).
type Record struct {
	FormatVersion int       `json:"format_version"`
	DatabaseID    string    `json:"database_id"`
	State         State     `json:"state"`
	Owner         string    `json:"owner"`
	LeaseID       string    `json:"lease_id"`
	Epoch         uint64    `json:"epoch"`
	ExpiresAt     time.Time `json:"expires_at"`
	Head          string    `json:"head,omitempty"`
}

// Config controls lease timing (spec §7.4).
type Config struct {
	Duration           time.Duration // 30s
	ClockSkewAllowance time.Duration // 2s
	AcquireRetryBudget time.Duration // 3s; zero allows one immediate acquisition attempt
	RetryBackoffMin    time.Duration // 25ms
	RetryBackoffMax    time.Duration // 500ms
	// Now overrides the clock for tests.
	Now func() time.Time
}

// DefaultConfig returns the starting configuration from spec §7.4.
func DefaultConfig() Config {
	return Config{
		Duration:           30 * time.Second,
		ClockSkewAllowance: 2 * time.Second,
		AcquireRetryBudget: 3 * time.Second,
		RetryBackoffMin:    25 * time.Millisecond,
		RetryBackoffMax:    500 * time.Millisecond,
	}
}

func (c Config) now() time.Time {
	if c.Now != nil {
		return c.Now()
	}
	return time.Now()
}

// Manager acquires and releases leases through store CAS.
type Manager struct {
	store Store
	cfg   Config
	owner string
	keys  keyFunc

	// singleFlight serializes acquisition for the same database ID inside
	// one process (spec §7.2).
	flightMu sync.Mutex
	flights  map[string]*flight
}

// flight is the per-key local acquisition queue. Callers that find the lease
// held wait on ch instead of sleeping for a random backoff; Release closes the
// channel so the next local waiter can retry immediately. Cross-process
// contention still falls back to the jittered timer.
type flight struct {
	gate gate
	ch   chan struct{}
	refs int
}

// gate serializes operations without trapping a canceled waiter on a mutex.
type gate chan struct{}

func (g gate) lock(ctx context.Context) error {
	select {
	case g <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (g gate) unlock() { <-g }

// keyFunc derives the lease key for a database.
type keyFunc func(d identity.DatabaseID) string

// NewManager builds a lease manager. owner is a unique API-process instance
// ID used for diagnostics only (spec §7.1). keyFn derives the lease key;
// nil uses the canonical identity.LeaseKey with the root prefix passed to
// Acquire.
func NewManager(store Store, owner string, cfg Config, keyFn keyFunc) *Manager {
	if cfg.Duration == 0 {
		cfg = DefaultConfig()
	}
	return &Manager{
		store:   store,
		cfg:     cfg,
		owner:   owner,
		keys:    keyFn,
		flights: make(map[string]*flight),
	}
}

// Held is a successfully acquired lease. The internal version is the
// fencing token used for every conditional replace. Operations on the same
// Held (including heartbeat, publication, and release) are serialized.
type Held struct {
	key string
	op  gate

	mu      sync.Mutex
	record  Record
	version string
	loss    error

	cancelRenewal context.CancelFunc
	stopping      <-chan struct{}
	maxExpiry     time.Time // hard cap on renewal; beyond this the lease expires
}

// LeaseID returns the acquired lease ID.
func (h *Held) LeaseID() string {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.record.LeaseID
}

// Epoch returns the ownership generation.
func (h *Held) Epoch() uint64 {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.record.Epoch
}

// ExpiresAt returns the current logical expiry, extended by renewal.
func (h *Held) ExpiresAt() time.Time {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.record.ExpiresAt
}

// Head returns the manifest head acquired or confirmed by this holder.
func (h *Held) Head() string {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.record.Head
}

// Lost reports whether the handle is no longer usable for publication or
// release, including when a store failure made ownership uncertain.
func (h *Held) Lost() bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.loss != nil
}

// snapshot returns the current record, fencing token, and ownership error.
func (h *Held) snapshot() (Record, string, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.record, h.version, h.loss
}

// markLost invalidates the handle and ends renewal, retaining the reason
// so loss due to an unconfirmed CAS isn't reported as a definite CAS miss.
func (h *Held) markLost(err error) error {
	h.mu.Lock()
	if h.loss == nil {
		h.loss = err
	}
	h.mu.Unlock()
	h.cancelRenewal()
	return err
}

// AcquireKey acquires a lease stored under an explicit key. It is used for
// auxiliary locks (for example a database's compaction lock) that must not
// collide with the write lease.
func (m *Manager) AcquireKey(ctx context.Context, db identity.DatabaseID, key string) (*Held, error) {
	if key == "" {
		return nil, errors.New("lease: key is required")
	}
	return m.acquireSingleFlight(ctx, db, key)
}

// Acquire acquires the lease for db before any SQLite write begins
// (spec §7.2). Local queueing and retry share cfg.AcquireRetryBudget; on
// budget exhaustion it returns ClassBusy.
func (m *Manager) Acquire(ctx context.Context, db identity.DatabaseID, rootPrefix ...string) (*Held, error) {
	key := ""
	if m.keys != nil {
		key = m.keys(db)
	} else {
		prefix := ""
		if len(rootPrefix) > 0 {
			prefix = rootPrefix[0]
		}
		key = db.LeaseKey(prefix)
	}
	return m.acquireSingleFlight(ctx, db, key)
}

func (m *Manager) acquireSingleFlight(parent context.Context, db identity.DatabaseID, key string) (*Held, error) {
	if err := parent.Err(); err != nil {
		return nil, err
	}
	retry := m.cfg.AcquireRetryBudget > 0
	timeout := m.cfg.AcquireRetryBudget
	if !retry {
		timeout = leaseStoreTimeout // one bounded store attempt, no waiting
	}
	ctx, cancel := context.WithTimeout(parent, timeout)
	defer cancel()

	m.flightMu.Lock()
	fl, ok := m.flights[key]
	if !ok {
		fl = &flight{gate: make(gate, 1), ch: make(chan struct{})}
		m.flights[key] = fl
	}
	fl.refs++
	m.flightMu.Unlock()
	defer func() {
		// The map stays bounded by in-flight acquisitions.
		m.flightMu.Lock()
		fl.refs--
		if fl.refs == 0 {
			delete(m.flights, key)
		}
		m.flightMu.Unlock()
	}()

	if retry {
		if err := fl.gate.lock(ctx); err != nil {
			if err := parent.Err(); err != nil {
				return nil, err
			}
			return nil, m.acquireBusy()
		}
	} else {
		select {
		case fl.gate <- struct{}{}:
		default:
			return nil, m.acquireBusy()
		}
	}
	defer fl.gate.unlock()

	held, err := m.acquireLocked(ctx, db, key, fl, retry)
	if err != nil {
		if err := parent.Err(); err != nil {
			return nil, err
		}
		if retry && ctx.Err() != nil {
			return nil, m.acquireBusy()
		}
	}
	return held, err
}

func (m *Manager) acquireLocked(ctx context.Context, db identity.DatabaseID, key string, fl *flight, retry bool) (*Held, error) {
	for attempt := 0; ; attempt++ {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		// Capture the notification before checking the store so a local
		// release between the check and the wait isn't missed.
		waitCh := m.waitChannel(fl)
		held, err := m.acquireOnce(ctx, db, key)
		if err != errRetry {
			return held, err
		}
		if !retry {
			return nil, m.acquireBusy()
		}

		timer := time.NewTimer(m.retryDelay(attempt))
		select {
		case <-waitCh:
		case <-timer.C:
		case <-ctx.Done():
		}
		timer.Stop()
	}
}

func (m *Manager) acquireBusy() error {
	return walrusderr.Busy("lease held by another owner", int64(m.cfg.RetryBackoffMax/time.Millisecond))
}

// retryDelay grows from RetryBackoffMin toward RetryBackoffMax, with jitter in
// the upper half of each step. Uniform 25..500 ms polling made a momentarily
// held lease cost a few hundred milliseconds even when the holder released
// immediately; exponential backoff retries quickly first and backs off only
// under sustained contention.
func (m *Manager) retryDelay(attempt int) time.Duration {
	min := m.cfg.RetryBackoffMin
	if min <= 0 {
		min = 25 * time.Millisecond
	}
	max := m.cfg.RetryBackoffMax
	if max <= 0 {
		max = 500 * time.Millisecond
	}
	if max < min {
		max = min
	}
	delay := min
	for i := 0; i < attempt && delay < max; i++ {
		if delay > max/2 {
			delay = max
			break
		}
		delay *= 2
	}
	if delay > max {
		delay = max
	}
	low := delay / 2
	if low < min {
		low = min
	}
	return jitter(low, delay)
}

// waitChannel returns the current local release notification channel for a
// key. The channel is closed and replaced by notifyWaiters on release.
func (m *Manager) waitChannel(fl *flight) <-chan struct{} {
	m.flightMu.Lock()
	ch := fl.ch
	m.flightMu.Unlock()
	return ch
}

// notifyWaiters wakes local acquisition waiters after a release. Cross-process
// waiters are unaffected and continue to use their jittered timer.
func (m *Manager) notifyWaiters(key string) {
	m.flightMu.Lock()
	if fl := m.flights[key]; fl != nil {
		close(fl.ch)
		fl.ch = make(chan struct{})
	}
	m.flightMu.Unlock()
}

// errRetry signals "reread and retry" (CAS conflict, busy lease, lost race).
var errRetry = errors.New("lease: retry")

func (m *Manager) acquireOnce(ctx context.Context, db identity.DatabaseID, key string) (*Held, error) {
	body, version, err := m.store.Get(ctx, key)
	if errors.Is(err, ErrNotFound) {
		return m.create(ctx, key, m.newRecord(db, 0, ""))
	}
	if err != nil {
		return nil, walrusderr.Wrap(walrusderr.ClassRemoteUnavailable, "read lease", err)
	}
	var rec Record
	if err := json.Unmarshal(body, &rec); err != nil {
		return nil, walrusderr.Wrap(walrusderr.ClassConfigurationInvalid, "corrupt lease record", err)
	}
	if rec.DatabaseID != db.String() {
		return nil, walrusderr.New(walrusderr.ClassConfigurationInvalid, "lease record database_id mismatch")
	}

	now := m.cfg.now()
	safelyExpired := rec.ExpiresAt.Before(now.Add(-m.cfg.ClockSkewAllowance))
	if rec.State == StateHeld && !safelyExpired {
		return nil, errRetry
	}

	// Present and (released or safely expired): conditional replace with a
	// new lease ID and epoch+1 (spec §7.2 step 3).
	next := m.newRecord(db, rec.Epoch, rec.Head)
	return m.replace(ctx, key, version, next)
}

func (m *Manager) newRecord(db identity.DatabaseID, prevEpoch uint64, head string) Record {
	now := m.cfg.now()
	return Record{
		FormatVersion: FormatVersion,
		DatabaseID:    db.String(),
		State:         StateHeld,
		Owner:         m.owner,
		LeaseID:       NewID(),
		Epoch:         prevEpoch + 1,
		ExpiresAt:     now.Add(m.cfg.Duration),
		Head:          head,
	}
}

func (m *Manager) create(ctx context.Context, key string, rec Record) (*Held, error) {
	body, err := json.Marshal(rec)
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	version, err := m.store.CreateIfAbsent(ctx, key, body)
	if errors.Is(err, ErrAlreadyExists) || errors.Is(err, ErrConflict) {
		// Lost a concurrent create: reread and retry (spec §7.2 step 5).
		return nil, errRetry
	}
	if err != nil {
		return nil, walrusderr.Wrap(walrusderr.ClassRemoteUnavailable, "create lease", err)
	}
	return m.newHeld(key, rec, version), nil
}

func (m *Manager) replace(ctx context.Context, key, expectedVersion string, rec Record) (*Held, error) {
	body, err := json.Marshal(rec)
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	version, err := m.store.ReplaceIfToken(ctx, key, expectedVersion, body)
	if errors.Is(err, ErrConflict) || errors.Is(err, ErrNotFound) {
		// Never overwrite without the retrieved token (spec §7.2 step 5).
		return nil, errRetry
	}
	if err != nil {
		return nil, walrusderr.Wrap(walrusderr.ClassRemoteUnavailable, "replace lease", err)
	}
	return m.newHeld(key, rec, version), nil
}

// newHeld wraps an acquired record with its renewal loop.
func (m *Manager) newHeld(key string, rec Record, version string) *Held {
	ctx, cancel := context.WithCancel(context.Background())
	held := &Held{
		key:           key,
		op:            make(gate, 1),
		record:        rec,
		version:       version,
		cancelRenewal: cancel,
		stopping:      ctx.Done(),
		maxExpiry:     rec.ExpiresAt.Add(2 * m.cfg.Duration),
	}
	go m.renewLoop(ctx, held)
	return held
}

// renewLoop heartbeats the lease while it is held. Renewal is what keeps a
// slow-but-correct transaction or flush from outliving its lease and
// letting a successor fork the LTX chain (spec §7.4): the fence stays valid
// as long as this process is alive and the store is reachable. Renewal
// stops at maxExpiry so a holder wedged in an uncancellable call still
// loses the lease eventually — takeover-after-expiry is the crash safety
// net and must survive a stuck-but-alive process. The loop also ends at
// Release/Abandon, or when renewal fails — after which the lease expires on
// its own and Held.Lost reports that it is no longer ours.
func (m *Manager) renewLoop(ctx context.Context, held *Held) {
	interval := m.cfg.Duration / 3
	if interval <= 0 {
		interval = time.Millisecond
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		if !m.renew(ctx, held) {
			return
		}
	}
}

func (m *Manager) renew(ctx context.Context, held *Held) bool {
	if held.op.lock(ctx) != nil {
		return false
	}
	defer held.op.unlock()
	if ctx.Err() != nil {
		return false
	}
	rec, version, loss := held.snapshot()
	now := m.cfg.now()
	next := now.Add(m.cfg.Duration)
	if loss != nil || next.After(held.maxExpiry) {
		return false
	}
	remaining := m.effectiveRemaining(rec, now)
	if remaining <= 0 {
		held.markLost(walrusderr.New(walrusderr.ClassLeaseConflict, "lease expired before renewal"))
		return false
	}
	rec.ExpiresAt = next
	// Stopping renewal prevents the next heartbeat, not the receipt of an
	// in-flight CAS. Release waits for this bounded operation to learn which
	// fencing token the store accepted.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), min(remaining, leaseStoreTimeout))
	defer cancel()
	return m.replaceHeld(ctx, held, rec, version, "renew lease") == nil
}

func (m *Manager) effectiveRemaining(rec Record, now time.Time) time.Duration {
	return rec.ExpiresAt.Add(-m.cfg.ClockSkewAllowance).Sub(now)
}

// Publish selects head with the currently held fencing token. Callers must
// upload the candidate before publishing it. An unconfirmed store result
// invalidates held; a new acquisition recovers whichever head the store kept.
func (m *Manager) Publish(ctx context.Context, held *Held, head string) error {
	if held == nil {
		return walrusderr.New(walrusderr.ClassLeaseConflict, "no lease held for publication")
	}
	ctx, cancel := context.WithTimeout(ctx, leaseStoreTimeout)
	defer cancel()
	if err := held.op.lock(ctx); err != nil {
		return err
	}
	defer held.op.unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	rec, version, loss := held.snapshot()
	if loss != nil {
		return loss
	}
	select {
	case <-held.stopping:
		return walrusderr.New(walrusderr.ClassLeaseConflict, "lease stopped before publication")
	default:
	}
	remaining := m.effectiveRemaining(rec, m.cfg.now())
	if remaining <= 0 {
		return held.markLost(walrusderr.New(walrusderr.ClassLeaseConflict, "lease expired before publication"))
	}
	rec.Head = head
	ctx, cancelWrite := context.WithTimeout(ctx, remaining)
	defer cancelWrite()
	return m.replaceHeld(ctx, held, rec, version, "publish lease head")
}

// replaceHeld updates the record while the caller holds held.op.
func (m *Manager) replaceHeld(ctx context.Context, held *Held, rec Record, version, action string) error {
	body, err := json.Marshal(rec)
	if err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return walrusderr.Wrap(walrusderr.ClassRemoteUnavailable, action, err)
	}
	nextVersion, err := m.store.ReplaceIfToken(ctx, held.key, version, body)
	if errors.Is(err, ErrConflict) || errors.Is(err, ErrNotFound) {
		m.notifyWaiters(held.key)
		return held.markLost(walrusderr.New(walrusderr.ClassLeaseConflict, "stale lease: "+action))
	}
	if err != nil {
		return held.markLost(walrusderr.Wrap(walrusderr.ClassRemoteUnavailable, action+" not confirmed", err))
	}

	// Even if cancellation raced the reply, a confirmed CAS rotated the
	// token. Record it before releasing the gate for Release or Publish.
	held.mu.Lock()
	held.record, held.version = rec, nextVersion
	held.mu.Unlock()
	return nil
}

// Release conditionally changes state to released using the holder's
// current fencing token, preserving the selected head and epoch. It never
// acknowledges a release if ownership cannot be proved.
func (m *Manager) Release(ctx context.Context, held *Held) error {
	if held == nil {
		return nil
	}
	held.cancelRenewal()
	ctx, cancel := context.WithTimeout(ctx, leaseStoreTimeout)
	defer cancel()
	if err := held.op.lock(ctx); err != nil {
		return walrusderr.Wrap(walrusderr.ClassRemoteUnavailable, "release lease", err)
	}
	defer held.op.unlock()

	rec, version, loss := held.snapshot()
	if loss != nil {
		return loss
	}
	now := m.cfg.now()
	remaining := m.effectiveRemaining(rec, now)
	if rec.State != StateHeld || remaining <= 0 {
		return held.markLost(walrusderr.New(walrusderr.ClassLeaseConflict, "stale lease release"))
	}
	rec.State = StateReleased
	rec.ExpiresAt = now // released leases are immediately takeable
	ctx, cancelWrite := context.WithTimeout(ctx, remaining)
	defer cancelWrite()
	if err := m.replaceHeld(ctx, held, rec, version, "release lease"); err != nil {
		return err
	}
	m.notifyWaiters(held.key)
	return nil
}

// Abandon invalidates the handle without writing to the store. The record
// is left to expire on its own.
func (m *Manager) Abandon(held *Held) {
	if held == nil {
		return
	}
	held.cancelRenewal()
	ctx, cancel := context.WithTimeout(context.Background(), leaseStoreTimeout)
	defer cancel()
	if held.op.lock(ctx) == nil {
		defer held.op.unlock()
	}
	held.markLost(walrusderr.New(walrusderr.ClassLeaseConflict, "lease abandoned"))
}

// jitter returns a random duration in [min, max].
func jitter(min, max time.Duration) time.Duration {
	if max <= min {
		return min
	}
	span := int64(max - min)
	n, err := rand.Int(rand.Reader, big.NewInt(span))
	if err != nil {
		return min
	}
	return min + time.Duration(n.Int64())
}

// NewID returns a random UUID (spec §7.1: lease_id is a random UUID per
// successful acquisition).
func NewID() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		panic(fmt.Errorf("lease: entropy unavailable: %w", err))
	}
	b[6] = (b[6] & 0x0f) | 0x40 // version 4
	b[8] = (b[8] & 0x3f) | 0x80 // variant 10
	h := hex.EncodeToString(b[:])
	return h[0:8] + "-" + h[8:12] + "-" + h[12:16] + "-" + h[16:20] + "-" + h[20:32]
}
