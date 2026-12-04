package lease_test

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"walrusd/identity"
	"walrusd/lease"
	"walrusd/walrusderr"
)

func newManager(t *testing.T, mutate func(*lease.Config)) (*lease.Manager, *lease.MemoryStore) {
	t.Helper()
	store := lease.NewMemoryStore()
	cfg := lease.DefaultConfig()
	cfg.AcquireRetryBudget = 200 * time.Millisecond
	if mutate != nil {
		mutate(&cfg)
	}
	m := lease.NewManager(store, "api-test", cfg, nil)
	return m, store
}

func db(t *testing.T) identity.DatabaseID {
	t.Helper()
	d, err := identity.NewDatabaseID("users/user_1")
	if err != nil {
		t.Fatal(err)
	}
	return d
}

func TestAcquireCreateAbsent(t *testing.T) {
	m, store := newManager(t, nil)
	d := db(t)
	held, err := m.Acquire(context.Background(), d)
	if err != nil {
		t.Fatalf("acquire: %v", err)
	}
	if held.Epoch() != 1 {
		t.Fatalf("epoch = %d, want 1", held.Epoch())
	}
	body, _, err := store.Get(context.Background(), d.LeaseKey(""))
	if err != nil {
		t.Fatal(err)
	}
	var rec lease.Record
	if err := json.Unmarshal(body, &rec); err != nil {
		t.Fatal(err)
	}
	if rec.State != lease.StateHeld || rec.LeaseID != held.LeaseID() || rec.Owner != "api-test" {
		t.Fatalf("unexpected record %+v", rec)
	}
}

func TestAcquireBusyWhileHeld(t *testing.T) {
	m, _ := newManager(t, nil)
	d := db(t)
	if _, err := m.Acquire(context.Background(), d); err != nil {
		t.Fatal(err)
	}
	_, err := m.Acquire(context.Background(), d)
	if walrusderr.ClassOf(err) != walrusderr.ClassBusy {
		t.Fatalf("class = %v, want DB_BUSY", err)
	}
	var hint walrusderr.RetryAfterHint
	if ok := asHint(err, &hint); !ok {
		t.Fatal("expected Retry-After hint")
	}
}

func asHint(err error, target *walrusderr.RetryAfterHint) bool {
	e, ok := err.(walrusderr.RetryAfterHint)
	if ok {
		*target = e
	}
	return ok
}

func TestAcquireAfterRelease(t *testing.T) {
	m, store := newManager(t, nil)
	d := db(t)
	held, err := m.Acquire(context.Background(), d)
	if err != nil {
		t.Fatal(err)
	}
	if err := m.Publish(context.Background(), held, "manifest-a"); err != nil {
		t.Fatalf("publish: %v", err)
	}
	if got := held.Head(); got != "manifest-a" {
		t.Fatalf("held head = %q, want manifest-a", got)
	}
	if err := m.Release(context.Background(), held); err != nil {
		t.Fatalf("release: %v", err)
	}
	cfg := lease.DefaultConfig()
	cfg.AcquireRetryBudget = 0
	other := lease.NewManager(store, "api-next", cfg, nil)
	next, err := other.Acquire(context.Background(), d)
	if err != nil {
		t.Fatalf("reacquire: %v", err)
	}
	defer other.Abandon(next)
	if got := next.Head(); got != "manifest-a" {
		t.Fatalf("head after release and handoff = %q, want manifest-a", got)
	}
	if next.Epoch() != held.Epoch()+1 {
		t.Fatalf("epoch = %d, want %d", next.Epoch(), held.Epoch()+1)
	}
	if next.LeaseID() == held.LeaseID() {
		t.Fatal("lease ID must be new per acquisition")
	}
}

func TestAcquireTakeoverAfterExpiry(t *testing.T) {
	now := time.Unix(1_000_000, 0)
	m, store := newManager(t, func(c *lease.Config) {
		c.Now = func() time.Time { return now }
		c.AcquireRetryBudget = 0
	})
	d := db(t)
	ctx := context.Background()
	old, err := m.Acquire(ctx, d)
	if err != nil {
		t.Fatal(err)
	}
	defer m.Abandon(old)
	if err := m.Publish(ctx, old, "manifest-a"); err != nil {
		t.Fatalf("publish: %v", err)
	}
	// Still held: busy.
	if _, err := m.Acquire(ctx, d); walrusderr.ClassOf(err) != walrusderr.ClassBusy {
		t.Fatalf("expected busy, got %v", err)
	}
	// The two local clocks are controlled independently to test that a
	// still-locally-live handle cannot overwrite the successor's token.
	cfg := lease.DefaultConfig()
	cfg.Now = func() time.Time { return now.Add(35 * time.Second) }
	other := lease.NewManager(store, "api-next", cfg, nil)
	taken, err := other.Acquire(ctx, d)
	if err != nil {
		t.Fatalf("takeover: %v", err)
	}
	defer other.Abandon(taken)
	if taken.Epoch() != 2 {
		t.Fatalf("epoch = %d, want 2", taken.Epoch())
	}
	if got := taken.Head(); got != "manifest-a" {
		t.Fatalf("head after takeover = %q, want manifest-a", got)
	}
	if err := other.Publish(ctx, taken, "manifest-b"); err != nil {
		t.Fatalf("successor publish: %v", err)
	}
	if err := m.Publish(ctx, old, "obsolete-candidate"); walrusderr.ClassOf(err) != walrusderr.ClassLeaseConflict {
		t.Fatalf("stale publication = %v, want DB_LEASE_CONFLICT", err)
	}
	if err := other.Release(ctx, taken); err != nil {
		t.Fatalf("successor release: %v", err)
	}
	next, err := other.Acquire(ctx, d)
	if err != nil {
		t.Fatalf("reacquire: %v", err)
	}
	defer other.Abandon(next)
	if got := next.Head(); got != "manifest-b" {
		t.Fatalf("head after stale publication = %q, want manifest-b", got)
	}
}

func TestPublishRejectsCancellationAndExpiry(t *testing.T) {
	now := time.Unix(1_000_000, 0)
	var clock atomic.Value
	clock.Store(now)
	m, store := newManager(t, func(c *lease.Config) {
		c.Now = func() time.Time { return clock.Load().(time.Time) }
	})
	ctx := context.Background()
	d := db(t)
	held, err := m.Acquire(ctx, d)
	if err != nil {
		t.Fatal(err)
	}
	defer m.Abandon(held)
	if err := m.Publish(ctx, held, "manifest-a"); err != nil {
		t.Fatalf("publish: %v", err)
	}

	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if err := m.Publish(canceled, held, "canceled-candidate"); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled publication = %v, want context canceled", err)
	}
	clock.Store(held.ExpiresAt().Add(-lease.DefaultConfig().ClockSkewAllowance))
	if err := m.Publish(ctx, held, "expired-candidate"); walrusderr.ClassOf(err) != walrusderr.ClassLeaseConflict {
		t.Fatalf("expired publication = %v, want DB_LEASE_CONFLICT", err)
	}
	body, _, err := store.Get(ctx, d.LeaseKey(""))
	if err != nil {
		t.Fatal(err)
	}
	var rec lease.Record
	if err := json.Unmarshal(body, &rec); err != nil {
		t.Fatal(err)
	}
	if rec.Head != "manifest-a" {
		t.Fatalf("head after canceled or expired publication = %q, want manifest-a", rec.Head)
	}
}

func TestAcquireRecoversUnconfirmedPublish(t *testing.T) {
	ctx := context.Background()
	d := db(t)
	now := time.Unix(1_000_000, 0)
	cfg := lease.DefaultConfig()
	cfg.Now = func() time.Time { return now }
	store := lease.NewMemoryStore()
	lostReply := errors.New("lease CAS reply lost")
	m := lease.NewManager(&countingStore{
		Store:        store,
		afterReplace: func(context.Context) error { return lostReply },
	}, "api-test", cfg, nil)
	held, err := m.Acquire(ctx, d)
	if err != nil {
		t.Fatal(err)
	}
	defer m.Abandon(held)
	if err := m.Publish(ctx, held, "manifest-a"); walrusderr.ClassOf(err) != walrusderr.ClassRemoteUnavailable || !errors.Is(err, lostReply) {
		t.Fatalf("unconfirmed publication = %v, want retryable store error", err)
	}
	if !held.Lost() {
		t.Fatal("unconfirmed publication left the handle usable")
	}

	cfg.Now = func() time.Time { return now.Add(time.Minute) }
	other := lease.NewManager(store, "api-next", cfg, nil)
	next, err := other.Acquire(ctx, d)
	if err != nil {
		t.Fatal(err)
	}
	defer other.Abandon(next)
	if got := next.Head(); got != "manifest-a" {
		t.Fatalf("recovered head = %q, want manifest-a", got)
	}
}

type blockingReadStore struct {
	lease.Store
	enter chan struct{}
}

func (s *blockingReadStore) Get(ctx context.Context, _ string) ([]byte, string, error) {
	select {
	case s.enter <- struct{}{}:
	case <-ctx.Done():
	}
	<-ctx.Done()
	return nil, "", ctx.Err()
}

func TestAcquireWaitCancelsWhileQueued(t *testing.T) {
	store := &blockingReadStore{Store: lease.NewMemoryStore(), enter: make(chan struct{})}
	cfg := lease.DefaultConfig()
	cfg.AcquireRetryBudget = 5 * time.Second
	m := lease.NewManager(store, "api-test", cfg, nil)
	d := db(t)

	ctx, cancel := context.WithCancel(context.Background())
	first := make(chan struct{})
	defer func() {
		cancel()
		<-first
	}()
	go func() {
		defer close(first)
		_, _ = m.Acquire(ctx, d)
	}()
	select {
	case <-store.enter:
	case <-time.After(time.Second):
		t.Fatal("first acquisition did not start reading the store")
	}

	waitCtx, cancelWait := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancelWait()
	waitErr := make(chan error, 1)
	go func() {
		_, err := m.Acquire(waitCtx, d)
		waitErr <- err
	}()
	select {
	case err := <-waitErr:
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("queued acquisition = %v, want deadline exceeded", err)
		}
	case <-store.enter:
		t.Fatal("second acquisition reached the store while the first was still there")
	case <-time.After(time.Second):
		t.Fatal("queued acquisition did not return on its deadline")
	}
}

// TestReleaseWakesLocalWaiter proves that a same-process waiter is released
// by the holder's release, not by the jittered backoff timer. The timer is set
// to five seconds so the old polling path cannot accidentally pass.
func TestReleaseWakesLocalWaiter(t *testing.T) {
	m, _ := newManager(t, func(c *lease.Config) {
		c.AcquireRetryBudget = 10 * time.Second
		c.RetryBackoffMin = 5 * time.Second
		c.RetryBackoffMax = 5 * time.Second
	})
	d := db(t)
	held, err := m.Acquire(context.Background(), d)
	if err != nil {
		t.Fatalf("first acquire: %v", err)
	}

	acquired := make(chan *lease.Held, 1)
	acquireErr := make(chan error, 1)
	go func() {
		next, err := m.Acquire(context.Background(), d)
		if err != nil {
			acquireErr <- err
			return
		}
		acquired <- next
	}()
	time.Sleep(100 * time.Millisecond) // let the waiter enter the held path

	start := time.Now()
	if err := m.Release(context.Background(), held); err != nil {
		t.Fatalf("release: %v", err)
	}
	select {
	case next := <-acquired:
		if elapsed := time.Since(start); elapsed > time.Second {
			t.Fatalf("waiter woke after %v, want release notification", elapsed)
		}
		if err := m.Release(context.Background(), next); err != nil {
			t.Fatalf("release next: %v", err)
		}
	case err := <-acquireErr:
		t.Fatalf("waiter acquire: %v", err)
	case <-time.After(2 * time.Second):
		t.Fatal("waiter did not wake after release")
	}
}

func TestReleaseKeepsObjectAndEpoch(t *testing.T) {
	m, store := newManager(t, nil)
	d := db(t)
	held, _ := m.Acquire(context.Background(), d)
	if err := m.Release(context.Background(), held); err != nil {
		t.Fatal(err)
	}
	body, _, err := store.Get(context.Background(), d.LeaseKey(""))
	if err != nil {
		t.Fatal(err)
	}
	var rec lease.Record
	if err := json.Unmarshal(body, &rec); err != nil {
		t.Fatal(err)
	}
	if rec.State != lease.StateReleased || rec.Epoch != 1 {
		t.Fatalf("unexpected record %+v", rec)
	}
}

func TestStaleReleaseConflicts(t *testing.T) {
	// Fresh manager sharing the same store; short lease so takeover is quick.
	store := lease.NewMemoryStore()
	cfg := lease.DefaultConfig()
	cfg.AcquireRetryBudget = 300 * time.Millisecond
	cfg.Duration = 10 * time.Millisecond
	cfg.ClockSkewAllowance = 0
	m, _ := lease.NewManager(store, "api-a", cfg, nil), store
	d := db(t)
	held, _ := m.Acquire(context.Background(), d)
	// Abandon simulates the holder crashing: renewal stops and the record
	// expires untouched, which is what makes takeover-after-expiry legal.
	m.Abandon(held)
	time.Sleep(15 * time.Millisecond)
	other, err := m.Acquire(context.Background(), d) // takeover via expiry
	if err != nil {
		t.Fatalf("successor acquire: %v", err)
	}
	if err := m.Release(context.Background(), held); walrusderr.ClassOf(err) != walrusderr.ClassLeaseConflict {
		t.Fatalf("stale release class = %v, want DB_LEASE_CONFLICT", err)
	}
	if err := m.Release(context.Background(), other); err != nil {
		t.Fatalf("fresh release: %v", err)
	}
}

func TestAcquireConcurrentSingleWinner(t *testing.T) {
	m, _ := newManager(t, nil)
	d := db(t)
	var winners atomic.Int32
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, err := m.Acquire(context.Background(), d); err == nil {
				winners.Add(1)
			}
		}()
	}
	wg.Wait()
	if winners.Load() != 1 {
		t.Fatalf("winners = %d, want 1", winners.Load())
	}
}

func TestEpochMonotonic(t *testing.T) {
	m, _ := newManager(t, func(c *lease.Config) {
		c.Duration = 5 * time.Millisecond
		c.ClockSkewAllowance = 0
		c.RetryBackoffMin = 1 * time.Millisecond
		c.RetryBackoffMax = 2 * time.Millisecond
	})
	d := db(t)
	prev := uint64(0)
	for i := 0; i < 5; i++ {
		held, err := m.Acquire(context.Background(), d)
		if err != nil {
			t.Fatalf("acquire %d: %v", i, err)
		}
		if held.Epoch() <= prev {
			t.Fatalf("epoch not monotonic: %d after %d", held.Epoch(), prev)
		}
		prev = held.Epoch()
		// Abandon simulates a crash: renewal stops, the record expires, and
		// the next acquire takes over — the epoch must keep rising.
		m.Abandon(held)
		time.Sleep(8 * time.Millisecond)
	}
}
