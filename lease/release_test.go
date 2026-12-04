package lease

import (
	"context"
	"sync"
	"testing"
	"time"

	"walrusd/identity"
)

type delayedRenewalReply struct {
	*MemoryStore
	committed chan struct{}
	reply     chan struct{}
}

func (s *delayedRenewalReply) ReplaceIfToken(ctx context.Context, key, expectedToken string, body []byte) (string, error) {
	token, err := s.MemoryStore.ReplaceIfToken(ctx, key, expectedToken, body)
	if err != nil {
		return "", err
	}
	select {
	case <-s.committed:
		return token, nil
	default:
		close(s.committed)
	}
	select {
	case <-s.reply:
		return token, ctx.Err()
	case <-ctx.Done():
		return "", ctx.Err()
	}
}

func TestReleaseUsesConfirmedRenewalTokenWhenStopping(t *testing.T) {
	store := &delayedRenewalReply{
		MemoryStore: NewMemoryStore(),
		committed:   make(chan struct{}),
		reply:       make(chan struct{}),
	}
	allowReply := sync.OnceFunc(func() { close(store.reply) })
	defer allowReply()

	cfg := DefaultConfig()
	cfg.Duration = 600 * time.Millisecond
	cfg.ClockSkewAllowance = 0
	now := time.Now()
	cfg.Now = func() time.Time { return now }
	manager := NewManager(store, "writer", cfg, nil)
	database, err := identity.NewDatabaseID("users/renewal-release")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	held, err := manager.Acquire(ctx, database)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { manager.Abandon(held) })
	select {
	case <-store.committed:
	case <-ctx.Done():
		t.Fatal("heartbeat did not commit its CAS")
	}

	released := make(chan error, 1)
	go func() { released <- manager.Release(ctx, held) }()
	// Make Release stop future renewals while the accepted CAS still has no reply.
	select {
	case <-held.stopping:
		allowReply()
	case <-ctx.Done():
		t.Fatal("release did not stop renewal")
	}
	select {
	case err := <-released:
		if err != nil {
			t.Fatalf("release with renewed token: %v", err)
		}
	case <-ctx.Done():
		t.Fatal("release did not finish")
	}

	successor := NewManager(store, "successor", cfg, nil)
	next, err := successor.Acquire(ctx, database)
	if err != nil {
		t.Fatalf("successor could not acquire the released lease: %v", err)
	}
	if err := successor.Release(ctx, next); err != nil {
		t.Fatal(err)
	}
}
