package juicefs

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"
)

const testLease = "kvo-x/kevaso/lease"

func testLeaseOf(s Store, c *fakeClock, holder string) *Lease {
	return &Lease{Store: s, Key: testLease, Holder: holder, Now: c.Now, Sleep: c.Sleep}
}

// E063's rules: create-only when new; one's own lease or one given back is taken at once; one
// another host renews is refused; one nobody renewed for the TTL (on the taker's own clock) is
// taken over.
func TestLeaseAcquire(t *testing.T) {
	ctx := context.Background()
	s, c := newFakeStore(), newFakeClock()
	a := testLeaseOf(s, c, "w1")
	if err := a.Acquire(ctx); err != nil || holderOf(s.body(testLease)) != "w1" {
		t.Fatalf("new: %v %q", err, s.body(testLease))
	}
	if err := testLeaseOf(s, c, "w1").Acquire(ctx); err != nil {
		t.Fatalf("ours already (a restarted node side): %v", err)
	}

	// w2 watches while w1 renews: refused, before the TTL.
	b := testLeaseOf(s, c, "w2")
	start := c.Now()
	c.tick = func(time.Time) { s.set(testLease, "w1 renewed") }
	var held ErrLeaseHeld
	if err := b.Acquire(ctx); !errors.As(err, &held) || held.Holder != "w1" || c.Now().Sub(start) >= LeaseTTL {
		t.Fatalf("renewed lease: %v after %s", err, c.Now().Sub(start))
	}

	// w1 stops renewing (its host died): w2 takes it after the TTL, not before.
	c.tick = nil
	start = c.Now()
	if err := b.Acquire(ctx); err != nil || holderOf(s.body(testLease)) != "w2" {
		t.Fatalf("takeover: %v %q", err, s.body(testLease))
	}
	if waited := c.Now().Sub(start); waited < LeaseTTL {
		t.Fatalf("took over after %s, before the TTL %s", waited, LeaseTTL)
	}

	// w2 gives it back: w3 takes it at once.
	if err := b.Release(ctx); err != nil || holderOf(s.body(testLease)) != released {
		t.Fatalf("release: %v %q", err, s.body(testLease))
	}
	start = c.Now()
	if err := testLeaseOf(s, c, "w3").Acquire(ctx); err != nil || c.Now() != start {
		t.Fatalf("given back: %v, waited %s", err, c.Now().Sub(start))
	}
	// A stale holder's Release changes nothing.
	if err := b.Release(ctx); err != nil || holderOf(s.body(testLease)) != "w3" {
		t.Fatalf("stale release: %v %q", err, s.body(testLease))
	}
	for _, bad := range []string{"", "two words", released} {
		if err := testLeaseOf(s, c, bad).Acquire(ctx); err == nil {
			t.Errorf("holder %q accepted", bad)
		}
	}
}

// Two takers of a dead lease: one wins, the other is refused (the conditional write decides).
func TestLeaseTakeoverRace(t *testing.T) {
	ctx := context.Background()
	s, c := newFakeStore(), newFakeClock()
	s.set(testLease, "dead 1")
	a, b := testLeaseOf(s, c, "w1"), testLeaseOf(s, c, "w2")
	// b takes it over in the last tick of a's watch.
	n := 0
	c.tick = func(time.Time) {
		if n++; n == 10 {
			c.tick = nil
			if err := b.Acquire(ctx); err != nil {
				t.Errorf("b: %v", err)
			}
		}
	}
	var held ErrLeaseHeld
	if err := a.Acquire(ctx); !errors.As(err, &held) {
		t.Fatalf("a: %v (want refused)", err)
	}
	if holderOf(s.body(testLease)) != "w2" {
		t.Fatalf("lease %q", s.body(testLease))
	}
}

// The holder renews every Fence/4; taken over, it says so at once; the bucket unreachable, it
// says so after Fence, which is well before a taker's TTL (E063: fenced ~18 s before the
// takeover).
func TestLeaseHold(t *testing.T) {
	ctx := context.Background()
	s, c := newFakeStore(), newFakeClock()
	l := testLeaseOf(s, c, "w1")
	if err := l.Acquire(ctx); err != nil {
		t.Fatal(err)
	}
	puts := 0
	c.tick = func(now time.Time) {
		if puts++; puts == 4 {
			s.set(testLease, "w2 1") // taken over
		}
	}
	err := l.Hold(ctx)
	if !errors.Is(err, errLeaseLost) || !strings.Contains(err.Error(), "w2") {
		t.Fatalf("taken over: %v", err)
	}

	// Unreachable: fenced after LeaseFence, no sooner.
	s, c = newFakeStore(), newFakeClock()
	l = testLeaseOf(s, c, "w1")
	if err := l.Acquire(ctx); err != nil {
		t.Fatal(err)
	}
	cut := c.Now()
	s.setFail("put", errors.New("connection refused"))
	err = l.Hold(ctx)
	if !errors.Is(err, errLeaseLost) || !strings.Contains(err.Error(), "connection refused") {
		t.Fatalf("unreachable: %v", err)
	}
	if d := c.Now().Sub(cut); d < LeaseFence || d > LeaseFence+LeaseFence/4 || d >= LeaseTTL {
		t.Fatalf("fenced after %s (want %s, under the TTL %s)", d, LeaseFence, LeaseTTL)
	}

	// Ended by its context: nil, nothing to fence.
	s, c = newFakeStore(), newFakeClock()
	l = testLeaseOf(s, c, "w1")
	_ = l.Acquire(ctx)
	cctx, cancel := context.WithCancel(ctx)
	c.tick = func(time.Time) {
		if s.calls["put"] > 5 {
			cancel()
		}
	}
	if err := l.Hold(cctx); err != nil {
		t.Fatalf("cancelled: %v", err)
	}
}

// A renewal that went through but whose answer was lost is recognized by its body, not taken for
// a takeover (which would fence a healthy host).
func TestLeaseRenewLostAnswer(t *testing.T) {
	ctx := context.Background()
	s, c := newFakeStore(), newFakeClock()
	l := testLeaseOf(s, c, "w1")
	if err := l.Acquire(ctx); err != nil {
		t.Fatal(err)
	}
	s.lostAck = true
	if err := l.Renew(ctx); err == nil {
		t.Fatal("the lost answer: want its error")
	}
	if err := l.Renew(ctx); err != nil {
		t.Fatalf("the renewal after a lost answer: %v (the lease is still ours)", err)
	}
	if err := l.Renew(ctx); err != nil {
		t.Fatalf("and the next: %v", err)
	}
}
