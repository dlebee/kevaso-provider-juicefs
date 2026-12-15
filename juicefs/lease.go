package juicefs

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"
)

// The lease: one writer at a time for a replicated volume (research E063). It is one object in
// the volume's own bucket, written only with S3 conditional writes, so it works with the control
// plane unreachable or wrong. No clocks are compared between machines: a taker times the lease's
// ETag staying unchanged on its own clock, and a holder fences itself (kills its Litestream and
// its JuiceFS mount) when it couldn't renew for less time than a taker waits.

// Lease timings (E063's, proven with a partitioned holder): the holder renews every
// LeaseFence/4 and fences itself after LeaseFence without a renewal; a taker waits LeaseTTL.
const (
	LeaseFence = 10 * time.Second
	LeaseTTL   = 20 * time.Second
)

// released is the holder a lease is given back as: the next taker needn't wait.
const released = "released"

// ErrLeaseHeld: another host holds the volume's lease and renews it.
type ErrLeaseHeld struct{ Holder string }

func (e ErrLeaseHeld) Error() string {
	return fmt.Sprintf("the volume's lease is held by %s, which still renews it (the volume is in use there)", e.Holder)
}

// errLeaseLost: the lease was taken over, or not renewed in time.
var errLeaseLost = errors.New("lease lost")

// Lease is one holder's view of a volume's lease object.
type Lease struct {
	Store  Store
	Key    string
	Holder string // this host
	// TTL is how long a taker watches the lease unchanged; Fence how long a holder goes without a
	// renewal before fencing itself. Defaults: LeaseTTL, LeaseFence. Fence must be well under TTL.
	TTL, Fence time.Duration
	// Now is a monotonic clock and Sleep a pause (tests replace them).
	Now   func() time.Time
	Sleep func(ctx context.Context, d time.Duration) error
	Log   func(string, ...any)

	etag, body string
	pending    string    // a renewal written with no answer: it may have gone through
	last       time.Time // the last renewal that succeeded (on Now's clock)
}

func (l *Lease) ttl() time.Duration {
	if l.TTL > 0 {
		return l.TTL
	}
	return LeaseTTL
}

func (l *Lease) fence() time.Duration {
	if l.Fence > 0 {
		return l.Fence
	}
	return LeaseFence
}

func (l *Lease) now() time.Time {
	if l.Now != nil {
		return l.Now()
	}
	return time.Now()
}

func (l *Lease) sleep(ctx context.Context, d time.Duration) error {
	if l.Sleep != nil {
		return l.Sleep(ctx, d)
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (l *Lease) logf(f string, a ...any) {
	if l.Log != nil {
		l.Log(f, a...)
	}
}

// holderOf is a lease body's holder: "HOLDER UNIXNANO".
func holderOf(body string) string { return strings.Fields(body + " ")[0] }

// next is a new body: unique per write, so a renewal whose answer was lost can be recognized.
func (l *Lease) next() string {
	return l.Holder + " " + strconv.FormatInt(time.Now().UnixNano(), 10)
}

func (l *Lease) put(ctx context.Context, ifMatch string) error {
	body := l.next()
	etag, err := l.Store.Put(ctx, l.Key, []byte(body), ifMatch)
	if err != nil {
		return err
	}
	l.etag, l.body, l.last = etag, body, l.now()
	return nil
}

// Acquire takes the lease: a new one, one this host holds already (a restarted node side), one
// given back, or one nobody renewed for TTL. Another holder renewing it is ErrLeaseHeld.
func (l *Lease) Acquire(ctx context.Context) error {
	if strings.ContainsAny(l.Holder, " \n") || l.Holder == "" || l.Holder == released {
		return fmt.Errorf("lease holder %q: one word, not %q", l.Holder, released)
	}
	body, etag, err := l.Store.Get(ctx, l.Key)
	switch {
	case errors.Is(err, errNoObject):
		if err := l.put(ctx, ""); errors.Is(err, errPrecondition) {
			return ErrLeaseHeld{Holder: "another host (it took the lease first)"}
		} else if err != nil {
			return err
		}
		l.logf("lease %s: taken (it was new)", l.Key)
		return nil
	case err != nil:
		return err
	}
	who := holderOf(string(body))
	if who == l.Holder || who == released {
		if err := l.put(ctx, etag); errors.Is(err, errPrecondition) {
			return ErrLeaseHeld{Holder: "another host (it took the lease first)"}
		} else if err != nil {
			return err
		}
		l.logf("lease %s: taken (it was %s)", l.Key, map[bool]string{true: "ours already", false: "given back"}[who == l.Holder])
		return nil
	}
	l.logf("lease %s: held by %s; watching it for %s", l.Key, who, l.ttl())
	start := l.now()
	for l.now().Sub(start) < l.ttl() {
		if err := l.sleep(ctx, l.ttl()/10); err != nil {
			return err
		}
		nb, ne, err := l.Store.Get(ctx, l.Key)
		if errors.Is(err, errNoObject) {
			return l.Acquire(ctx) // deleted meanwhile: start over
		}
		if err != nil {
			return err
		}
		if ne != etag {
			if holderOf(string(nb)) == released {
				return l.Acquire(ctx)
			}
			return ErrLeaseHeld{Holder: holderOf(string(nb))}
		}
	}
	if err := l.put(ctx, etag); errors.Is(err, errPrecondition) {
		return ErrLeaseHeld{Holder: "another host (it took the lease first)"}
	} else if err != nil {
		return err
	}
	l.logf("lease %s: taken over from %s (not renewed for %s)", l.Key, who, l.ttl())
	return nil
}

// Renew writes the lease again, if it is still ours. A renewal whose answer was lost (it was
// written, the ETag never came back) is recognized by its body. Taken over: errLeaseLost.
func (l *Lease) Renew(ctx context.Context) error {
	sent := l.next()
	etag, err := l.Store.Put(ctx, l.Key, []byte(sent), l.etag)
	if err == nil {
		l.etag, l.body, l.pending, l.last = etag, sent, "", l.now()
		return nil
	}
	if !errors.Is(err, errPrecondition) {
		l.pending = sent
		return err
	}
	body, etag, gerr := l.Store.Get(ctx, l.Key)
	if gerr != nil && !errors.Is(gerr, errNoObject) {
		return gerr
	}
	if gerr == nil && l.pending != "" && string(body) == l.pending {
		// Ours: a renewal went through and its answer was lost. Renew from it.
		l.etag, l.body, l.pending = etag, string(body), ""
		return l.Renew(ctx)
	}
	return fmt.Errorf("%w: the lease is now %s's", errLeaseLost, holderOf(string(body)))
}

// Hold renews the lease every Fence/4 until ctx ends (nil) or it is lost: taken over, or not
// renewed for Fence. Then it answers why, at once: the caller must fence.
func (l *Lease) Hold(ctx context.Context) error {
	if l.last.IsZero() {
		l.last = l.now()
	}
	every := l.fence() / 4
	for {
		if err := l.sleep(ctx, every); err != nil {
			return nil
		}
		rctx, cancel := context.WithTimeout(ctx, every)
		err := l.Renew(rctx)
		cancel()
		if ctx.Err() != nil {
			return nil
		}
		if errors.Is(err, errLeaseLost) {
			return err
		}
		if err != nil {
			l.logf("lease %s: renewing failed: %v", l.Key, err)
		}
		if since := l.now().Sub(l.last); since >= l.fence() {
			return fmt.Errorf("%w: not renewed for %s (last error: %v)", errLeaseLost, since.Round(time.Millisecond), err)
		}
	}
}

// Release gives the lease back, so the next host takes it at once. Not ours any more: nothing.
func (l *Lease) Release(ctx context.Context) error {
	body := released + " " + strconv.FormatInt(time.Now().UnixNano(), 10)
	if _, err := l.Store.Put(ctx, l.Key, []byte(body), l.etag); err != nil && !errors.Is(err, errPrecondition) {
		return err
	}
	return nil
}
