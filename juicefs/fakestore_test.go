package juicefs

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"
)

// fakeStore is a bucket in memory that honours conditional writes like S3 (E063, E064): ETags
// change with every write. fail makes a call fail (by name: get, put, list, delete); noCond makes
// it a bucket that ignores conditions (the probe must refuse it).
type fakeStore struct {
	mu      sync.Mutex
	objs    map[string][]byte
	etags   map[string]string
	n       int
	fail    map[string]error
	noCond  bool
	calls   map[string]int
	lostAck bool            // the next put is written but answers an error (its answer lost)
	hang    map[string]bool // a get of this key waits for its context to end (a bucket not answering)
}

func newFakeStore() *fakeStore {
	return &fakeStore{objs: map[string][]byte{}, etags: map[string]string{}, fail: map[string]error{}, calls: map[string]int{}}
}

func (f *fakeStore) Get(ctx context.Context, key string) ([]byte, string, error) {
	f.mu.Lock()
	if f.hang[key] {
		f.mu.Unlock()
		<-ctx.Done()
		return nil, "", ctx.Err()
	}
	defer f.mu.Unlock()
	f.calls["get"]++
	if err := f.fail["get"]; err != nil {
		return nil, "", err
	}
	b, ok := f.objs[key]
	if !ok {
		return nil, "", errNoObject
	}
	return slices.Clone(b), f.etags[key], nil
}

func (f *fakeStore) Put(_ context.Context, key string, body []byte, ifMatch string) (string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls["put"]++
	if err := f.fail["put"]; err != nil {
		return "", err
	}
	_, exists := f.objs[key]
	if !f.noCond {
		if ifMatch == "" && exists || ifMatch != "" && (!exists || f.etags[key] != ifMatch) {
			return "", errPrecondition
		}
	}
	f.n++
	f.objs[key] = slices.Clone(body)
	f.etags[key] = fmt.Sprintf(`"e%d"`, f.n)
	if f.lostAck {
		f.lostAck = false
		return "", context.DeadlineExceeded
	}
	return f.etags[key], nil
}

func (f *fakeStore) List(_ context.Context, prefix string, max int) ([]string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls["list"]++
	if err := f.fail["list"]; err != nil {
		return nil, err
	}
	var keys []string
	for k := range f.objs {
		if strings.HasPrefix(k, prefix) {
			keys = append(keys, k)
		}
	}
	slices.Sort(keys)
	if max > 0 && len(keys) > max {
		keys = keys[:max]
	}
	return keys, nil
}

func (f *fakeStore) Delete(_ context.Context, keys []string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls["delete"]++
	if err := f.fail["delete"]; err != nil {
		return err
	}
	for _, k := range keys {
		delete(f.objs, k)
		delete(f.etags, k)
	}
	return nil
}

func (f *fakeStore) body(key string) string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return string(f.objs[key])
}

func (f *fakeStore) set(key, body string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.n++
	f.objs[key] = []byte(body)
	f.etags[key] = fmt.Sprintf(`"e%d"`, f.n)
}

func (f *fakeStore) keys(prefix string) []string {
	k, _ := f.List(context.Background(), prefix, 0)
	return k
}

func (f *fakeStore) setHang(key string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.hang == nil {
		f.hang = map[string]bool{}
	}
	f.hang[key] = true
}

func (f *fakeStore) setFail(call string, err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.fail[call] = err
}

var _ Store = (*fakeStore)(nil)

// fakeClock is a monotonic clock that sleeps by moving on; each sleep runs tick first (a step
// of the world: another host renewing, a bucket failing).
type fakeClock struct {
	mu   sync.Mutex
	t    time.Time
	tick func(now time.Time)
}

func newFakeClock() *fakeClock { return &fakeClock{t: time.Unix(1_800_000_000, 0)} }

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *fakeClock) Sleep(ctx context.Context, d time.Duration) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	c.mu.Lock()
	c.t = c.t.Add(d)
	now, tick := c.t, c.tick
	c.mu.Unlock()
	if tick != nil {
		tick(now)
	}
	return ctx.Err()
}
