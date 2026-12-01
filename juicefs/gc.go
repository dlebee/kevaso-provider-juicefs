package juicefs

import (
	"context"
	"regexp"
	"strings"
	"time"
)

// Garbage collection after a delete. Removing a volume's folder frees every object a file of it
// references (with --trash-days 0, at once). What it can't free are leaked objects: chunks
// uploaded by writes that never committed (the metadata database went down mid-write, a client
// was killed), which no file has, so no folder's delete finds them. juicefs gc --delete removes
// those, for the whole file system. It never touches an object modified in the last hour (its
// own safety window, JFS_GC_SKIPPEDTIME, left as it is): another volume's write still in flight
// is never mistaken for a leak. So after a delete the controller side runs gc for that file
// system in the background, never on DeleteVolume's return path: once soon (deletes close
// together share one run) and once more past the window, for what leaked shortly before.

const (
	// DefaultGCDelay is how long a delete's gc waits, so deletes close together share one run.
	DefaultGCDelay = 30 * time.Second
	// DefaultGCAgain is when the second run comes, past gc's one-hour window: what leaked just
	// before the delete is old enough to go by then.
	DefaultGCAgain = 65 * time.Minute
	// DefaultGCTimeout bounds one gc run (it lists the whole bucket).
	DefaultGCTimeout = 30 * time.Minute
)

// gcState is one file system's gc: queued (a run will start), running, and again (asked while
// running: one more run after it).
type gcState struct {
	queued, running, again bool
}

// scheduleGC asks for a gc of fs soon, and for one more past gc's window.
func (p *Provider) scheduleGC(fs Params) {
	p.kickGC(fs, p.gcDelay())
	if d := p.GCAgain; d >= 0 {
		if d == 0 {
			d = DefaultGCAgain
		}
		time.AfterFunc(d, func() { p.kickGC(fs, p.gcDelay()) })
	}
}

func (p *Provider) gcDelay() time.Duration {
	if p.GCDelay > 0 {
		return p.GCDelay
	}
	if p.GCDelay < 0 {
		return 0
	}
	return DefaultGCDelay
}

// kickGC queues one gc run of fs after delay: none if one is queued already; if one is running,
// another follows it.
func (p *Provider) kickGC(fs Params, delay time.Duration) {
	key := fs.Key()
	p.mu.Lock()
	if p.gc == nil {
		p.gc = map[string]*gcState{}
	}
	st := p.gc[key]
	if st == nil {
		st = &gcState{}
		p.gc[key] = st
	}
	switch {
	case st.queued:
		p.mu.Unlock()
		return
	case st.running:
		st.again = true
		p.mu.Unlock()
		return
	}
	st.queued = true
	p.gcRuns.Add(1)
	p.mu.Unlock()
	go func() {
		defer p.gcRuns.Done()
		time.Sleep(delay)
		for {
			p.mu.Lock()
			st.queued, st.running, st.again = false, true, false
			p.mu.Unlock()
			p.runGC(fs)
			p.mu.Lock()
			st.running = false
			more := st.again && !st.queued
			if more {
				st.again = false
			}
			p.mu.Unlock()
			if !more {
				return
			}
		}
	}()
}

// runGC runs juicefs gc --delete on fs and logs what it removed (its summary line only: the
// output names the metadata address, never logged whole).
func (p *Provider) runGC(fs Params) {
	t := p.GCTimeout
	if t <= 0 {
		t = DefaultGCTimeout
	}
	ctx, cancel := context.WithTimeout(context.Background(), t)
	defer cancel()
	out, err := p.Run.GC(ctx, fs.FS)
	if err != nil {
		p.logf("file system %s (%s): gc after a delete: %v", fs.Name, fs.Key(), err)
		return
	}
	p.logf("file system %s (%s): gc after a delete: %s", fs.Name, fs.Key(), GCSummary(out))
}

var gcSummary = regexp.MustCompile(`scanned \d+ objects, [^\[]*`)

// GCSummary is juicefs gc's summary: "scanned N objects, V valid, P pending delete (B bytes), …,
// L leaked (B bytes), …, S skipped (B bytes)" (with --delete, the leaked ones were deleted). Only
// that line is kept: the rest of the output names the metadata address.
func GCSummary(out string) string {
	if m := gcSummary.FindAllString(out, -1); len(m) > 0 {
		return strings.TrimSpace(m[len(m)-1])
	}
	return "it printed no summary"
}
