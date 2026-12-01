package juicefs

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

type logs struct {
	mu    sync.Mutex
	lines []string
}

func (l *logs) log(f string, a ...any) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.lines = append(l.lines, fmt.Sprintf(f, a...))
}

func (l *logs) all() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return strings.Join(l.lines, "\n")
}

func ensure(t *testing.T, p *Provider, id string) string {
	t.Helper()
	st, err := p.EnsureVolume(context.Background(), vol(id, 1<<30))
	if err != nil {
		t.Fatal(err)
	}
	return st.Handle
}

// Deletes close together share one juicefs gc --delete of their file system, run after the
// deletes answered, with the file system's credentials in its environment only; what it removed
// is logged, never the rest of its output (the metadata address).
func TestDeletesCloseTogetherShareOneGC(t *testing.T) {
	ctx := context.Background()
	run := newFakeRunner()
	var l logs
	p := New(testConfig(t), run)
	p.Log, p.GCDelay, p.GCAgain = l.log, 300*time.Millisecond, -1
	a, b := ensure(t, p, "0123456789abcdef0123456789abcdef/a"), ensure(t, p, "0123456789abcdef0123456789abcdef/b")
	for _, h := range []string{a, b} {
		if err := p.DeleteVolume(ctx, ref(h)); err != nil {
			t.Fatal(err)
		}
	}
	if n := run.count("gc"); n != 0 {
		t.Fatalf("%d gc runs before the delay: a delete waits for none", n)
	}
	p.gcRuns.Wait()
	if n := run.count("gc"); n != 1 {
		t.Fatalf("%d gc runs for two deletes close together, want 1", n)
	}
	run.mu.Lock()
	i := slices.Index(run.calls, "gc "+testMeta)
	env := strings.Join(run.envs[i], " ")
	run.mu.Unlock()
	if i < 0 || !strings.Contains(env, "s3cr3t-secret") || !strings.Contains(env, "s3cr3t-meta") {
		t.Fatalf("gc call %d, env %q: want the file system's credentials in its environment", i, env)
	}
	out := l.all()
	if !strings.Contains(out, "gc after a delete: scanned 19 objects, 0 valid, 0 pending delete (0 bytes), 0 compacted (0 bytes), 19 leaked (79691776 bytes)") {
		t.Fatalf("the log doesn't say what gc removed:\n%s", out)
	}
	if strings.Contains(out, "Meta address") || strings.Contains(out, "gc.go:") || strings.Contains(out, "s3cr3t") {
		t.Fatalf("the log has more of gc's output than its summary:\n%s", out)
	}
}

// A delete never waits for gc; one during a gc gets one more run after it (not one each); and a
// second run follows past gc's window (GCAgain).
func TestADeleteDuringAGCGetsOneMoreRunAndOnePastTheWindow(t *testing.T) {
	ctx := context.Background()
	run := newFakeRunner()
	run.gcStarted, run.gcGate = make(chan struct{}, 10), make(chan struct{})
	p := New(testConfig(t), run)
	p.GCDelay, p.GCAgain = -1, time.Hour
	hs := []string{
		ensure(t, p, "0123456789abcdef0123456789abcdef/a"),
		ensure(t, p, "0123456789abcdef0123456789abcdef/b"),
		ensure(t, p, "0123456789abcdef0123456789abcdef/c"),
	}
	if err := p.DeleteVolume(ctx, ref(hs[0])); err != nil {
		t.Fatal(err)
	}
	select {
	case <-run.gcStarted: // running, held: the delete answered all the same
	case <-time.After(5 * time.Second):
		t.Fatal("no gc after the delete")
	}
	for _, h := range hs[1:] {
		if err := p.DeleteVolume(ctx, ref(h)); err != nil {
			t.Fatalf("a delete while gc runs: %v", err)
		}
	}
	close(run.gcGate)
	p.gcRuns.Wait()
	if n := run.count("gc"); n != 2 {
		t.Fatalf("%d gc runs: want the first and one more for the two deletes during it", n)
	}

	// Past the window: one more run of its own.
	run2 := newFakeRunner()
	p2 := New(testConfig(t), run2)
	p2.GCDelay, p2.GCAgain = -1, 200*time.Millisecond
	if err := p2.DeleteVolume(ctx, ref(ensure(t, p2, "0123456789abcdef0123456789abcdef/a"))); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for run2.count("gc") < 2 && time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
	}
	p2.gcRuns.Wait()
	if n := run2.count("gc"); n != 2 {
		t.Fatalf("%d gc runs, want 2: soon after the delete, and past gc's window", n)
	}
}

// juicefs gc's command: --delete, the metadata URL, the credentials in its environment only; a
// failing gc is logged, and nothing else happens.
func TestExecGCAndItsFailure(t *testing.T) {
	var got []string
	var gotEnv []string
	e := Exec{Command: func(_ context.Context, name string, args, env []string) ([]byte, int, error) {
		got, gotEnv = append([]string{name}, args...), env
		return []byte(gcOut), 0, nil
	}}
	fs, err := ParamsFrom(testParams, testSecrets)
	if err != nil {
		t.Fatal(err)
	}
	out, err := e.GC(context.Background(), fs.FS)
	if err != nil || !slices.Equal(got, []string{"juicefs", "gc", "--delete", testMeta}) || !strings.Contains(strings.Join(gotEnv, " "), "s3cr3t-meta") {
		t.Fatalf("gc ran %v (env %v): %v", got, gotEnv, err)
	}
	if s := GCSummary(out); s != "scanned 19 objects, 0 valid, 0 pending delete (0 bytes), 0 compacted (0 bytes), 19 leaked (79691776 bytes), 0 delslices (0 bytes), 0 delfiles (0 bytes), 0 skipped (0 bytes)" {
		t.Fatalf("summary %q", s)
	}
	if s := GCSummary("nothing useful"); s != "it printed no summary" {
		t.Fatalf("no summary: %q", s)
	}

	run := newFakeRunner()
	run.fail["gc"] = fmt.Errorf("juicefs gc: exit 1: the bucket refused")
	var l logs
	p := New(testConfig(t), run)
	p.Log, p.GCDelay, p.GCAgain = l.log, -1, -1
	if err := p.DeleteVolume(context.Background(), ref(ensure(t, p, "0123456789abcdef0123456789abcdef/a"))); err != nil {
		t.Fatal(err)
	}
	p.gcRuns.Wait()
	if !strings.Contains(l.all(), "gc after a delete: juicefs gc: exit 1: the bucket refused") {
		t.Fatalf("a failed gc isn't logged:\n%s", l.all())
	}
}
