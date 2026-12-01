package juicefs

import (
	"context"
	"strings"
	"testing"
	"time"
)

// hangRunner is the fake whose juicefs status never ends for one metadata URL (a stalled
// database), until the call's deadline kills it.
type hangRunner struct {
	*fakeRunner
	hang string
}

func (h hangRunner) Status(ctx context.Context, fs FS) (bool, error) {
	if fs.Metadata == h.hang {
		<-ctx.Done()
		return false, ctx.Err()
	}
	return h.fakeRunner.Status(ctx, fs)
}

// K-041: a juicefs command that never ends is killed at the call's deadline, and the call says
// so; meanwhile another file system's calls, and a delete's bookkeeping, go on (no lock is held across a
// command).
func TestAStalledCommandHoldsUpNothingElse(t *testing.T) {
	const stalledMeta = "postgres://juicefs@10.63.0.2:5432/juicefs"
	p := New(testConfig(t), hangRunner{newFakeRunner(), stalledMeta})
	p.CallTimeout = 2 * time.Second
	done := make(chan error, 1)
	start := time.Now()
	go func() {
		v := vol("uid-1/data", 1<<30)
		v.Parameters = map[string]string{ParamMetadataURL: stalledMeta, ParamBucket: "https://s3.example.com/b"}
		_, err := p.EnsureVolume(context.Background(), v)
		done <- err
	}()
	time.Sleep(100 * time.Millisecond)
	if _, err := p.EnsureVolume(context.Background(), vol("uid-2/data", 1<<30)); err != nil {
		t.Fatalf("the other file system: %v", err)
	}
	_ = p.DeleteVolume(context.Background(), ref("volumes/uid-9/none")) // takes p.mu
	if took := time.Since(start); took > time.Second {
		t.Fatalf("the other file system waited %v behind the stalled one", took)
	}
	err := <-done
	if took := time.Since(start); err == nil || !strings.Contains(err.Error(), "gave up") || took > 4*time.Second {
		t.Fatalf("the stalled call: %v after %v", err, took)
	}
	t.Logf("stalled file system: %v", err)
}
