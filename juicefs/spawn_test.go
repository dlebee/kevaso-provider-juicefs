package juicefs

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"
)

// The test binary is also a fake keeper: SpawnKeeper runs os.Executable() keep, which is this.
func TestMain(m *testing.M) {
	if len(os.Args) == 2 && os.Args[1] == "keep" {
		os.Exit(fakeKeeperMain())
	}
	os.Exit(m.Run())
}

// fakeKeeperMain answers as its spec's ID says: "ok" after starting a child that outlives the
// answer (as Litestream and juicefs do), "held", an error, or nothing.
func fakeKeeperMain() int {
	answer := keeperAnswer()
	var spec KeepSpec
	if err := json.NewDecoder(os.Stdin).Decode(&spec); err != nil {
		return 1
	}
	switch spec.ID {
	case "u1/ok":
		child := exec.Command("sleep", "30") // holds every fd it was given: never fd 3
		if err := child.Start(); err != nil {
			return 1
		}
		_ = os.WriteFile(filepath.Join(spec.Dir, "child.pid"), []byte(fmt.Sprint(child.Process.Pid)), 0o600)
		_, _ = fmt.Fprint(answer, "ok\n")
		_ = answer.Close()
		_ = child.Wait()
	case "u1/held":
		_, _ = fmt.Fprint(answer, "held w2\n")
	case "u1/fails":
		_, _ = fmt.Fprint(answer, "litestream restore: exit 1\n")
	case "u1/slow":
		time.Sleep(30 * time.Second)
	}
	return 0
}

func spawnSpec(t *testing.T, id string) KeepSpec {
	return KeepSpec{ID: id, Dir: t.TempDir()}
}

// The node side gets the keeper's answer as soon as it is given, even while the keeper's
// children (which outlive it) run: the answer pipe is closed on exec, and one line is read.
func TestSpawnKeeper(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("no keeper on Windows")
	}
	ctx := context.Background()
	sp := spawnSpec(t, "u1/ok")
	start := time.Now()
	if err := SpawnKeeper(ctx, sp); err != nil {
		t.Fatal(err)
	}
	if d := time.Since(start); d > 10*time.Second {
		t.Fatalf("answer after %s: held up by the keeper's child", d)
	}
	t.Cleanup(func() {
		if b, err := os.ReadFile(filepath.Join(sp.Dir, "child.pid")); err == nil {
			_ = exec.Command("kill", strings.TrimSpace(string(b))).Run()
		}
	})
	if _, err := os.Stat(filepath.Join(sp.Dir, "keeper.log")); err != nil {
		t.Fatalf("no keeper.log: %v", err)
	}

	var held ErrLeaseHeld
	if err := SpawnKeeper(ctx, spawnSpec(t, "u1/held")); !errors.As(err, &held) || held.Holder != "w2" {
		t.Fatalf("held: %v", err)
	}
	if err := SpawnKeeper(ctx, spawnSpec(t, "u1/fails")); err == nil || !strings.Contains(err.Error(), "litestream restore") {
		t.Fatalf("fails: %v", err)
	}
	if err := SpawnKeeper(ctx, spawnSpec(t, "u1/none")); err == nil || !strings.Contains(err.Error(), "without an answer") {
		t.Fatalf("no answer: %v", err)
	}
	cctx, cancel := context.WithTimeout(ctx, 300*time.Millisecond)
	defer cancel()
	if err := SpawnKeeper(cctx, spawnSpec(t, "u1/slow")); err == nil || !strings.Contains(err.Error(), "not mounted in time") {
		t.Fatalf("slow: %v", err)
	}
}
