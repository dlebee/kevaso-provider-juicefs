package juicefs

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"syscall"
	"time"

	"kevaso.com/core/sdk/driver"
	"kevaso.com/core/sdk/ksi"
)

// The node side of the replicated driver: a keeper per mounted volume (keeper.go). MountVolume
// starts one and waits until the volume is mounted (taking over a dead host's lease takes
// LeaseTTL); UnmountVolume unmounts it and waits for its keeper to finish.

// DefaultLitestream is the litestream command (on PATH).
const DefaultLitestream = "litestream"

func (n *Node) stateDir() string {
	if n.StateDir != "" {
		return n.StateDir
	}
	return DefaultStateDir
}

// volumeDir is a replicated volume's folder on this host.
func (n *Node) volumeDir(name string) string { return filepath.Join(n.stateDir(), "replicated", name) }

func (n *Node) mountReplicated(ctx context.Context, m ksi.NodeMount) error {
	if _, err := checkReplicatedHandle(m.Handle); err != nil {
		return err
	}
	id, _ := checkReplicatedHandle(m.Handle)
	dir, err := n.checkPath(m.Path)
	if err != nil {
		return err
	}
	if _, err := ReplicatedFrom(m.Parameters, m.Secrets); err != nil {
		return err
	}
	name := VolumeName(id)
	vdir := n.volumeDir(name)
	alive := keeperAlive(vdir)
	mounted, err := n.Run.Mounted(dir)
	if err != nil {
		return err
	}
	switch {
	case alive && mounted:
		return nil
	case alive:
		return fmt.Errorf("volume %s is being mounted or unmounted on this host: %w", m.Handle, driver.ErrInProgress)
	case mounted:
		// A mount with no keeper is dead (its juicefs went with its keeper): let it go first.
		n.logf("volume %s: a mount at %s with no keeper: detaching it", m.Handle, dir)
		if err := n.unmount(dir, true); err != nil {
			return err
		}
	}
	if err := os.MkdirAll(vdir, 0o700); err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(vdir, "path"), []byte(dir), 0o600); err != nil {
		return err
	}
	holder, err := os.Hostname()
	if err != nil {
		return err
	}
	spec := KeepSpec{ID: id, Path: dir, Parameters: m.Parameters, Secrets: m.Secrets, Holder: holder, Dir: vdir,
		JuiceFS: n.JuiceFSBinary, Litestream: n.LitestreamBinary}
	if spec.JuiceFS == "" {
		spec.JuiceFS = DefaultBinary
	}
	if spec.Litestream == "" {
		spec.Litestream = DefaultLitestream
	}
	timeout := n.CallTimeout
	if timeout <= 0 {
		timeout = DefaultCallTimeout
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	keep := n.Keep
	if keep == nil {
		keep = SpawnKeeper
	}
	if err := keep(ctx, spec); err != nil {
		var held ErrLeaseHeld
		if errors.As(err, &held) {
			return fmt.Errorf("volume %s: %w: %w", m.Handle, err, driver.ErrInProgress)
		}
		return fmt.Errorf("volume %s: %w", m.Handle, err)
	}
	n.logf("volume %s (%s): mounted at %s, its keeper running", m.Handle, name, dir)
	return nil
}

func (n *Node) unmount(dir string, detach bool) error {
	if n.Unmount != nil {
		return n.Unmount(dir, detach)
	}
	return unmountDir(dir, detach)
}

// keeperFor is the folder of the replicated volume mounted at dir on this host, if any.
func (n *Node) keeperFor(dir string) string {
	paths, _ := filepath.Glob(filepath.Join(n.stateDir(), "replicated", "*", "path"))
	for _, p := range paths {
		if b, err := os.ReadFile(p); err == nil && string(b) == dir {
			return filepath.Dir(p)
		}
	}
	return ""
}

// waitKeeper waits for the keeper of the volume at dir to finish (it ships the last changes and
// gives the lease back after the unmount); still going at the deadline: ErrInProgress.
func (n *Node) waitKeeper(ctx context.Context, dir string) error {
	vdir := n.keeperFor(dir)
	if vdir == "" {
		return nil
	}
	if m, err := n.Run.Mounted(dir); err == nil && !m && keeperAlive(vdir) {
		// Not mounted yet (still taking the lease, restoring): tell it to give up.
		if b, err := os.ReadFile(filepath.Join(vdir, "keeper.pid")); err == nil {
			if pid, err := strconv.Atoi(string(b)); err == nil && pid > 1 {
				_ = syscall.Kill(pid, syscall.SIGTERM)
			}
		}
	}
	wait := n.KeeperWait
	if wait <= 0 {
		wait = 30 * time.Second
	}
	deadline := time.Now().Add(wait)
	for keeperAlive(vdir) {
		if time.Now().After(deadline) {
			return fmt.Errorf("%s: unmounted, its keeper still finishing: %w", dir, driver.ErrInProgress)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(100 * time.Millisecond):
		}
	}
	return nil
}

// SpawnKeeper starts a keeper process (this program's keep command), detached from the node side
// (its own session: a restart of the node side leaves it), hands it spec on its standard input,
// and waits until it says the volume is mounted, or why not. Given up on, it is stopped.
func SpawnKeeper(ctx context.Context, spec KeepSpec) error {
	exe, err := os.Executable()
	if err != nil {
		return err
	}
	in, err := json.Marshal(spec)
	if err != nil {
		return err
	}
	logPath := filepath.Join(spec.Dir, "keeper.log")
	_ = os.Rename(logPath, logPath+".1")
	lf, err := os.OpenFile(logPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		return err
	}
	defer func() { _ = lf.Close() }()
	rd, wr, err := os.Pipe()
	if err != nil {
		return err
	}
	defer func() { _ = rd.Close() }()
	c := exec.Command(exe, "keep")
	c.Stdin = strings.NewReader(string(in))
	c.Stdout, c.Stderr = lf, lf
	c.ExtraFiles = []*os.File{wr} // fd 3: the keeper's answer
	c.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
	c.Dir = spec.Dir
	if err := c.Start(); err != nil {
		_ = wr.Close()
		return err
	}
	_ = wr.Close()
	go func() { _ = c.Wait() }()
	answer := make(chan string, 1)
	go func() {
		// One line: the keeper's children (Litestream, juicefs) outlive the answer, so the pipe may
		// never reach its end.
		b, _ := bufio.NewReader(io.LimitReader(rd, 64<<10)).ReadString('\n')
		answer <- strings.TrimSpace(b)
	}()
	select {
	case a := <-answer:
		switch {
		case a == "ok":
			return nil
		case strings.HasPrefix(a, "held "):
			return ErrLeaseHeld{Holder: strings.TrimPrefix(a, "held ")}
		case a == "":
			return fmt.Errorf("its keeper exited without an answer (its log: %s)", logPath)
		default:
			return errors.New(a)
		}
	case <-ctx.Done():
		_ = c.Process.Signal(syscall.SIGTERM)
		return fmt.Errorf("not mounted in time (its keeper is told to stop; its log: %s): %w", logPath, ctx.Err())
	}
}

// keeperAnswer is the keeper's answer pipe (fd 3), closed on exec: its children must not hold it.
func keeperAnswer() *os.File {
	syscall.CloseOnExec(3)
	return os.NewFile(3, "answer")
}

// KeepMain is the keep command: a keeper for the volume its standard input names (KeepSpec),
// answering on fd 3 "ok", "held HOST" or the error. Its exit code: 0 unmounted, 3 fenced, 1 not
// mounted.
func KeepMain() int {
	runtime.LockOSThread() // the parent-death signal follows the thread that started the children
	lg := log.New(os.Stderr, "", log.LstdFlags|log.Lmicroseconds)
	answer := keeperAnswer()
	var spec KeepSpec
	if err := json.NewDecoder(bufio.NewReader(os.Stdin)).Decode(&spec); err != nil {
		_, _ = fmt.Fprintf(answer, "keeper: reading its spec: %v", err)
		return 1
	}
	lock, err := lockKeeper(spec.Dir)
	if err != nil {
		_, _ = fmt.Fprintf(answer, "volume %s: another keeper runs it on this host (%v): %v", spec.ID, err, driver.ErrInProgress)
		return 1
	}
	defer func() { _ = lock.Close() }()
	_ = os.WriteFile(filepath.Join(spec.Dir, "keeper.pid"), []byte(strconv.Itoa(os.Getpid())), 0o600)
	r, err := ReplicatedFrom(spec.Parameters, spec.Secrets)
	if err != nil {
		_, _ = fmt.Fprintf(answer, "%v", err)
		return 1
	}
	s := NewS3(r.Endpoint, r.Region, r.BucketName, r.AccessKey, r.SecretKey)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	stop := make(chan struct{})
	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGTERM, syscall.SIGINT)
	go func() {
		<-sig
		cancel() // before it's mounted: give up
		close(stop)
	}()
	k := &Keeper{Spec: spec, Store: s, Procs: ExecProcs{}, Mounted: Exec{}.Mounted, Unmount: unmountDir, Stop: stop,
		Lease: &Lease{Store: s, Key: leaseKey(VolumeName(spec.ID)), Holder: spec.Holder, Log: lg.Printf},
		Log:   lg.Printf, Out: os.Stderr}
	err = k.Run(ctx, func(err error) {
		var held ErrLeaseHeld
		switch {
		case err == nil:
			_, _ = fmt.Fprint(answer, "ok\n")
		case errors.As(err, &held):
			_, _ = fmt.Fprintf(answer, "held %s\n", held.Holder)
		default:
			_, _ = fmt.Fprintf(answer, "%s\n", strings.ReplaceAll(err.Error(), "\n", " | "))
		}
		_ = answer.Close()
	})
	switch {
	case err == nil:
		return 0
	case errors.Is(err, errLeaseLost):
		return 3
	}
	lg.Printf("volume %s: %v", spec.ID, err)
	return 1
}
