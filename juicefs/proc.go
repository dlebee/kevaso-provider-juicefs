package juicefs

import (
	"bytes"
	"context"
	"io"
	"os"
	"os/exec"
	"syscall"
)

// ExecProcs is Procs with os/exec. Started commands get the parent-death signal where the
// system has one (Linux): if the keeper dies, so do its Litestream and its juicefs.
type ExecProcs struct{}

// Run implements Procs.
func (ExecProcs) Run(ctx context.Context, bin string, args, env []string) ([]byte, int, error) {
	return runCommand(ctx, bin, args, env)
}

type execProc struct {
	cmd  *exec.Cmd
	done chan struct{}
}

func (p *execProc) Done() <-chan struct{} { return p.done }

// Signal signals the child's process group (on Linux; elsewhere the child).
func (p *execProc) Signal(s os.Signal) error {
	sig, ok := s.(syscall.Signal)
	if !ok {
		return p.cmd.Process.Signal(s)
	}
	return signalGroup(p.cmd.Process.Pid, sig)
}

// Start implements Procs.
func (ExecProcs) Start(bin string, args, env []string, log io.Writer) (Proc, error) {
	c := exec.Command(bin, args...)
	c.Env = append([]string{"PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin", "LANG=C.UTF-8"}, env...)
	if log == nil {
		log = io.Discard
	}
	c.Stdout, c.Stderr = log, log
	c.Stdin = bytes.NewReader(nil)
	c.SysProcAttr = childAttr()
	if err := c.Start(); err != nil {
		return nil, err
	}
	p := &execProc{cmd: c, done: make(chan struct{})}
	go func() { _ = c.Wait(); close(p.done) }()
	return p, nil
}

// keeperAlive reports whether a keeper holds the volume folder's lock (it does for its whole
// life; the kernel lets go of it when the process ends, however it ends).
func keeperAlive(dir string) bool {
	f, err := os.OpenFile(lockFile(dir), os.O_RDWR, 0)
	if err != nil {
		return false
	}
	defer func() { _ = f.Close() }()
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		return true
	}
	_ = syscall.Flock(int(f.Fd()), syscall.LOCK_UN)
	return false
}

// lockKeeper takes the volume folder's lock for this process's life; held: a keeper runs already.
func lockKeeper(dir string) (*os.File, error) {
	f, err := os.OpenFile(lockFile(dir), os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		return nil, err
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		_ = f.Close()
		return nil, err
	}
	return f, nil
}

func lockFile(dir string) string { return dir + "/keeper.lock" }
