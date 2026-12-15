package juicefs

import "syscall"

// childAttr: the kernel kills the child when the keeper's thread that started it ends (the keeper
// starts its children from its locked main thread, which lives as long as it does); and each
// child is a process group of its own, which a signal reaches whole (execProc.Signal).
func childAttr() *syscall.SysProcAttr {
	return &syscall.SysProcAttr{Pdeathsig: syscall.SIGKILL, Setpgid: true}
}

// unmountDir is umount(2); detach: MNT_DETACH, at once even when busy.
func unmountDir(dir string, detach bool) error {
	flags := 0
	if detach {
		flags = syscall.MNT_DETACH
	}
	return syscall.Unmount(dir, flags)
}

// signalGroup signals the child's whole process group: whatever it started goes with it.
func signalGroup(pid int, s syscall.Signal) error { return syscall.Kill(-pid, s) }
