package juicefs

import "syscall"

// childAttr: the kernel kills the child when the keeper's thread that started it ends (the keeper
// starts its children from its locked main thread, which lives as long as it does).
func childAttr() *syscall.SysProcAttr {
	return &syscall.SysProcAttr{Pdeathsig: syscall.SIGKILL}
}

// unmountDir is umount(2); detach: MNT_DETACH, at once even when busy.
func unmountDir(dir string, detach bool) error {
	flags := 0
	if detach {
		flags = syscall.MNT_DETACH
	}
	return syscall.Unmount(dir, flags)
}
