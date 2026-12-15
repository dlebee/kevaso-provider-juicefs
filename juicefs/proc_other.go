//go:build !linux

package juicefs

import "syscall"

// childAttr: no parent-death signal off Linux (the provider runs on Linux; this builds tests).
func childAttr() *syscall.SysProcAttr { return nil }

func unmountDir(dir string, _ bool) error { return syscall.Unmount(dir, 0) }

func signalGroup(pid int, s syscall.Signal) error { return syscall.Kill(pid, s) }
