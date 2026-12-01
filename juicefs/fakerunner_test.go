package juicefs

import (
	"context"
	"fmt"
	"strings"
	"sync"
)

// fakeRunner plays the juicefs command: file systems formatted or not, mounts by folder. It
// records every call, and the environment each one got, to check credentials stay out of argv.
type fakeRunner struct {
	mu        sync.Mutex
	formatted map[string]bool   // metadata URL → formatted
	mounts    map[string]string // dir → subdir
	opts      map[string]MountOptions
	quotas    map[string]int64 // metadata URL + path → GiB
	calls     []string
	envs      [][]string
	fail      map[string]error // by call name: status, format, mount, umount
	// gcStarted gets a value as each gc begins; gcGate, when set, holds each gc until it's read.
	gcStarted chan struct{}
	gcGate    chan struct{}
}

func newFakeRunner() *fakeRunner {
	return &fakeRunner{formatted: map[string]bool{}, mounts: map[string]string{}, opts: map[string]MountOptions{}, quotas: map[string]int64{}, fail: map[string]error{}}
}

func (f *fakeRunner) record(env []string, call string, args ...any) error {
	f.calls = append(f.calls, strings.TrimSpace(call+" "+fmt.Sprint(args...)))
	f.envs = append(f.envs, env)
	return f.fail[call]
}

func (f *fakeRunner) Status(_ context.Context, fs FS) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.record(fs.Env, "status", fs.Metadata); err != nil {
		return false, err
	}
	return f.formatted[fs.Metadata], nil
}

func (f *fakeRunner) Format(_ context.Context, fs FS) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.record(fs.Env, "format", fs.Metadata+" "+fs.Name); err != nil {
		return err
	}
	f.formatted[fs.Metadata] = true
	return nil
}

func (f *fakeRunner) Mount(_ context.Context, fs FS, dir string, o MountOptions) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.record(fs.Env, "mount", dir+" "+o.Subdir); err != nil {
		return err
	}
	if !f.formatted[fs.Metadata] {
		return fmt.Errorf("juicefs mount: database is not formatted")
	}
	f.mounts[dir] = o.Subdir
	f.opts[dir] = o
	return nil
}

func (f *fakeRunner) Umount(_ context.Context, dir string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.record(nil, "umount", dir); err != nil {
		return err
	}
	delete(f.mounts, dir)
	return nil
}

func (f *fakeRunner) Mounted(dir string) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	_, ok := f.mounts[dir]
	return ok, nil
}

func (f *fakeRunner) Quota(_ context.Context, fs FS, dir string) (int64, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.record(fs.Env, "quota-get", dir); err != nil {
		return 0, err
	}
	return f.quotas[fs.Metadata+dir], nil
}

func (f *fakeRunner) SetQuota(_ context.Context, fs FS, dir string, gib int64) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.record(fs.Env, "quota", dir, " ", gib); err != nil {
		return err
	}
	if !f.formatted[fs.Metadata] {
		return fmt.Errorf("juicefs quota: database is not formatted")
	}
	f.quotas[fs.Metadata+dir] = gib
	return nil
}

func (f *fakeRunner) quota(dir string) int64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.quotas[testMeta+dir]
}

func (f *fakeRunner) count(prefix string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	n := 0
	for _, c := range f.calls {
		if strings.HasPrefix(c, prefix) {
			n++
		}
	}
	return n
}

// gcOut is what the fake juicefs gc --delete prints (JuiceFS 1.4's lines).
const gcOut = `2026/12/01 02:39:35.706072 juicefs[2588] <INFO>: Meta address: postgres://juicefs:****@192.168.136.84:5432/juicefs [NewClient@interface.go:645]
2026/12/01 02:39:35.971405 juicefs[2588] <INFO>: scanned 19 objects, 0 valid, 0 pending delete (0 bytes), 0 compacted (0 bytes), 19 leaked (79691776 bytes), 0 delslices (0 bytes), 0 delfiles (0 bytes), 0 skipped (0 bytes) [gc@gc.go:386]
2026/12/01 02:39:35.971491 juicefs[2588] <INFO>: flush session 0: [FlushSession@base.go:1027]`

func (f *fakeRunner) GC(_ context.Context, fs FS) (string, error) {
	f.mu.Lock()
	err := f.record(fs.Env, "gc", fs.Metadata)
	started, gate := f.gcStarted, f.gcGate
	f.mu.Unlock()
	if started != nil {
		started <- struct{}{}
	}
	if gate != nil {
		<-gate
	}
	if err != nil {
		return "", err
	}
	return gcOut, nil
}

var _ Runner = (*fakeRunner)(nil)
