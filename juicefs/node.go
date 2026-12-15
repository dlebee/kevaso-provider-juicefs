package juicefs

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"kevaso.com/core/sdk/ksi"
)

// Node is the node side, on each worker: it mounts a volume's folder of the StorageClass's file
// system at the path kevasod gives (below kevasod's volumes folder only), with the StorageClass's secret
// in juicefs's environment, and unmounts it when the silo leaves. kevasod hands the folder to the
// container; nothing else crosses into the silo.
type Node struct {
	Config
	Run Runner
	// CallTimeout bounds each juicefs command (default DefaultCallTimeout), as on the controller side.
	CallTimeout time.Duration
	Log         func(string, ...any)
	// Keep starts a replicated volume's keeper and waits until it is mounted (default
	// SpawnKeeper); Unmount unmounts a dead mount (default umount(2)); KeeperWait is how long
	// UnmountVolume waits for a keeper to finish (default 30 s). Tests replace them.
	Keep       func(ctx context.Context, spec KeepSpec) error
	Unmount    func(dir string, detach bool) error
	KeeperWait time.Duration
}

// NewNode returns the node side.
func NewNode(cfg Config, run Runner) *Node {
	return &Node{Config: cfg, Run: run}
}

func (n *Node) logf(f string, a ...any) {
	if n.Log != nil {
		n.Log(f, a...)
	}
}

// MountClasses implements ksi.Node.
func (n *Node) MountClasses(context.Context) ([]ksi.Class, error) { return classes(), nil }

func (n *Node) volumesDir() string {
	if n.VolumesDir != "" {
		return n.VolumesDir
	}
	return DefaultVolumesDir
}

// checkPath accepts only a folder below kevasod's volumes folder: the node side mounts as root,
// so it never mounts over anything else.
func (n *Node) checkPath(p string) (string, error) {
	base := filepath.Clean(n.volumesDir())
	c := filepath.Clean(p)
	if !filepath.IsAbs(p) || c != p || !strings.HasPrefix(c, base+string(filepath.Separator)) {
		return "", fmt.Errorf("path %q: not below %s", p, base)
	}
	return c, nil
}

// MountVolume implements ksi.Node.
func (n *Node) MountVolume(ctx context.Context, m ksi.NodeMount) error {
	if m.Class == Driver && isReplicated(m.Parameters) {
		return n.mountReplicated(ctx, m)
	}
	if err := driverOf(m.Class); err != nil {
		return err
	}
	if err := checkHandle(m.Handle); err != nil {
		return err
	}
	dir, err := n.checkPath(m.Path)
	if err != nil {
		return err
	}
	fs, err := ParamsFrom(m.Parameters)
	if err != nil {
		return err
	}
	if mounted, err := n.Run.Mounted(dir); err != nil {
		return err
	} else if mounted {
		return nil
	}
	// The mount point, and the silo's folder above it. The VMM does not walk these.
	// Its unit hides /var/lib/kevaso behind a tmpfs and bind-mounts only this path,
	// and once juicefs is mounted the mode of that path is the volume folder's in
	// the file system (volumeDirMode), which is what kevaso-vmm traverses.
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	ctx, cancel := bound(ctx, n.CallTimeout)
	defer cancel()
	o := MountOptions{Subdir: m.Handle, CacheDir: filepath.Join(DefaultCacheDir, fs.Key()), CacheSizeMiB: fs.CacheSizeMiB}
	if err := n.Run.Mount(ctx, fs.FS, dir, o); err != nil {
		return timedOut(ctx, "juicefs mount", err)
	}
	n.logf("file system %s (%s): mounted %s at %s", fs.Name, fs.Key(), m.Handle, dir)
	return nil
}

// UnmountVolume implements ksi.Node: it needs no parameters, only the path.
func (n *Node) UnmountVolume(ctx context.Context, m ksi.NodeMount) error {
	dir, err := n.checkPath(m.Path)
	if err != nil {
		return err
	}
	ctx, cancel := bound(ctx, n.CallTimeout)
	defer cancel()
	mounted, err := n.Run.Mounted(dir)
	if err != nil {
		return err
	}
	if mounted {
		if err := n.Run.Umount(ctx, dir); err != nil {
			return timedOut(ctx, "juicefs umount", err)
		}
		n.logf("unmounted %s", dir)
	}
	// A replicated volume's keeper ships the last changes and gives the lease back: done once
	// it has, so the next host takes the lease at once.
	return n.waitKeeper(ctx, dir)
}

var _ ksi.Node = (*Node)(nil)
