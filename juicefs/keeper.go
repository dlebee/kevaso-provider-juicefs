package juicefs

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"kevaso.com/core/sdk/driver"
)

// The keeper: one process per mounted replicated volume, on the host that mounts it, started by
// the node side and outliving it (a restart of the node side leaves mounts alone). In order
// (E063): take the lease → restore the metadata from the bucket (or format the file system, the
// first time) → fsck → start Litestream → mount → keep the lease. Litestream and juicefs are its
// children, killed by the kernel if it dies (Linux's parent-death signal), so a keeper can't go
// away and leave a writer behind. When the lease is lost (taken over, or not renewed for
// LeaseFence) it fences: kills both and detaches the mount at once. When the volume is unmounted
// it lets Litestream ship the last changes, stops it and gives the lease back.

// KeepSpec is what the node side hands a keeper, on its standard input (it holds the secret).
type KeepSpec struct {
	ID         string            `json:"id"`   // the volume's ID (UID/NAME)
	Path       string            `json:"path"` // where to mount it
	Parameters map[string]string `json:"parameters"`
	Secrets    map[string][]byte `json:"secrets"`
	Holder     string            `json:"holder"`     // this host, as the lease names it
	Dir        string            `json:"dir"`        // the volume's folder on this host (its metadata, logs)
	JuiceFS    string            `json:"juicefs"`    // the juicefs command
	Litestream string            `json:"litestream"` // the litestream command
}

// recordPoll is how often a keeper reads the volume's record, to apply a bigger size.
const recordPoll = 30 * time.Second

// Proc is a child process.
type Proc interface {
	Done() <-chan struct{} // closed when it has exited
	Signal(os.Signal) error
}

// Procs runs the keeper's commands. The real one is os/exec; tests use a fake.
type Procs interface {
	// Run runs a command to its end: its combined output and exit code.
	Run(ctx context.Context, bin string, args, env []string) (out []byte, code int, err error)
	// Start starts a command that runs until it's stopped, its output to log.
	Start(bin string, args, env []string, log io.Writer) (Proc, error)
}

// Keeper keeps one replicated volume mounted on this host.
type Keeper struct {
	Spec    KeepSpec
	Store   Store
	Procs   Procs
	Lease   *Lease
	Mounted func(dir string) (bool, error)
	// Unmount unmounts dir; detach: at once, even busy (MNT_DETACH), for the fence.
	Unmount func(dir string, detach bool) error
	// Stop asks the keeper to unmount the volume and leave (SIGTERM).
	Stop <-chan struct{}
	// Log is the keeper's log (its file); Out what its children write.
	Log func(string, ...any)
	Out io.Writer
	// MountWait bounds waiting for the mount to show (default 1 minute); Poll is recordPoll's
	// default; Grace is how long Litestream gets to ship the last changes after the unmount
	// (default 3 s: three of its syncs).
	MountWait, Poll, Grace time.Duration

	r    Replicated
	name string
	jfs  Proc
	ls   Proc
	gib  int64
}

func (k *Keeper) logf(f string, a ...any) {
	if k.Log != nil {
		k.Log(f, a...)
	}
}

func (k *Keeper) db() string     { return filepath.Join(k.Spec.Dir, "meta", "vol.db") }
func (k *Keeper) meta() string   { return "sqlite3://" + k.db() }
func (k *Keeper) lsConf() string { return filepath.Join(k.Spec.Dir, "litestream.yml") }
func (k *Keeper) env() []string  { return append(k.r.Env(), "AWS_REGION="+k.r.Region) }

// mountEnv is juicefs mount's: JFS_SUPERVISOR set, so the foreground mount serves the volume
// itself. Without it juicefs 1.4 forks a child that serves the mount and outlives a SIGKILL of
// its parent: the fence (and the parent-death signal) would kill the parent and leave the
// mount, a writer, running (seen on the dev setup).
func (k *Keeper) mountEnv() []string { return append(k.env(), "JFS_SUPERVISOR=1") }

// LitestreamConfig is Litestream's configuration for a volume: its metadata replicated to
// kevaso/NAME/litestream every SyncInterval. The key pair is read from Litestream's environment
// (it expands ${…}), never written in the file.
func LitestreamConfig(r Replicated, name, db string) string {
	return fmt.Sprintf(`dbs:
  - path: %s
    replica:
      type: s3
      bucket: %s
      path: %s
      endpoint: %s
      region: %s
      force-path-style: true
      sync-interval: %s
      access-key-id: ${ACCESS_KEY}
      secret-access-key: ${SECRET_KEY}
`, db, r.BucketName, litestreamPath(name), r.Endpoint, r.Region, SyncInterval)
}

// ReplicatedFormatArgs are juicefs format's arguments for a new replicated volume: trash on
// (never 0, E043), its size as the file system's capacity.
func ReplicatedFormatArgs(r Replicated, meta, name string, gib int64) []string {
	return []string{"format", "--storage", "s3", "--bucket", r.Endpoint + "/" + r.BucketName, "--trash-days", strconv.Itoa(r.TrashDays),
		"--capacity", strconv.FormatInt(gib, 10), "--no-update", meta, name}
}

// ReplicatedMountArgs are juicefs mount's, in the foreground (the keeper is its parent): the
// heartbeat at Heartbeat (E062), JuiceFS's hourly metadata backup off (Litestream is the backup),
// its own files at the root prefixed and hidden as the juicefs driver's.
func ReplicatedMountArgs(r Replicated, meta, dir, cache string) []string {
	args := []string{"mount", "--heartbeat", Heartbeat, "--backup-meta", "0", "--no-usage-report",
		"--prefix-internal", "--hide-internal", "--cache-dir", cache}
	if r.CacheSizeMiB > 0 {
		args = append(args, "--cache-size", strconv.Itoa(r.CacheSizeMiB))
	}
	return append(args, meta, dir)
}

// errNotReady wraps what kept the volume from being mounted.
func (k *Keeper) run(ctx context.Context, bin string, args ...string) ([]byte, error) {
	out, code, err := k.Procs.Run(ctx, bin, args, k.env())
	if err == nil && code != 0 {
		err = fmt.Errorf("%s %s: exit %d: %s", filepath.Base(bin), args[0], code, lastLines(out, 5))
	} else if err != nil {
		err = fmt.Errorf("%s %s: %w", filepath.Base(bin), args[0], err)
	}
	return out, err
}

// Run keeps the volume until it is unmounted (nil), the lease is lost (fenced), or it can't be
// mounted. ready is called once: nil when the volume is mounted, or what kept it from that.
func (k *Keeper) Run(ctx context.Context, ready func(error)) error {
	readied := false
	fail := func(err error) error {
		if !readied {
			readied = true
			ready(err)
		}
		return err
	}
	r, err := ReplicatedFrom(k.Spec.Parameters, k.Spec.Secrets)
	if err != nil {
		return fail(err)
	}
	k.r, k.name = r, VolumeName(k.Spec.ID)
	rec, _, err := readRecord(ctx, k.Store, k.name)
	if errors.Is(err, errNoObject) {
		return fail(fmt.Errorf("volume %s has no record in the bucket (never created, or deleted): %w", k.Spec.ID, driver.ErrNotFound))
	} else if err != nil {
		return fail(err)
	}
	if rec.ID != k.Spec.ID {
		return fail(fmt.Errorf("volume %s: its bucket prefix %s holds volume %q", k.Spec.ID, k.name, rec.ID))
	}
	if err := k.Lease.Acquire(ctx); err != nil {
		return fail(err)
	}
	k.logf("volume %s (%s): lease taken as %s", k.Spec.ID, k.name, k.Spec.Holder)
	holdCtx, stopHold := context.WithCancel(context.Background())
	lost := make(chan error, 1)
	go func() { lost <- k.Lease.Hold(holdCtx) }()
	release := func() {
		stopHold()
		if err := <-lost; err != nil {
			k.logf("volume %s: the lease while stopping: %v", k.Spec.ID, err)
		}
		rctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := k.Lease.Release(rctx); err != nil {
			k.logf("volume %s: giving the lease back: %v (the next host waits %s for it)", k.Spec.ID, err, LeaseTTL)
		}
	}
	if err := k.prepare(ctx, rec); err != nil {
		k.stopChildren()
		release()
		return fail(err)
	}
	k.logf("volume %s (%s): mounted at %s", k.Spec.ID, k.name, k.Spec.Path)
	readied = true
	ready(nil)
	return k.keep(lost, release)
}

// prepare restores (or formats) the metadata, starts Litestream and mounts.
func (k *Keeper) prepare(ctx context.Context, rec Record) error {
	if err := os.RemoveAll(filepath.Dir(k.db())); err != nil { // a host's own old copy is never used (E063)
		return err
	}
	if err := os.MkdirAll(filepath.Dir(k.db()), 0o700); err != nil {
		return err
	}
	if err := os.WriteFile(k.lsConf(), []byte(LitestreamConfig(k.r, k.name, k.db())), 0o600); err != nil {
		return err
	}
	t0 := time.Now()
	if _, err := k.run(ctx, k.Spec.Litestream, "restore", "-config", k.lsConf(), "-if-replica-exists", k.db()); err != nil {
		return err
	}
	k.gib = rec.SizeGiB
	if _, err := os.Stat(k.db()); err == nil {
		k.logf("volume %s: metadata restored from the bucket in %s", k.Spec.ID, time.Since(t0).Round(time.Millisecond))
		fctx, cancel := context.WithTimeout(ctx, time.Minute)
		out, err := k.run(fctx, k.Spec.JuiceFS, "fsck", k.meta())
		cancel()
		if err != nil {
			k.logf("volume %s: fsck after the restore: %v", k.Spec.ID, err) // what's lost is lost; it's mounted anyway
		} else {
			k.logf("volume %s: fsck: %s", k.Spec.ID, lastLines(out, 1))
		}
		if _, err := k.run(ctx, k.Spec.JuiceFS, "config", k.meta(), "--capacity", strconv.FormatInt(k.gib, 10), "--yes"); err != nil {
			return err
		}
	} else {
		if err := k.fresh(ctx); err != nil {
			return err
		}
		if _, err := k.run(ctx, k.Spec.JuiceFS, ReplicatedFormatArgs(k.r, k.meta(), k.name, k.gib)...); err != nil {
			return err
		}
		k.logf("volume %s: formatted (it was new), %d GiB", k.Spec.ID, k.gib)
	}
	var err error
	if k.ls, err = k.Procs.Start(k.Spec.Litestream, []string{"replicate", "-config", k.lsConf()}, k.env(), k.Out); err != nil {
		return err
	}
	if err := os.MkdirAll(k.Spec.Path, 0o755); err != nil {
		return err
	}
	cache := filepath.Join(DefaultCacheDir, k.name)
	if k.jfs, err = k.Procs.Start(k.Spec.JuiceFS, ReplicatedMountArgs(k.r, k.meta(), k.Spec.Path, cache), k.mountEnv(), k.Out); err != nil {
		return err
	}
	wait := k.MountWait
	if wait <= 0 {
		wait = time.Minute
	}
	deadline := time.Now().Add(wait)
	for {
		if m, err := k.Mounted(k.Spec.Path); err == nil && m {
			return nil
		}
		select {
		case <-k.jfs.Done():
			return fmt.Errorf("juicefs mount of volume %s exited before it was mounted (its log: %s)", k.Spec.ID, filepath.Join(k.Spec.Dir, "keeper.log"))
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(100 * time.Millisecond):
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("volume %s: not mounted after %s", k.Spec.ID, wait)
		}
	}
}

// fresh checks a volume with no metadata replica holds no data: if it does, the replica was lost
// and a new file system would silently hide it. Objects of a format that never got as far as a
// replica (no chunk yet) are removed, so the format can be done again.
func (k *Keeper) fresh(ctx context.Context) error {
	keys, err := k.Store.List(ctx, k.name+"/", 0)
	if err != nil {
		return err
	}
	var stale []string
	for _, key := range keys {
		switch {
		case strings.HasPrefix(key, k.name+"/chunks/"):
			return fmt.Errorf("volume %s has data in the bucket but no metadata replica (%s is empty): refusing to format it again", k.Spec.ID, litestreamPath(k.name))
		default:
			stale = append(stale, key)
		}
	}
	return k.Store.Delete(ctx, stale)
}

func (k *Keeper) stopChildren() {
	for _, p := range []Proc{k.jfs, k.ls} {
		if p != nil {
			_ = p.Signal(os.Kill)
			<-p.Done()
		}
	}
	if m, err := k.Mounted(k.Spec.Path); err == nil && m {
		_ = k.Unmount(k.Spec.Path, true)
	}
}

// keep runs while the volume is mounted.
func (k *Keeper) keep(lost chan error, release func()) error {
	// A bigger size is applied on the side: a read of the record can hang as long as the bucket
	// doesn't answer, and nothing may hold up the fence (seen in a partition on OVHcloud).
	growing := make(chan struct{})
	defer close(growing)
	go k.growLoop(growing)
	stop := k.Stop
	for {
		select {
		case err := <-lost:
			// The fence: no writer may stay once another host can take the lease.
			k.stopChildren()
			k.logf("volume %s: FENCED (%v): Litestream and the mount killed, the mount detached", k.Spec.ID, err)
			return err
		case <-k.jfs.Done():
			if m, err := k.Mounted(k.Spec.Path); err == nil && m {
				k.logf("volume %s: juicefs exited with the volume mounted: detaching the mount", k.Spec.ID)
				_ = k.Unmount(k.Spec.Path, true)
			}
			grace := k.Grace
			if grace <= 0 {
				grace = 3 * time.Second
			}
			time.Sleep(grace) // Litestream ships the last changes (it syncs every SyncInterval)
			_ = k.ls.Signal(os.Interrupt)
			select {
			case <-k.ls.Done():
			case <-time.After(15 * time.Second):
				_ = k.ls.Signal(os.Kill)
				<-k.ls.Done()
			}
			release()
			// The host's copy is never used again (the next mount restores from the bucket).
			_ = os.RemoveAll(filepath.Dir(k.db()))
			k.logf("volume %s: unmounted, replica up to date, lease given back", k.Spec.ID)
			return nil
		case <-k.ls.Done():
			k.logf("volume %s: litestream exited: starting it again", k.Spec.ID)
			time.Sleep(time.Second)
			p, err := k.Procs.Start(k.Spec.Litestream, []string{"replicate", "-config", k.lsConf()}, k.env(), k.Out)
			if err != nil {
				k.logf("volume %s: starting litestream: %v", k.Spec.ID, err)
				continue
			}
			k.ls = p
		case <-stop:
			if err := k.Unmount(k.Spec.Path, false); err != nil {
				k.logf("volume %s: unmount asked: %v", k.Spec.ID, err)
				continue
			}
			stop = nil
		}
	}
}

// growLoop applies a bigger size from the record every Poll, until stop is closed.
func (k *Keeper) growLoop(stop chan struct{}) {
	poll := k.Poll
	if poll <= 0 {
		poll = recordPoll
	}
	tick := time.NewTicker(poll)
	defer tick.Stop()
	for {
		select {
		case <-stop:
			return
		case <-tick.C:
			k.grow()
		}
	}
}

// grow applies a bigger size from the volume's record to the file system's capacity.
func (k *Keeper) grow() {
	ctx, cancel := context.WithTimeout(context.Background(), recordPoll)
	defer cancel()
	rec, _, err := readRecord(ctx, k.Store, k.name)
	if err != nil || rec.SizeGiB <= k.gib {
		return
	}
	if _, err := k.run(ctx, k.Spec.JuiceFS, "config", k.meta(), "--capacity", strconv.FormatInt(rec.SizeGiB, 10), "--yes"); err != nil {
		k.logf("volume %s: growing to %d GiB: %v", k.Spec.ID, rec.SizeGiB, err)
		return
	}
	k.logf("volume %s: grown to %d GiB (was %d)", k.Spec.ID, rec.SizeGiB, k.gib)
	k.gib = rec.SizeGiB
}
