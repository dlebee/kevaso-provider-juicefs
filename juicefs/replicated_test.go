package juicefs

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"kevaso.com/core/sdk/driver"
	"kevaso.com/core/sdk/drivertest"
	"kevaso.com/core/sdk/ksi"
)

const testBucket = "https://s3.us-east-va.example.com/kevaso-volumes"

var (
	// repParams is a replicated class's parameters as the driver gets them (secrets in place).
	repParams = classJSON(map[string]any{"bucket": testBucket, "region": "us-east-va", "accessKey": "s3cr3t-access\n", "secretKey": "s3cr3t-secret"},
		map[string]any{"replicated": map[string]any{}})
)

func repVol(id string, size int64) ksi.Volume {
	return ksi.Volume{Class: Driver, ID: id, SizeBytes: size, Parameters: repParams}
}

func repRef(handle string) ksi.VolumeRef {
	return ksi.VolumeRef{Class: Driver, Handle: handle, Parameters: repParams}
}

// repProvider is the controller side on one fake bucket, its lease waits on a fake clock.
func repProvider(t *testing.T, s *fakeStore) *Provider {
	p := New(testConfig(t), newFakeRunner())
	c := newFakeClock()
	p.Stores = func(Replicated) Store { return s }
	p.Now, p.Sleep = c.Now, c.Sleep
	return p
}

// fakeKeep plays the keeper for the node side: it holds the keeper's lock and marks the mount
// in the fake juicefs, and lets go of the lock once the mount is gone (the unmount).
func fakeKeep(run *fakeRunner, specs *[]KeepSpec) func(context.Context, KeepSpec) error {
	var mu sync.Mutex
	return func(_ context.Context, spec KeepSpec) error {
		mu.Lock()
		*specs = append(*specs, spec)
		mu.Unlock()
		lock, err := lockKeeper(spec.Dir)
		if err != nil {
			return err
		}
		run.mu.Lock()
		run.mounts[spec.Path] = ""
		run.mu.Unlock()
		go func() {
			for {
				if m, _ := run.Mounted(spec.Path); !m {
					_ = lock.Close()
					return
				}
				time.Sleep(5 * time.Millisecond)
			}
		}()
		return nil
	}
}

func repNode(t *testing.T, cfg Config, run *fakeRunner, specs *[]KeepSpec) *Node {
	n := NewNode(cfg, run)
	n.Keep = fakeKeep(run, specs)
	n.Unmount = func(dir string, _ bool) error { return run.Umount(context.Background(), dir) }
	return n
}

// The replicated driver keeps KSI's promises over the wire too.
func TestReplicatedConformance(t *testing.T) {
	cfg := testConfig(t)
	run, s := newFakeRunner(), newFakeStore()
	var specs []KeepSpec
	drivertest.Conformance(t, drivertest.Suite{
		Name:       Name,
		Version:    Version,
		Controller: repProvider(t, s),
		Node:       repNode(t, cfg, run, &specs),
		Parameters: repParams,
		MountDir:   cfg.VolumesDir,
		Region:     "us-east-va",
		Classes:    []string{Driver},
	})
	if len(specs) == 0 {
		t.Fatal("no keeper started")
	}
	if keys := s.keys(""); len(keys) != 0 {
		t.Fatalf("objects left after the delete: %v", keys)
	}
}

func TestReplicatedFrom(t *testing.T) {
	rep := func(data, replicated string) json.RawMessage {
		return json.RawMessage(`{"data": ` + data + `, "metadata": {"replicated": ` + replicated + `}}`)
	}
	for _, tc := range []struct {
		name   string
		params json.RawMessage
		want   string
	}{
		{"fine", repParams, ""},
		{"no bucket", rep(`{}`, `{}`), "no parameter data.bucket"},
		{"a virtual-host bucket", rep(`{"bucket": "https://kevaso-volumes.s3.example.com"}`, `{}`), "path-style"},
		{"a prefix", rep(`{"bucket": "`+testBucket+`/vols"}`, `{}`), "path-style"},
		{"not a URL", rep(`{"bucket": "kevaso-volumes"}`, `{}`), "path-style"},
		{"trash 0", rep(`{"bucket": "`+testBucket+`"}`, `{"trashDays": 0}`), "1 or more"},
		{"trash 7", rep(`{"bucket": "`+testBucket+`"}`, `{"trashDays": 7}`), ""},
		{"a typo", rep(`{"bucket": "`+testBucket+`"}`, `{"trashDay": 7}`), "unknown field"},
		{"a postgres class", testParams, "a database, not replicated"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := ReplicatedFrom(tc.params)
			if (tc.want == "") != (err == nil) || (err != nil && !strings.Contains(err.Error(), tc.want)) {
				t.Fatalf("got %v, want %q", err, tc.want)
			}
		})
	}
	r, err := ReplicatedFrom(rep(`{"bucket": "`+testBucket+`", "accessKey": "s3cr3t-access\n", "secretKey": "s3cr3t-secret"}`, `{}`))
	if err != nil || r.Endpoint != "https://s3.us-east-va.example.com" || r.BucketName != "kevaso-volumes" || r.Region != "us-east-1" || r.TrashDays != 1 ||
		!slices.Equal(r.Env(), []string{"ACCESS_KEY=s3cr3t-access", "SECRET_KEY=s3cr3t-secret"}) {
		t.Fatalf("defaults: %+v %v", r, err)
	}
	if !isReplicated(repParams) || isReplicated(testParams) || isReplicated(nil) {
		t.Fatal("routing on metadata")
	}
	if n := VolumeName("u1/data"); len(n) != 24 || !strings.HasPrefix(n, "kvo-") || n == VolumeName("u1/datb") {
		t.Fatalf("name %s", n)
	}
}

// A bucket that ignores conditional writes can't hold a lease: no volume is made on it.
func TestReplicatedProbe(t *testing.T) {
	s := newFakeStore()
	s.noCond = true
	p := repProvider(t, s)
	_, err := p.EnsureVolume(context.Background(), repVol("u1/data", 1<<30))
	if err == nil || !strings.Contains(err.Error(), "If-None-Match") {
		t.Fatalf("ensure on a bucket without conditional writes: %v", err)
	}
	if keys := s.keys(""); len(keys) != 0 {
		t.Fatalf("the probe left %v", keys)
	}
	s.noCond = false
	if _, err := p.EnsureVolume(context.Background(), repVol("u1/data", 1<<30)); err != nil {
		t.Fatal(err)
	}
	puts := s.calls["put"]
	if _, err := p.EnsureVolume(context.Background(), repVol("u1/data", 1<<30)); err != nil || s.calls["put"] != puts {
		t.Fatalf("probed again (%d puts, was %d): %v", s.calls["put"], puts, err)
	}
}

// The record holds the size; it only grows; a volume ID's prefix holding another ID is refused.
func TestReplicatedRecord(t *testing.T) {
	ctx := context.Background()
	s := newFakeStore()
	p := repProvider(t, s)
	st, err := p.EnsureVolume(ctx, repVol("u1/data", 1<<30+1))
	if err != nil || st.Handle != "replicated/u1/data" || st.SizeBytes != 2<<30 || !st.SizeEnforced {
		t.Fatalf("%+v %v", st, err)
	}
	name := VolumeName("u1/data")
	var rec Record
	_ = json.Unmarshal([]byte(s.body(recordKey(name))), &rec)
	if rec != (Record{ID: "u1/data", SizeGiB: 2}) {
		t.Fatalf("record %+v", rec)
	}
	// juicefs format refuses a prefix with anything in it: Kevaso's objects are never in NAME/.
	if keys := s.keys(name + "/"); len(keys) != 0 {
		t.Fatalf("Kevaso's objects in the volume's JuiceFS prefix: %v", keys)
	}
	if st, err := p.EnsureVolume(ctx, repVol("u1/data", 1<<30)); err != nil || st.SizeBytes != 2<<30 {
		t.Fatalf("smaller: %+v %v", st, err)
	}
	if ex, err := p.ExpandVolume(ctx, repRef(st.Handle), 5<<30); err != nil || ex.SizeBytes != 5<<30 || ex.NodeExpansion {
		t.Fatalf("expand: %+v %v", ex, err)
	}
	if got, err := p.GetVolume(ctx, repRef(st.Handle)); err != nil || got.SizeBytes != 5<<30 {
		t.Fatalf("get: %+v %v", got, err)
	}
	s.set(recordKey(name), `{"id":"u2/other","sizeGiB":1}`)
	if _, err := p.EnsureVolume(ctx, repVol("u1/data", 1<<30)); err == nil || !strings.Contains(err.Error(), "u2/other") {
		t.Fatalf("another volume's prefix: %v", err)
	}
	if _, err := p.GetVolume(ctx, repRef("volumes/u1/data")); !errors.Is(err, driver.ErrNotFound) {
		t.Fatalf("a juicefs handle: %v", err)
	}
	if _, err := p.EnsureVolume(ctx, repVol("u1/x", 0)); err == nil || !strings.Contains(err.Error(), "needs a size") {
		t.Fatalf("no size: %v", err)
	}
}

// A delete never removes a volume whose lease is still renewed (mounted somewhere); a lease
// nobody renews (its host died) is waited out first.
func TestReplicatedDelete(t *testing.T) {
	ctx := context.Background()
	s := newFakeStore()
	p := repProvider(t, s)
	p.DeleteWait = 2 * time.Second
	st, err := p.EnsureVolume(ctx, repVol("u1/data", 1<<30))
	if err != nil {
		t.Fatal(err)
	}
	name := VolumeName("u1/data")
	s.set(name+"/chunks/0/0/1_0_4096", "data")
	s.set(litestreamPath(name)+"/0000.ltx", "meta")
	s.set(leaseKey(name), "w1 1")
	c := newFakeClock()
	p.Now = c.Now
	p.Sleep = func(ctx context.Context, d time.Duration) error {
		s.set(leaseKey(name), "w1 renewed") // w1 still renews
		return c.Sleep(ctx, d)
	}
	err = waitDelete(p, repRef(st.Handle))
	if err == nil || !strings.Contains(err.Error(), "still mounted") {
		t.Fatalf("renewed lease: %v", err)
	}
	if n := len(s.keys("")); n != 4 {
		t.Fatalf("objects removed: %v", s.keys(""))
	}
	p.Sleep = c.Sleep // w1 died: nobody renews
	if err := waitDelete(p, repRef(st.Handle)); err != nil {
		t.Fatalf("dead lease: %v", err)
	}
	if keys := s.keys(""); len(keys) != 0 {
		t.Fatalf("left: %v", keys)
	}
	if err := p.DeleteVolume(ctx, repRef(st.Handle)); !errors.Is(err, driver.ErrNotFound) {
		t.Fatalf("again: %v", err)
	}
}

func waitDelete(p *Provider, ref ksi.VolumeRef) error {
	for {
		err := p.DeleteVolume(context.Background(), ref)
		if !errors.Is(err, driver.ErrInProgress) {
			return err
		}
	}
}

// The node side starts one keeper per volume, with the secret in its spec (its standard input),
// never on a command line; a mount left with no keeper (it died, and its juicefs with it) is
// detached before a new keeper mounts it again.
func TestReplicatedNode(t *testing.T) {
	ctx := context.Background()
	cfg := testConfig(t)
	run := newFakeRunner()
	var specs []KeepSpec
	n := repNode(t, cfg, run, &specs)
	var detached []string
	n.Unmount = func(dir string, detach bool) error {
		if detach {
			detached = append(detached, dir)
		}
		return run.Umount(ctx, dir)
	}
	m := ksi.NodeMount{Class: Driver, Handle: "replicated/u1/data", ID: "u1/data", Path: filepath.Join(cfg.VolumesDir, "u1", "data"),
		Parameters: repParams}
	if err := n.MountVolume(ctx, m); err != nil {
		t.Fatal(err)
	}
	if err := n.MountVolume(ctx, m); err != nil || len(specs) != 1 {
		t.Fatalf("again: %v, %d keepers", err, len(specs))
	}
	sp := specs[0]
	host, _ := os.Hostname()
	if sp.ID != "u1/data" || sp.Path != m.Path || sp.Holder != host || sp.Dir != filepath.Join(cfg.StateDir, "replicated", VolumeName("u1/data")) ||
		sp.JuiceFS != "juicefs" || sp.Litestream != "litestream" || !strings.Contains(string(sp.Parameters), "s3cr3t-secret") {
		t.Fatalf("spec %+v", sp)
	}
	if err := n.UnmountVolume(ctx, m); err != nil {
		t.Fatal(err)
	}
	if keeperAlive(sp.Dir) {
		t.Fatal("unmounted, its keeper still there")
	}
	// Its keeper died, the mount stayed (dead): detached, mounted again by a new keeper.
	run.mu.Lock()
	run.mounts[m.Path] = ""
	run.mu.Unlock()
	if err := n.MountVolume(ctx, m); err != nil || len(specs) != 2 || !slices.Equal(detached, []string{m.Path}) {
		t.Fatalf("dead mount: %v, %d keepers, detached %v", err, len(specs), detached)
	}
	// Another host renewing the lease: InProgress (kevasod asks again), saying who.
	n.Keep = func(context.Context, KeepSpec) error { return ErrLeaseHeld{Holder: "w2"} }
	m2 := m
	m2.Handle, m2.ID, m2.Path = "replicated/u1/two", "u1/two", filepath.Join(cfg.VolumesDir, "u1", "two")
	if err := n.MountVolume(ctx, m2); !errors.Is(err, driver.ErrInProgress) || !strings.Contains(err.Error(), "w2") {
		t.Fatalf("held: %v", err)
	}
	if err := n.MountVolume(ctx, ksi.NodeMount{Class: Driver, Handle: "volumes/u1/data", Path: m.Path, Parameters: repParams}); !errors.Is(err, driver.ErrNotFound) {
		t.Fatalf("a juicefs handle: %v", err)
	}
}

// ── the keeper ──

// fakeProcs plays litestream and juicefs for a keeper.
type fakeProcs struct {
	mu      sync.Mutex
	runs    [][]string
	started []*fakeProc
	envs    [][]string
	replica *bool // litestream restore finds a replica
	mounted map[string]bool
	fail    map[string]int // by subcommand: its exit code
}

type fakeProc struct {
	args []string
	done chan struct{}
	once sync.Once
	sigs []os.Signal
	mu   sync.Mutex
}

func (p *fakeProc) Done() <-chan struct{} { return p.done }
func (p *fakeProc) exit()                 { p.once.Do(func() { close(p.done) }) }
func (p *fakeProc) Signal(s os.Signal) error {
	p.mu.Lock()
	p.sigs = append(p.sigs, s)
	p.mu.Unlock()
	p.exit()
	return nil
}

func (f *fakeProcs) Run(_ context.Context, bin string, args, env []string) ([]byte, int, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.runs = append(f.runs, append([]string{filepath.Base(bin)}, args...))
	f.envs = append(f.envs, env)
	if code := f.fail[args[0]]; code != 0 {
		return []byte("it failed"), code, nil
	}
	if args[0] == "restore" && *f.replica {
		db := args[len(args)-1]
		if err := os.WriteFile(db, []byte("sqlite"), 0o600); err != nil {
			return nil, 1, err
		}
	}
	return []byte("ok"), 0, nil
}

func (f *fakeProcs) Start(bin string, args, env []string, _ io.Writer) (Proc, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	p := &fakeProc{args: append([]string{filepath.Base(bin)}, args...), done: make(chan struct{})}
	f.started = append(f.started, p)
	f.envs = append(f.envs, env)
	if args[0] == "mount" {
		f.mounted[args[len(args)-1]] = true
	}
	return p, nil
}

func (f *fakeProcs) Mounted(dir string) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.mounted[dir], nil
}

func (f *fakeProcs) proc(prefix string) *fakeProc {
	f.mu.Lock()
	defer f.mu.Unlock()
	for i := len(f.started) - 1; i >= 0; i-- {
		if strings.HasPrefix(strings.Join(f.started[i].args, " "), prefix) {
			return f.started[i]
		}
	}
	return nil
}

func (f *fakeProcs) ran(prefix string) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, r := range f.runs {
		if strings.HasPrefix(strings.Join(r, " "), prefix) {
			return true
		}
	}
	return false
}

type keeperBed struct {
	t       *testing.T
	s       *fakeStore
	procs   *fakeProcs
	k       *Keeper
	stop    chan struct{}
	detach  []string
	replica bool
	clock   *fakeClock
}

func newKeeperBed(t *testing.T, s *fakeStore) *keeperBed {
	b := &keeperBed{t: t, s: s, stop: make(chan struct{}), clock: newFakeClock()}
	b.procs = &fakeProcs{mounted: map[string]bool{}, fail: map[string]int{}, replica: &b.replica}
	dir := t.TempDir()
	path := filepath.Join(t.TempDir(), "u1", "data")
	b.k = &Keeper{
		Spec: KeepSpec{ID: "u1/data", Path: path, Parameters: repParams, Holder: "w1", Dir: dir,
			JuiceFS: "/usr/local/bin/juicefs", Litestream: "/usr/local/bin/litestream"},
		Store: s, Procs: b.procs, Mounted: b.procs.Mounted, Stop: b.stop, Grace: time.Millisecond, Poll: 10 * time.Millisecond,
		Unmount: func(dir string, detach bool) error {
			b.procs.mu.Lock()
			delete(b.procs.mounted, dir)
			b.procs.mu.Unlock()
			if detach {
				b.detach = append(b.detach, dir)
			}
			if p := b.procs.proc("juicefs mount"); p != nil {
				p.exit()
			}
			return nil
		},
		Lease: &Lease{Store: s, Key: leaseKey(VolumeName("u1/data")), Holder: "w1", Now: b.clock.Now},
	}
	// The lease's sleeps move the fake clock, and take a moment of real time (the keeper runs
	// meanwhile).
	b.k.Lease.Sleep = func(ctx context.Context, d time.Duration) error {
		if err := b.clock.Sleep(ctx, d); err != nil {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Millisecond):
			return nil
		}
	}
	return b
}

// start runs the keeper in the background and answers what it said when ready, and where its
// end will be said.
func (b *keeperBed) start() (error, chan error) { //nolint:staticcheck // ready, then done: in the order they come
	r := make(chan error, 1)
	done := make(chan error, 1)
	go func() { done <- b.k.Run(context.Background(), func(err error) { r <- err }) }()
	return <-r, done
}

func ensured(t *testing.T, s *fakeStore, gib int64) {
	t.Helper()
	b, _ := json.Marshal(Record{ID: "u1/data", SizeGiB: gib})
	s.set(recordKey(VolumeName("u1/data")), string(b))
}

// A new volume: lease, format (trash on, its size), Litestream, then the mount; unmounted, the
// keeper stops Litestream after the grace and gives the lease back.
func TestKeeperNewVolume(t *testing.T) {
	s := newFakeStore()
	ensured(t, s, 3)
	b := newKeeperBed(t, s)
	ready, done := b.start()
	if ready != nil {
		t.Fatal(ready)
	}
	name := VolumeName("u1/data")
	if holderOf(s.body(leaseKey(name))) != "w1" {
		t.Fatalf("lease %q", s.body(leaseKey(name)))
	}
	if !b.procs.ran("juicefs format --storage s3 --bucket "+testBucket+" --trash-days 1 --capacity 3 --no-update sqlite3://"+b.k.db()+" "+name) ||
		b.procs.ran("juicefs fsck") {
		t.Fatalf("runs %v", b.procs.runs)
	}
	ls, jfs := b.procs.proc("litestream replicate"), b.procs.proc("juicefs mount")
	if ls == nil || jfs == nil || b.procs.started[0] != ls {
		t.Fatalf("started %v: litestream first, then the mount", b.procs.started)
	}
	if !slices.Contains(jfs.args, "--heartbeat") || !slices.Contains(jfs.args, "60s") || !slices.Contains(jfs.args, "--backup-meta") {
		t.Fatalf("mount %v", jfs.args)
	}
	// One process serves the mount: the fence's kill (and the parent-death signal) reaches it.
	b.procs.mu.Lock()
	mountEnv := b.procs.envs[len(b.procs.envs)-1]
	b.procs.mu.Unlock()
	if !slices.Contains(mountEnv, "JFS_SUPERVISOR=1") {
		t.Fatalf("mount env %v", mountEnv)
	}
	conf, _ := os.ReadFile(b.k.lsConf())
	for _, want := range []string{"path: kevaso/" + name + "/litestream", "sync-interval: 1s", "${SECRET_KEY}", "bucket: kevaso-volumes", "endpoint: https://s3.us-east-va.example.com"} {
		if !strings.Contains(string(conf), want) {
			t.Fatalf("litestream.yml lacks %q:\n%s", want, conf)
		}
	}
	for _, args := range append(b.procs.runs, ls.args, jfs.args) {
		if strings.Contains(strings.Join(args, " "), "s3cr3t") {
			t.Fatalf("a secret on a command line: %v", args)
		}
	}
	if strings.Contains(string(conf), "s3cr3t") {
		t.Fatal("a secret in litestream.yml")
	}
	if env := b.procs.envs[0]; !slices.Contains(env, "SECRET_KEY=s3cr3t-secret") || !slices.Contains(env, "AWS_REGION=us-east-va") {
		t.Fatalf("env %v", env)
	}
	// Grown meanwhile: the keeper applies it.
	ensured(t, s, 5)
	deadline := time.Now().Add(5 * time.Second)
	for !b.procs.ran("juicefs config sqlite3://"+b.k.db()+" --capacity 5") && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if !b.procs.ran("juicefs config sqlite3://" + b.k.db() + " --capacity 5") {
		t.Fatal("the bigger size never applied")
	}
	// Unmounted (kevasod's UnmountVolume): juicefs exits, Litestream is stopped, the lease given back.
	_ = b.k.Unmount(b.k.Spec.Path, false)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if len(ls.sigs) == 0 || ls.sigs[0] != os.Interrupt {
		t.Fatalf("litestream signals %v", ls.sigs)
	}
	if holderOf(s.body(leaseKey(name))) != released {
		t.Fatalf("lease after the unmount %q", s.body(leaseKey(name)))
	}
	if _, err := os.Stat(filepath.Dir(b.k.db())); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("the host's metadata copy left after the unmount: %v", err)
	}
}

// A volume with a replica is restored (never a host's own old copy), checked, and its capacity
// set from its record.
func TestKeeperRestore(t *testing.T) {
	s := newFakeStore()
	ensured(t, s, 4)
	b := newKeeperBed(t, s)
	b.replica = true
	_ = os.MkdirAll(filepath.Dir(b.k.db()), 0o700)
	_ = os.WriteFile(b.k.db()+"-wal", []byte("old"), 0o600)
	ready, done := b.start()
	if ready != nil {
		t.Fatal(ready)
	}
	if _, err := os.Stat(b.k.db() + "-wal"); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("the host's old metadata survived the restore")
	}
	if !b.procs.ran("litestream restore -config "+b.k.lsConf()+" -if-replica-exists "+b.k.db()) || !b.procs.ran("juicefs fsck sqlite3://") ||
		!b.procs.ran("juicefs config sqlite3://"+b.k.db()+" --capacity 4 --yes") || b.procs.ran("juicefs format") {
		t.Fatalf("runs %v", b.procs.runs)
	}
	close(b.stop)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

// Data in the bucket and no replica: the replica was lost; formatting again would hide the data.
// What a format left with no chunk yet is cleared, and it's formatted again.
func TestKeeperNoReplica(t *testing.T) {
	s := newFakeStore()
	ensured(t, s, 1)
	name := VolumeName("u1/data")
	s.set(name+"/juicefs_uuid", "x")
	b := newKeeperBed(t, s)
	ready, done := b.start()
	if ready != nil {
		t.Fatalf("a format that never got a replica: %v", ready)
	}
	close(b.stop)
	if err := <-done; err != nil {
		t.Fatal(err)
	}

	s.set(name+"/chunks/0/0/1_0_4096", "data")
	s.set(leaseKey(name), "released 1")
	b = newKeeperBed(t, s)
	ready, _ = b.start()
	if ready == nil || !strings.Contains(ready.Error(), "refusing to format") || b.procs.ran("juicefs format") {
		t.Fatalf("data, no replica: %v %v", ready, b.procs.runs)
	}
	if holderOf(s.body(leaseKey(name))) != released {
		t.Fatalf("lease kept after failing: %q", s.body(leaseKey(name)))
	}
}

// The lease lost (another host took it over): the keeper kills Litestream and juicefs and
// detaches the mount at once. No record: not mounted. Another host's renewed lease: refused.
func TestKeeperFence(t *testing.T) {
	s := newFakeStore()
	ensured(t, s, 1)
	b := newKeeperBed(t, s)
	name := VolumeName("u1/data")
	ready, done := b.start()
	if ready != nil {
		t.Fatal(ready)
	}
	ls, jfs := b.procs.proc("litestream replicate"), b.procs.proc("juicefs mount")
	s.set(leaseKey(name), "w2 1") // w2 took it over
	err := <-done
	if !errors.Is(err, errLeaseLost) {
		t.Fatalf("fenced: %v", err)
	}
	if !slices.Contains(ls.sigs, os.Kill) || !slices.Contains(jfs.sigs, os.Kill) || !slices.Equal(b.detach, []string{b.k.Spec.Path}) {
		t.Fatalf("not fenced: litestream %v, juicefs %v, detached %v", ls.sigs, jfs.sigs, b.detach)
	}
	if holderOf(s.body(leaseKey(name))) != "w2" {
		t.Fatalf("the fenced keeper touched the lease: %q", s.body(leaseKey(name)))
	}

	// w2 renews: w1 is refused, mounts nothing.
	b = newKeeperBed(t, s)
	b.clock.tick = func(time.Time) { s.set(leaseKey(name), "w2 renewed") }
	ready, _ = b.start()
	var held ErrLeaseHeld
	if !errors.As(ready, &held) || held.Holder != "w2" || len(b.procs.started) != 0 || len(b.procs.runs) != 0 {
		t.Fatalf("held: %v, started %v, ran %v", ready, b.procs.started, b.procs.runs)
	}

	b = newKeeperBed(t, newFakeStore())
	ready, _ = b.start()
	if !errors.Is(ready, driver.ErrNotFound) {
		t.Fatalf("no record: %v", ready)
	}
}

// The fence never waits behind anything: here a read of the volume's record hangs (the bucket
// not answering, as in a partition) while the lease is taken over.
func TestKeeperFenceNotHeldUp(t *testing.T) {
	s := newFakeStore()
	ensured(t, s, 1)
	b := newKeeperBed(t, s)
	b.k.Poll = time.Millisecond
	ready, done := b.start()
	if ready != nil {
		t.Fatal(ready)
	}
	name := VolumeName("u1/data")
	s.setHang(recordKey(name))
	time.Sleep(20 * time.Millisecond) // the size poll is waiting on the record now
	s.set(leaseKey(name), "w2 1")
	select {
	case err := <-done:
		if !errors.Is(err, errLeaseLost) {
			t.Fatalf("fenced: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("not fenced within 5 s: held up by the hanging read")
	}
}
