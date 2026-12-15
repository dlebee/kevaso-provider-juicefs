package juicefs

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"

	"kevaso.com/core/sdk/driver"
	"kevaso.com/core/sdk/drivertest"
	"kevaso.com/core/sdk/ksi"
	"kevaso.com/core/sdk/provider"
)

const testMeta = "postgres://juicefs@10.63.0.1:5432/juicefs"

// testParams is a StorageClass's parameters as the driver gets them (core resolved its
// secretRefs): one file system, its bucket's key pair and the database's password.
var testParams = pgClass(testMeta, "https://s3.example.com/acme-volumes", nil)

// classJSON is a StorageClass's parameters, as JSON.
func classJSON(data, metadata map[string]any) json.RawMessage {
	b, err := json.Marshal(map[string]any{"data": data, "metadata": metadata})
	if err != nil {
		panic(err)
	}
	return b
}

// pgClass is a postgres class's parameters, its secrets in place; extra adds to data.
func pgClass(url, bucket string, extra map[string]any) json.RawMessage {
	data := map[string]any{"bucket": bucket, "accessKey": "s3cr3t-access\n", "secretKey": "s3cr3t-secret"}
	for k, v := range extra {
		data[k] = v
	}
	return classJSON(data, map[string]any{"postgres": map[string]any{"url": url, "password": "s3cr3t-meta"}})
}

func testConfig(t *testing.T) Config {
	return Config{StateDir: t.TempDir(), VolumesDir: t.TempDir()}
}

// testKey is the test file system's key: its root is StateDir/mnt/KEY.
func testKey(t *testing.T) string {
	t.Helper()
	p, err := ParamsFrom(testParams)
	if err != nil {
		t.Fatal(err)
	}
	return p.Key()
}

func vol(id string, size int64) ksi.Volume {
	return ksi.Volume{Class: Driver, ID: id, SizeBytes: size, Parameters: testParams}
}

func ref(handle string) ksi.VolumeRef {
	return ksi.VolumeRef{Class: Driver, Handle: handle, Parameters: testParams}
}

// Both sides keep KSI's promises over the wire (the suite core's own drivers run).
func TestConformance(t *testing.T) {
	cfg := testConfig(t)
	run := newFakeRunner()
	drivertest.Conformance(t, drivertest.Suite{
		Name:       Name,
		Version:    Version,
		Controller: New(cfg, run),
		Node:       NewNode(cfg, run),
		Parameters: testParams,
		MountDir:   cfg.VolumesDir,
		Region:     "ca-central",
		Classes:    []string{Driver}, // juicefs-replicated has its own parameters: replicated_test.go
	})
}

func TestClasses(t *testing.T) {
	cs, _ := New(testConfig(t), newFakeRunner()).StorageClasses(context.Background())
	ns, _ := NewNode(testConfig(t), newFakeRunner()).MountClasses(context.Background())
	if len(cs) != 1 || cs[0].Name != Driver || !slices.Equal(cs, ns) {
		t.Fatalf("one driver, juicefs, on both sides: %+v %+v", cs, ns)
	}
	for _, c := range cs {
		if c.Topology != ksi.TopologyGlobal || !c.Mounted() || c.OwnHostsOnly {
			t.Fatalf("%s: global, mounted by the node side, on any host: %+v", c.Name, c)
		}
	}
}

func TestConfigFrom(t *testing.T) {
	c, err := ConfigFrom(provider.Config{ConfigStateDir: "/srv/j", ConfigVolumesDir: "/v", ConfigJuiceFSBinary: "/opt/juicefs"})
	if err != nil || c.StateDir != "/srv/j" || c.VolumesDir != "/v" || c.Runner().Binary != "/opt/juicefs" {
		t.Fatalf("%+v %v", c, err)
	}
	if c, err := ConfigFrom(nil); err != nil || c != (Config{}) {
		t.Fatalf("empty: %+v %v", c, err)
	}
	for _, bad := range []provider.Config{{"classes": "[]"}, {ConfigStateDir: "relative"}} {
		if _, err := ConfigFrom(bad); err == nil {
			t.Errorf("%v accepted", bad)
		}
	}
}

func TestParamsFrom(t *testing.T) {
	pg := func(pg string) string {
		return `{"data": {"bucket": "b"}, "metadata": {"postgres": ` + pg + `}}`
	}
	for _, tc := range []struct {
		name   string
		params string
		want   string
	}{
		{"fine", string(testParams), ""},
		{"no metadata", `{"data": {"bucket": "b"}}`, "exactly one of postgres"},
		{"both", `{"data": {"bucket": "b"}, "metadata": {"postgres": {"url": "postgres://db/j"}, "replicated": {}}}`, "exactly one of postgres"},
		{"no url", pg(`{}`), "no parameter metadata.postgres.url"},
		{"not postgres", pg(`{"url": "redis://db:6379/1"}`), "want postgres://"},
		{"a password in the url", pg(`{"url": "postgres://juicefs:hunter2@db:5432/jfs"}`), "holds a password"},
		{"a port is no password", pg(`{"url": "postgres://juicefs@db:5432/jfs"}`), ""},
		{"no bucket", `{"data": {}, "metadata": {"postgres": {"url": "postgres://db/j"}}}`, "no parameter data.bucket"},
		{"a cache size", `{"data": {"bucket": "b", "cacheSizeMiB": 1024}, "metadata": {"postgres": {"url": "postgres://db/j"}}}`, ""},
		{"a bad cache size", `{"data": {"bucket": "b", "cacheSizeMiB": "1G"}, "metadata": {"postgres": {"url": "postgres://db/j"}}}`, "cacheSizeMiB"},
		{"a typo", `{"data": {"bucket": "b", "bukket": "x"}, "metadata": {"postgres": {"url": "postgres://db/j"}}}`, "unknown field"},
		{"the old flat form", `{"metadataURL": "postgres://db/j", "bucket": "b"}`, "unknown field"},
		{"a replicated class", `{"data": {"bucket": "b"}, "metadata": {"replicated": {}}}`, "replicated, not a database"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := ParamsFrom(json.RawMessage(tc.params))
			if (tc.want == "") != (err == nil) || (err != nil && !strings.Contains(err.Error(), tc.want)) {
				t.Fatalf("got %v, want %q", err, tc.want)
			}
		})
	}
	p, err := ParamsFrom(json.RawMessage(`{"data": {"bucket": "b", "cacheSizeMiB": 512, "region": "ca-east"}, "metadata": {"postgres": {"url": "` + testMeta + `", "password": "pw\n"}}}`))
	if err != nil || p.Name != "kevaso" || p.Storage != "s3" || p.CacheSizeMiB != 512 || !slices.Equal(p.Env, []string{"META_PASSWORD=pw", "AWS_REGION=ca-east"}) {
		t.Fatalf("defaults and the secret: %+v %v", p, err)
	}
	// The key is the file system's identity: its metadata and its name, nothing else.
	q, _ := ParamsFrom(pgClass(testMeta, "other", nil))
	r, _ := ParamsFrom(json.RawMessage(`{"data": {"bucket": "b"}, "metadata": {"postgres": {"url": "` + testMeta + `", "fileSystem": "other"}}}`))
	if p.Key() != q.Key() || p.Key() == r.Key() || len(p.Key()) != 12 {
		t.Fatalf("keys %s %s %s", p.Key(), q.Key(), r.Key())
	}
}

func TestHandleFor(t *testing.T) {
	for id, want := range map[string]string{
		"0b6f2c1e-7a/home": "volumes/0b6f2c1e-7a/home",
		"u/data":           "volumes/u/data",
		"u/../etc":         "",
		"../x":             "",
		"u":                "",
		"u/a/b":            "",
		"u/.hidden":        "",
		"/data":            "",
	} {
		got, err := HandleFor(id)
		if got != want || (want == "") != (err != nil) {
			t.Errorf("%q: %q %v, want %q", id, got, err, want)
		}
	}
}

// The side's unit runs with UMask=0077. A volume's new folders still end at volumeDirMode,
// which is what lets kevaso-vmm traverse in and open root.raw. A folder that was already
// there keeps the mode it had.
func TestVolumePathModeIgnoresUmask(t *testing.T) {
	old := syscall.Umask(0o077)
	defer syscall.Umask(old)

	ctx := context.Background()
	modeOf := func(t *testing.T, path string) os.FileMode {
		t.Helper()
		fi, err := os.Lstat(path)
		if err != nil {
			t.Fatalf("%s: %v", path, err)
		}
		return fi.Mode().Perm()
	}

	t.Run("every level it creates", func(t *testing.T) {
		cfg := testConfig(t)
		p := New(cfg, newFakeRunner())
		if _, err := p.EnsureVolume(ctx, vol("u1/disk.root", 1<<30)); err != nil {
			t.Fatal(err)
		}
		base := filepath.Join(cfg.StateDir, "mnt", testKey(t))
		for _, dir := range []string{
			filepath.Join(base, "volumes"),
			filepath.Join(base, "volumes", "u1"),
			filepath.Join(base, "volumes", "u1", "disk.root"),
		} {
			if got := modeOf(t, dir); got != volumeDirMode {
				t.Fatalf("%s is %o, want %o", dir, got, volumeDirMode)
			}
		}
	})

	t.Run("an existing folder is left alone", func(t *testing.T) {
		cfg := testConfig(t)
		p := New(cfg, newFakeRunner())
		pre := filepath.Join(cfg.StateDir, "mnt", testKey(t), "volumes")
		if err := os.MkdirAll(pre, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.Chmod(pre, 0o750); err != nil {
			t.Fatal(err)
		}
		if _, err := p.EnsureVolume(ctx, vol("u1/disk.root", 1<<30)); err != nil {
			t.Fatal(err)
		}
		if got := modeOf(t, pre); got != 0o750 {
			t.Fatalf("volumes was %o, want 750", got)
		}
		for _, dir := range []string{
			filepath.Join(pre, "u1"),
			filepath.Join(pre, "u1", "disk.root"),
		} {
			if got := modeOf(t, dir); got != volumeDirMode {
				t.Fatalf("%s is %o, want %o", dir, got, volumeDirMode)
			}
		}
	})
}

// The file system is formatted once, only when it never was; the StorageClass's secret goes in
// the environment, never the arguments.
func TestFormatsOnlyOnce(t *testing.T) {
	ctx := context.Background()
	for _, already := range []bool{false, true} {
		run := newFakeRunner()
		run.formatted[testMeta] = already
		cfg := testConfig(t)
		p := New(cfg, run)
		for _, id := range []string{"u1/home", "u1/home", "u2/data"} {
			v := vol(id, 1<<30)
			v.Region = "ca-central"
			st, err := p.EnsureVolume(ctx, v)
			if err != nil || st.Handle != "volumes/"+id || st.Region != "" {
				t.Fatalf("ensure %s: %+v %v", id, st, err)
			}
			if fi, err := os.Stat(filepath.Join(cfg.StateDir, "mnt", testKey(t), "volumes", id)); err != nil || !fi.IsDir() {
				t.Fatalf("the volume's folder: %v", err)
			}
		}
		want := 1
		if already {
			want = 0
		}
		if n := run.count("format"); n != want {
			t.Fatalf("already formatted %v: formatted %d times (%v)", already, n, run.calls)
		}
		if n := run.count("mount"); n != 1 {
			t.Fatalf("the root is mounted once: %d (%v)", n, run.calls)
		}
		for i, c := range run.calls {
			if strings.Contains(c, "s3cr3t") {
				t.Fatalf("a credential in the arguments: %s", c)
			}
			if strings.HasPrefix(c, "status") || strings.HasPrefix(c, "format") || strings.HasPrefix(c, "mount") {
				if !slices.Equal(run.envs[i], []string{"ACCESS_KEY=s3cr3t-access", "SECRET_KEY=s3cr3t-secret", "META_PASSWORD=s3cr3t-meta"}) {
					t.Fatalf("%s without its credentials: %d", c, len(run.envs[i]))
				}
			}
		}
	}
}

// Two StorageClasses are two file systems: each formatted and its root mounted on its own, by its
// key; the same handle in each is a different folder.
func TestTwoFileSystems(t *testing.T) {
	ctx := context.Background()
	cfg := testConfig(t)
	run := newFakeRunner()
	p := New(cfg, run)
	other := pgClass("postgres://juicefs@10.63.0.2:5432/other", "https://r2.example.com/b", nil)
	if _, err := p.EnsureVolume(ctx, vol("u1/home", 1<<30)); err != nil {
		t.Fatal(err)
	}
	v := vol("u1/home", 1<<30)
	v.Parameters = other
	if _, err := p.EnsureVolume(ctx, v); err != nil {
		t.Fatal(err)
	}
	if run.count("format") != 2 || run.count("mount") != 2 {
		t.Fatalf("each file system formatted and mounted: %v", run.calls)
	}
	if err := p.DeleteVolume(ctx, ref("volumes/u1/home")); err != nil {
		t.Fatal(err)
	}
	o, _ := ParamsFrom(other)
	if _, err := os.Stat(filepath.Join(cfg.StateDir, "mnt", o.Key(), "volumes/u1/home")); err != nil {
		t.Fatalf("deleting from one file system deleted from the other: %v", err)
	}
}

// Deleting a silo's volumes leaves nothing of it in the file system: each deleted silo left an
// empty volumes/UID folder behind.
func TestDeleteLeavesNothing(t *testing.T) {
	ctx := context.Background()
	cfg := testConfig(t)
	p := New(cfg, newFakeRunner())
	for _, id := range []string{"u1/home", "u1/data"} {
		if _, err := p.EnsureVolume(ctx, vol(id, 1<<30)); err != nil {
			t.Fatal(err)
		}
	}
	silo := filepath.Join(cfg.StateDir, "mnt", testKey(t), "volumes", "u1")
	if err := p.DeleteVolume(ctx, ref("volumes/u1/home")); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(silo, "data")); err != nil {
		t.Fatalf("the silo's other volume went too: %v", err)
	}
	if err := p.DeleteVolume(ctx, ref("volumes/u1/data")); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(silo); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("volumes/u1 is left: %v", err)
	}
	if err := p.DeleteVolume(ctx, ref("volumes/u1/data")); !errors.Is(err, driver.ErrNotFound) {
		t.Fatalf("deleted twice: %v", err)
	}
}

func TestControllerErrors(t *testing.T) {
	ctx := context.Background()
	run := newFakeRunner()
	p := New(testConfig(t), run)
	other := vol("u/x", 1<<30)
	other.Class = "other"
	if _, err := p.EnsureVolume(ctx, other); !errors.Is(err, driver.ErrUnsupported) {
		t.Fatalf("another driver: %v", err)
	}
	if _, err := p.EnsureVolume(ctx, vol("../x", 1<<30)); err == nil {
		t.Fatal("a bad ID")
	}
	if _, err := p.AttachVolume(ctx, ksi.Attachment{Class: Driver, Handle: "volumes/u/x"}); !errors.Is(err, driver.ErrUnsupported) {
		t.Fatalf("attach: %v", err)
	}
	if err := p.DeleteVolume(ctx, ref("/etc")); !errors.Is(err, driver.ErrNotFound) {
		t.Fatalf("delete a foreign handle: %v", err)
	}
	bad := vol("u/x", 1<<30)
	bad.Parameters = pgClass("postgres://juicefs:hunter2@db/jfs", "b", nil)
	if _, err := p.EnsureVolume(ctx, bad); err == nil || !strings.Contains(err.Error(), "password") || len(run.calls) != 0 {
		t.Fatalf("a password in the metadata URL: %v (%v)", err, run.calls)
	}
	noParams := ref("volumes/u/x")
	noParams.Parameters = nil
	if err := p.DeleteVolume(ctx, noParams); err == nil || errors.Is(err, driver.ErrNotFound) {
		t.Fatalf("a delete without the StorageClass's parameters: %v", err)
	}
}

// The node side mounts the volume's folder (--subdir) where kevasod says, only below its volumes
// folder, once, with the StorageClass's secret and cache size; and unmounts only what is mounted.
func TestNodeMounts(t *testing.T) {
	ctx := context.Background()
	cfg := testConfig(t)
	run := newFakeRunner()
	run.formatted[testMeta] = true
	n := NewNode(cfg, run)
	path := filepath.Join(cfg.VolumesDir, "u1", "home")
	params := pgClass(testMeta, "b", map[string]any{"cacheSizeMiB": 2048})
	m := ksi.NodeMount{Class: Driver, Handle: "volumes/u1/home", ID: "u1/home", Path: path, Parameters: params}
	for i := 0; i < 2; i++ {
		if err := n.MountVolume(ctx, m); err != nil {
			t.Fatal(err)
		}
	}
	if run.count("mount") != 1 || run.mounts[path] != "volumes/u1/home" {
		t.Fatalf("mounted once, its folder: %v %v", run.calls, run.mounts)
	}
	if o := run.opts[path]; o.CacheSizeMiB != 2048 || o.CacheDir != filepath.Join(DefaultCacheDir, testKey(t)) || !slices.Contains(run.envs[0], "META_PASSWORD=s3cr3t-meta") {
		t.Fatalf("mount options %+v, env %v", o, len(run.envs[0]))
	}
	for _, bad := range []ksi.NodeMount{
		{Class: Driver, Handle: "volumes/u1/home", Path: "/etc", Parameters: params},
		{Class: Driver, Handle: "volumes/u1/home", Path: cfg.VolumesDir, Parameters: params},
		{Class: Driver, Handle: "volumes/u1/home", Path: cfg.VolumesDir + "/../x", Parameters: params},
		{Class: Driver, Handle: "volumes/u1/home", Path: "relative/x", Parameters: params},
		{Class: Driver, Handle: "/", Path: path + "2", Parameters: params},
		{Class: "other", Handle: "volumes/u1/home", Path: path + "2", Parameters: params},
		{Class: Driver, Handle: "volumes/u1/home", Path: path + "2"},
	} {
		if err := n.MountVolume(ctx, bad); err == nil {
			t.Errorf("mounted %+v", bad)
		}
	}
	for i := 0; i < 2; i++ {
		if err := n.UnmountVolume(ctx, ksi.NodeMount{Class: Driver, Handle: m.Handle, Path: path}); err != nil {
			t.Fatal(err)
		}
	}
	if run.count("umount") != 1 || len(run.mounts) != 0 {
		t.Fatalf("unmounted once: %v", run.calls)
	}
	run.fail["mount"] = errors.New("juicefs mount: exit 1: connection refused")
	if err := n.MountVolume(ctx, m); err == nil || !strings.Contains(err.Error(), "connection refused") {
		t.Fatalf("a failed mount: %v", err)
	}
}

func TestArgs(t *testing.T) {
	fs := FS{Name: "kevaso", Metadata: testMeta, Storage: "s3", Bucket: "https://b/x", Env: []string{"META_PASSWORD=p"}}
	// No trash: JuiceFS 1.4 keeps removed files a day by default (format --trash-days 1), so a
	// deleted volume's objects would have stayed in the bucket.
	if got := strings.Join(FormatArgs(fs), " "); got != "format --no-update --trash-days 0 --storage s3 --bucket https://b/x "+testMeta+" kevaso" {
		t.Fatalf("format: %s", got)
	}
	got := strings.Join(MountArgs(fs, "/var/lib/kevaso/volumes/u/home", MountOptions{Subdir: "volumes/u/home", CacheDir: "/var/cache/j", CacheSizeMiB: 1024}), " ")
	// A volume's mount hides JuiceFS's own files from the silo, and keeps them off its names: on
	// the first real mount the silo's folder listed .accesslog, .config and .stats next to its
	// own files, and a file of its own named .config would have been shadowed by them.
	if got != "mount -d --subdir volumes/u/home --prefix-internal --hide-internal --cache-dir /var/cache/j --cache-size 1024 "+testMeta+" /var/lib/kevaso/volumes/u/home" {
		t.Fatalf("mount: %s", got)
	}
	// Exec hands the credentials to the command's environment, never its arguments.
	var gotArgs, gotEnv []string
	e := Exec{Command: func(_ context.Context, name string, args, env []string) ([]byte, int, error) {
		gotArgs, gotEnv = append([]string{name}, args...), env
		return []byte("2026/11/13 juicefs[1] <FATAL>: load setting: database is not formatted"), 1, nil
	}}
	formatted, err := e.Status(context.Background(), fs)
	if err != nil || formatted || gotArgs[0] != "juicefs" || !slices.Equal(gotEnv, fs.Env) || slices.Contains(gotArgs, "p") {
		t.Fatalf("status: %v %v %v %v", formatted, err, gotArgs, gotEnv)
	}
	e.Command = func(context.Context, string, []string, []string) ([]byte, int, error) {
		return []byte("line\n<FATAL>: dial tcp 10.63.0.1:5432: connect: connection refused"), 1, nil
	}
	if _, err := e.Status(context.Background(), fs); err == nil || !strings.Contains(err.Error(), "connection refused") {
		t.Fatalf("status, database down: %v", err)
	}
}

func TestMountedIn(t *testing.T) {
	table := `22 1 0:21 / /proc rw,nosuid shared:5 - proc proc rw
101 30 0:52 / /var/lib/kevaso/volumes/u1/home rw,relatime shared:60 - fuse.juicefs JuiceFS:kevaso rw,user_id=0
102 30 0:53 / /var/lib/kevaso/volumes/u2/my\040data rw,relatime - fuse.juicefs JuiceFS:kevaso rw
103 30 8:16 / /var/lib/kevaso/volumes/u3/data rw - ext4 /dev/sdb rw
`
	for dir, want := range map[string]bool{
		"/var/lib/kevaso/volumes/u1/home":    true,
		"/var/lib/kevaso/volumes/u1/home/":   true,
		"/var/lib/kevaso/volumes/u2/my data": true,
		"/var/lib/kevaso/volumes/u3/data":    false, // mounted, but not JuiceFS
		"/var/lib/kevaso/volumes/u4/data":    false,
	} {
		if got, err := MountedIn(strings.NewReader(table), dir); err != nil || got != want {
			t.Errorf("%s: %v %v, want %v", dir, got, err, want)
		}
	}
}
