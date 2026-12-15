// Package juicefs is Kevaso's JuiceFS provider (design §6, "a disk that follows the silo
// anywhere"): one KSI storage driver, juicefs, whose volumes live in a JuiceFS file system (data in
// an S3-compatible bucket, metadata in a small database), so any host running the node side can
// mount them, in any region. The driver is topology global and reach mount: nothing is attached;
// the node side on the silo's host mounts the volume where kevasod says, holding the credentials
// itself, and the container gets that folder. The silo never sees a credential.
//
// Each StorageClass naming the driver is one JuiceFS file system: its parameters say where the
// metadata and the bucket are (Params), its secret holds their credentials. Every call carries
// both. Each Kevaso volume is one folder in the file system, volumes/UID/NAME (the handle), which
// the node side mounts with --subdir. Two sides, one program:
//
//   - the controller side (Provider) formats each file system once, keeps its root mounted in its
//     state folder, and creates and deletes the volumes' folders;
//   - the node side (Node, on each worker) mounts a volume's folder at the path kevasod gives, and
//     unmounts it when the silo leaves.
package juicefs

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"kevaso.com/core/sdk/driver"
	"kevaso.com/core/sdk/ksi"
	"kevaso.com/core/sdk/provider"
)

// Version of this provider.
var Version = "0.3.0"

// Name is the provider's name.
const Name = "juicefs"

// Driver is the one KSI storage driver both sides serve (a StorageClass's spec.driver).
const Driver = "juicefs"

// Config is the Provider's spec.config: where each side keeps its things, and the juicefs command.
// Nothing in it is secret.
type Config struct {
	// StateDir is the controller side's folder: each file system's root is mounted in
	// StateDir/mnt/KEY (default /var/lib/kevaso-provider-juicefs).
	StateDir string
	// VolumesDir is the node side's: it only mounts below it (default kevasod's, /var/lib/kevaso/volumes).
	VolumesDir string
	// JuiceFSBinary is the juicefs command (default "juicefs", on PATH).
	JuiceFSBinary string
	// LitestreamBinary is the litestream command, for the replicated driver's node side (default
	// "litestream", on PATH; 0.5 or later).
	LitestreamBinary string
}

// The Provider's spec.config keys.
const (
	ConfigStateDir         = "stateDir"
	ConfigVolumesDir       = "volumesDir"
	ConfigJuiceFSBinary    = "juicefsBinary"
	ConfigLitestreamBinary = "litestreamBinary"
)

// Defaults.
const (
	DefaultStateDir   = "/var/lib/kevaso-provider-juicefs"
	DefaultVolumesDir = "/var/lib/kevaso/volumes"
	DefaultCacheDir   = "/var/cache/kevaso-juicefs"
	DefaultBinary     = "juicefs"
)

// ConfigFrom reads the Provider's spec.config: every key optional, an unknown one refused (a typo
// would otherwise be a default silently taken).
func ConfigFrom(c provider.Config) (Config, error) {
	var out Config
	for k, v := range c {
		switch k {
		case ConfigStateDir:
			out.StateDir = v
		case ConfigVolumesDir:
			out.VolumesDir = v
		case ConfigJuiceFSBinary:
			out.JuiceFSBinary = v
		case ConfigLitestreamBinary:
			out.LitestreamBinary = v
		default:
			return Config{}, fmt.Errorf("config %q: unknown (%s, %s, %s or %s)", k, ConfigStateDir, ConfigVolumesDir, ConfigJuiceFSBinary, ConfigLitestreamBinary)
		}
	}
	for k, v := range map[string]string{ConfigStateDir: out.StateDir, ConfigVolumesDir: out.VolumesDir} {
		if v != "" && !filepath.IsAbs(v) {
			return Config{}, fmt.Errorf("config %s %q: want an absolute folder", k, v)
		}
	}
	return out, nil
}

// Runner is the juicefs command the config names.
func (c Config) Runner() Exec { return Exec{Binary: c.JuiceFSBinary} }

// The StorageClass's parameters.
const (
	ParamMetadataURL  = "metadataURL"
	ParamBucket       = "bucket"
	ParamStorage      = "storage"
	ParamFileSystem   = "fileSystem"
	ParamCacheSizeMiB = "cacheSizeMiB"
)

var params = []string{ParamMetadataURL, ParamBucket, ParamStorage, ParamFileSystem, ParamCacheSizeMiB}

// The StorageClass's secret's keys, each optional, and the juicefs environment each is handed in.
var secretEnv = []struct{ key, env string }{
	{"access-key", "ACCESS_KEY"},
	{"secret-key", "SECRET_KEY"},
	{"meta-password", "META_PASSWORD"},
}

// Params is one StorageClass: one JuiceFS file system.
type Params struct {
	FS
	CacheSizeMiB int // the node side's local cache (0: juicefs's default)
}

// Key is the file system's identity, short: what its root mount, cache and log are named by on a
// host. Two StorageClasses naming the same metadata URL and file system share them.
func (p Params) Key() string {
	h := sha256.Sum256([]byte(p.Metadata + "\x00" + p.Name))
	return hex.EncodeToString(h[:6])
}

// ParamsFrom reads a call's StorageClass: its parameters (metadataURL and bucket required; storage
// default s3; fileSystem default kevaso; cacheSizeMiB) and its secret's keys, which go only in
// juicefs's environment. The metadata URL never holds a password: meta-password does.
func ParamsFrom(parameters map[string]string, secrets map[string][]byte) (Params, error) {
	for k := range parameters {
		if !slices.Contains(params, k) {
			return Params{}, fmt.Errorf("StorageClass parameter %q: unknown (%s)", k, strings.Join(params, ", "))
		}
	}
	p := Params{FS: FS{Name: parameters[ParamFileSystem], Metadata: parameters[ParamMetadataURL], Storage: parameters[ParamStorage], Bucket: parameters[ParamBucket]}}
	switch {
	case p.Metadata == "":
		return Params{}, fmt.Errorf("the StorageClass has no parameter %s (e.g. postgres://juicefs@10.63.0.1:5432/juicefs)", ParamMetadataURL)
	case strings.Contains(beforeHost(p.Metadata), ":"):
		return Params{}, fmt.Errorf("the StorageClass's %s holds a password: put it in its secret's key meta-password instead", ParamMetadataURL)
	case p.Bucket == "":
		return Params{}, fmt.Errorf("the StorageClass has no parameter %s (the object store's URL)", ParamBucket)
	}
	if p.Name == "" {
		p.Name = "kevaso"
	}
	if p.Storage == "" {
		p.Storage = "s3"
	}
	if s := parameters[ParamCacheSizeMiB]; s != "" {
		n, err := strconv.Atoi(s)
		if err != nil || n < 0 {
			return Params{}, fmt.Errorf("the StorageClass's %s %q: want a whole number of MiB", ParamCacheSizeMiB, s)
		}
		p.CacheSizeMiB = n
	}
	for _, s := range secretEnv {
		v := strings.TrimRight(string(secrets[s.key]), "\r\n")
		if v != "" {
			p.Env = append(p.Env, s.env+"="+v)
		}
	}
	return p, nil
}

// beforeHost is a URL's user part (scheme://USER[:PASSWORD]@host…), or "".
func beforeHost(u string) string {
	rest := u
	if i := strings.Index(rest, "://"); i >= 0 {
		rest = rest[i+3:]
	}
	if i := strings.IndexAny(rest, "/?#"); i >= 0 {
		rest = rest[:i]
	}
	if i := strings.LastIndex(rest, "@"); i >= 0 {
		return rest[:i]
	}
	return ""
}

// classes is what both sides' GetInfo says: the two drivers, global, mounted by the node side.
func classes() []ksi.Class {
	return []ksi.Class{{Name: Driver, Description: "JuiceFS volumes: they follow the silo to any host running the node side",
		Topology: ksi.TopologyGlobal, Reach: ksi.ReachMount}, replicatedClass}
}

// driverOf refuses a call for another driver than juicefs (the replicated driver's calls are
// routed before it).
func driverOf(class string) error {
	if class != Driver {
		return fmt.Errorf("storage driver %q: this provider serves %s and %s: %w", class, Driver, ReplicatedDriver, driver.ErrUnsupported)
	}
	return nil
}

// volumeDirMode is the mode of every folder created for a volume's path. Traverse
// for anyone, so kevaso-vmm can open a file it owns inside; no read or write for
// anyone but the owner (root).
const volumeDirMode os.FileMode = 0o711

var idPart = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$`)

// mkdirAllMode creates path and any missing parent, and sets mode on each folder it
// creates. A folder that already exists is left as it is, mode included. mode is the
// mode the folder ends with: os.Mkdir applies the process umask, and the side's
// unit runs with UMask=0077.
func mkdirAllMode(path string, mode os.FileMode) error {
	path = filepath.Clean(path)
	var missing []string
	for cur := path; ; {
		fi, err := os.Lstat(cur)
		if err == nil {
			if !fi.IsDir() {
				return fmt.Errorf("%s exists and is not a directory", cur)
			}
			break
		}
		if !errors.Is(err, os.ErrNotExist) {
			return err
		}
		missing = append(missing, cur)
		parent := filepath.Dir(cur)
		if parent == cur {
			break
		}
		cur = parent
	}
	for i := len(missing) - 1; i >= 0; i-- {
		if err := os.Mkdir(missing[i], mode); err != nil {
			if !errors.Is(err, os.ErrExist) {
				return err
			}
			fi, statErr := os.Lstat(missing[i])
			if statErr != nil {
				return statErr
			}
			if !fi.IsDir() {
				return fmt.Errorf("%s exists and is not a directory", missing[i])
			}
			continue // whoever created it sets its mode
		}
		if err := os.Chmod(missing[i], mode); err != nil {
			return err
		}
	}
	return nil
}

// HandleFor is a volume's folder in its file system, from the ID kevasod picks (the silo's UID and
// the volume's name): volumes/UID/NAME.
func HandleFor(id string) (string, error) {
	parts := strings.Split(id, "/")
	if len(parts) != 2 || !idPart.MatchString(parts[0]) || !idPart.MatchString(parts[1]) {
		return "", fmt.Errorf("volume ID %q: want UID/NAME", id)
	}
	return "volumes/" + id, nil
}

// checkHandle accepts only handles HandleFor makes.
func checkHandle(h string) error {
	id, ok := strings.CutPrefix(h, "volumes/")
	if !ok {
		return fmt.Errorf("handle %q isn't one of this driver's: %w", h, driver.ErrNotFound)
	}
	if _, err := HandleFor(id); err != nil {
		return fmt.Errorf("handle %q: %w", h, driver.ErrNotFound)
	}
	return nil
}

// Provider is the controller side.
type Provider struct {
	Config
	Run Runner
	// DeleteWait is how long DeleteVolume waits for a volume's folder to be removed before
	// answering driver.ErrInProgress (default 5s); a big folder takes a while.
	DeleteWait time.Duration
	// CallTimeout bounds each juicefs command a call runs (status, format, mount, quota; default
	// DefaultCallTimeout): past it the command is killed and the call fails, saying so (audit K-041).
	CallTimeout time.Duration
	// GCDelay is how long a delete's juicefs gc --delete waits, so deletes close together share
	// one run (default DefaultGCDelay; negative: none). GCAgain is when one more run follows, past
	// gc's one-hour window (default DefaultGCAgain; negative: none). GCTimeout bounds a run
	// (default DefaultGCTimeout). See gc.go.
	GCDelay, GCAgain, GCTimeout time.Duration
	Log                         func(string, ...any)
	// Stores is the replicated driver's bucket client for a StorageClass (default: S3). LeaseTTL,
	// Now and Sleep are a delete's lease wait (defaults: LeaseTTL, the clock); tests replace them.
	Stores   func(Replicated) Store
	LeaseTTL time.Duration
	Now      func() time.Time
	Sleep    func(context.Context, time.Duration) error

	mu sync.Mutex // the maps below only: never held across a command
	// fsMu: one root mount at a time per file system (status, format, mount in order), so a slow
	// file system never holds up another's calls, nor a delete's bookkeeping.
	fsMu     map[string]*sync.Mutex
	roots    map[string]string        // file system's key → its mounted root
	deleting map[string]chan struct{} // key/handle → closed when its folder is gone
	delErr   map[string]error
	gc       map[string]*gcState // file system's key → its gc after deletes
	gcRuns   sync.WaitGroup      // the gc goroutines (tests wait on it)
	rep      replicatedState
}

// New returns the controller side.
func New(cfg Config, run Runner) *Provider {
	return &Provider{Config: cfg, Run: run}
}

func (p *Provider) logf(f string, a ...any) {
	if p.Log != nil {
		p.Log(f, a...)
	}
}

// StorageClasses implements ksi.Controller.
func (p *Provider) StorageClasses(context.Context) ([]ksi.Class, error) { return classes(), nil }

func (p *Provider) stateDir() string {
	if p.StateDir != "" {
		return p.StateDir
	}
	return DefaultStateDir
}

// DefaultCallTimeout is how long one juicefs command may take before it is killed.
const DefaultCallTimeout = 2 * time.Minute

// bound is the context of one juicefs command.
func bound(ctx context.Context, d time.Duration) (context.Context, context.CancelFunc) {
	if d <= 0 {
		d = DefaultCallTimeout
	}
	return context.WithTimeout(ctx, d)
}

// timedOut says what a command killed by its deadline was.
func timedOut(ctx context.Context, what string, err error) error {
	if err != nil && ctx.Err() == context.DeadlineExceeded {
		return fmt.Errorf("%s: gave up, juicefs didn't finish within this call's deadline: %w", what, err)
	}
	return err
}

func (p *Provider) fsLock(key string) *sync.Mutex {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.fsMu == nil {
		p.fsMu = map[string]*sync.Mutex{}
	}
	if p.fsMu[key] == nil {
		p.fsMu[key] = &sync.Mutex{}
	}
	return p.fsMu[key]
}

// root returns the file system's root, mounted: the file system is formatted first if it never
// was, and only then (a file system that's there is never formatted again).
func (p *Provider) root(ctx context.Context, fs Params) (string, error) {
	return p.mountRoot(ctx, fs, true)
}

// errNotFormatted: the file system was never formatted (mountRoot without format).
var errNotFormatted = errors.New("the file system was never formatted")

// mountRoot is root; with format false, a file system that was never formatted is left so, and
// the answer is errNotFormatted (a read makes nothing).
func (p *Provider) mountRoot(ctx context.Context, fs Params, format bool) (string, error) {
	ctx, cancel := bound(ctx, p.CallTimeout)
	defer cancel()
	key := fs.Key()
	l := p.fsLock(key)
	l.Lock()
	defer l.Unlock()
	dir := filepath.Join(p.stateDir(), "mnt", key)
	p.mu.Lock()
	known := p.roots[key] == dir
	p.mu.Unlock()
	if known {
		if m, err := p.Run.Mounted(dir); err == nil && m {
			return dir, nil
		}
	}
	formatted, err := p.Run.Status(ctx, fs.FS)
	if err != nil {
		return "", timedOut(ctx, "juicefs status", err)
	}
	if !formatted && !format {
		return "", fmt.Errorf("file system %s: %w", fs.Name, errNotFormatted)
	}
	if !formatted {
		if err := p.Run.Format(ctx, fs.FS); err != nil {
			return "", timedOut(ctx, "juicefs format", err)
		}
		p.logf("file system %s (%s): formatted (it was new)", fs.Name, key)
	}
	if m, err := p.Run.Mounted(dir); err != nil || !m {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			return "", err
		}
		o := MountOptions{CacheDir: filepath.Join(p.stateDir(), "cache", key), Log: filepath.Join(p.stateDir(), key+".log")}
		if err := p.Run.Mount(ctx, fs.FS, dir, o); err != nil {
			return "", timedOut(ctx, "juicefs mount", err)
		}
	}
	p.mu.Lock()
	if p.roots == nil {
		p.roots = map[string]string{}
	}
	p.roots[key] = dir
	p.mu.Unlock()
	return dir, nil
}

// EnsureVolume implements ksi.Controller: the volume's folder, made once.
func (p *Provider) EnsureVolume(ctx context.Context, v ksi.Volume) (ksi.VolumeStatus, error) {
	if v.Class == ReplicatedDriver {
		return p.ensureReplicated(ctx, v)
	}
	h, err := HandleFor(v.ID)
	if err != nil {
		return ksi.VolumeStatus{}, err
	}
	if err := driverOf(v.Class); err != nil {
		return ksi.VolumeStatus{}, err
	}
	if v.SizeBytes <= 0 {
		// Without a size there is no quota, and nothing stops one volume filling the file system's
		// bucket for everyone (K-050).
		return ksi.VolumeStatus{}, fmt.Errorf("volume %s needs a size: give it one in the silo's volumes[].size (e.g. 10Gi); a JuiceFS volume is held to it by a quota", h)
	}
	fs, err := ParamsFrom(v.Parameters, v.Secrets)
	if err != nil {
		return ksi.VolumeStatus{}, err
	}
	root, err := p.root(ctx, fs)
	if err != nil {
		return ksi.VolumeStatus{}, err
	}
	p.mu.Lock()
	_, busy := p.deleting[fs.Key()+"/"+h]
	p.mu.Unlock()
	if busy {
		return ksi.VolumeStatus{}, fmt.Errorf("volume %s is being deleted: %w", h, driver.ErrInProgress)
	}
	// Each new folder of the volume's path, and not a folder that was already there.
	// The cloud-hypervisor VMM runs as kevaso-vmm and opens disk.root/root.raw by that
	// name. The file is 0600, owned by kevaso-vmm; the folder is root's, and kevaso-vmm
	// is neither the owner nor the group, so it needs the other-execute bit to walk in
	// and nothing more (it does not list the folder, and root writes the image before
	// the VMM starts). 0711 is that. The side's unit's UMask=0077 would turn a plain
	// mkdir of 0711 into 0700, which is the Permission denied on root.raw, so the mode
	// is set again after the folder is created.
	if err := mkdirAllMode(filepath.Join(root, filepath.FromSlash(h)), volumeDirMode); err != nil {
		return ksi.VolumeStatus{}, err
	}
	// Global: no region. The size is a directory quota on the volume's folder, in whole GiB
	// (rounded up); asked again with a bigger size, it grows at once, on every host.
	gib := QuotaGiB(v.SizeBytes)
	qctx, cancel := bound(ctx, p.CallTimeout)
	defer cancel()
	if err := p.Run.SetQuota(qctx, fs.FS, "/"+h, gib); err != nil {
		return ksi.VolumeStatus{}, timedOut(qctx, "juicefs quota set", err)
	}
	return ksi.VolumeStatus{Handle: h, SizeBytes: gib << 30, SizeEnforced: true}, nil
}

// QuotaGiB is a size as juicefs quota takes it: whole GiB, rounded up.
func QuotaGiB(size int64) int64 { return (size + 1<<30 - 1) >> 30 }

// AttachVolume implements ksi.Controller: never, for a mount driver.
func (p *Provider) AttachVolume(context.Context, ksi.Attachment) (ksi.AttachmentStatus, error) {
	return ksi.AttachmentStatus{}, fmt.Errorf("juicefs volumes are mounted by the node side: %w", driver.ErrUnsupported)
}

// DetachVolume implements ksi.Controller: never, for a mount driver.
func (p *Provider) DetachVolume(context.Context, ksi.Attachment) error {
	return fmt.Errorf("juicefs volumes are mounted by the node side: %w", driver.ErrUnsupported)
}

// GetVolume implements ksi.Controller: the volume's folder, if it's there. It only reads: a file
// system that was never formatted stays so (no volume: NotFound), and no folder is made. A folder
// being deleted answers InProgress, never found.
func (p *Provider) GetVolume(ctx context.Context, ref ksi.VolumeRef) (ksi.VolumeStatus, error) {
	if ref.Class == ReplicatedDriver {
		return p.getReplicated(ctx, ref)
	}
	if err := checkHandle(ref.Handle); err != nil {
		return ksi.VolumeStatus{}, err
	}
	if err := driverOf(ref.Class); err != nil {
		return ksi.VolumeStatus{}, err
	}
	fs, err := ParamsFrom(ref.Parameters, ref.Secrets)
	if err != nil {
		return ksi.VolumeStatus{}, err
	}
	root, err := p.mountRoot(ctx, fs, false)
	if errors.Is(err, errNotFormatted) {
		return ksi.VolumeStatus{}, fmt.Errorf("volume %s: %w (%v)", ref.Handle, driver.ErrNotFound, err)
	}
	if err != nil {
		return ksi.VolumeStatus{}, err
	}
	p.mu.Lock()
	_, busy := p.deleting[fs.Key()+"/"+ref.Handle]
	p.mu.Unlock()
	if busy {
		return ksi.VolumeStatus{}, fmt.Errorf("volume %s is being deleted: %w", ref.Handle, driver.ErrInProgress)
	}
	fi, err := os.Lstat(filepath.Join(root, filepath.FromSlash(ref.Handle)))
	switch {
	case errors.Is(err, os.ErrNotExist):
		return ksi.VolumeStatus{}, fmt.Errorf("volume %s: %w", ref.Handle, driver.ErrNotFound)
	case err != nil:
		return ksi.VolumeStatus{}, err
	case !fi.IsDir():
		return ksi.VolumeStatus{}, fmt.Errorf("volume %s isn't a folder: %w", ref.Handle, driver.ErrNotFound)
	}
	return ksi.VolumeStatus{Handle: ref.Handle}, nil
}

// ExpandVolume implements ksi.Controller: the volume's quota raised to at least sizeBytes (whole
// GiB), at once, on every client; never lowered, and nothing made (a file system that was never
// formatted, or a folder that isn't there: NotFound). NodeExpansion is false: the file system is
// JuiceFS's, not one Kevaso formatted.
func (p *Provider) ExpandVolume(ctx context.Context, ref ksi.VolumeRef, sizeBytes int64) (ksi.ExpandStatus, error) {
	if ref.Class == ReplicatedDriver {
		return p.expandReplicated(ctx, ref, sizeBytes)
	}
	if _, err := p.GetVolume(ctx, ref); err != nil { // checks the handle, class, file system, folder
		return ksi.ExpandStatus{}, err
	}
	fs, err := ParamsFrom(ref.Parameters, ref.Secrets)
	if err != nil {
		return ksi.ExpandStatus{}, err
	}
	qctx, cancel := bound(ctx, p.CallTimeout)
	defer cancel()
	have, err := p.Run.Quota(qctx, fs.FS, "/"+ref.Handle)
	if err != nil {
		return ksi.ExpandStatus{}, timedOut(qctx, "juicefs quota get", err)
	}
	if want := QuotaGiB(sizeBytes); want > have {
		if err := p.Run.SetQuota(qctx, fs.FS, "/"+ref.Handle, want); err != nil {
			return ksi.ExpandStatus{}, timedOut(qctx, "juicefs quota set", err)
		}
		p.logf("file system %s (%s): %s grown to %d GiB (was %d)", fs.Name, fs.Key(), ref.Handle, want, have)
		have = want
	}
	return ksi.ExpandStatus{SizeBytes: have << 30}, nil
}

// DeleteVolume implements ksi.Controller: removes the volume's folder, in the background (a big
// one takes a while), answering ErrInProgress until it's gone.
func (p *Provider) DeleteVolume(ctx context.Context, ref ksi.VolumeRef) error {
	if ref.Class == ReplicatedDriver {
		return p.deleteReplicated(ctx, ref)
	}
	if err := checkHandle(ref.Handle); err != nil {
		return err
	}
	if err := driverOf(ref.Class); err != nil {
		return err
	}
	fs, err := ParamsFrom(ref.Parameters, ref.Secrets)
	if err != nil {
		return err
	}
	root, err := p.root(ctx, fs)
	if err != nil {
		return err
	}
	key := fs.Key() + "/" + ref.Handle
	dir := filepath.Join(root, filepath.FromSlash(ref.Handle))
	p.mu.Lock()
	done, busy := p.deleting[key]
	if !busy {
		if _, err := os.Lstat(dir); errors.Is(err, os.ErrNotExist) {
			err, had := p.delErr[key]
			delete(p.delErr, key)
			p.mu.Unlock()
			if had && err != nil {
				return err
			}
			return driver.ErrNotFound
		}
		if p.deleting == nil {
			p.deleting, p.delErr = map[string]chan struct{}{}, map[string]error{}
		}
		done = make(chan struct{})
		p.deleting[key] = done
		go func() {
			err := os.RemoveAll(dir)
			if err == nil {
				// The silo's folder goes with its last volume (it holds others while they're there).
				_ = os.Remove(filepath.Dir(dir))
			}
			p.mu.Lock()
			delete(p.deleting, key)
			if err != nil {
				p.delErr[key] = err
			}
			p.mu.Unlock()
			if err == nil {
				p.scheduleGC(fs) // in the background: leaked objects are the whole file system's (gc.go)
			}
			close(done)
			p.logf("file system %s (%s): deleted %s", fs.Name, fs.Key(), ref.Handle)
		}()
	}
	p.mu.Unlock()
	wait := p.DeleteWait
	if wait <= 0 {
		wait = 5 * time.Second
	}
	select {
	case <-done:
	case <-time.After(wait):
		return fmt.Errorf("deleting %s: %w", ref.Handle, driver.ErrInProgress)
	case <-ctx.Done():
		return ctx.Err()
	}
	p.mu.Lock()
	err = p.delErr[key]
	delete(p.delErr, key)
	p.mu.Unlock()
	return err
}

var _ ksi.Controller = (*Provider)(nil)
