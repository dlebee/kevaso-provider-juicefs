package juicefs

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"kevaso.com/core/sdk/driver"
	"kevaso.com/core/sdk/ksi"
)

// The replicated driver (research D001, E043, E061–E064): every volume is a JuiceFS file system
// of its own, its metadata in a SQLite file on the host that mounts it, replicated continuously to
// the bucket by Litestream, its data in the same bucket. No metadata server. One host writes at a
// time, held to it by a lease object in the bucket (lease.go). On another host the volume is
// restored from the bucket: a hard crash of its host loses the last second or so of writes
// (E061: 0.5–0.9 s with Litestream's 1 s sync).
//
// Bucket layout, per volume NAME (kvo-…, derived from the volume's ID):
//
//	NAME/…                       JuiceFS's own objects (chunks/, juicefs_uuid); juicefs format wants
//	                             this prefix empty, so Kevaso's own objects are beside it:
//	kevaso/NAME/volume.json      the volume's record: its ID and size (the controller side writes it)
//	kevaso/NAME/lease            the lease
//	kevaso/NAME/litestream/…     Litestream's replica of the metadata
//
// The controller side writes the record and deletes volumes; it never touches the metadata. The
// node side does everything else (node.go, keeper.go): take the lease, restore the metadata (or
// format the file system, the first time), start Litestream, mount, keep the lease.

// ReplicatedDriver is the replicated driver's name (a StorageClass's spec.driver).
const ReplicatedDriver = "juicefs-replicated"

// The replicated driver's StorageClass parameters (bucket and cacheSizeMiB as the juicefs
// driver's).
const (
	ParamRegion    = "region"
	ParamTrashDays = "trashDays"
)

var replicatedParams = []string{ParamBucket, ParamRegion, ParamTrashDays, ParamCacheSizeMiB}

// Fixed for every replicated volume.
const (
	// Heartbeat is JuiceFS's session heartbeat: every one is a metadata write Litestream ships to
	// the bucket. One writer per volume needs it only to clean up stale sessions; 60 s instead of
	// 12 s cuts an idle volume's bucket writes by about two thirds (E062).
	Heartbeat = "60s"
	// SyncInterval is Litestream's: the most a hard crash loses, about (E061).
	SyncInterval = "1s"
)

// Replicated is a replicated StorageClass: its bucket and how volumes are made in it.
type Replicated struct {
	Bucket       string // the bucket's URL, as given (https://ENDPOINT/BUCKET)
	Endpoint     string // https://ENDPOINT
	BucketName   string // BUCKET
	Region       string
	TrashDays    int
	CacheSizeMiB int
	AccessKey    string
	SecretKey    string
}

// Env is juicefs's and Litestream's environment: the key pair, never in arguments or a file.
func (r Replicated) Env() []string {
	var env []string
	if r.AccessKey != "" {
		env = append(env, "ACCESS_KEY="+r.AccessKey)
	}
	if r.SecretKey != "" {
		env = append(env, "SECRET_KEY="+r.SecretKey)
	}
	return env
}

// ReplicatedFrom reads a call's replicated StorageClass: bucket required, a path-style URL
// (https://ENDPOINT/BUCKET, as JuiceFS and Litestream both take it); region default us-east-1;
// trashDays default 1, never 0 (E043: a restored volume's older metadata still uses chunks that
// were deleted after it; trash keeps them); cacheSizeMiB. The secret's access-key and secret-key.
func ReplicatedFrom(parameters map[string]string, secrets map[string][]byte) (Replicated, error) {
	for k := range parameters {
		if !slices.Contains(replicatedParams, k) {
			return Replicated{}, fmt.Errorf("StorageClass parameter %q: unknown for %s (%s)", k, ReplicatedDriver, strings.Join(replicatedParams, ", "))
		}
	}
	r := Replicated{Bucket: parameters[ParamBucket], Region: parameters[ParamRegion], TrashDays: 1}
	if r.Bucket == "" {
		return Replicated{}, fmt.Errorf("the StorageClass has no parameter %s (the bucket's URL, https://ENDPOINT/BUCKET)", ParamBucket)
	}
	u, err := url.Parse(r.Bucket)
	name := strings.Trim(u.EscapedPath(), "/")
	if err != nil || (u.Scheme != "https" && u.Scheme != "http") || u.Host == "" || name == "" || strings.Contains(name, "/") || u.RawQuery != "" {
		return Replicated{}, fmt.Errorf("the StorageClass's %s %q: want https://ENDPOINT/BUCKET (path-style, no prefix)", ParamBucket, r.Bucket)
	}
	r.Endpoint, r.BucketName = u.Scheme+"://"+u.Host, name
	if r.Region == "" {
		r.Region = "us-east-1"
	}
	if s := parameters[ParamTrashDays]; s != "" {
		n, err := strconv.Atoi(s)
		if err != nil || n < 1 {
			return Replicated{}, fmt.Errorf("the StorageClass's %s %q: want 1 or more (a restore needs the trash: chunks its metadata still uses)", ParamTrashDays, s)
		}
		r.TrashDays = n
	}
	if s := parameters[ParamCacheSizeMiB]; s != "" {
		n, err := strconv.Atoi(s)
		if err != nil || n < 0 {
			return Replicated{}, fmt.Errorf("the StorageClass's %s %q: want a whole number of MiB", ParamCacheSizeMiB, s)
		}
		r.CacheSizeMiB = n
	}
	r.AccessKey = strings.TrimRight(string(secrets["access-key"]), "\r\n")
	r.SecretKey = strings.TrimRight(string(secrets["secret-key"]), "\r\n")
	return r, nil
}

// replicatedPrefix starts every replicated volume's handle: replicated/UID/NAME.
const replicatedPrefix = "replicated/"

// ReplicatedHandleFor is a replicated volume's handle, from the ID kevasod picks (UID/NAME).
func ReplicatedHandleFor(id string) (string, error) {
	if _, err := HandleFor(id); err != nil {
		return "", err
	}
	return replicatedPrefix + id, nil
}

// checkReplicatedHandle accepts only handles ReplicatedHandleFor makes, and answers the volume's
// ID.
func checkReplicatedHandle(h string) (string, error) {
	id, ok := strings.CutPrefix(h, replicatedPrefix)
	if !ok {
		return "", fmt.Errorf("handle %q isn't one of %s's: %w", h, ReplicatedDriver, driver.ErrNotFound)
	}
	if _, err := HandleFor(id); err != nil {
		return "", fmt.Errorf("handle %q: %w", h, driver.ErrNotFound)
	}
	return id, nil
}

// VolumeName is a replicated volume's JuiceFS file system name, and its prefix in the bucket:
// kvo- and a hash of its ID (JuiceFS names: 3–63 letters, digits and -).
func VolumeName(id string) string {
	h := sha256.Sum256([]byte(id))
	return "kvo-" + hex.EncodeToString(h[:10])
}

// The volume's keys in the bucket.
func kevasoPrefix(name string) string   { return "kevaso/" + name + "/" }
func recordKey(name string) string      { return kevasoPrefix(name) + "volume.json" }
func leaseKey(name string) string       { return kevasoPrefix(name) + "lease" }
func litestreamPath(name string) string { return kevasoPrefix(name) + "litestream" }

// volumeKeys is every object of the volume: JuiceFS's and Kevaso's (max as Store.List, per prefix).
func volumeKeys(ctx context.Context, s Store, name string, max int) ([]string, error) {
	var keys []string
	for _, prefix := range []string{name + "/", kevasoPrefix(name)} {
		k, err := s.List(ctx, prefix, max)
		if err != nil {
			return nil, err
		}
		keys = append(keys, k...)
	}
	return keys, nil
}

// Record is a replicated volume's record in the bucket.
type Record struct {
	ID      string `json:"id"`
	SizeGiB int64  `json:"sizeGiB"`
}

// readRecord is the volume's record and its ETag; errNoObject when there is none.
func readRecord(ctx context.Context, s Store, name string) (Record, string, error) {
	b, etag, err := s.Get(ctx, recordKey(name))
	if err != nil {
		return Record{}, "", err
	}
	var r Record
	if err := json.Unmarshal(b, &r); err != nil {
		return Record{}, "", fmt.Errorf("volume %s's record: %w", name, err)
	}
	return r, etag, nil
}

// replicatedClass is the replicated driver as GetInfo says it: global, mounted by the node side.
var replicatedClass = ksi.Class{Name: ReplicatedDriver, Topology: ksi.TopologyGlobal, Reach: ksi.ReachMount,
	Description: "JuiceFS volumes with no metadata server: metadata on the host, replicated to the bucket; a host's crash loses about the last second of writes"}

// ── the controller side ──

// replicatedState is the controller side's for the replicated driver.
type replicatedState struct {
	mu       sync.Mutex
	probed   map[string]bool          // bucket URL → honours conditional writes
	deleting map[string]chan struct{} // bucket URL + name → closed when its objects are gone
	delErr   map[string]error
}

func (p *Provider) store(r Replicated) Store {
	if p.Stores != nil {
		return p.Stores(r)
	}
	return NewS3(r.Endpoint, r.Region, r.BucketName, r.AccessKey, r.SecretKey)
}

// ProbeConditional checks that a bucket honours S3 conditional writes, which the lease needs: a
// create-only write over an object is refused, and so is a write naming a stale ETag (E063, E064).
// It writes, and removes, one object under kevaso-probe/.
func ProbeConditional(ctx context.Context, s Store, key string) error {
	defer func() { _ = s.Delete(context.WithoutCancel(ctx), []string{key}) }()
	_ = s.Delete(ctx, []string{key})
	e1, err := s.Put(ctx, key, []byte("one"), "")
	if err != nil {
		return fmt.Errorf("probing the bucket: create: %w", err)
	}
	if _, err := s.Put(ctx, key, []byte("two"), ""); !errors.Is(err, errPrecondition) {
		return fmt.Errorf("the bucket doesn't refuse a create-only write over an object (If-None-Match: *; got %v): it can't hold a %s lease", err, ReplicatedDriver)
	}
	e2, err := s.Put(ctx, key, []byte("three"), e1)
	if err != nil {
		return fmt.Errorf("probing the bucket: a write with the right ETag: %w", err)
	}
	if _, err := s.Put(ctx, key, []byte("four"), e1); !errors.Is(err, errPrecondition) {
		return fmt.Errorf("the bucket doesn't refuse a write with a stale ETag (If-Match; got %v): it can't hold a %s lease", err, ReplicatedDriver)
	}
	if b, e, err := s.Get(ctx, key); err != nil || string(b) != "three" || e != e2 {
		return fmt.Errorf("probing the bucket: read back %q (ETag %s, want %s): %v", b, e, e2, err)
	}
	return nil
}

// probe checks a bucket once per process.
func (p *Provider) probe(ctx context.Context, r Replicated, s Store) error {
	p.rep.mu.Lock()
	ok := p.rep.probed[r.Bucket]
	p.rep.mu.Unlock()
	if ok {
		return nil
	}
	if err := ProbeConditional(ctx, s, "kevaso-probe/"+strconv.FormatInt(time.Now().UnixNano(), 36)); err != nil {
		return err
	}
	p.rep.mu.Lock()
	if p.rep.probed == nil {
		p.rep.probed = map[string]bool{}
	}
	p.rep.probed[r.Bucket] = true
	p.rep.mu.Unlock()
	return nil
}

func (p *Provider) busy(r Replicated, name string) bool {
	p.rep.mu.Lock()
	defer p.rep.mu.Unlock()
	_, ok := p.rep.deleting[r.Bucket+"/"+name]
	return ok
}

// ensureReplicated writes the volume's record (once; a bigger size grows it). The file system
// itself is made by the node side, the first time it mounts the volume.
func (p *Provider) ensureReplicated(ctx context.Context, v ksi.Volume) (ksi.VolumeStatus, error) {
	h, err := ReplicatedHandleFor(v.ID)
	if err != nil {
		return ksi.VolumeStatus{}, err
	}
	if v.SizeBytes <= 0 {
		return ksi.VolumeStatus{}, fmt.Errorf("volume %s needs a size: give it one in the silo's volumes[].size (e.g. 10Gi); a JuiceFS volume is held to it", h)
	}
	r, err := ReplicatedFrom(v.Parameters, v.Secrets)
	if err != nil {
		return ksi.VolumeStatus{}, err
	}
	ctx, cancel := bound(ctx, p.CallTimeout)
	defer cancel()
	s := p.store(r)
	if err := p.probe(ctx, r, s); err != nil {
		return ksi.VolumeStatus{}, err
	}
	name := VolumeName(v.ID)
	if p.busy(r, name) {
		return ksi.VolumeStatus{}, fmt.Errorf("volume %s is being deleted: %w", h, driver.ErrInProgress)
	}
	gib := QuotaGiB(v.SizeBytes)
	size, err := p.growRecord(ctx, s, name, v.ID, gib, true)
	if err != nil {
		return ksi.VolumeStatus{}, err
	}
	return ksi.VolumeStatus{Handle: h, SizeBytes: size << 30, SizeEnforced: true}, nil
}

// growRecord makes the record at least gib big (creating it if create), and answers its size.
func (p *Provider) growRecord(ctx context.Context, s Store, name, id string, gib int64, create bool) (int64, error) {
	for range 5 {
		rec, etag, err := readRecord(ctx, s, name)
		switch {
		case errors.Is(err, errNoObject) && create:
			b, _ := json.Marshal(Record{ID: id, SizeGiB: gib})
			if _, err := s.Put(ctx, recordKey(name), b, ""); errors.Is(err, errPrecondition) {
				continue // made meanwhile: read it
			} else if err != nil {
				return 0, err
			}
			p.logf("replicated volume %s (%s): created, %d GiB", id, name, gib)
			return gib, nil
		case errors.Is(err, errNoObject):
			return 0, fmt.Errorf("volume %s: %w", id, driver.ErrNotFound)
		case err != nil:
			return 0, err
		}
		if rec.ID != id {
			return 0, fmt.Errorf("volume %s: its bucket prefix %s holds volume %q", id, name, rec.ID)
		}
		if rec.SizeGiB >= gib {
			return rec.SizeGiB, nil
		}
		was := rec.SizeGiB
		rec.SizeGiB = gib
		b, _ := json.Marshal(rec)
		if _, err := s.Put(ctx, recordKey(name), b, etag); errors.Is(err, errPrecondition) {
			continue
		} else if err != nil {
			return 0, err
		}
		p.logf("replicated volume %s (%s): grown to %d GiB (was %d; its host applies it within %s)", id, name, gib, was, recordPoll)
		return gib, nil
	}
	return 0, fmt.Errorf("volume %s: its record keeps changing: %w", id, driver.ErrInProgress)
}

// getReplicated finds the volume's record.
func (p *Provider) getReplicated(ctx context.Context, ref ksi.VolumeRef) (ksi.VolumeStatus, error) {
	id, err := checkReplicatedHandle(ref.Handle)
	if err != nil {
		return ksi.VolumeStatus{}, err
	}
	r, err := ReplicatedFrom(ref.Parameters, ref.Secrets)
	if err != nil {
		return ksi.VolumeStatus{}, err
	}
	name := VolumeName(id)
	if p.busy(r, name) {
		return ksi.VolumeStatus{}, fmt.Errorf("volume %s is being deleted: %w", ref.Handle, driver.ErrInProgress)
	}
	ctx, cancel := bound(ctx, p.CallTimeout)
	defer cancel()
	rec, _, err := readRecord(ctx, p.store(r), name)
	if errors.Is(err, errNoObject) {
		return ksi.VolumeStatus{}, fmt.Errorf("volume %s: %w", ref.Handle, driver.ErrNotFound)
	}
	if err != nil {
		return ksi.VolumeStatus{}, err
	}
	return ksi.VolumeStatus{Handle: ref.Handle, SizeBytes: rec.SizeGiB << 30, SizeEnforced: true}, nil
}

// expandReplicated grows the record; the volume's host applies it to the file system's capacity
// within recordPoll.
func (p *Provider) expandReplicated(ctx context.Context, ref ksi.VolumeRef, sizeBytes int64) (ksi.ExpandStatus, error) {
	if _, err := p.getReplicated(ctx, ref); err != nil {
		return ksi.ExpandStatus{}, err
	}
	id, _ := checkReplicatedHandle(ref.Handle)
	r, _ := ReplicatedFrom(ref.Parameters, ref.Secrets)
	ctx, cancel := bound(ctx, p.CallTimeout)
	defer cancel()
	size, err := p.growRecord(ctx, p.store(r), VolumeName(id), id, QuotaGiB(sizeBytes), false)
	if err != nil {
		return ksi.ExpandStatus{}, err
	}
	return ksi.ExpandStatus{SizeBytes: size << 30}, nil
}

// deleteReplicated removes every object of the volume, in the background, answering
// ErrInProgress until they're gone. A volume whose lease is still renewed (mounted somewhere) is
// refused.
func (p *Provider) deleteReplicated(ctx context.Context, ref ksi.VolumeRef) error {
	id, err := checkReplicatedHandle(ref.Handle)
	if err != nil {
		return err
	}
	r, err := ReplicatedFrom(ref.Parameters, ref.Secrets)
	if err != nil {
		return err
	}
	name := VolumeName(id)
	key := r.Bucket + "/" + name
	s := p.store(r)
	p.rep.mu.Lock()
	done, busy := p.rep.deleting[key]
	if !busy {
		if err, had := p.rep.delErr[key]; had {
			delete(p.rep.delErr, key)
			p.rep.mu.Unlock()
			return err
		}
		p.rep.mu.Unlock()
		gctx, cancel := bound(ctx, p.CallTimeout)
		objs, err := volumeKeys(gctx, s, name, 1)
		cancel()
		if err != nil {
			return err
		}
		if len(objs) == 0 {
			return driver.ErrNotFound
		}
		p.rep.mu.Lock()
		if done, busy = p.rep.deleting[key]; !busy {
			if p.rep.deleting == nil {
				p.rep.deleting, p.rep.delErr = map[string]chan struct{}{}, map[string]error{}
			}
			done = make(chan struct{})
			p.rep.deleting[key] = done
			go p.removeVolume(s, r, id, name, key, done)
		}
	}
	p.rep.mu.Unlock()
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
	p.rep.mu.Lock()
	err = p.rep.delErr[key]
	delete(p.rep.delErr, key)
	p.rep.mu.Unlock()
	return err
}

// removeVolume waits out a lease nobody renews (a host that died with the volume mounted),
// refuses one that is renewed, and removes the volume's objects, its record last.
func (p *Provider) removeVolume(s Store, r Replicated, id, name, key string, done chan struct{}) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Minute)
	defer cancel()
	err := func() error {
		l := &Lease{Store: s, Key: leaseKey(name), Holder: "kevaso-delete", TTL: p.LeaseTTL, Now: p.Now, Sleep: p.Sleep}
		if _, _, err := s.Get(ctx, l.Key); err == nil {
			if err := l.Acquire(ctx); err != nil {
				var held ErrLeaseHeld
				if errors.As(err, &held) {
					return fmt.Errorf("volume %s is still mounted: %w", id, err)
				}
				return err
			}
		}
		keys, err := volumeKeys(ctx, s, name, 0)
		if err != nil {
			return err
		}
		keys = slices.DeleteFunc(keys, func(k string) bool { return k == recordKey(name) })
		if err := s.Delete(ctx, keys); err != nil {
			return err
		}
		return s.Delete(ctx, []string{recordKey(name)})
	}()
	p.rep.mu.Lock()
	delete(p.rep.deleting, key)
	if err != nil {
		p.rep.delErr[key] = err
	}
	p.rep.mu.Unlock()
	close(done)
	if err != nil {
		p.logf("replicated volume %s (%s): delete: %v", id, name, err)
	} else {
		p.logf("replicated volume %s (%s): deleted", id, name)
	}
}
