//go:build e2e

// Package e2e runs the juicefs storage class on real Linodes, set up the way a user would: one
// Linode is the control plane and three are docker workers. JuiceFS's metadata database is
// Postgres, the official image, running as a Kevaso silo on the worker db with a local volume and a
// HostPort service on db's private address, open to the cluster's machines only. Its bucket
// is Linode Object Storage: a bucket made for the run, with a key that reaches that bucket only.
// The provider is installed with kvo as a Provider (this repo's provider.yaml, its build served
// from the control plane), the file system as a StorageClass with its secret in kevaso-system, and
// a container silo with a juicefs volume on w1 or w2 is formatted, mounted, sized, moved, and after
// its host is powered off moved by hand, cut off from its metadata database, and deleted.
//
// It costs money and needs a token, so it only runs when asked:
//
//	KEVASO_LINODE_TOKEN_FILE=~/linode-token.txt go test -tags e2e -count=1 -v -timeout 100m -run TestJuiceFS ./test/e2e/
//
// Everything it makes (the Linodes, the bucket and its key) is labelled kvt-jfs-RUN and deleted at
// the end, also when it fails (the bucket emptied first); KEVASO_E2E_KEEP=1 keeps a failed run's.
// The machines and sweeps are the Linode provider's linodetest bed; TestSweep deletes what a dead
// run left:
//
//	KEVASO_E2E_SWEEP=kvt-jfs- KEVASO_LINODE_TOKEN_FILE=~/linode-token.txt go test -tags e2e -run TestSweep ./test/e2e/
//
// The bucket's region is KEVASO_E2E_OBJ_REGION, us-ord by default: the Linodes' region,
// ca-central, has no Object Storage.
//
// Why Postgres for the metadata (not Redis): it's the engine research E029 ran the outage test
// against, and it's durable on disk with no tuning (Redis needs appendonly and noeviction set to
// be a safe JuiceFS engine).
package e2e

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"kevaso.com/provider-juicefs/juicefs"
	"kevaso.com/provider-linode/linodetest"
)

const (
	prefix         = "kvt-jfs-"
	juicefsVersion = "1.4.2"
	pgImage        = "docker.io/library/postgres:16"      // the official image
	pgNS           = "jfs-meta"                           // the metadata database's namespace
	pgDown         = "/tmp/kvt-down"                      // in the database's silo: while it exists, Postgres stays stopped
	unit           = "kevaso-provider-juicefs-controller" // the Provider's sides, one unit each
	nodeUnit       = "kevaso-provider-juicefs-node"
	credDir        = "/root/kvt-jfs" // the run's credentials on the machines the test runs juicefs on (root only)
	ns             = "e2e"
)

type condition struct{ Type, Status, Reason, Message string }

type silo struct {
	Metadata struct {
		UID        string `json:"uid"`
		Generation int64  `json:"generation"`
	} `json:"metadata"`
	Status struct {
		Phase      string      `json:"phase"`
		Host       string      `json:"host"`
		SiloIP     string      `json:"siloIP"`
		Movable    string      `json:"movable"`
		MovingFrom string      `json:"movingFrom"`
		Conditions []condition `json:"conditions"`
		Volumes    []struct {
			Name            string `json:"name"`
			Handle          string `json:"handle"`
			AttachedTo      string `json:"attachedTo"`
			Mounted         bool   `json:"mounted"`
			Message         string `json:"message"`
			SizeBytes       int64  `json:"sizeBytes"`
			SizeNotEnforced bool   `json:"sizeNotEnforced"`
		} `json:"volumes"`
	} `json:"status"`
}

func (s silo) cond(t string) condition {
	for _, c := range s.Status.Conditions {
		if c.Type == t {
			return c
		}
	}
	return condition{}
}

func (s silo) mounted() bool {
	return s.Status.Phase == "Running" && len(s.Status.Volumes) == 1 && s.Status.Volumes[0].Mounted &&
		s.Status.Volumes[0].AttachedTo == s.Status.Host
}

func secret(n int) string {
	b := make([]byte, n)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

func TestJuiceFS(t *testing.T) {
	tokenFile := os.Getenv("KEVASO_LINODE_TOKEN_FILE")
	if tokenFile == "" {
		t.Skip("KEVASO_LINODE_TOKEN_FILE not set: this test creates real Linodes")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 95*time.Minute)
	// Cancelled after every other cleanup (the first registered runs last): the failure
	// diagnostics run kvo with it.
	t.Cleanup(cancel)
	b := linodetest.NewBed(t, tokenFile, prefix)
	// One run at a time: a dead run's machines are swept first (TestSweep).
	if left, _, _, _, err := b.Owned(ctx, func(label string, _ []string) bool { return strings.HasPrefix(label, prefix) }); err != nil {
		t.Fatal(err)
	} else if len(left) > 0 {
		t.Fatalf("%d Linode(s) labelled %s… are still there (a run died?): run TestSweep first", len(left), prefix)
	}
	t.Logf("run %s, region %s", b.Tag, b.Region)
	b.CleanupAtEnd(t)
	started := time.Now()
	t.Cleanup(func() {
		t.Logf("4 Linodes for %s: about %.1f Linode-hours", time.Since(started).Round(time.Second), 4*time.Since(started).Hours())
	})

	cl := newHarness(ctx, t, b)
	plugin := cl.kit.Build("kevaso-provider-juicefs", "kevaso.com/provider-juicefs/cmd/kevaso-provider-juicefs", "linux", "")
	manifest, _ := filepath.Abs("../../provider.yaml")
	get := func(name string) silo {
		var s silo
		cl.get(&s, "silo", name, ns)
		return s
	}
	report := func(step, f string, a ...any) { t.Logf("STEP %s PASS: %s", step, fmt.Sprintf(f, a...)) }

	// 1. Four Linodes: a control plane and three docker workers: w1 and w2 for the silo with the
	// juicefs volume, db for its metadata database.
	ms := b.CreateAll(ctx, "db", "cp", "w1", "w2")
	db, cp, w1, w2 := ms["db"], ms["cp"], ms["w1"], ms["w2"]
	workers := map[string]linodetest.Machine{"w1": w1, "w2": w2}
	// The Provider's controller side runs on any worker (provider.yaml: placement on workers), db too.
	anyWorker := map[string]linodetest.Machine{"w1": w1, "w2": w2, "db": db}
	t.Cleanup(func() {
		cl.diagnose(map[string]linodetest.Machine{"cp": cp, "w1": w1, "w2": w2, "db": db}, unit, nodeUnit)
		if t.Failed() {
			out, _ := cl.c.Kvo("", "describe", "silo", "pg", "-n", pgNS)
			t.Logf("── kvo describe silo pg -n %s ──\n%s", pgNS, out)
			out, _ = b.SSH(context.Background(), db, "nft list ruleset 2>&1 | grep -n -i -e 5432 -e dnat | head -20")
			t.Logf("── db's rules for 5432 ──\n%s", out)
			out, _ = b.SSH(context.Background(), db, "docker logs --tail 30 $(docker ps -aq --filter label=kevaso.com/name=pg | head -1) 2>&1")
			t.Logf("── pg's container on db ──\n%s", out)
		}
	})

	// The bucket: Linode Object Storage, made for this run, and a key that reaches it only.
	store := b.CreateObjectStore(ctx, t, objRegion())
	bucket := store.Endpoint
	if resp, err := http.Get(bucket + "/"); err != nil {
		t.Fatalf("the bucket: %v", err)
	} else if _ = resp.Body.Close(); resp.StatusCode != http.StatusForbidden {
		t.Fatalf("an anonymous request to the bucket: HTTP %d, want 403", resp.StatusCode)
	}
	// Per-run credentials (the key's pair, and the database's password generated here), kept in
	// files only (never printed).
	creds := t.TempDir()
	cred := map[string]string{"access-key": store.AccessKey, "secret-key": store.SecretKey, "meta-password": secret(18)}
	for n, v := range cred {
		if err := os.WriteFile(filepath.Join(creds, n), []byte(v+"\n"), 0o600); err != nil {
			t.Fatal(err)
		}
	}

	// The cluster. w1 and w2 carry the label the juicefs silos are placed by; db carries the
	// database.
	cl.initCP(cp, "cp")
	cl.addWorker(w1, "w1", "docker")
	cl.addWorker(w2, "w2", "docker")
	cl.addWorker(db, "db", "docker")
	kvo := func(args ...string) string { t.Helper(); return cl.c.MustKvo("", args...) }
	kvo("label", "host", "w1", "jfs=apps")
	kvo("label", "host", "w2", "jfs=apps")

	// Postgres, as a user runs it on Kevaso: the official image in a silo on db, its data on a
	// local volume, its password a secret delivered as a file, port 5432 open on db's private
	// address to the cluster's other machines only (a HostPort service). Its command starts the
	// image's entrypoint unless pgDown exists: the test's switch for stopping the database (step 7).
	cl.c.MustKvo("apiVersion: kevaso/v1\nkind: Namespace\nmetadata: { name: "+pgNS+" }\n", "apply", "-f", "-")
	kvo("create", "secret", "pg", "-n", pgNS, "--from-file", "password="+filepath.Join(creds, "meta-password"))
	run := "export POSTGRES_USER=juicefs POSTGRES_DB=juicefs POSTGRES_PASSWORD_FILE=/run/secrets/pg/password PGDATA=/var/lib/postgresql/data/pgdata; " +
		"trap 'kill -INT ${p:-0} 2>/dev/null; wait ${p:-0}; exit 0' TERM INT; " +
		"while :; do if [ -e " + pgDown + " ]; then sleep 1; continue; fi; docker-entrypoint.sh postgres & p=$!; wait $p; done"
	// Every machine that uses the database: cp (the test's juicefs commands), w1 and w2 (the node
	// sides), and db itself (the controller side runs on any worker, and a host reaches its own
	// silo's host port only as a listed source).
	sources := []string{cp.Private + "/32", w1.Private + "/32", w2.Private + "/32", db.Private + "/32"}
	cl.c.MustKvo(fmt.Sprintf(`apiVersion: kevaso/v1
kind: VolumeClaim
metadata: { name: pg-data, namespace: %[1]s }
spec: { class: local, size: 2Gi }   # the host's own disk: made on db, where the silo is placed
---
apiVersion: kevaso/v1
kind: Grant
metadata: { name: pg, namespace: %[1]s }
spec:
  secrets:
    - { name: pg, key: password, deliver: file, path: /run/secrets/pg/password }
---
apiVersion: kevaso/v1
kind: Silo
metadata: { name: pg, namespace: %[1]s }
spec:
  runtime: docker
  container:
    image: %[2]s
    command: [sh, -c, %[3]q]
  resources: { requests: { cpu: 1, memory: 512Mi } }
  placement: { hostSelector: { kevaso.com/hostname: db } }
  grants: [pg]
  volumes:
    - { name: data, claim: pg-data, mountPath: /var/lib/postgresql/data }
  ports: [{ name: pg, port: 5432 }]
  services:
    - type: HostPort
      hostPort: { worker: internal }
      ports: [{ port: pg, sources: [%[4]s] }]
`, pgNS, pgImage, run, strings.Join(sources, ", ")), "apply", "-f", "-")
	pg := func(script string) (string, error) {
		return cl.c.Kvo("", "exec", "silo", "pg", "-n", pgNS, "--", "sh", "-c", script)
	}
	ready := "i=0; until pg_isready -q -h 127.0.0.1 -U juicefs; do i=$((i+1)); [ $i -lt 300 ] || exit 1; sleep 0.2; done"
	linodetest.Eventually(t, "Postgres answering in silo pg on db", 10*time.Minute, func() (bool, string) {
		var p silo
		cl.get(&p, "silo", "pg", pgNS)
		if p.Status.Phase != "Running" {
			return false, fmt.Sprintf("%+v", p.Status)
		}
		out, err := pg(ready)
		return err == nil, fmt.Sprintf("on %s: %v %s", p.Status.Host, err, lastLines(out, 2))
	})
	if out, err := pg("psql -q -U juicefs -d juicefs -c 'CREATE DATABASE juicefs_fresh'"); err != nil {
		t.Fatalf("CREATE DATABASE juicefs_fresh: %v %s", err, out)
	}
	pgVersion, _ := pg("postgres --version")
	meta := "postgres://juicefs@" + db.Private + ":5432/juicefs"
	// Open from the cluster's machines, on db's private address; closed on its public one.
	linodetest.Eventually(t, "port 5432 on db's private address from w1", 2*time.Minute, func() (bool, string) {
		out, err := b.SSH(ctx, w1, "timeout 5 bash -c '</dev/tcp/"+db.Private+"/5432' && echo open")
		return err == nil && strings.Contains(out, "open"), fmt.Sprintf("%v %s", err, out)
	})
	if c, err := net.DialTimeout("tcp", db.Public+":5432", 5*time.Second); err == nil {
		_ = c.Close()
		t.Fatalf("Postgres answers on db's public address")
	}
	// On db itself, a process that isn't Kevaso's agent (this root shell) reaches Postgres
	// through its host port (db is a listed source), never by the silo's own address.
	var pgSilo silo
	cl.get(&pgSilo, "silo", "pg", pgNS)
	dial := func(addr string) string {
		out, _ := b.SSH(ctx, db, "timeout 5 bash -c '</dev/tcp/"+addr+"/5432' 2>/dev/null && echo open || echo shut")
		return strings.TrimSpace(out)
	}
	if got := dial(db.Private); got != "open" {
		t.Fatalf("from db, its own host port %s:5432: %s", db.Private, got)
	}
	if pgSilo.Status.SiloIP == "" {
		t.Fatalf("silo pg has no silo IP: %+v", pgSilo.Status)
	}
	if got := dial(pgSilo.Status.SiloIP); got != "shut" {
		t.Fatalf("from db, a host process reached silo pg by its own address %s: %s", pgSilo.Status.SiloIP, got)
	}
	report("1", "the bucket %s in %s (Linode Object Storage, a key limited to it, anonymous requests refused); Postgres (%s, %s) in silo pg on db "+
		"with a local volume (its claim's), its password a file secret, 5432 a HostPort service on db's private address for cp, w1, w2 and db, closed on its public address; "+
		"on db, a host process reaches it through the host port and not by its silo IP %s",
		store.Label, store.Region, pgImage, strings.TrimSpace(pgVersion), pgSilo.Status.SiloIP)

	// juicefs on every machine that mounts: the node sides' w1 and w2, the controller side's any
	// worker, and cp for the test's own juicefs commands.
	for _, m := range []linodetest.Machine{cp, w1, w2, db} {
		out := cl.mustSSH(ctx, m, installJuiceFS())
		t.Logf("%s: %s", m.Label, lastLines(out, 1))
		// The test's own copy of the credentials, for its juicefs commands and the leak check (the
		// provider gets them from the StorageClass's secret, at each call: nothing on the host).
		if out, err := b.SSHIn(ctx, m, cred["access-key"]+"\n"+cred["secret-key"]+"\n"+cred["meta-password"]+"\n",
			"install -d -m 700 "+credDir+" && umask 077 && read -r a && read -r s && read -r p && "+
				"printf %s \"$a\" > "+credDir+"/access-key && printf %s \"$s\" > "+credDir+"/secret-key && printf %s \"$p\" > "+credDir+"/meta-password"); err != nil {
			t.Fatalf("%s: the test's credentials: %v\n%s", m.Label, err, out)
		}
	}

	// 3a (assumed behaviour 2): what juicefs status says on a database that was never formatted.
	metaPW := "META_PASSWORD=$(cat " + credDir + "/meta-password) "
	fresh, _ := b.SSHIn(ctx, cp, cred["meta-password"]+"\n", "read -r META_PASSWORD; export META_PASSWORD; "+
		"timeout 60 juicefs status postgres://juicefs@"+db.Private+":5432/juicefs_fresh 2>&1; echo \"exit $?\"")
	t.Logf("juicefs status on a never-formatted database:\n%s", lastLines(fresh, 4))
	if !strings.Contains(fresh, "not formatted") || strings.Contains(fresh, "exit 0") {
		t.Errorf("ASSUMPTION WRONG: juicefs status on a fresh database: %q (Exec.Status wants a non-zero exit with \"not formatted\")", lastLines(fresh, 3))
	}

	// 2. The provider, as a cluster admin installs it: the Provider (its node side on both workers,
	// its controller side on one of them, each with its needs and nothing more), then the
	// StorageClass, its secret in kevaso-system with the driver's keys.
	b.InstallProvider(cl.c.Kvo, linodetest.Provider{
		Manifest: manifest,
		Binary:   plugin,
		Config:   map[string]string{"juicefsBinary": "/usr/local/bin/juicefs"},
		Serve:    cp,
		Workers:  []string{"w1", "w2"},
	})
	// The Provider has no secret of its own, so nothing has made kevaso-system yet.
	cl.c.MustKvo("apiVersion: kevaso/v1\nkind: Namespace\nmetadata: { name: kevaso-system }\n", "apply", "-f", "-")
	create := []string{"create", "secret", "juicefs", "-n", "kevaso-system"}
	for _, k := range []string{"access-key", "secret-key", "meta-password"} {
		create = append(create, "--from-file", k+"="+filepath.Join(creds, k))
	}
	kvo(create...)
	cl.c.MustKvo(fmt.Sprintf(`apiVersion: kevaso/v1
kind: StorageClass
metadata: { name: juicefs }
spec:
  provider: juicefs
  driver: juicefs
  parameters: { metadataURL: %q, bucket: %q }
  secretRef: { name: juicefs }
  reclaimPolicy: Delete   # a claim deleted deletes its volume's folder and objects
  allowVolumeExpansion: true   # a claim's size may go up (ExpandVolume: its quota raised)
`, meta, bucket), "apply", "-f", "-")
	// The controller side runs on one worker: the active one.
	activeController := func() linodetest.Machine {
		t.Helper()
		hs, err := linodetest.ProviderHosts(cl.c.Kvo, "juicefs")
		if err != nil {
			t.Fatal(err)
		}
		for _, h := range hs {
			if m, ok := anyWorker[h.Host]; ok && h.Side == "controller" && h.Active {
				return m
			}
		}
		t.Fatalf("no active controller side on a worker: %+v", hs)
		return linodetest.Machine{}
	}
	ctl := activeController()
	show := func(u string) string {
		return "systemctl show " + u + " -p DynamicUser,User,CapabilityBoundingSet,AmbientCapabilities,DevicePolicy,DeviceAllow,KillMode,ProtectSystem,ReadWritePaths,NoNewPrivileges,ActiveState"
	}
	nodeProps := cl.mustSSH(ctx, w1, show(nodeUnit))
	ctlProps := cl.mustSSH(ctx, ctl, show(unit))
	for _, want := range []string{"DynamicUser=no", "CapabilityBoundingSet=cap_sys_admin\n", "DevicePolicy=closed", "/dev/fuse rw", "KillMode=process", "ProtectSystem=no", "NoNewPrivileges=yes", "ActiveState=active"} {
		if !strings.Contains(nodeProps+"\n", want) {
			t.Errorf("node side's unit: no %q in\n%s", want, nodeProps)
		}
	}
	for _, want := range []string{"DynamicUser=no", "CapabilityBoundingSet=cap_sys_admin\n", "/dev/fuse rw", "KillMode=control-group", "ProtectSystem=strict", "ReadWritePaths=/var/lib/kevaso-provider-juicefs", "ActiveState=active"} {
		if !strings.Contains(ctlProps+"\n", want) {
			t.Errorf("controller side's unit: no %q in\n%s", want, ctlProps)
		}
	}
	nsOf := func(u string) string {
		return "readlink /proc/1/ns/mnt /proc/$(systemctl show -p MainPID --value " + u + ")/ns/mnt"
	}
	if l := strings.Fields(cl.mustSSH(ctx, w1, nsOf(nodeUnit))); len(l) != 2 || l[0] != l[1] {
		t.Errorf("node side's mount namespace isn't the host's: %v", l)
	}
	if l := strings.Fields(cl.mustSSH(ctx, ctl, nsOf(unit))); len(l) != 2 || l[0] == l[1] {
		t.Errorf("controller side shares the host's mount namespace: %v", l)
	}
	// The node side's effective capabilities: CAP_SYS_ADMIN (bit 21) only.
	if out := cl.mustSSH(ctx, w1, "grep CapEff /proc/$(systemctl show -p MainPID --value "+nodeUnit+")/status"); !strings.Contains(out, "0000000000200000") {
		t.Errorf("node side's CapEff: %q, want CAP_SYS_ADMIN only", out)
	}
	if t.Failed() {
		t.FailNow()
	}
	linodetest.Eventually(t, "both workers report the juicefs mount driver", 3*time.Minute, func() (bool, string) {
		var seen []string
		ok := true
		for _, w := range []string{"w1", "w2"} {
			var h struct {
				Status struct {
					MountDrivers []string `json:"mountDrivers"`
				} `json:"status"`
			}
			cl.get(&h, "host", w, "")
			ok = ok && slices.Contains(h.Status.MountDrivers, "juicefs/juicefs")
			seen = append(seen, fmt.Sprintf("%s=%v", w, h.Status.MountDrivers))
		}
		return ok, strings.Join(seen, " ")
	})
	report("2", "Provider juicefs registered: controller side on %s, root, CAP_SYS_ADMIN only, /dev/fuse only, "+
		"own mount namespace, ProtectSystem=strict + its state folder; node side root, CapEff CAP_SYS_ADMIN only, /dev/fuse only, the host's mount "+
		"namespace, KillMode=process; w1 and w2 report status.mountDrivers [juicefs/juicefs]", ctl.Label)

	// 3. A docker silo with a juicefs volume.
	objects := func(p string) int {
		names, err := b.Objects(ctx, store.Region, store.Label, p)
		if err != nil {
			t.Fatalf("listing the bucket: %v", err)
		}
		return len(names)
	}
	// The silo's volume is its claim's (a provider's class takes no inline volume): the claim
	// first, then the silo naming it.
	claimUID := func(name string) string {
		t.Helper()
		var c struct {
			Metadata struct {
				UID string `json:"uid"`
			} `json:"metadata"`
		}
		if !cl.get(&c, "volumeclaim", name, ns) || c.Metadata.UID == "" {
			t.Fatalf("claim %s: no UID", name)
		}
		return c.Metadata.UID
	}
	claim := func(name, size string) string {
		return "apiVersion: kevaso/v1\nkind: VolumeClaim\nmetadata: { name: " + name + ", namespace: e2e }\nspec: { class: juicefs, size: " + size + " }\n"
	}
	apply := func(size string) {
		t.Helper()
		cl.c.MustKvo(`apiVersion: kevaso/v1
kind: Namespace
metadata: { name: e2e }
---
`+claim("data", size)+`---
apiVersion: kevaso/v1
kind: Silo
metadata: { name: data, namespace: e2e }
spec:
  runtime: docker
  container:
    image: docker.io/library/alpine:3.20
    command: [sh, -c, "trap 'exit 0' TERM; while :; do sleep 3600 & wait; done"]
  resources: { requests: { cpu: 1, memory: 256Mi } }
  placement: { hostSelector: { jfs: apps } }
  availability: { onHostLoss: Recreate }
  volumes:
    - { name: data, claim: data, mountPath: /data }
`, "apply", "-f", "-")
	}
	apply("1Gi")
	var s silo
	linodetest.Eventually(t, "silo data running with its juicefs volume mounted", 10*time.Minute, func() (bool, string) {
		s = get("data")
		return s.mounted(), fmt.Sprintf("%+v", s.Status)
	})
	// The volume's folder in the file system is its claim's (the Volume's ID is CLAIMUID/data); the
	// node side mounts it where kevasod asks, below the silo's own folder.
	uid := claimUID("data")
	host := workers[s.Status.Host]
	vol := "/var/lib/kevaso/volumes/" + s.Metadata.UID + "/data"
	if s.Status.Volumes[0].Handle != "volumes/"+uid+"/data" || s.Status.Volumes[0].SizeNotEnforced {
		t.Fatalf("volume status: %+v", s.Status.Volumes[0])
	}
	if n := strings.Count(cl.mustSSH(ctx, ctl, "journalctl -u "+unit+" --no-pager"), "formatted (it was new)"); n != 1 {
		t.Errorf("the controller formatted %d times, want once", n)
	}
	ctlNS := "nsenter -t $(systemctl show -p MainPID --value " + unit + ") -m "
	// The file system's root, as the controller side mounts it: StateDir/mnt/KEY.
	root := "/var/lib/kevaso-provider-juicefs/mnt/" + juicefs.Params{FS: juicefs.FS{Metadata: meta, Name: "kevaso"}}.Key()
	cl.mustSSH(ctx, ctl, ctlNS+"test -d "+root+"/volumes/"+uid+"/data")
	mnt := cl.mustSSH(ctx, host, "findmnt -n -o FSTYPE,SOURCE,OPTIONS "+vol)
	if !strings.HasPrefix(mnt, "fuse.juicefs") {
		t.Fatalf("%s on %s: %q, want a juicefs mount", vol, s.Status.Host, mnt)
	}
	if !strings.Contains(mnt, "allow_other") {
		t.Errorf("the node side's mount has no allow_other (virtiofsd and non-root silos need it): %q", mnt)
	}
	kvo("exec", "silo", "data", "-n", ns, "--", "sh", "-c", "echo hello from the silo > /data/probe")
	if out := cl.mustSSH(ctx, ctl, ctlNS+"cat "+root+"/volumes/"+uid+"/data/probe"); !strings.Contains(out, "hello from the silo") {
		t.Fatalf("the probe in the controller's view of the file system: %q", out)
	}
	if out := kvo("exec", "silo", "data", "-n", ns, "--", "ls", "-A", "/data"); strings.TrimSpace(out) != "probe" {
		t.Errorf("the silo sees more than its own folder: %q", out)
	}
	// Names JuiceFS uses for its own files at a mount's root are the silo's to use.
	if out := kvo("exec", "silo", "data", "-n", ns, "--", "sh", "-c", "echo mine > /data/.config && cat /data/.config && rm /data/.config"); strings.TrimSpace(out) != "mine" {
		t.Errorf("a file of the silo's own named .config: %q", out)
	}
	before := objects("kevaso/chunks/")
	kvo("exec", "silo", "data", "-n", ns, "--", "sh", "-c", "head -c 8388608 /dev/urandom > /data/blob && sync && md5sum /data/blob > /data/blob.md5")
	linodetest.Eventually(t, "the blob's chunks in the bucket", 2*time.Minute, func() (bool, string) {
		n := objects("kevaso/chunks/")
		return n > before, fmt.Sprintf("%d objects (before: %d)", n, before)
	})
	// No credential inside the container: environment, process list, mount table, files.
	pattern := "<(cat " + credDir + "/access-key " + credDir + "/secret-key " + credDir + "/meta-password)"
	cid := "$(docker ps -q --filter label=kevaso.com/name=data --filter label=kevaso.com/namespace=e2e)"
	leak := cl.mustSSH(ctx, host, "bash -c '"+
		"c="+cid+"; test -n \"$c\" || { echo no container; exit 1; }; "+
		"echo inspect=$(docker inspect $c | grep -c -F -f "+pattern+"); "+
		"echo procs=$(docker exec $c sh -c \"cat /proc/[0-9]*/environ /proc/[0-9]*/cmdline /proc/mounts; ps -o args\" | grep -a -c -F -f "+pattern+"); "+
		"echo files=$(docker export $c | grep -a -c -F -f "+pattern+"); "+
		"echo volume=$(timeout 120 find "+vol+" -type f -exec grep -a -l -F -f "+pattern+" {} + | wc -l); "+
		"echo hostargv=$(ps -eo args | grep -a -c -F -f "+pattern+")'")
	for _, want := range []string{"inspect=0", "procs=0", "files=0", "volume=0", "hostargv=0"} {
		if !strings.Contains(leak, want) {
			t.Errorf("a credential leaked: want %s in %q", want, leak)
		}
	}
	report("3", "%s formatted once (fresh database: %q), folder volumes/%s/data made by the controller, mounted on %s with --subdir "+
		"(%s), the silo sees only its folder, the probe shows in the controller's view, the blob's chunks are in the bucket (%d → %d objects), "+
		"no credential in the container's inspect/env/argv/mounts/files, the volume or any host argv",
		"kevaso", lastLines(fresh, 1), uid, s.Status.Host, strings.TrimSpace(mnt), before, objects("kevaso/chunks/"))

	// 2 (cont.). The node side's mounts survive a restart of its unit.
	count := "grep -c fuse.juicefs /proc/self/mountinfo"
	n0 := strings.TrimSpace(cl.mustSSH(ctx, host, count))
	cl.mustSSH(ctx, host, "systemctl restart "+nodeUnit+" && sleep 3 && systemctl is-active "+nodeUnit)
	if n1 := strings.TrimSpace(cl.mustSSH(ctx, host, count)); n1 != n0 {
		t.Fatalf("juicefs mounts on %s: %s before restarting the node side, %s after", s.Status.Host, n0, n1)
	}
	if out := kvo("exec", "silo", "data", "-n", ns, "--", "cat", "/data/probe"); !strings.Contains(out, "hello from the silo") {
		t.Fatalf("after restarting the node side: %q", out)
	}
	report("2", "restarting the node side on %s kept its %s juicefs mount(s) and the silo's files", s.Status.Host, n0)

	// 4. Size: the quota holds, and grows with the spec, with the silo running.
	quota := func() string {
		return cl.mustSSH(ctx, cp, metaPW+"juicefs quota get "+meta+" --path /volumes/"+uid+"/data 2>&1")
	}
	q1 := quota()
	if !regexp.MustCompile(`1(\.0)? ?GiB`).MatchString(q1) {
		t.Errorf("quota for size 1Gi: %s", q1)
	}
	ctr := strings.TrimSpace(cl.mustSSH(ctx, host, "docker inspect -f '{{.Id}} {{.State.StartedAt}}' "+cid))
	fill, err := cl.c.Kvo("", "exec", "silo", "data", "-n", ns, "--", "sh", "-c", "dd if=/dev/zero of=/data/fill bs=1M count=1300 conv=fsync 2>&1; echo rc=$?")
	if l := strings.ToLower(fill); !strings.Contains(l, "quota exceeded") || strings.Contains(l, "rc=0") {
		t.Errorf("writing 1300 MiB into a 1 GiB volume: %v %q (want it refused)", err, lastLines(fill, 3))
	}
	kvo("exec", "silo", "data", "-n", ns, "--", "rm", "-f", "/data/fill")
	// The claim grown, its class allowing it: the quota with it, with the silo running.
	cl.c.MustKvo(claim("data", "2Gi"), "apply", "-f", "-")
	linodetest.Eventually(t, "the quota grown to 2 GiB", 3*time.Minute, func() (bool, string) {
		q := quota()
		return regexp.MustCompile(`2(\.0)? ?GiB`).MatchString(q), q
	})
	time.Sleep(20 * time.Second) // the mounting client reloads quotas now and then
	fill2, err := cl.c.Kvo("", "exec", "silo", "data", "-n", ns, "--", "sh", "-c", "dd if=/dev/zero of=/data/fill bs=1M count=1300 conv=fsync 2>&1 && rm /data/fill && echo ok")
	if err != nil || !strings.Contains(fill2, "ok") {
		t.Errorf("1300 MiB into the grown 2 GiB volume: %v %q", err, lastLines(fill2, 3))
	}
	if now := strings.TrimSpace(cl.mustSSH(ctx, host, "docker inspect -f '{{.Id}} {{.State.StartedAt}}' "+cid)); now != ctr {
		t.Errorf("growing the claim restarted the silo: %q → %q", ctr, now)
	}
	// Never down: a smaller size is refused.
	if out, err := cl.c.Kvo(claim("data", "1Gi"), "apply", "-f", "-"); err == nil {
		t.Errorf("claim data shrunk to 1Gi: accepted (%s)", firstLine(out))
	}
	s = get("data")
	report("4", "1Gi: %s; dd of 1300 MiB refused (%s); the claim grown to 2Gi (allowVolumeExpansion) grew the quota with the same container running, the same dd fit, and 1Gi again was refused (status sizeBytes %d)",
		firstLine(grepLine(q1, "GiB")), lastLines(fill, 1), s.Status.Volumes[0].SizeBytes)

	// 5a. A container's own files are not kept, so a plain move is refused. --recreate (the silo
	// is onHostLoss: Recreate) starts a fresh container; the juicefs volume still moves, and the
	// old host unmounts it before the new one mounts.
	from := s.Status.Host
	to := map[string]string{"w1": "w2", "w2": "w1"}[from]
	if want := "yes: workers labelled jfs=apps"; s.Status.Movable != want { // its placement: w1 and w2
		t.Errorf("status.movable: %q, want %s", s.Status.Movable, want)
	}
	t.Log(kvo("move", "silo", "data", "-n", ns, "--to", to, "--recreate"))
	linodetest.Eventually(t, "data running on "+to, 8*time.Minute, func() (bool, string) {
		s = get("data")
		return s.Status.Host == to && s.mounted(), fmt.Sprintf("%+v", s.Status)
	})
	when := func(m linodetest.Machine, what string) float64 {
		out := cl.mustSSH(ctx, m, "journalctl -u "+nodeUnit+" -o short-unix --no-pager | grep -F '"+what+"' | tail -1")
		f, _ := strconv.ParseFloat(firstWord(out), 64)
		return f
	}
	unmounted := when(workers[from], "unmounted "+vol)
	mounted := when(workers[to], "mounted volumes/"+uid+"/data at "+vol)
	if unmounted == 0 || mounted == 0 || unmounted > mounted {
		t.Errorf("order: %s unmounted at %f, %s mounted at %f", from, unmounted, to, mounted)
	}
	if out, _ := b.SSH(ctx, workers[from], "findmnt "+vol); strings.TrimSpace(out) != "" {
		t.Errorf("still mounted on %s after the move: %s", from, out)
	}
	if out := kvo("exec", "silo", "data", "-n", ns, "--", "sh", "-c", "cat /data/probe; md5sum -c /data/blob.md5"); !strings.Contains(out, "hello from the silo") || !strings.Contains(out, "OK") {
		t.Fatalf("files after the move: %q", out)
	}
	report("5", "kvo move --recreate %s → %s: %s unmounted %.1fs before %s mounted; probe and blob checksum there; status.movable %s",
		from, to, from, mounted-unmounted, to, s.Status.Movable)

	// 5b. The host is powered off. It cannot report that its copy stopped, so nothing moves the
	// silo. Once the host is lost, a person runs kvo move --confirm-fenced --recreate (the root
	// is the container's own files, which are host-local; the juicefs volume comes along).
	lost := s.Status.Host
	other := map[string]string{"w1": "w2", "w2": "w1"}[lost]
	b.PowerOff(ctx, workers[lost])
	t.Logf("%s powered off", lost)
	linodetest.Eventually(t, lost+" lost, data still on it", 3*time.Minute, func() (bool, string) {
		s = get("data")
		if s.Status.Host != "" && s.Status.Host != lost {
			t.Fatalf("data moved to %s by itself after %s was powered off", s.Status.Host, lost)
		}
		var h struct {
			Status struct {
				Conditions []condition `json:"conditions"`
			} `json:"status"`
		}
		if !cl.get(&h, "host", lost, "") {
			return false, "host " + lost + " not readable"
		}
		var ready condition
		for _, c := range h.Status.Conditions {
			if c.Type == "Ready" {
				ready = c
			}
		}
		u := s.cond("HostUnreachable")
		hostLost := ready.Status == "Unknown" && ready.Reason == "HostLost"
		waiting := s.Status.Host == lost && s.Status.Phase == "Unknown" && u.Status == "True" && u.Reason == "Waiting"
		return hostLost && waiting, fmt.Sprintf("host Ready=%s/%s phase=%s host=%s HostUnreachable=%+v", ready.Status, ready.Reason, s.Status.Phase, s.Status.Host, u)
	})
	if s.Status.Host != lost {
		t.Fatalf("data is on %s, want it still on lost %s", s.Status.Host, lost)
	}
	if c := s.cond("HostLost"); c.Type != "" {
		t.Errorf("the silo still has a HostLost condition: %+v", c)
	}
	if msg := s.cond("HostUnreachable").Message; !strings.Contains(msg, "--confirm-fenced") || !strings.Contains(msg, "--recreate") {
		t.Errorf("HostUnreachable doesn't name the confirmed recreate: %q", msg)
	}
	t.Log(kvo("move", "silo", "data", "-n", ns, "--to", other, "--confirm-fenced", "--recreate"))
	linodetest.Eventually(t, "data running on "+other, 10*time.Minute, func() (bool, string) {
		s = get("data")
		return s.Status.Host == other && s.mounted(), fmt.Sprintf("%+v", s.Status)
	})
	if out := kvo("exec", "silo", "data", "-n", ns, "--", "sh", "-c", "cat /data/probe; md5sum -c /data/blob.md5"); !strings.Contains(out, "hello from the silo") || !strings.Contains(out, "OK") {
		t.Fatalf("files after the confirmed move: %q", out)
	}
	// The lost host comes back: it must not mount the volume again.
	b.PowerOn(ctx, workers[lost])
	linodetest.Eventually(t, lost+" back", 8*time.Minute, func() (bool, string) {
		out, err := b.SSH(ctx, workers[lost], "systemctl is-active kevasod "+nodeUnit)
		return err == nil, out
	})
	time.Sleep(20 * time.Second)
	if out, _ := b.SSH(ctx, workers[lost], "findmnt -n "+vol+"; docker ps -q --filter label=kevaso.com/name=data"); strings.TrimSpace(out) != "" {
		t.Errorf("%s came back and runs or mounts data again: %q", lost, out)
	}
	// Both sides registered again; the controller side may have moved while lost was off.
	wasCtl := ctl.Label
	b.WaitProvider(cl.c.Kvo, "juicefs", []string{"w1", "w2"}, true, 5*time.Minute)
	ctl = activeController()
	report("5", "%s powered off: it was lost and data stayed there (HostUnreachable Waiting, no move of its own); "+
		"kvo move --confirm-fenced --recreate brought it up on %s with its files; %s came back with neither the mount nor the container; "+
		"the controller side was on %s, is on %s", lost, other, lost, wasCtl, ctl.Label)

	// 6. Two silos sharing one volume.
	t.Log("STEP 6 SKIP: the API has no accessMode (api/v1 Volume has name, class, size, mountPath): a volume belongs to one silo")

	// 7. The metadata database down. Each write in the silo is logged as "start end rc"; times come
	// from the machines' clocks (NTP), not this one's.
	host = workers[s.Status.Host]
	cl.mustSSH(ctx, host, "docker exec -d "+cid+" sh -c 'while :; do s=$(date +%s); (echo $s > /data/hb && sync) 2>/dev/null; r=$?; echo \"$s $(date +%s) $r\" >> /tmp/hb.log; sleep 1; done'")
	type write struct{ start, end, rc int64 }
	writes := func() []write {
		var ws []write
		for _, l := range strings.Split(cl.mustSSH(ctx, host, "docker exec "+cid+" cat /tmp/hb.log"), "\n") {
			f := strings.Fields(l)
			if len(f) != 3 {
				continue
			}
			var w write
			w.start, _ = strconv.ParseInt(f[0], 10, 64)
			w.end, _ = strconv.ParseInt(f[1], 10, 64)
			w.rc, _ = strconv.ParseInt(f[2], 10, 64)
			ws = append(ws, w)
		}
		return ws
	}
	okSince := func(t0 int64) bool {
		for _, w := range writes() {
			if w.start > t0 && w.rc == 0 {
				return true
			}
		}
		return false
	}
	time.Sleep(5 * time.Second)
	if !okSince(0) {
		t.Fatal("no heartbeat in the silo")
	}
	conds := func(x silo) string {
		var said []string
		for _, c := range x.Status.Conditions {
			said = append(said, fmt.Sprintf("%s=%s %s %q", c.Type, c.Status, c.Reason, c.Message))
		}
		return strings.Join(said, "; ")
	}
	// outage stops Postgres for d, watching the silo's status; it says what the silo's writes did.
	// stopPG and startPG stop and start Postgres in its silo, and say when (db's clock), once it is
	// stopped or answers again.
	pgDo := func(what, script string) string {
		t.Helper()
		out, err := pg(script)
		if err != nil {
			t.Fatalf("%s Postgres: %v %s", what, err, lastLines(out, 3))
		}
		return out
	}
	stopPG := func() string {
		return pgDo("stopping", "touch "+pgDown+" && gosu postgres pg_ctl -D /var/lib/postgresql/data/pgdata -m fast -w stop >/dev/null && date +%s")
	}
	startPG := func() string { return pgDo("starting", "rm -f "+pgDown+"; "+ready+"; date +%s") }
	outage := func(d time.Duration) (stopAt, startAt int64, seen []condition, phases []string) {
		stopAt = unixOf(stopPG())
		for end := time.Now().Add(d); time.Now().Before(end); time.Sleep(4 * time.Second) {
			x := get("data")
			if x.Metadata.UID == "" {
				continue // kvo didn't answer this time: no phase to record
			}
			if c := x.cond("VolumesResponding"); c.Status == "False" && (len(seen) == 0 || seen[len(seen)-1].Reason != c.Reason) {
				seen = append(seen, c)
			}
			if len(phases) == 0 || phases[len(phases)-1] != x.Status.Phase {
				phases = append(phases, x.Status.Phase)
			}
		}
		startAt = unixOf(startPG())
		linodetest.Eventually(t, "the silo's writes going again", 3*time.Minute, func() (bool, string) { return okSince(startAt), "" })
		linodetest.Eventually(t, "VolumesResponding back to True", 2*time.Minute, func() (bool, string) {
			c := get("data").cond("VolumesResponding")
			return c.Status == "True", fmt.Sprintf("%+v", c)
		})
		return stopAt, startAt, seen, phases
	}
	// 7a. Shorter than the client's retries (E029's 30s): writes wait, and go on once it's back.
	stopAt, startAt, seen, phases := outage(25 * time.Second)
	var longest write
	failed := 0
	for _, w := range writes() {
		if w.start >= stopAt && w.start <= startAt {
			if w.end-w.start > longest.end-longest.start {
				longest = w
			}
			if w.rc != 0 {
				failed++
			}
		}
	}
	// (whole seconds, and the database answers a moment before systemctl start returns)
	if longest.end-longest.start < 15 || longest.rc != 0 || longest.end < startAt-2 || longest.end > startAt+10 || failed > 0 {
		t.Errorf("a %ds outage: the longest write %+v (database back at %d), %d writes failed; want a wait, no error, ending once it's back", startAt-stopAt, longest, startAt, failed)
	}
	if len(seen) == 0 || seen[0].Reason != "NotAnswering" {
		t.Errorf("a %ds outage: the silo's status said %+v about its storage, want VolumesResponding=False NotAnswering", startAt-stopAt, seen)
	}
	for _, ph := range phases {
		if ph != "Running" {
			t.Errorf("phase during the outage: %v", phases)
		}
	}
	first := condition{}
	if len(seen) > 0 {
		first = seen[0]
	}
	report("7", "Postgres down %ds: a write waited %ds with no error and finished %ds after it was back; phase %v throughout; status: VolumesResponding=False %s %q; True again after",
		startAt-stopAt, longest.end-longest.start, longest.end-startAt, phases, first.Reason, first.Message)
	// 7b. Longer than the client's retries: calls fail, and the status says so.
	stopPG()
	status, _ := b.SSHIn(ctx, cp, "", metaPW+"timeout 30 juicefs status "+meta+" 2>&1 | tail -2; echo \"exit ${PIPESTATUS[0]}\"")
	startPG()
	if !strings.Contains(status, "connection refused") || strings.Contains(status, "exit 0") {
		t.Errorf("juicefs status with the database down: %q (want an error saying so)", status)
	}
	if strings.Contains(status, "not formatted") {
		t.Errorf("ASSUMPTION WRONG: juicefs status says \"not formatted\" while the database is down: %q", status)
	}
	time.Sleep(10 * time.Second)
	stopAt, startAt, seen, phases = outage(80 * time.Second)
	var firstFail *write
	for _, w := range writes() {
		if w.start >= stopAt && w.start <= startAt && w.rc != 0 && firstFail == nil {
			firstFail = &w
		}
	}
	var reasons []string
	for _, c := range seen {
		reasons = append(reasons, c.Reason+": "+c.Message)
	}
	if firstFail == nil {
		t.Logf("a %ds outage: no write failed (they waited it out)", startAt-stopAt)
	} else {
		t.Logf("a %ds outage: the first failed write began %ds in and failed after %ds", startAt-stopAt, firstFail.start-stopAt, firstFail.end-firstFail.start)
		if !slices.ContainsFunc(seen, func(c condition) bool { return c.Reason == "Failing" }) {
			t.Errorf("writes failed with the database down, the status said: %v", reasons)
		}
	}
	for _, ph := range phases {
		if ph != "Running" {
			t.Errorf("phase during the long outage: %v", phases)
		}
	}
	ff := "none"
	if firstFail != nil {
		ff = fmt.Sprintf("began %ds in, failed after %ds (rc %d)", firstFail.start-stopAt, firstFail.end-firstFail.start, firstFail.rc)
	}
	report("7", "Postgres down %ds: first failed write %s; phase %v; status went %s; juicefs status with the database down: %q; all: %s",
		startAt-stopAt, ff, phases, strings.Join(reasons, " → "), lastLines(status, 2), conds(get("data")))

	// 8. Deleting the silo keeps its claim's data; deleting the claim (reclaimPolicy Delete)
	// deletes its folder and objects.
	dataChunks := objects("kevaso/chunks/")
	kvo("delete", "silo", "data", "-n", ns)
	linodetest.Eventually(t, "silo data gone", 5*time.Minute, func() (bool, string) {
		_, err := cl.c.Kvo("", "get", "silo", "data", "-n", ns)
		return err != nil, "still there"
	})
	time.Sleep(20 * time.Second)
	if dir, _ := b.SSH(ctx, ctl, ctlNS+"ls -A "+root+"/volumes/"+uid+"/data 2>&1"); !strings.Contains(dir, "probe") {
		t.Errorf("the silo deleted, its claim's folder: %q, want it kept (probe in it)", dir)
	}
	if n := objects("kevaso/chunks/"); n < dataChunks {
		t.Errorf("the silo deleted, its claim's chunk objects: %d → %d, want them kept", dataChunks, n)
	}
	kvo("delete", "volumeclaim", "data", "-n", ns)
	// The claim's data goes: its folder, and every object a file still references. Objects of
	// writes that failed while the metadata database was down (step 7) were uploaded but never
	// committed: no file has them, so no volume's delete can find them; JuiceFS leaves them to
	// juicefs gc --delete (which skips them while they're recent). So objects may be left only if
	// gc counts none of them valid.
	var counts []int // the chunk objects left, each look: how fast JuiceFS deletes them
	left, done := 0, false
	deadline := time.Now().Add(5 * time.Minute)
	last := ""
	for time.Now().Before(deadline) {
		_, err := cl.c.Kvo("", "get", "volumeclaim", "data", "-n", ns)
		dir, _ := b.SSH(ctx, ctl, ctlNS+"ls -A "+root+"/volumes/ 2>&1")
		left = objects("kevaso/chunks/")
		if len(counts) == 0 || counts[len(counts)-1] != left {
			counts = append(counts, left)
		}
		last = fmt.Sprintf("claim gone=%v volumes/=%q chunk objects=%d", err != nil, dir, left)
		if done = err != nil && strings.TrimSpace(dir) == ""; done && left == 0 {
			break
		}
		time.Sleep(5 * time.Second)
	}
	if !done {
		t.Fatalf("the claim and its folder gone: not in 5m; last: %s", last)
	}
	leftWhy := "every chunk object in the bucket"
	if left > 0 {
		// JuiceFS's own view: its sessions and pending deletions, and what gc calls valid (gc
		// without --delete changes nothing).
		st, _ := b.SSHIn(ctx, cp, "", metaPW+"timeout 60 juicefs status --more "+meta+" 2>&1 | grep -A3 '\"Stat\"'")
		gc, _ := b.SSHIn(ctx, cp, "", metaPW+"timeout 300 juicefs gc "+meta+" 2>&1 | grep 'scanned'")
		m := regexp.MustCompile(`scanned (\d+) objects, (\d+) valid, (\d+) pending delete`).FindStringSubmatch(gc)
		if m == nil || m[2] != "0" || m[3] != "0" {
			t.Errorf("the claim deleted, %d chunk objects left (look by look %v) and gc doesn't call them all unreferenced (0 valid, 0 pending delete):\n%s\n%s", left, counts, gc, st)
		}
		leftWhy = fmt.Sprintf("every object a file referenced (%d left, look by look %v: juicefs gc counts %s scanned, %s valid, the uploads of writes failed in step 7's outage, for gc --delete)", left, counts, m[1], m[2])
	}
	// The controller side runs juicefs gc --delete on the file system after the delete, in the
	// background (about 30 s later), and logs its summary. Objects leaked in step 7 are younger
	// than gc's one-hour window, so this run skips them; its second run comes 65 minutes later.
	var gcLine string
	linodetest.Eventually(t, "the controller side's gc after the delete", 4*time.Minute, func() (bool, string) {
		gcLine = strings.TrimSpace(cl.mustSSH(ctx, ctl, "journalctl -u "+unit+" --no-pager | grep -F 'gc after a delete' | tail -1"))
		return strings.Contains(gcLine, "scanned "), gcLine
	})
	if i := strings.Index(gcLine, "gc after a delete: "); i >= 0 {
		gcLine = gcLine[i+len("gc after a delete: "):]
	}
	leftWhy += "; the controller side's gc after the delete: " + gcLine
	if q := cl.mustSSH(ctx, cp, metaPW+"juicefs quota list "+meta+" 2>&1"); strings.Contains(q, uid) {
		t.Errorf("a quota is left for the deleted volume: %s", q)
	}
	report("8", "deleting the silo kept its claim's folder and %d chunk objects; deleting the claim (reclaimPolicy Delete) removed volumes/%s (nothing left under volumes/), its quota, and %s", dataChunks, uid, leftWhy)

	// 8b. Removing the provider, or its class, while a volume is still in use.
	cl.c.MustKvo(claim("keep", "1Gi")+`---
apiVersion: kevaso/v1
kind: Silo
metadata: { name: keep, namespace: e2e }
spec:
  runtime: docker
  container:
    image: docker.io/library/alpine:3.20
    command: [sh, -c, "trap 'exit 0' TERM; while :; do sleep 3600 & wait; done"]
  resources: { requests: { cpu: 1, memory: 128Mi } }
  placement: { hostSelector: { jfs: apps } }
  volumes:
    - { name: keep, claim: keep, mountPath: /keep }
`, "apply", "-f", "-")
	var k silo
	linodetest.Eventually(t, "silo keep running", 8*time.Minute, func() (bool, string) {
		k = get("keep")
		return k.mounted(), fmt.Sprintf("%+v", k.Status)
	})
	kvo("exec", "silo", "keep", "-n", ns, "--", "sh", "-c", "head -c 1048576 /dev/urandom > /keep/f && sync")
	kept := objects("kevaso/chunks/")
	// Neither the Provider (a StorageClass names it) nor the class (keep's volume is on it) can be
	// deleted: both refused (409, InUse), and nothing on the hosts changes.
	rm, rmErr := cl.c.Kvo("", "delete", "provider", "juicefs")
	t.Logf("kvo delete provider juicefs (a StorageClass names it): err=%v\n%s", rmErr, rm)
	if rmErr == nil || !strings.Contains(rm, "in use") || !strings.Contains(rm, "StorageClass juicefs") {
		t.Errorf("kvo delete provider juicefs with a StorageClass naming it: want refused as in use, got %v %q", rmErr, rm)
	}
	rmClass, rmClassErr := cl.c.Kvo("", "delete", "storageclass", "juicefs")
	t.Logf("kvo delete storageclass juicefs (keep's volume is on it): err=%v\n%s", rmClassErr, rmClass)
	if rmClassErr == nil || !strings.Contains(rmClass, "in use") || !strings.Contains(rmClass, ns+"/keep") {
		t.Errorf("kvo delete storageclass juicefs with keep's volume on it: want refused as in use, got %v %q", rmClassErr, rmClass)
	}
	k = get("keep")
	kh := workers[k.Status.Host]
	time.Sleep(20 * time.Second)
	orphan, _ := b.SSH(ctx, kh, "findmnt -n -o FSTYPE /var/lib/kevaso/volumes/"+k.Metadata.UID+"/keep; pgrep -af 'juicefs mount' | wc -l")
	k = get("keep")
	var ks []string
	for _, c := range k.Status.Conditions {
		ks = append(ks, fmt.Sprintf("%s=%s %s %q", c.Type, c.Status, c.Reason, c.Message))
	}
	readable, _ := cl.c.Kvo("", "exec", "silo", "keep", "-n", ns, "--", "ls", "-l", "/keep/f")
	if n := objects("kevaso/chunks/"); n < kept {
		t.Errorf("a refused delete deleted objects: %d → %d", kept, n)
	}
	if !strings.Contains(readable, "/keep/f") {
		t.Errorf("keep's file after the refused deletes: %q", readable)
	}
	report("8", "kvo delete provider and kvo delete storageclass with a volume in use: both refused; the bucket keeps its %d objects; on %s afterwards: mount/daemons %q; "+
		"keep's phase %s, file readable: %v; conditions: %s", kept, k.Status.Host, strings.Join(strings.Fields(orphan), " "),
		k.Status.Phase, strings.Contains(readable, "/keep/f"), strings.Join(ks, "; "))
}

// TestSweep deletes what dead runs left: KEVASO_E2E_SWEEP=kvt-jfs- (linodetest.SweepFamily: only
// what is labelled with it and, where tagged, carries a kvt-jfs tag).
func TestSweep(t *testing.T) {
	sweep, tokenFile := os.Getenv("KEVASO_E2E_SWEEP"), os.Getenv("KEVASO_LINODE_TOKEN_FILE")
	if sweep == "" || tokenFile == "" {
		t.Skip("KEVASO_E2E_SWEEP and KEVASO_LINODE_TOKEN_FILE not set")
	}
	linodetest.SweepFamily(t, sweep, tokenFile)
}

// objRegion is where the run's bucket is: KEVASO_E2E_OBJ_REGION, or us-ord (the Linodes' region,
// ca-central, has no Object Storage).
func objRegion() string {
	if r := os.Getenv("KEVASO_E2E_OBJ_REGION"); r != "" {
		return r
	}
	return "us-ord"
}

// installJuiceFS installs the juicefs binary, checked against the digest GitHub publishes.
func installJuiceFS() string {
	return `set -euo pipefail; cd /tmp
python3 - > jfs.sha <<'PY'
import json, urllib.request
r = json.load(urllib.request.urlopen("https://api.github.com/repos/juicedata/juicefs/releases/tags/v` + juicefsVersion + `"))
a = [a for a in r["assets"] if a["name"] == "juicefs-` + juicefsVersion + `-linux-amd64.tar.gz"][0]
print(a["digest"].split(":", 1)[1] + "  jfs.tgz")
PY
curl -fsSL -o jfs.tgz https://github.com/juicedata/juicefs/releases/download/v` + juicefsVersion + `/juicefs-` + juicefsVersion + `-linux-amd64.tar.gz
sha256sum -c jfs.sha >/dev/null
tar -xzf jfs.tgz juicefs && install -m 0755 juicefs /usr/local/bin/juicefs
juicefs version`
}

func lastLines(s string, n int) string {
	l := strings.Split(strings.TrimSpace(s), "\n")
	if len(l) > n {
		l = l[len(l)-n:]
	}
	return strings.Join(l, " | ")
}

func firstLine(s string) string {
	l, _, _ := strings.Cut(strings.TrimSpace(s), "\n")
	return l
}

func unixOf(s string) int64 {
	f := strings.Fields(s)
	if len(f) == 0 {
		return 0
	}
	n, _ := strconv.ParseInt(f[len(f)-1], 10, 64)
	return n
}

func firstWord(s string) string {
	f := strings.Fields(s)
	if len(f) == 0 {
		return ""
	}
	return f[0]
}

func grepLine(s, sub string) string {
	for _, l := range strings.Split(s, "\n") {
		if strings.Contains(l, sub) {
			return strings.TrimSpace(l)
		}
	}
	return s
}

// soft is Eventually that records a failure and carries on (later steps still say something).
func soft(t *testing.T, what string, d time.Duration, f func() (bool, string)) bool {
	t.Helper()
	deadline, last := time.Now().Add(d), ""
	for time.Now().Before(deadline) {
		ok, s := f()
		if ok {
			return true
		}
		last = s
		time.Sleep(5 * time.Second)
	}
	t.Errorf("%s: not in %v; last: %s", what, d, last)
	return false
}

// harness is the cluster this test drives with linodetest's kit: kvoadm and kvo built for here,
// kevasod for the Linodes.
type harness struct {
	t       *testing.T
	ctx     context.Context
	b       *linodetest.Bed
	kit     *linodetest.Kit
	c       *linodetest.Cluster
	kevasod string
}

func newHarness(ctx context.Context, t *testing.T, b *linodetest.Bed) *harness {
	k := linodetest.NewKit(t, ctx)
	return &harness{t: t, ctx: ctx, b: b, kit: k, c: k.Cluster(), kevasod: k.Build("kevasod", "kevaso.com/core/cmd/kevasod", "linux", "")}
}

func (h *harness) mustSSH(ctx context.Context, m linodetest.Machine, cmd string) string {
	h.t.Helper()
	out, err := h.b.SSH(ctx, m, cmd)
	if err != nil {
		h.t.Fatalf("%s: %s: %v\n%s", m.Label, firstLine(cmd), err, out)
	}
	return out
}

// get reads kvo get KIND NAME [-n NS] -o json into v; false if it isn't there.
func (h *harness) get(v any, kind, name, namespace string) bool {
	args := []string{"get", kind, name, "-o", "json"}
	if namespace != "" {
		args = append(args, "-n", namespace)
	}
	out, err := h.c.Kvo("", args...)
	return err == nil && json.Unmarshal([]byte(out), v) == nil
}

// initCP makes the cluster: kvoadm init (the cluster folder, with the bed's SSH key; it touches no
// machine), then kvoadm system install on cp, logging in with the folder's key.
func (h *harness) initCP(cp linodetest.Machine, name string) {
	h.t.Helper()
	h.c.MustKvoadm("init", "--ssh-key", h.b.Key, "--cluster", "e2e")
	out := h.c.MustKvoadm(append([]string{"system", "install", "--host", "root@" + cp.Public, "--kevasod", h.kevasod, "--name", name,
		"--api-server", "https://" + cp.Public + ":6443"}, h.b.SSHFlags()...)...)
	if !strings.Contains(out, "KVR1-") {
		h.t.Fatalf("no recovery key printed:\n%s", out)
	}
}

// addWorker installs a worker as one is installed on Linode: its private address is its internal
// IP (a HostPort service on worker: internal opens there), its public one its external IP.
func (h *harness) addWorker(m linodetest.Machine, name, runtime string) {
	h.t.Helper()
	h.t.Log(h.c.MustKvoadm(append([]string{"worker", "install", "--host", name + "=root@" + m.Public, "--kevasod", h.kevasod,
		"--runtime", runtime, "--region", h.b.Region, "--internal-ip", m.Private, "--external-ip", m.Public}, h.b.SSHFlags()...)...))
}

// diagnose logs, if the test failed, the machines' provider and kevasod journals and the cluster's
// hosts and silos.
func (h *harness) diagnose(ms map[string]linodetest.Machine, units ...string) {
	if !h.t.Failed() {
		return
	}
	dctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	for name, m := range ms {
		cmd := "ls -la /run/kevaso/providers/ /run/kevaso/providers/* 2>&1; "
		for _, u := range units {
			cmd += "echo '── " + u + "'; journalctl -u " + u + " -n 40 --no-pager 2>&1; "
		}
		cmd += "journalctl -u kevasod -n 80 --no-pager 2>&1 | grep -iv 'heartbeat' | tail -60"
		out, _ := h.b.SSH(dctx, m, cmd)
		h.t.Logf("── %s ──\n%s", name, out)
	}
	for _, args := range [][]string{{"get", "hosts", "-o", "yaml"}, {"get", "provider", "juicefs", "-o", "yaml"}, {"get", "storageclass", "juicefs", "-o", "yaml"}, {"get", "silos", "-A", "-o", "yaml"}} {
		out, _ := h.c.Kvo("", args...)
		h.t.Logf("── kvo %s ──\n%s", strings.Join(args, " "), out)
	}
}
