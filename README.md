# kevaso-provider-juicefs

The [Kevaso](https://github.com/dlebee/kevaso) Provider for [JuiceFS](https://juicefs.com) (the
Apache 2.0 community edition): one KSI storage driver, `juicefs`, whose volumes **follow the silo
to any host**. A volume's data lives in an S3-compatible bucket; its metadata either in a
**Postgres** database you run, or **replicated** to the same bucket with no metadata server at all
([below](#replicated-metadata-no-metadata-server)). Any host running the node side can mount a
volume, in any region, with no shared network.
A container silo whose volumes are all on such a StorageClass is movable **Anywhere**.

One program, two sides, which kevasod runs from the Provider ([`provider.yaml`](provider.yaml)):

| Side | Runs on | Does | Holds |
|---|---|---|---|
| controller | a worker (`placement: {on: workers}`) | formats each StorageClass's file system once, creates and deletes volumes (folders in it) | the StorageClass's secret, per call |
| node | workers | mounts a volume where kevasod asks, unmounts it when the silo leaves | the StorageClass's secret, per call |

The driver is reported to kevasod as topology `global`, reach `mount`: nothing is attached to a
host. kevasod's scheduler only places a silo with a volume on the driver on hosts whose node side
is running; the host's kevasod asks the node side to mount the volume at
`/var/lib/kevaso/volumes/SILO-UID/VOLUME` and gives that folder to the container. **No credential
reaches the silo**, only the mounted folder.

## How volumes are laid out

**One JuiceFS file system per StorageClass; one folder per Kevaso volume**,
`volumes/SILO-UID/VOLUME` (the volume's handle). The controller side keeps each file system's root
mounted in its state folder (`/var/lib/kevaso-provider-juicefs/mnt/KEY`, where KEY is a short hash
of the metadata URL and the file system's name) to create and delete those folders; the node side
mounts just the volume's folder (`juicefs mount --subdir`), so a silo never sees another's files.
One file system per StorageClass (not per volume) means one `juicefs format`, one metadata database
and one bucket prefix per StorageClass, and one cache per file system on each host
(`/var/cache/kevaso-juicefs/KEY`).

## Who can reach what

**Root on any worker running the node side can read, change and delete every volume of the
StorageClass, in the whole cluster**, not only the volumes of the silos on that worker. The node
side gets the StorageClass's secret (the bucket's key pair and the metadata password) with each
mount, and it opens the whole JuiceFS file system; a silo gets only its volume's folder, but
whoever is root on its host gets all of them. So a StorageClass is one trust domain: put on one
only silos whose hosts you trust with each other's data, and give tenants that must not share a
host's reach StorageClasses of their own (each its own file system, metadata database and bucket
credentials).

Two more limits, not yet tested on real machines (`juicefs/realhost_linux_test.go` checks them on
a Linux host with `juicefs`; see [Test](#test)):

- **JuiceFS's control file.** A silo's mount is a sub-folder of the file system, with JuiceFS's own
  files (`.control` and the like) renamed `.jfs.*` and hidden from listings, but still there by
  name. If the control file takes inode numbers, root in a silo may reach a sibling volume's files
  through it.
- **Late writes after a fence.** When a host is cut off and its silo is fenced, the silo's processes
  are killed, not the host's JuiceFS client: what it had written and not yet committed may be
  committed when that host's client runs again, after the silo started elsewhere and wrote there.

Until those are settled, don't put on a JuiceFS StorageClass data that one tenant must not read of
another's, or that must not take a stale write after a move.

## Configuration

### The StorageClass

A StorageClass of the driver `juicefs` says where the data is (`data`) and where the metadata is
(`metadata`: **exactly one** of `postgres` or `replicated`). A secret is never written in it: each
is `{ secretRef: { name, key } }`, a key of a Secret in `kevaso-system`, which kevasod puts in place
on each call. It reaches `juicefs` and `litestream` through their environment only, never their
arguments, a file or a log line.

```yaml
apiVersion: kevaso/v1
kind: StorageClass
metadata:
  name: juicefs
spec:
  provider: juicefs
  driver: juicefs
  allowVolumeExpansion: true
  parameters:
    data:
      bucket: https://objects.example.com/kevaso-volumes
      accessKey: { secretRef: { name: s3, key: access-key } }
      secretKey: { secretRef: { name: s3, key: secret-key } }
      cacheSizeMiB: 10240
    metadata:
      postgres:
        url: postgres://juicefs@10.63.0.1:5432/juicefs
        password: { secretRef: { name: juicefs-postgres, key: password } }
        fileSystem: kevaso
```

| Parameter | |
|---|---|
| `data.bucket` | the bucket's URL, `https://ENDPOINT/BUCKET` (S3). Required |
| `data.region` | its signing region (Postgres: what juicefs finds; replicated: default `us-east-1`) |
| `data.accessKey`, `data.secretKey` | the bucket's key pair, as secretRefs |
| `data.cacheSizeMiB` | the node side's local cache size (default juicefs's) |
| `metadata.postgres.url` | the database, `postgres://USER@HOST:PORT/DATABASE`, **without** a password (refused if it holds one). Required for Postgres |
| `metadata.postgres.password` | its password, a secretRef |
| `metadata.postgres.fileSystem` | the JuiceFS file system's name (default `kevaso`) |
| `metadata.replicated.trashDays` | see [replicated metadata](#replicated-metadata-no-metadata-server) (default 1, never 0) |

An unknown parameter is refused (a typo would otherwise be a default silently taken).

**With `postgres`, each StorageClass is one JuiceFS file system**, one folder per volume, as the
sections below describe. **With `replicated`, each volume is a file system of its own**
([below](#replicated-metadata-no-metadata-server)).

### The Provider

The Provider's `spec.config` (all optional, not secret):

| Key | |
|---|---|
| `stateDir` | the controller side's folder (default `/var/lib/kevaso-provider-juicefs`) |
| `volumesDir` | the folder the node side mounts under (default kevasod's, `/var/lib/kevaso/volumes`) |
| `juicefsBinary` | the `juicefs` command (default `juicefs`, on PATH; 1.4 or later) |
| `litestreamBinary` | the `litestream` command, for replicated metadata (default `litestream`, on PATH; 0.5 or later) |

The Provider has no secret of its own: each StorageClass brings its file system's.

**The metadata database matters:** every host using the StorageClass must reach it. While it's
down, calls into the volumes **wait** (no error), and go on once it's back; but the JuiceFS client
gives up after about 40 s of retries, and from then on they **fail** (an I/O error) until it's back
(seen on Linodes with JuiceFS 1.4.2 and Postgres 16: a 29 s outage was waited out, an 83 s one
failed writes after 40 s). The silo isn't marked failed: its status says `VolumesResponding=False`,
`NotAnswering` while calls wait and `Failing` with the error once they fail, and `True` again when
they answer.

## Sizes

A volume's `size` is a JuiceFS **directory quota** on its folder (`juicefs quota set --capacity`,
whole GiB, rounded up): writes past it fail. On a class with `allowVolumeExpansion: true` (the
example's), raising a claim's `spec.size` raises the quota (KSI ExpandVolume) at once, on every host,
with the silo running and nothing to do on the node side; a size never goes down. Core's default is
`false`: a class without it refuses a bigger size. **A volume needs a size**: one without is refused
(the silo's `status.volumes` says so, and what to give it), since without a quota nothing would stop
one volume filling the file system's bucket for every other.

## Deleting a volume

Deleting a volume (its claim, with `reclaimPolicy: Delete`) removes its folder; the file system is
formatted with `--trash-days 0`, so every object a file of it referenced goes at once. What a folder
can't hold are **leaked objects**: chunks uploaded by writes that never committed (the metadata
database went down mid-write, a client was killed). No file has them, so the controller side runs
`juicefs gc --delete` on the class's whole file system after a delete, in the background (the delete
never waits for it): once about 30 s later, so deletes close together share one run, and once more
65 minutes later. gc never touches an object modified in the last hour (JuiceFS's own safety window,
left as it is), so another volume's write still in flight is never taken for a leak; the second run
gets what leaked just before the delete. The controller side logs each run's summary (`scanned N
objects, … L leaked (B bytes), … S skipped (B bytes)`), never the rest of gc's output.

## Install

Both sides mount FUSE file systems as root, so they need more than a side's default unit. The
Provider says exactly what, and a cluster admin applying it grants that and nothing more:

| Side | Gets | Why |
|---|---|---|
| controller | root, `CAP_SYS_ADMIN` only, `/dev/fuse` only, its own mount namespace, writes only `/var/lib/kevaso-provider-juicefs` | it mounts each file system's root privately, to make and remove volumes' folders |
| node | root, `CAP_SYS_ADMIN` only, `/dev/fuse` only, **the host's mounts** (`hostMounts`) | its mounts must be the host's: kevasod, the container runtimes and virtiofsd (for microVMs) use them |

Build the binaries, serve `bin/` where the hosts can fetch it, and write the Provider with their
URLs and sha256s:

```bash
make build
make provider.yaml BASE_URL=http://HOST:8000   # writes bin/provider.yaml
```

Create the Secrets the StorageClass names in `kevaso-system` (the example: `s3` with the keys
`access-key` and `secret-key`, `juicefs-postgres` with `password`), edit the example StorageClasses
in `bin/provider.yaml` (their bucket and database), and apply it:

```bash
kvo apply -f bin/provider.yaml
```

kevasod on each matching host fetches the side, checks its sha256 and runs it; the Provider's
status says how each host's side is doing. The `juicefs` binary must be on the hosts' PATH (or the
config's `juicefsBinary`).

## microVMs

A `cloud-hypervisor` silo gets a JuiceFS volume as a folder shared over **virtiofs**: the node side
mounts it on the host, one locked-down virtiofsd serves it to the VM, the guest mounts it by tag.
No credential enters the VM (research E029). Its own disk can live on a JuiceFS StorageClass too
(`disk.class: juicefs`): an image file on the volume, booted by one host at a time, so the VM moves
anywhere with its data.

## Build

```bash
make build   # bin/kevaso-provider-juicefs-linux-{amd64,arm64}
```

## Test

```bash
make test
```

`juicefs` is faked; core's driver conformance suite (`drivertest.Conformance`) runs against both
sides over the wire.

On a Linux host with `juicefs` on PATH and `/dev/fuse`, as root, `juicefs/realhost_linux_test.go`
runs the real command over a SQLite file and a local folder (no database server, no bucket) and
checks what the fakes can't:

```bash
sudo KEVASO_JUICEFS_REAL=1 go test -count=1 -v -run TestRealHost ./juicefs/
```

`juicefs/store_real_test.go` runs replicated metadata's bucket calls, its probe and its lease
against a real bucket (it writes and removes objects under `kevaso-test/` only):

```bash
KEVASO_S3_TEST_BUCKET=https://s3.us-east-va.io.cloud.ovh.us/BUCKET KEVASO_S3_TEST_REGION=us-east-va \
  ACCESS_KEY=… SECRET_KEY=… go test -count=1 -run TestRealS3 ./juicefs/
```

On real machines, `test/e2e` (build tag `e2e`) runs the driver end to end on Linodes, with the
Linode provider's `linodetest` bed. It costs money and needs a Linode API token:

```bash
KEVASO_LINODE_TOKEN_FILE=~/linode-token.txt make e2e
```

## Replicated metadata: no metadata server

A class with `metadata.replicated` needs only a bucket: no Postgres, nothing to keep highly available.
Each volume is a JuiceFS file system of its own whose metadata is a SQLite file **on the host that
mounts it**, replicated to the bucket every second by [Litestream](https://litestream.io). Its data is
in the same bucket. When the silo moves, the next host restores the metadata from the bucket and
mounts it (research D001, E043, E061–E065).

**What it costs you:** a host that dies (power, kernel panic) loses **the writes acknowledged in its
last second or so**, up to about 3 s on a remote bucket: on OVHcloud Object Storage, 4 hard crashes
and partitions lost the writes of the last 0–3 s, and nothing older (the files that came back were
whole and right; one file being written could come back empty). A clean move (the silo stopped,
then started elsewhere) loses nothing: the old host ships the last changes before it lets go. Use it
for data that can take that: caches, build trees, a database that has its own replication or backups.
Use `juicefs` (a metadata database) for what can't.

**One writer at a time**, without asking the control plane: each volume has a lease, an object in
the bucket written only with S3 conditional writes (`If-None-Match: *`, `If-Match`). The host that
mounts a volume renews it every 2.5 s; one that can't renew it for 10 s (cut off from the bucket)
**fences itself**: it kills the volume's JuiceFS and Litestream at once, so the silo there gets I/O
errors and nothing more reaches the bucket. Another host takes the lease only once nobody renewed it
for 20 s on its own clock, then restores. So a host that comes back after its silo moved finds the
lease taken and writes nothing (research E063; and on the dev setup with OVHcloud: fenced 8.4 s
after a partition). **The bucket must support conditional writes** (tested: OVHcloud Object Storage
and SeaweedFS; AWS S3 and Cloudflare R2 document them; check yours): the controller side probes it before it puts a volume there, and refuses
one that doesn't.

**What it costs the bucket:** an idle volume makes about 4,600 small PUTs a day (JuiceFS's session
heartbeat at 60 s, each one a metadata change Litestream ships), a busy one about 1.3 a second, and
its replica stays small (16 MB next to 2.9 GB of data). Free on a bucket with no request fees
(OVHcloud, Backblaze B2); on AWS S3 or R2 about $1 per idle volume a month, $16–18 for a busy one
(research E062, E065).

### Its StorageClass

```yaml
apiVersion: kevaso/v1
kind: StorageClass
metadata:
  name: replicated
spec:
  provider: juicefs
  driver: juicefs
  allowVolumeExpansion: true
  parameters:
    data:
      bucket: https://s3.us-east-va.io.cloud.ovh.us/kevaso-volumes   # path-style: https://ENDPOINT/BUCKET
      region: us-east-va                                             # the signing region (default us-east-1)
      accessKey: { secretRef: { name: s3, key: access-key } }
      secretKey: { secretRef: { name: s3, key: secret-key } }
    metadata:
      replicated:
        trashDays: 1
```

`data.bucket` must be path-style with no prefix here. `metadata.replicated.trashDays` is JuiceFS's
trash, in days (default 1). **Never 0**: a restored volume's metadata may still use chunks deleted
after it was replicated, and the trash keeps them (E043).

Each volume of a class lives in the bucket under its own name, `kvo-` and a hash of the volume's
ID: JuiceFS's objects under `kvo-…/`, Kevaso's (its record, its lease, Litestream's replica) under
`kevaso/kvo-…/`. Many classes and volumes can share one bucket. Litestream's configuration names
`${ACCESS_KEY}`, never the value.

### How it runs

- **The controller side** never touches metadata: it probes the bucket, writes each volume's record
  (its ID and size), raises the size, and deletes a volume's objects. It refuses to delete a volume
  whose lease is still renewed (mounted somewhere), and waits out the lease of a host that died.
- **The node side** starts a **keeper** for each volume it mounts: a process of its own (this
  program's `keep` command), which outlives a restart of the node side. In order: take the lease,
  restore the metadata from the bucket (never a host's own older copy), `juicefs fsck` it, or format
  the file system the first time; start Litestream; mount (in the foreground: JuiceFS and Litestream
  are the keeper's children, killed by the kernel if the keeper dies); keep the lease. When the volume
  is unmounted it gives Litestream three seconds to ship the last changes, stops it and gives the
  lease back, so the next host takes it at once. Its log is
  `/var/lib/kevaso-provider-juicefs/replicated/kvo-…/keeper.log`.
- The size is the file system's capacity (`juicefs format --capacity`); a bigger size reaches the
  host that has the volume mounted within 30 s.
- `litestream` (0.5 or later) must be on the workers' PATH, or the config's `litestreamBinary`.
- **A host loss is not automatic** with a container silo: Kevaso doesn't start a second copy while
  the old host may still be running. Once you know it's off, `kvo move silo NAME --to HOST --recreate
  --confirm-fenced` starts it elsewhere; the lease stops the old host writing even if you were wrong.

## Not yet

- **microVMs over virtiofs and a root disk on the driver** need KVM (core's
  `docs/notes/virtiofs-real-machine-checklist.md`).
- **Volumes shared by several silos** (`accessMode: shared`): the API has no such field yet.
- **Running the metadata database**: bring your own, or a silo in `kevaso-system`.
