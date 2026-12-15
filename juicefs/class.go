package juicefs

import (
	"encoding/json"
	"fmt"
	"net/url"
	"strings"

	"kevaso.com/core/sdk/ksi"
)

// A StorageClass of the juicefs driver: where the data is (a bucket) and where the metadata is,
// exactly one of postgres (a database you run, every host reaching it) or replicated (no server:
// each volume's metadata on the host that mounts it, copied to the bucket every second). Secrets
// are written in the class as {secretRef: {name, key}}; core puts their values in before the call
// reaches this provider, so here they are plain strings.
//
//	parameters:
//	  data:
//	    bucket: https://objects.example.com/kevaso-volumes
//	    region: us-east-1
//	    accessKey: { secretRef: { name: s3, key: access-key } }
//	    secretKey: { secretRef: { name: s3, key: secret-key } }
//	    cacheSizeMiB: 10240
//	  metadata:
//	    postgres: { url: postgres://juicefs@db:5432/juicefs, password: { secretRef: … }, fileSystem: kevaso }
//	    # or
//	    replicated: { trashDays: 1 }

// ClassParams is a StorageClass's parameters.
type ClassParams struct {
	Data     DataParams     `json:"data"`
	Metadata MetadataParams `json:"metadata"`
}

// DataParams is where volumes' data is: an S3 bucket.
type DataParams struct {
	// Bucket is its URL, https://ENDPOINT/BUCKET. Required.
	Bucket string `json:"bucket"`
	// Region is its signing region (default: what juicefs finds; us-east-1 for replicated).
	Region    string `json:"region,omitempty"`
	AccessKey string `json:"accessKey,omitempty"`
	SecretKey string `json:"secretKey,omitempty"`
	// CacheSizeMiB is the node side's local cache (0: juicefs's default).
	CacheSizeMiB int `json:"cacheSizeMiB,omitempty"`
}

// MetadataParams is where the metadata is: exactly one of its fields.
type MetadataParams struct {
	Postgres   *PostgresParams   `json:"postgres,omitempty"`
	Replicated *ReplicatedParams `json:"replicated,omitempty"`
}

// PostgresParams is a Postgres database: one JuiceFS file system for the whole class, one folder
// per volume.
type PostgresParams struct {
	// URL is the database's, without a password (postgres://USER@HOST:PORT/DB). Required.
	URL      string `json:"url"`
	Password string `json:"password,omitempty"`
	// FileSystem is the JuiceFS file system's name (default kevaso).
	FileSystem string `json:"fileSystem,omitempty"`
}

// ReplicatedParams is the replicated metadata: no server (replicated.go).
type ReplicatedParams struct {
	// TrashDays is JuiceFS's trash (default 1, never 0).
	TrashDays *int `json:"trashDays,omitempty"`
}

// classFrom reads a call's parameters: unknown fields refused, the bucket required, exactly one
// metadata block.
func classFrom(raw json.RawMessage) (ClassParams, error) {
	var c ClassParams
	if err := ksi.Params(raw, &c); err != nil {
		return ClassParams{}, err
	}
	switch {
	case c.Data.Bucket == "":
		return ClassParams{}, fmt.Errorf("the StorageClass has no parameter data.bucket (the bucket's URL, https://ENDPOINT/BUCKET)")
	case c.Data.CacheSizeMiB < 0:
		return ClassParams{}, fmt.Errorf("the StorageClass's data.cacheSizeMiB %d: want a whole number of MiB", c.Data.CacheSizeMiB)
	case (c.Metadata.Postgres == nil) == (c.Metadata.Replicated == nil):
		return ClassParams{}, fmt.Errorf("the StorageClass's parameters.metadata: exactly one of postgres (a database: {url, password, fileSystem}) or replicated (no server: {trashDays})")
	}
	return c, nil
}

// isReplicated says a call's class keeps its metadata replicated (no server). A class that can't
// be read answers false: the database path refuses it, saying why.
func isReplicated(raw json.RawMessage) bool {
	c, err := classFrom(raw)
	return err == nil && c.Metadata.Replicated != nil
}

// ParamsFrom reads a call's StorageClass of postgres metadata: one JuiceFS file system. The
// credentials go only in juicefs's environment.
func ParamsFrom(raw json.RawMessage) (Params, error) {
	c, err := classFrom(raw)
	if err != nil {
		return Params{}, err
	}
	pg := c.Metadata.Postgres
	if pg == nil {
		return Params{}, fmt.Errorf("the StorageClass's metadata is replicated, not a database")
	}
	u, err := url.Parse(pg.URL)
	switch {
	case pg.URL == "":
		return Params{}, fmt.Errorf("the StorageClass has no parameter metadata.postgres.url (e.g. postgres://juicefs@10.63.0.1:5432/juicefs)")
	case err != nil || (u.Scheme != "postgres" && u.Scheme != "postgresql") || u.Host == "":
		return Params{}, fmt.Errorf("the StorageClass's metadata.postgres.url %q: want postgres://USER@HOST:PORT/DATABASE", pg.URL)
	case strings.Contains(beforeHost(pg.URL), ":"):
		return Params{}, fmt.Errorf("the StorageClass's metadata.postgres.url holds a password: give it as metadata.postgres.password, a secretRef")
	}
	p := Params{FS: FS{Name: pg.FileSystem, Metadata: pg.URL, Storage: "s3", Bucket: c.Data.Bucket}, CacheSizeMiB: c.Data.CacheSizeMiB}
	if p.Name == "" {
		p.Name = "kevaso"
	}
	for _, e := range []struct{ env, v string }{{"ACCESS_KEY", c.Data.AccessKey}, {"SECRET_KEY", c.Data.SecretKey}, {"META_PASSWORD", pg.Password}, {"AWS_REGION", c.Data.Region}} {
		if v := strings.TrimRight(e.v, "\r\n"); v != "" {
			p.Env = append(p.Env, e.env+"="+v)
		}
	}
	return p, nil
}

// ReplicatedFrom reads a call's StorageClass of replicated metadata: a path-style bucket URL
// (https://ENDPOINT/BUCKET, as JuiceFS and Litestream both take it), its region (default
// us-east-1), trashDays (default 1, never 0: E043, a restored volume's older metadata still uses
// chunks deleted after it; the trash keeps them).
func ReplicatedFrom(raw json.RawMessage) (Replicated, error) {
	c, err := classFrom(raw)
	if err != nil {
		return Replicated{}, err
	}
	rp := c.Metadata.Replicated
	if rp == nil {
		return Replicated{}, fmt.Errorf("the StorageClass's metadata is a database, not replicated")
	}
	r := Replicated{Bucket: c.Data.Bucket, Region: c.Data.Region, TrashDays: 1, CacheSizeMiB: c.Data.CacheSizeMiB,
		AccessKey: strings.TrimRight(c.Data.AccessKey, "\r\n"), SecretKey: strings.TrimRight(c.Data.SecretKey, "\r\n")}
	u, err := url.Parse(r.Bucket)
	if err != nil {
		return Replicated{}, fmt.Errorf("the StorageClass's data.bucket %q: want https://ENDPOINT/BUCKET (path-style, no prefix)", r.Bucket)
	}
	name := strings.Trim(u.EscapedPath(), "/")
	if (u.Scheme != "https" && u.Scheme != "http") || u.Host == "" || name == "" || strings.Contains(name, "/") || u.RawQuery != "" {
		return Replicated{}, fmt.Errorf("the StorageClass's data.bucket %q: want https://ENDPOINT/BUCKET (path-style, no prefix)", r.Bucket)
	}
	r.Endpoint, r.BucketName = u.Scheme+"://"+u.Host, name
	if r.Region == "" {
		r.Region = "us-east-1"
	}
	if rp.TrashDays != nil {
		if *rp.TrashDays < 1 {
			return Replicated{}, fmt.Errorf("the StorageClass's metadata.replicated.trashDays %d: want 1 or more (a restore needs the trash: chunks its metadata still uses)", *rp.TrashDays)
		}
		r.TrashDays = *rp.TrashDays
	}
	return r, nil
}
