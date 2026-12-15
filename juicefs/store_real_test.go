package juicefs

import (
	"context"
	"errors"
	"os"
	"slices"
	"strconv"
	"testing"
	"time"
)

// The S3 store, the probe and the lease against a real bucket (research E065 ran them on
// OVHcloud). Skipped unless KEVASO_S3_TEST_BUCKET names one (https://ENDPOINT/BUCKET), with
// KEVASO_S3_TEST_REGION and the key pair in ACCESS_KEY and SECRET_KEY. It writes and removes
// objects under kevaso-test/ only.
//
//	KEVASO_S3_TEST_BUCKET=https://s3.us-east-va.io.cloud.ovh.us/BUCKET KEVASO_S3_TEST_REGION=us-east-va \
//	  ACCESS_KEY=… SECRET_KEY=… go test -count=1 -run TestRealS3 ./juicefs/
func TestRealS3(t *testing.T) {
	bucket := os.Getenv("KEVASO_S3_TEST_BUCKET")
	if bucket == "" {
		t.Skip("KEVASO_S3_TEST_BUCKET is not set")
	}
	r, err := ReplicatedFrom(classJSON(map[string]any{"bucket": bucket, "region": os.Getenv("KEVASO_S3_TEST_REGION"),
		"accessKey": os.Getenv("ACCESS_KEY"), "secretKey": os.Getenv("SECRET_KEY")}, map[string]any{"replicated": map[string]any{}}))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	s := NewS3(r.Endpoint, r.Region, r.BucketName, r.AccessKey, r.SecretKey)
	prefix := "kevaso-test/" + strconv.FormatInt(time.Now().UnixNano(), 36) + "/"
	t.Cleanup(func() {
		keys, _ := s.List(context.Background(), prefix, 0)
		_ = s.Delete(context.Background(), keys)
	})

	if err := ProbeConditional(ctx, s, prefix+"probe"); err != nil {
		t.Fatalf("probe: %v", err)
	}
	if _, err := s.Put(ctx, prefix+"absent", []byte("x"), `"0123"`); !errors.Is(err, errPrecondition) {
		t.Fatalf("If-Match on an absent object: %v (want the precondition refused)", err)
	}

	// Two holders on the real bucket, real clocks, short timings.
	a := &Lease{Store: s, Key: prefix + "lease", Holder: "w1", TTL: 4 * time.Second, Fence: 2 * time.Second}
	b := &Lease{Store: s, Key: prefix + "lease", Holder: "w2", TTL: 4 * time.Second, Fence: 2 * time.Second}
	if err := a.Acquire(ctx); err != nil {
		t.Fatal(err)
	}
	hctx, stop := context.WithCancel(ctx)
	held := make(chan error, 1)
	go func() { held <- a.Hold(hctx) }()
	var refused ErrLeaseHeld
	if err := b.Acquire(ctx); !errors.As(err, &refused) || refused.Holder != "w1" {
		t.Fatalf("w2 while w1 renews: %v", err)
	}
	stop()
	if err := <-held; err != nil {
		t.Fatalf("hold: %v", err)
	}
	start := time.Now()
	if err := b.Acquire(ctx); err != nil || time.Since(start) < 4*time.Second {
		t.Fatalf("takeover of a dead lease: %v after %s", err, time.Since(start))
	}
	if err := a.Renew(ctx); !errors.Is(err, errLeaseLost) {
		t.Fatalf("w1 renewing after the takeover: %v (want lost)", err)
	}
	if err := b.Release(ctx); err != nil {
		t.Fatal(err)
	}
	if err := a.Acquire(ctx); err != nil {
		t.Fatalf("a given-back lease: %v", err)
	}

	// Many keys: listed and deleted in batches.
	for i := range 5 {
		if _, err := s.Put(ctx, prefix+"many/"+strconv.Itoa(i), []byte("x"), ""); err != nil {
			t.Fatal(err)
		}
	}
	keys, err := s.List(ctx, prefix+"many/", 0)
	if err != nil || len(keys) != 5 {
		t.Fatalf("list: %v %v", keys, err)
	}
	if one, _ := s.List(ctx, prefix+"many/", 1); len(one) != 1 {
		t.Fatalf("list max 1: %v", one)
	}
	if err := s.Delete(ctx, keys); err != nil {
		t.Fatal(err)
	}
	if left, _ := s.List(ctx, prefix+"many/", 0); len(left) != 0 || slices.Contains(left, keys[0]) {
		t.Fatalf("left after delete: %v", left)
	}
}
