package juicefs

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"

	"kevaso.com/core/sdk/driver"
)

// GetVolume only reads (core checks a restored Volume with it before binding it): it finds a
// volume's folder by its handle, and makes nothing: neither the file system, if it was never
// formatted, nor the folder.
func TestGetVolumeOnlyReads(t *testing.T) {
	ctx := context.Background()
	run := newFakeRunner()
	p := New(testConfig(t), run)

	// A file system that was never formatted: no volume, and still not formatted.
	if _, err := p.GetVolume(ctx, ref("volumes/0123456789abcdef0123456789abcdef/data")); !errors.Is(err, driver.ErrNotFound) {
		t.Fatalf("on a never-formatted file system: %v, want NotFound", err)
	}
	if slices.ContainsFunc(run.calls, func(c string) bool { return strings.HasPrefix(c, "format") }) {
		t.Fatalf("GetVolume formatted the file system: %v", run.calls)
	}

	// Made by EnsureVolume: found, by its handle.
	st, err := p.EnsureVolume(ctx, vol("0123456789abcdef0123456789abcdef/data", 1<<30))
	if err != nil {
		t.Fatal(err)
	}
	got, err := p.GetVolume(ctx, ref(st.Handle))
	if err != nil || got.Handle != st.Handle {
		t.Fatalf("get: %+v %v, want handle %s", got, err, st.Handle)
	}

	// Another volume's folder that was never made: NotFound, and not made by asking.
	other := "volumes/0123456789abcdef0123456789abcdef/logs"
	if _, err := p.GetVolume(ctx, ref(other)); !errors.Is(err, driver.ErrNotFound) {
		t.Fatalf("a volume never made: %v, want NotFound", err)
	}
	if _, err := p.GetVolume(ctx, ref(other)); !errors.Is(err, driver.ErrNotFound) {
		t.Fatalf("asked twice, the volume was made: %v", err)
	}

	// Not one of this driver's handles: NotFound.
	if _, err := p.GetVolume(ctx, ref("elsewhere/x")); !errors.Is(err, driver.ErrNotFound) {
		t.Fatalf("a foreign handle: %v, want NotFound", err)
	}

	// Deleted: NotFound.
	for {
		err := p.DeleteVolume(ctx, ref(st.Handle))
		if errors.Is(err, driver.ErrInProgress) {
			continue
		}
		if err != nil {
			t.Fatal(err)
		}
		break
	}
	if _, err := p.GetVolume(ctx, ref(st.Handle)); !errors.Is(err, driver.ErrNotFound) {
		t.Fatalf("after delete: %v, want NotFound", err)
	}
}
