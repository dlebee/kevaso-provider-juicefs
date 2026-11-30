package juicefs

import (
	"context"
	"errors"
	"testing"

	"kevaso.com/core/sdk/driver"
)

// ExpandVolume raises the volume's quota (a claim grown): to at least the size asked, in whole
// GiB, never lower, and makes nothing; NodeExpansion is false (JuiceFS's file system).
func TestExpandVolumeRaisesTheQuotaOnly(t *testing.T) {
	ctx := context.Background()
	run := newFakeRunner()
	p := New(testConfig(t), run)
	st, err := p.EnsureVolume(ctx, vol("0123456789abcdef0123456789abcdef/data", 1<<30))
	if err != nil {
		t.Fatal(err)
	}
	key := testMeta + "/" + st.Handle
	ex, err := p.ExpandVolume(ctx, ref(st.Handle), 2<<30+1) // rounded up: 3 GiB
	if err != nil || ex.SizeBytes != 3<<30 || ex.NodeExpansion || run.quotas[key] != 3 {
		t.Fatalf("grow to 2 GiB and a byte: %+v %v, quota %d GiB (want 3, no node expansion)", ex, err, run.quotas[key])
	}
	if ex, err := p.ExpandVolume(ctx, ref(st.Handle), 1<<30); err != nil || ex.SizeBytes != 3<<30 || run.quotas[key] != 3 {
		t.Fatalf("asked smaller: %+v %v, quota %d GiB (want it left at 3)", ex, err, run.quotas[key])
	}
	if _, err := p.ExpandVolume(ctx, ref("volumes/0123456789abcdef0123456789abcdef/other"), 4<<30); !errors.Is(err, driver.ErrNotFound) {
		t.Fatalf("a folder that isn't there: %v, want NotFound", err)
	}
	if _, ok := run.quotas[testMeta+"/volumes/0123456789abcdef0123456789abcdef/other"]; ok {
		t.Fatal("expanding a volume that isn't there set a quota for it")
	}
}

// juicefs quota get's table, as JuiceFS 1.4 prints it.
func TestQuotaFromTheTable(t *testing.T) {
	const out = `2026/11/30 21:54:55.001391 juicefs[2531] <INFO>: Meta address: postgres://juicefs:****@192.168.129.222:5432/juicefs
+------------------------------------------------+---------+---------+------+-----------+-------+-------+
|                     Path/ID                    |   Size  |   Used  | Use% |   Inodes  | IUsed | IUse% |
+------------------------------------------------+---------+---------+------+-----------+-------+-------+
| /volumes/4de19f18fc5bc96fa5e6ae3a7483f4af/data | 2.0 GiB | 8.0 MiB |   0% | unchanged |     4 |       |
+------------------------------------------------+---------+---------+------+-----------+-------+-------+`
	for dir, want := range map[string]int64{"/volumes/4de19f18fc5bc96fa5e6ae3a7483f4af/data": 2} {
		if got, err := QuotaFrom(out, dir); err != nil || got != want {
			t.Errorf("%s: %d %v, want %d", dir, got, err, want)
		}
	}
	if _, err := QuotaFrom(out, "/volumes/x/y"); err == nil {
		t.Error("no row for the folder: no error")
	}
	for size, want := range map[string]int64{"512 MiB": 1, "1.5 TiB": 1536, "10 GiB": 10, "": 0} {
		row := "| /v | " + size + " | 0 B | 0% | unchanged | 0 | |"
		if got, err := QuotaFrom(row, "/v"); err != nil || got != want {
			t.Errorf("size %q: %d %v, want %d GiB", size, got, err, want)
		}
	}
}
