package linode

import (
	"errors"
	"strconv"
	"testing"

	"kevaso.com/core/sdk/driver"
	"kevaso.com/core/sdk/ksi"
)

// ExpandVolume resizes the Linode volume (a claim grown): InProgress while Linode resizes, then its
// new size; never smaller (asked less: left as it is, no call); NotFound once it's gone; the host
// grows its ext4 (NodeExpansion).
func TestExpandVolumeResizesUpOnly(t *testing.T) {
	f, p := newFakeAPI(t)
	st, err := p.EnsureVolume(ctx, ksi.Volume{Class: ClassBlock, ID: "uid-1/data", Name: "kvo-e2e-data", SizeBytes: 10 << 30, Region: "ca-central"})
	if err != nil {
		t.Fatal(err)
	}
	ref := ksi.VolumeRef{Class: ClassBlock, Handle: st.Handle}
	if _, err := p.ExpandVolume(ctx, ref, 20<<30); !errors.Is(err, driver.ErrInProgress) {
		t.Fatalf("grow to 20 GiB: %v, want InProgress (Linode resizes a while)", err)
	}
	if count(f.calls, "POST /volumes/"+handleID(t, st.Handle)+"/resize") != 1 {
		t.Fatalf("resize calls: %v", f.calls)
	}
	if _, err := p.ExpandVolume(ctx, ref, 20<<30); !errors.Is(err, driver.ErrInProgress) {
		t.Fatalf("while Linode says resizing: %v, want InProgress", err)
	}
	ex, err := p.ExpandVolume(ctx, ref, 20<<30)
	if err != nil || ex.SizeBytes != 20<<30 || !ex.NodeExpansion {
		t.Fatalf("once resized: %+v %v, want 20 GiB, node expansion", ex, err)
	}
	if ex, err := p.ExpandVolume(ctx, ref, 10<<30); err != nil || ex.SizeBytes != 20<<30 {
		t.Fatalf("asked smaller: %+v %v, want it left at 20 GiB", ex, err)
	}
	if n := count(f.calls, "POST /volumes/"+handleID(t, st.Handle)+"/resize"); n != 1 {
		t.Fatalf("%d resize calls, want 1 (asked smaller or the same: none)", n)
	}
	if err := p.DeleteVolume(ctx, ref); err != nil {
		t.Fatal(err)
	}
	if _, err := p.ExpandVolume(ctx, ref, 30<<30); !errors.Is(err, driver.ErrNotFound) {
		t.Fatalf("after delete: %v, want NotFound", err)
	}
}

func handleID(t *testing.T, h string) string {
	t.Helper()
	id, _, err := parseHandle(h)
	if err != nil {
		t.Fatal(err)
	}
	return strconv.Itoa(id)
}
