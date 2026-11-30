package linode

import (
	"errors"
	"strconv"
	"testing"

	"kevaso.com/core/sdk/driver"
	"kevaso.com/core/sdk/ksi"
)

// GetVolume only reads (core checks a restored Volume with it before binding it): the Linode
// volume a handle names, found by its ID and identity tag; NotFound when it is gone, or when that
// ID is another volume's (no identity tag); a foreign handle is refused; nothing is ever made.
func TestGetVolumeOnlyReads(t *testing.T) {
	f, p := newFakeAPI(t)
	st, err := p.EnsureVolume(ctx, ksi.Volume{Class: ClassBlock, ID: "uid-1/data", Name: "kvo-e2e-data", SizeBytes: 10 << 30, Region: "ca-central"})
	if err != nil {
		t.Fatal(err)
	}
	ref := ksi.VolumeRef{Class: ClassBlock, Handle: st.Handle}
	got, err := p.GetVolume(ctx, ref)
	if err != nil || got.Handle != st.Handle || got.Region != "ca-central" || got.SizeBytes != 10<<30 {
		t.Fatalf("get: %+v %v, want %s in ca-central, 10 GiB", got, err, st.Handle)
	}

	// A volume of that ID without the handle's identity tag (made outside Kevaso): not this one.
	id := f.addRecordedVolume(t, "by-hand", 0)
	_, tag, _ := parseHandle(st.Handle)
	other := strconv.Itoa(id) + ":" + tag[len(identityTagPrefix):]
	if _, err := p.GetVolume(ctx, ksi.VolumeRef{Class: ClassBlock, Handle: other}); !errors.Is(err, driver.ErrNotFound) || !errors.Is(err, ErrNotThisVolume) {
		t.Fatalf("another volume's ID: %v, want NotFound (not this volume's)", err)
	}
	// A handle this provider never makes.
	if _, err := p.GetVolume(ctx, ksi.VolumeRef{Class: ClassBlock, Handle: "12345"}); err == nil {
		t.Fatal("a foreign handle was found")
	}
	// Another class.
	if _, err := p.GetVolume(ctx, ksi.VolumeRef{Class: "linode-other", Handle: st.Handle}); !errors.Is(err, driver.ErrUnsupported) {
		t.Fatalf("another class: %v, want Unsupported", err)
	}

	// Deleted: NotFound, and asking makes nothing.
	if err := p.DeleteVolume(ctx, ref); err != nil {
		t.Fatal(err)
	}
	before := len(f.volumes)
	if _, err := p.GetVolume(ctx, ref); !errors.Is(err, driver.ErrNotFound) {
		t.Fatalf("after delete: %v, want NotFound", err)
	}
	if len(f.volumes) != before || count(f.calls, "POST /volumes") != 1 {
		t.Fatalf("GetVolume made a volume: %d volumes, %d creates", len(f.volumes), count(f.calls, "POST /volumes"))
	}
}
