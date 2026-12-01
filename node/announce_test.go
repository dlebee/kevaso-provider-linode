package node

import (
	"context"
	"errors"
	"net/netip"
	"strings"
	"testing"

	api "github.com/osrg/gobgp/v3/api"

	"kevaso.com/core/sdk/driver"
	"kevaso.com/core/sdk/kai"
)

func TestPath(t *testing.T) {
	p, err := path(netip.MustParseAddr("172.105.3.63"))
	if err != nil {
		t.Fatal(err)
	}
	var pfx api.IPAddressPrefix
	if err := p.Nlri.UnmarshalTo(&pfx); err != nil || pfx.Prefix != "172.105.3.63" || pfx.PrefixLen != 32 {
		t.Fatalf("nlri %+v %v", &pfx, err)
	}
	var com api.CommunitiesAttribute
	if err := p.Pattrs[2].UnmarshalTo(&com); err != nil || len(com.Communities) != 1 || com.Communities[0] != 65000<<16|1 {
		t.Fatalf("community %+v %v (lelastic's primary is 65000:1)", &com, err)
	}
}

func TestDCIDs(t *testing.T) {
	if DCIDs["ca-central"] != 15 { // measured in E031
		t.Fatal("ca-central")
	}
}

// fakeSpeaker records what is announced.
type fakeSpeaker struct {
	paths  map[string]bool
	starts []int
}

func (f *fakeSpeaker) AddPath(_ context.Context, p *api.Path) error {
	var pfx api.IPAddressPrefix
	_ = p.Nlri.UnmarshalTo(&pfx)
	f.paths[pfx.Prefix] = true
	return nil
}

func (f *fakeSpeaker) DeletePath(_ context.Context, p *api.Path) error {
	var pfx api.IPAddressPrefix
	_ = p.Nlri.UnmarshalTo(&pfx)
	delete(f.paths, pfx.Prefix)
	return nil
}

func fakeAnnouncer(dcidOverride int, region string) (*Announcer, *fakeSpeaker) {
	f := &fakeSpeaker{paths: map[string]bool{}}
	a := New(context.Background(), dcidOverride, region, nil)
	a.start = func(_ context.Context, id int, _ func(string, ...any)) (speaker, error) {
		f.starts = append(f.starts, id)
		return f, nil
	}
	return a, f
}

// kevasod announces and withdraws: each is idempotent, and BGP starts once, with the first
// address, for the region's route servers.
func TestAnnounceAndWithdraw(t *testing.T) {
	ctx := context.Background()
	a, f := fakeAnnouncer(0, "ca-central")
	if err := a.Withdraw(ctx, kai.Announcement{Address: "172.105.3.63"}); err != nil || len(f.starts) != 0 {
		t.Fatalf("withdrawing what was never announced: %v, BGP started %v", err, f.starts)
	}
	for range 2 {
		if err := a.Announce(ctx, kai.Announcement{Address: "172.105.3.63"}); err != nil {
			t.Fatal(err)
		}
	}
	if err := a.Announce(ctx, kai.Announcement{Address: "172.105.3.64", Class: ClassSharedIP}); err != nil {
		t.Fatal(err)
	}
	if len(f.starts) != 1 || f.starts[0] != 15 || len(f.paths) != 2 {
		t.Fatalf("starts %v, paths %v", f.starts, f.paths)
	}
	for range 2 {
		if err := a.Withdraw(ctx, kai.Announcement{Address: "172.105.3.63"}); err != nil {
			t.Fatal(err)
		}
	}
	if len(f.paths) != 1 || !f.paths["172.105.3.64"] {
		t.Fatalf("paths %v", f.paths)
	}
}

// The announcement's region (the host's) picks the route servers before the config's; dcid in the
// config overrides both.
func TestWhichRouteServers(t *testing.T) {
	ctx := context.Background()
	a, f := fakeAnnouncer(0, "ca-central")
	if err := a.Announce(ctx, kai.Announcement{Address: "172.105.3.63", Region: "us-ord"}); err != nil || f.starts[0] != DCIDs["us-ord"] {
		t.Fatalf("%v %v", err, f.starts)
	}
	a, f = fakeAnnouncer(99, "ca-central")
	if err := a.Announce(ctx, kai.Announcement{Address: "172.105.3.63", Region: "us-ord"}); err != nil || f.starts[0] != 99 {
		t.Fatalf("%v %v", err, f.starts)
	}
	a, f = fakeAnnouncer(0, "")
	if err := a.Announce(ctx, kai.Announcement{Address: "172.105.3.63"}); err == nil || !strings.Contains(err.Error(), "spec.config") || len(f.starts) != 0 {
		t.Fatalf("no region: %v %v", err, f.starts)
	}
}

func TestRefusesWhatItCantAnnounce(t *testing.T) {
	ctx := context.Background()
	a, f := fakeAnnouncer(0, "ca-central")
	for _, an := range []kai.Announcement{
		{Address: "2600:3c00::1"}, {Address: "not-an-ip"}, {Address: "127.0.0.2"}, {Address: "172.105.3.63", Class: "linode-nodebalancer"},
	} {
		if err := a.Announce(ctx, an); err == nil {
			t.Errorf("%+v announced", an)
		}
	}
	if err := a.Announce(ctx, kai.Announcement{Address: "2600:3c00::1"}); !errors.Is(err, driver.ErrUnsupported) {
		t.Errorf("IPv6: %v", err)
	}
	if len(f.starts) != 0 {
		t.Errorf("BGP started for nothing: %v", f.starts)
	}
}
