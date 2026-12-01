// Package node is the provider's node side, on each Linode worker: KAI's Announcer. It announces
// the shared IPv4s the host's silos are reached on over BGP to Linode's route servers, the way
// Linode's lelastic does (research E031: same peers, ASNs, timers and community; lelastic is
// Apache-2.0). kevasod calls Announce when it puts a silo's shared address on the host's loopback,
// and Withdraw when it takes it off (the silo left), and the route follows. It holds no token,
// reads nothing of the host's and needs no privileges: the BGP sessions are outgoing TCP
// connections, and it listens on no port.
package node

import (
	"context"
	"errors"
	"fmt"
	"net/netip"
	"sync"

	api "github.com/osrg/gobgp/v3/api"
	"github.com/osrg/gobgp/v3/pkg/server"
	"google.golang.org/protobuf/types/known/anypb"

	"kevaso.com/core/sdk/driver"
	"kevaso.com/core/sdk/kai"
	"kevaso.com/provider-linode/dcid"
)

// BGP settings, as lelastic has them.
const (
	localASN       = 65001
	routeServerASN = 65000
	routerID       = "10.0.0.1"
	// CommunityPrimary marks this host's announcements as the primary route.
	communityPrimary = 65000<<16 | 1
)

// ClassSharedIP is the only class whose addresses it announces (the controller side's
// linode-shared-ip).
const ClassSharedIP = "linode-shared-ip"

// DCIDs are Linode's data-center IDs for BGP (package dcid).
var DCIDs = dcid.IDs

// Announcer is KAI's node side. Its BGP sessions start with the first address to announce, so a
// worker that never has a shared address (or isn't a Linode) never opens one; they end with ctx
// given to New, which withdraws every route.
type Announcer struct {
	// DCID is the data-center ID of the route servers (spec.config dcid); 0: from the
	// announcement's region, or else Region's.
	DCID int
	// Region is the workers' Linode region (spec.config region), when the announcement has none.
	Region string
	Log    func(string, ...any)

	// start opens the BGP sessions for a data center (tests replace it).
	start func(ctx context.Context, dcid int, log func(string, ...any)) (speaker, error)

	ctx       context.Context
	mu        sync.Mutex
	s         speaker
	announced map[netip.Addr]*api.Path
}

// speaker is what announcing needs of a BGP server.
type speaker interface {
	AddPath(ctx context.Context, p *api.Path) error
	DeletePath(ctx context.Context, p *api.Path) error
}

// New is an announcer whose BGP sessions, once started, last until ctx ends.
func New(ctx context.Context, dcidOverride int, region string, log func(string, ...any)) *Announcer {
	return &Announcer{ctx: ctx, DCID: dcidOverride, Region: region, Log: log}
}

func (a *Announcer) log(f string, args ...any) {
	if a.Log != nil {
		a.Log(f, args...)
	}
}

// address is an announcement's address: a global unicast IPv4 of the shared-IP class.
func address(an kai.Announcement) (netip.Addr, error) {
	if an.Class != "" && an.Class != ClassSharedIP {
		return netip.Addr{}, fmt.Errorf("class %s: only %s addresses are announced: %w", an.Class, ClassSharedIP, driver.ErrUnsupported)
	}
	ip, err := netip.ParseAddr(an.Address)
	if err != nil {
		return netip.Addr{}, fmt.Errorf("announce %q: %w", an.Address, err)
	}
	if !ip.Is4() {
		return netip.Addr{}, fmt.Errorf("announce %s: Linode floats IPv4 addresses only: %w", ip, driver.ErrUnsupported)
	}
	if !ip.IsGlobalUnicast() {
		return netip.Addr{}, fmt.Errorf("announce %s: not a public address", ip)
	}
	return ip, nil
}

// dcid is which route servers to peer with.
func (a *Announcer) dcid(region string) (int, error) {
	if a.DCID != 0 {
		return a.DCID, nil
	}
	if region == "" {
		region = a.Region
	}
	if id := DCIDs[region]; id != 0 {
		return id, nil
	}
	if region == "" {
		return 0, errors.New("no Linode region to find the BGP route servers by: set region (or dcid) in the Provider's spec.config")
	}
	return 0, fmt.Errorf("region %s: no BGP data-center ID (set dcid in the Provider's spec.config)", region)
}

// Announce implements kai.Announcer: the address is announced from this host as the primary route.
func (a *Announcer) Announce(ctx context.Context, an kai.Announcement) error {
	ip, err := address(an)
	if err != nil {
		return err
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.announced[ip] != nil {
		return nil
	}
	if a.s == nil {
		id, err := a.dcid(an.Region)
		if err != nil {
			return err
		}
		start := a.start
		if start == nil {
			start = startBGP
		}
		life := a.ctx
		if life == nil {
			life = context.Background()
		}
		s, err := start(life, id, a.log)
		if err != nil {
			return fmt.Errorf("BGP (data center %d): %w", id, err)
		}
		a.s = s
		a.announced = map[netip.Addr]*api.Path{}
		a.log("BGP to Linode's route servers in data center %d", id)
	}
	p, err := path(ip)
	if err != nil {
		return err
	}
	if err := a.s.AddPath(ctx, p); err != nil {
		return fmt.Errorf("announce %s: %w", ip, err)
	}
	a.announced[ip] = p
	a.log("announcing %s (primary)", ip)
	return nil
}

// Withdraw implements kai.Announcer: the address's route from this host goes (nothing to do for
// one it doesn't announce).
func (a *Announcer) Withdraw(ctx context.Context, an kai.Announcement) error {
	ip, err := address(an)
	if err != nil {
		return err
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	p := a.announced[ip]
	if p == nil {
		return nil
	}
	if err := a.s.DeletePath(ctx, p); err != nil {
		return fmt.Errorf("withdraw %s: %w", ip, err)
	}
	delete(a.announced, ip)
	a.log("withdrew %s", ip)
	return nil
}

func path(ip netip.Addr) (*api.Path, error) {
	nlri, err := anypb.New(&api.IPAddressPrefix{Prefix: ip.String(), PrefixLen: 32})
	if err != nil {
		return nil, err
	}
	family := &api.Family{Afi: api.Family_AFI_IP, Safi: api.Family_SAFI_UNICAST}
	origin, _ := anypb.New(&api.OriginAttribute{Origin: 2})
	nh, _ := anypb.New(&api.MpReachNLRIAttribute{Family: family, Nlris: []*anypb.Any{nlri}})
	com, _ := anypb.New(&api.CommunitiesAttribute{Communities: []uint32{communityPrimary}})
	return &api.Path{Family: family, Nlri: nlri, Pattrs: []*anypb.Any{origin, nh, com}}, nil
}

// bgp is a GoBGP server peered with a data center's four route servers.
type bgp struct{ s *server.BgpServer }

func (b bgp) AddPath(ctx context.Context, p *api.Path) error {
	_, err := b.s.AddPath(ctx, &api.AddPathRequest{Path: p})
	return err
}

func (b bgp) DeletePath(ctx context.Context, p *api.Path) error {
	return b.s.DeletePath(ctx, &api.DeletePathRequest{Path: p})
}

// startBGP peers with the route servers of data center id (2600:3c0f:ID:34::1-4) until ctx ends;
// then the sessions close, which withdraws every route.
func startBGP(ctx context.Context, id int, log func(string, ...any)) (speaker, error) {
	if id <= 1 {
		return nil, fmt.Errorf("no data-center ID for BGP")
	}
	s := server.NewBgpServer()
	go s.Serve()
	fail := func(err error) (speaker, error) {
		s.Stop()
		return nil, err
	}
	if err := s.StartBgp(ctx, &api.StartBgpRequest{Global: &api.Global{Asn: localASN, RouterId: routerID, ListenPort: -1}}); err != nil {
		return fail(err)
	}
	if err := s.WatchEvent(ctx, &api.WatchEventRequest{Peer: &api.WatchEventRequest_Peer{}}, func(r *api.WatchEventResponse) {
		if p := r.GetPeer(); p != nil && p.Type == api.WatchEventResponse_PeerEvent_STATE {
			log("route server %s: %s", p.Peer.Conf.NeighborAddress, p.Peer.State.SessionState)
		}
	}); err != nil {
		return fail(err)
	}
	for i := 1; i <= 4; i++ {
		rs := fmt.Sprintf("2600:3c0f:%d:34::%d", id, i)
		if err := s.AddPeer(ctx, &api.AddPeerRequest{Peer: &api.Peer{
			ApplyPolicy: &api.ApplyPolicy{
				ExportPolicy: &api.PolicyAssignment{Name: "rs-out", Direction: api.PolicyDirection_EXPORT, DefaultAction: api.RouteAction_ACCEPT},
				ImportPolicy: &api.PolicyAssignment{Name: "rs-in", Direction: api.PolicyDirection_IMPORT, DefaultAction: api.RouteAction_REJECT},
			},
			Conf:         &api.PeerConf{NeighborAddress: rs, PeerAsn: routeServerASN, Description: "Linode route server"},
			EbgpMultihop: &api.EbgpMultihop{Enabled: true, MultihopTtl: 16},
			Timers:       &api.Timers{Config: &api.TimersConfig{ConnectRetry: 5, HoldTime: 9, KeepaliveInterval: 3}},
			AfiSafis: []*api.AfiSafi{
				{Config: &api.AfiSafiConfig{Family: &api.Family{Afi: api.Family_AFI_IP, Safi: api.Family_SAFI_UNICAST}, Enabled: true}},
				{Config: &api.AfiSafiConfig{Family: &api.Family{Afi: api.Family_AFI_IP6, Safi: api.Family_SAFI_UNICAST}, Enabled: true}},
			},
		}}); err != nil {
			return fail(fmt.Errorf("route server %s: %w", rs, err))
		}
	}
	go func() {
		<-ctx.Done()
		s.Stop()
	}()
	return bgp{s: s}, nil
}

var _ kai.Announcer = (*Announcer)(nil)
