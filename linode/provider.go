// Package linode is Kevaso's Linode provider (design §12): the controller side, which holds the
// Linode API token and serves these drivers (kevaso.com/core/sdk/provider runs them):
//
//   - KHI: which cluster hosts are Linodes (by address), their region and private address;
//   - KLBI and KAI's addresses, networking v2 (LoadBalancerInfo's Networking): LoadBalancer services on NodeBalancers (class
//     linode-nodebalancer: one per service, or shared by name), each port to its service's hosts
//     on a node port over the region's private network; Provider IPs as reserved IPv4s (class
//     linode-shared-ip), shared with every Linode in their region and announced over BGP by
//     whichever host has the silo (research E031), so they follow the silo in its region;
//   - KSI, storage driver linode-block: Block Storage volumes, attached to the silo's host; a detach can
//     hang, so it's started, polled for a while, and asked again later (E032);
//   - KDI, DNS provider linode: records in Linode DNS Manager, for Ingress host names and DNS-01.
//
// Everything it creates is tagged (kevaso, plus the tags in its Provider's spec.config), so it can be found.
package linode

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/netip"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/linode/linodego"

	"kevaso.com/core/sdk/driver"
	"kevaso.com/core/sdk/kai"
	"kevaso.com/core/sdk/kdi"
	"kevaso.com/core/sdk/khi"
	"kevaso.com/core/sdk/klbi"
	"kevaso.com/core/sdk/ksi"
)

// Version of this provider.
var Version = "0.1.0"

// Class names.
const (
	ClassNodeBalancer = "linode-nodebalancer"
	ClassSharedIP     = "linode-shared-ip"
	ClassBlock        = "linode-block"
	DNSName           = "linode"
)

// NodeBalancerSources is where NodeBalancers connect to backends from (Linode's documented range).
const NodeBalancerSources = "192.168.255.0/24"

// Config is the provider's settings (not secret; the token comes separately).
type Config struct {
	// Tags go on everything it creates, besides "kevaso".
	Tags []string `json:"tags,omitempty"`
	// LabelPrefix, if set, replaces the "kvo-" that starts the labels of the volumes and
	// NodeBalancers it creates, for telling apart what several clusters made in one account.
	LabelPrefix string `json:"labelPrefix,omitempty"`
}

// Provider is the Linode provider.
type Provider struct {
	API  *linodego.Client
	Tags []string // on everything created ("kevaso" first)
	// LabelPrefix replaces "kvo-" at the start of the labels it gives (Config.LabelPrefix).
	LabelPrefix string
	// AttachWait and DetachWait are how long one call waits for an attach or detach to finish
	// before answering driver.ErrInProgress (default 20s each). DetachRetry is how long after
	// asking for a detach it's asked again (one detach hung for over 5 minutes in E032; a second
	// request went through in 20 s). Poll is how often it looks meanwhile.
	AttachWait, DetachWait, DetachRetry, Poll time.Duration
	// CallTimeout bounds every call core makes (default DefaultCallTimeout): past it the call
	// gives up, says so, and core asks again later (audit K-041).
	CallTimeout time.Duration

	mu        sync.Mutex
	detaching map[int]time.Time // volume → when its detach was last asked for
	// reservedFor: the addresses reserved for each IP (by its UID), so asking again is idempotent.
	reservedFor map[string]kai.AddressStatus
	// listMu guards instances (one listing at a time; nothing else waits behind it).
	listMu    sync.Mutex
	instances []linodego.Instance
	listed    time.Time
	// sharing: one lock per Linode around a read-change-write of its shared-IP list (the API
	// replaces the whole list, so two at once would lose one's change; audit K-055).
	sharing map[int]*sync.Mutex
	// nbLocks: one lock per NodeBalancer (by label) around a change of its tags and configs.
	nbLocks map[string]*sync.Mutex
}

// sharingLock is the lock of a Linode's shared-IP list.
func (p *Provider) sharingLock(linode int) *sync.Mutex {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.sharing == nil {
		p.sharing = map[int]*sync.Mutex{}
	}
	if p.sharing[linode] == nil {
		p.sharing[linode] = &sync.Mutex{}
	}
	return p.sharing[linode]
}

// How long the Linode API gets (audit K-041): each request RequestTimeout, a busy or rate-limited
// answer (429, 503, "Linode busy") tried again at most Retries times, waiting at most RetryWait
// (Retry-After is respected up to that); and a whole call, waits for an attach or detach
// included, at most DefaultCallTimeout. linodego's own default is 1000 retries, up to 30 s apart.
const (
	RequestTimeout     = 30 * time.Second
	Retries            = 3
	RetryWait          = 10 * time.Second
	DefaultCallTimeout = 90 * time.Second
)

// New returns a provider using token.
func New(token string, cfg Config) *Provider {
	return &Provider{API: NewClient(token), Tags: append([]string{"kevaso"}, cfg.Tags...), LabelPrefix: cfg.LabelPrefix}
}

// NewClient is the provider's Linode API client: bounded retries and request timeouts.
func NewClient(token string) *linodego.Client {
	c := linodego.NewClient(&http.Client{Timeout: RequestTimeout})
	c.SetToken(token)
	c.SetUserAgent("kevaso-provider-linode/" + Version)
	c.SetRetries()
	c.SetRetryCount(Retries)
	c.SetRetryMaxWaitTime(RetryWait)
	return &c
}

// bound is the context of one call core makes: it ends after CallTimeout.
func (p *Provider) bound(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(ctx, p.dur(p.CallTimeout, DefaultCallTimeout))
}

// maxLabel is the longest label Linode takes on a volume or a NodeBalancer.
const maxLabel = 32

// label is what a volume or NodeBalancer named name (from core: "kvo-…", unique by its end) is
// labelled in Linode: with LabelPrefix instead of "kvo-", cut from the middle to fit so the
// unique end stays.
func (p *Provider) label(name string) string {
	if p.LabelPrefix == "" {
		return name
	}
	rest := strings.TrimPrefix(name, "kvo-")
	if room := maxLabel - len(p.LabelPrefix); len(rest) > room {
		rest = rest[len(rest)-max(room, 0):]
	}
	return strings.ReplaceAll(strings.ReplaceAll(p.LabelPrefix+strings.TrimLeft(rest, "-_"), "--", "-"), "__", "_")
}

func (p *Provider) dur(d, def time.Duration) time.Duration {
	if d > 0 {
		return d
	}
	return def
}

// LoadBalancerInfo implements klbi.LoadBalancers. The classes are how core names what it asks for
// on the wire; Networking is what services and IPs may use.
func (p *Provider) LoadBalancerInfo(context.Context) (klbi.Info, error) {
	return klbi.Info{
		Classes: []klbi.Class{
			// A service's NodeBalancer: its own address, on no host, so nothing sends from it.
			{Name: ClassNodeBalancer, Description: "a Linode NodeBalancer per service (or shared by name), to the silo's host over the private network", OwnHostsOnly: true, NodePorts: true,
				Follows: klbi.FollowsRegion},
			// A Provider IP: a reserved IPv4, shared between the region's Linodes and announced by
			// the silo's host: it follows the silo in its region, and the silo can send from it.
			{Name: ClassSharedIP, Description: "a reserved IPv4, shared between the region's Linodes, announced over BGP by the silo's host", OwnHostsOnly: true, Announce: true,
				Reserve: true, SendsFrom: true, Follows: klbi.FollowsRegion},
		},
		Networking: Networking()}, nil
}

// StorageClasses implements ksi.Controller. Regional: a volume detaches and attaches to any Linode
// in its region, so a silo on it can move within the region (design §0.3).
func (p *Provider) StorageClasses(context.Context) ([]ksi.Class, error) {
	return []ksi.Class{{Name: ClassBlock, Description: "Linode Block Storage, attached to the silo's host", OwnHostsOnly: true,
		Topology: ksi.TopologyRegion}}, nil
}

// DNSProviders implements kdi.DNS.
func (p *Provider) DNSProviders(context.Context) ([]string, error) { return []string{DNSName}, nil }

// instancesNow lists the account's Linodes (cached for 30 s: describing many hosts is one call).
func (p *Provider) instancesNow(ctx context.Context) ([]linodego.Instance, error) {
	p.listMu.Lock()
	defer p.listMu.Unlock()
	if p.instances != nil && time.Since(p.listed) < 30*time.Second {
		return p.instances, nil
	}
	is, err := p.API.ListInstances(ctx, nil)
	if err != nil {
		return nil, apiErr("list Linodes", err)
	}
	p.instances, p.listed = is, time.Now()
	return is, nil
}

var privateNet = netip.MustParsePrefix("192.168.128.0/17") // Linode private IPv4s

// DescribeHosts implements khi.Hosts: a host is a Linode when one of its IPv4s is the
// host's external or internal IP.
func (p *Provider) DescribeHosts(ctx context.Context, hosts []khi.Host) ([]khi.HostInfo, error) {
	ctx, cancel := p.bound(ctx)
	defer cancel()
	is, err := p.instancesNow(ctx)
	if err != nil {
		return nil, err
	}
	var out []khi.HostInfo
	for _, h := range hosts {
		var want []netip.Addr
		for _, s := range []string{h.ExternalIP, h.InternalIP} {
			if a, err := netip.ParseAddr(s); err == nil {
				want = append(want, a)
			}
		}
		for _, in := range is {
			match, private := false, ""
			for _, ip := range in.IPv4 {
				a, ok := netip.AddrFromSlice(ip.To4())
				if !ok {
					continue
				}
				if slices.Contains(want, a) {
					match = true
				}
				if privateNet.Contains(a) {
					private = a.String()
				}
			}
			if match {
				out = append(out, khi.HostInfo{Name: h.Name, ID: strconv.Itoa(in.ID), Region: in.Region, PrivateAddress: private})
			}
		}
	}
	return out, nil
}

func linodeID(h khi.HostInfo) (int, error) {
	id, err := strconv.Atoi(h.ID)
	if err != nil {
		return 0, fmt.Errorf("host %s: Linode ID %q: %w", h.Name, h.ID, err)
	}
	return id, nil
}

// apiErr says what failed, and maps a 404 to driver.ErrNotFound.
func apiErr(what string, err error) error {
	if err == nil {
		return nil
	}
	var le *linodego.Error
	if errors.As(err, &le) && le.Code == http.StatusNotFound {
		return fmt.Errorf("%s: %w", what, driver.ErrNotFound)
	}
	// linodego reports a deadline as its own error, with the text only.
	if errors.Is(err, context.DeadlineExceeded) || strings.Contains(err.Error(), context.DeadlineExceeded.Error()) {
		return fmt.Errorf("%s: gave up, the Linode API didn't answer within this call's deadline: %w", what, err)
	}
	return fmt.Errorf("%s: %w", what, err)
}

func isNotFound(err error) bool {
	var le *linodego.Error
	return errors.As(err, &le) && le.Code == http.StatusNotFound
}

func filter(kv map[string]any) *linodego.ListOptions {
	f := linodego.Filter{}
	for k, v := range kv {
		f.AddField(linodego.Eq, k, v)
	}
	s, _ := f.MarshalJSON()
	return linodego.NewListOptions(0, string(s))
}

var (
	_ khi.Hosts          = (*Provider)(nil)
	_ klbi.LoadBalancers = (*Provider)(nil)
	_ kai.Addresses      = (*Provider)(nil)
	_ ksi.Controller     = (*Provider)(nil)
	_ kdi.DNS            = (*Provider)(nil)
)
