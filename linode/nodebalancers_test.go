package linode

import (
	"errors"
	"fmt"
	"net/netip"
	"sort"
	"strings"
	"testing"

	"kevaso.com/core/sdk/driver"
	"kevaso.com/core/sdk/kai"
	"kevaso.com/core/sdk/khi"
	"kevaso.com/core/sdk/klbi"
)

var (
	torA = khi.HostInfo{Name: "tor-a", ID: "11", Region: "ca-central", PrivateAddress: "192.168.140.7"}
	torB = khi.HostInfo{Name: "tor-b", ID: "12", Region: "ca-central", PrivateAddress: "192.168.140.8"}
	ord  = khi.HostInfo{Name: "ord-a", ID: "21", Region: "us-ord", PrivateAddress: "192.168.150.7"}
)

func service(id, ns, name string, ann map[string]string, ports ...int) klbi.LoadBalancer {
	lb := klbi.LoadBalancer{Class: ClassNodeBalancer, ID: id, Namespace: ns, Name: name, Backends: []khi.HostInfo{torA}, Annotations: ann}
	for i, p := range ports {
		lb.Ports = append(lb.Ports, klbi.Port{Name: fmt.Sprint("p", p), Protocol: "TCP", Port: p, NodePort: 30000 + i})
	}
	return lb
}

// configsOf lists one NodeBalancer's configs as "PORT→ADDR,ADDR".
func configsOf(f *fakeAPI, label string) []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []string
	for id, nb := range f.nbs {
		if nb["label"] != label {
			continue
		}
		for _, c := range f.configs[id] {
			var nodes []string
			for _, n := range c["nodes"].([]any) {
				nodes = append(nodes, n.(map[string]any)["address"].(string))
			}
			out = append(out, fmt.Sprint(c["port"])+"→"+strings.Join(nodes, ","))
		}
	}
	sort.Strings(out)
	return out
}

// One NodeBalancer per service by default: two services get two, each with its own address;
// deleting one removes only its own.
func TestNodeBalancerPerService(t *testing.T) {
	f, p := newFakeAPI(t)
	web, api := service("uid-1/web", "shop", "web", nil, 443), service("uid-1/api", "shop", "api", nil, 443)
	a, err := p.EnsureLoadBalancer(ctx, web)
	if err != nil {
		t.Fatal(err)
	}
	b, err := p.EnsureLoadBalancer(ctx, api)
	if err != nil {
		t.Fatal(err)
	}
	if len(f.nbs) != 2 || a.Address == b.Address {
		t.Fatalf("two services, one port each: %v (%s, %s)", f.nbs, a.Address, b.Address)
	}
	// Each answers on IPv6 too: the status says both (the API's ipv4 and ipv6).
	for _, st := range []klbi.LoadBalancerStatus{a, b} {
		if !strings.HasPrefix(st.Address, "172.233.0.") || !strings.HasPrefix(st.AddressIPv6, "2600:3c04:1::ace9:") {
			t.Errorf("status %+v: want the NodeBalancer's IPv4 and IPv6", st)
		}
		// The API writes the IPv6 with leading zeros; the status says it the standard way.
		if a, err := netip.ParseAddr(st.AddressIPv6); err != nil || a.String() != st.AddressIPv6 {
			t.Errorf("status IPv6 %q: want the standard form", st.AddressIPv6)
		}
	}
	if got := configsOf(f, NodeBalancerLabel(web.ID)); fmt.Sprint(got) != "[443→192.168.140.7:30000]" {
		t.Fatalf("web's: %v", got)
	}
	again, err := p.EnsureLoadBalancer(ctx, web)
	if err != nil || again.Address != a.Address || len(f.nbs) != 2 {
		t.Fatalf("ensured again: %+v %v", again, err)
	}
	if err := p.DeleteLoadBalancer(ctx, klbi.LoadBalancerRef{Class: ClassNodeBalancer, ID: web.ID}); err != nil || len(f.nbs) != 1 {
		t.Fatalf("web gone: %v %v", err, f.nbs)
	}
	if got := configsOf(f, NodeBalancerLabel(api.ID)); len(got) != 1 {
		t.Fatalf("api's after web went: %v", got)
	}
}

// Services of a namespace naming the same nodebalancer share it, each on its own ports: created
// with the first, a port taken is refused, removed with the last. Another namespace's "edge" is
// another NodeBalancer. Moving off it (the annotation removed) leaves it.
func TestSharedNodeBalancerByName(t *testing.T) {
	f, p := newFakeAPI(t)
	edge := map[string]string{"linode.kevaso.com/nodebalancer": "edge"}
	web := service("uid-1/web", "shop", "web", edge, 80, 443)
	api := service("uid-2/api", "shop", "api", map[string]string{"linode.kevaso.com/nodebalancer": "edge", "linode.kevaso.com/proxy-protocol": "v2"}, 8443)
	api.Backends = []khi.HostInfo{torB}
	a, err := p.EnsureLoadBalancer(ctx, web)
	if err != nil {
		t.Fatal(err)
	}
	b, err := p.EnsureLoadBalancer(ctx, api)
	if err != nil || b.Address != a.Address || len(f.nbs) != 1 {
		t.Fatalf("shared: %+v %v %v", b, err, f.nbs)
	}
	label := SharedNodeBalancerLabel("shop", "edge")
	if len(label) > maxLabel {
		t.Fatalf("label %s too long", label)
	}
	if got := fmt.Sprint(configsOf(f, label)); got != "[443→192.168.140.7:30001 80→192.168.140.7:30000 8443→192.168.140.8:30000]" {
		t.Fatalf("configs: %s", got)
	}
	for _, cs := range f.configs {
		for _, c := range cs {
			if want := map[bool]string{true: "v2", false: "none"}[fmt.Sprint(c["port"]) == "8443"]; c["proxy_protocol"] != want {
				t.Errorf("port %v proxy protocol %v, want %s (per service)", c["port"], c["proxy_protocol"], want)
			}
		}
	}
	// A third service on port 443 of edge: refused, nothing changed.
	clash := service("uid-3/admin", "shop", "admin", edge, 443)
	if _, err := p.EnsureLoadBalancer(ctx, clash); !errors.Is(err, driver.ErrConflict) || !strings.Contains(err.Error(), "port 443") {
		t.Fatalf("a port taken: %v", err)
	}
	// Web drops port 80: its config goes, the others stay.
	web.Ports = web.Ports[1:]
	if _, err := p.EnsureLoadBalancer(ctx, web); err != nil {
		t.Fatal(err)
	}
	if got := fmt.Sprint(configsOf(f, label)); got != "[443→192.168.140.7:30001 8443→192.168.140.8:30000]" {
		t.Fatalf("after web dropped 80: %s", got)
	}
	// The same name in another namespace is another NodeBalancer.
	other := service("uid-9/web", "blog", "web", edge, 443)
	if o, err := p.EnsureLoadBalancer(ctx, other); err != nil || o.Address == a.Address || len(f.nbs) != 2 {
		t.Fatalf("another namespace's edge: %+v %v", o, err)
	}
	// Api leaves edge (its annotation removed): on its own NodeBalancer, off edge.
	api.Annotations = nil
	if _, err := p.EnsureLoadBalancer(ctx, api); err != nil || len(f.nbs) != 3 {
		t.Fatalf("api moved: %v %v", err, f.nbs)
	}
	if got := fmt.Sprint(configsOf(f, label)); got != "[443→192.168.140.7:30001]" {
		t.Fatalf("edge after api left: %s", got)
	}
	// Web, the last on edge, goes: edge goes.
	if err := p.DeleteLoadBalancer(ctx, klbi.LoadBalancerRef{Class: ClassNodeBalancer, ID: web.ID}); err != nil {
		t.Fatal(err)
	}
	for _, nb := range f.nbs {
		if nb["label"] == label {
			t.Fatalf("edge kept with no service: %v", nb)
		}
	}
	if err := p.DeleteLoadBalancer(ctx, klbi.LoadBalancerRef{Class: ClassNodeBalancer, ID: web.ID}); !errors.Is(err, driver.ErrNotFound) {
		t.Fatalf("web gone twice: %v", err)
	}
}

// The annotations: validated against the declaration (a misspelling says what was meant), read
// under whatever name its Provider has, and turned into the NodeBalancer's settings.
func TestNodeBalancerAnnotations(t *testing.T) {
	f, p := newFakeAPI(t)
	lb := service("uid-1/web", "shop", "web", map[string]string{"linode.kevaso.com/nodebalancr": "edge"}, 443)
	if _, err := p.EnsureLoadBalancer(ctx, lb); err == nil || !strings.Contains(err.Error(), "did you mean linode.kevaso.com/nodebalancer?") {
		t.Fatalf("a misspelling: %v", err)
	}
	for k, v := range map[string]string{"algorithm": "random", "client-conn-throttle": "21", "nodebalancer": "Edge_1", "check-interval": "1", "nodebalancer-type": "huge"} {
		lb.Annotations = map[string]string{"linode.kevaso.com/" + k: v}
		var ae *klbi.AnnotationError
		if _, err := p.EnsureLoadBalancer(ctx, lb); !errors.As(err, &ae) {
			t.Errorf("%s: %s taken: %v", k, v, err)
		}
	}
	lb.Annotations = map[string]string{"linode.kevaso.com/check-interval": "5", "linode.kevaso.com/check-timeout": "5"}
	if _, err := p.EnsureLoadBalancer(ctx, lb); err == nil || !strings.Contains(err.Error(), "below") {
		t.Fatalf("a timeout as long as the interval: %v", err)
	}
	if len(f.nbs) != 0 {
		t.Fatalf("made on a refused service: %v", f.nbs)
	}
	// Installed as linode-work: its domain; other domains aren't its business.
	lb.Annotations = map[string]string{
		"linode-work.kevaso.com/nodebalancer-type":    "premium",
		"linode-work.kevaso.com/client-conn-throttle": "7",
		"linode-work.kevaso.com/algorithm":            "leastconn",
		"linode-work.kevaso.com/check-attempts":       "4",
		"example.com/other":                           "ignored",
	}
	if _, err := p.EnsureLoadBalancer(ctx, lb); err != nil {
		t.Fatal(err)
	}
	for id, nb := range f.nbs {
		if nb["type"] != "premium" || fmt.Sprint(nb["client_conn_throttle"]) != "7" {
			t.Errorf("NodeBalancer %v", nb)
		}
		if c := f.configs[id][0]; c["algorithm"] != "leastconn" || fmt.Sprint(c["check_attempts"]) != "4" || c["check"] != "connection" {
			t.Errorf("config %v", c)
		}
	}
	// The throttle changes in place; the type is fixed.
	lb.Annotations["linode-work.kevaso.com/client-conn-throttle"] = "0"
	if _, err := p.EnsureLoadBalancer(ctx, lb); err != nil {
		t.Fatal(err)
	}
	for _, nb := range f.nbs {
		if fmt.Sprint(nb["client_conn_throttle"]) != "0" {
			t.Errorf("throttle not updated: %v", nb)
		}
	}
	lb.Annotations["linode-work.kevaso.com/nodebalancer-type"] = "common"
	if _, err := p.EnsureLoadBalancer(ctx, lb); !errors.Is(err, driver.ErrConflict) {
		t.Fatalf("a type change: %v", err)
	}
}

// Before a silo is ready the service has no backend: its NodeBalancer is made in the provider's
// only region (its address known early), or waits when there are several; a shared one keeps its
// region (a service elsewhere is refused).
func TestNodeBalancerRegion(t *testing.T) {
	f, p := newFakeAPI(t)
	lb := service("uid-1/web", "shop", "web", nil, 443)
	lb.Backends, lb.Hosts = nil, []khi.HostInfo{torA, ord}
	if _, err := p.EnsureLoadBalancer(ctx, lb); !errors.Is(err, driver.ErrInProgress) || len(f.nbs) != 0 {
		t.Fatalf("no backend, two regions: %v", err)
	}
	lb.Hosts = []khi.HostInfo{torA, torB}
	st, err := p.EnsureLoadBalancer(ctx, lb)
	if err != nil || st.Address == "" {
		t.Fatalf("no backend, one region: %+v %v", st, err)
	}
	if got := configsOf(f, NodeBalancerLabel(lb.ID)); fmt.Sprint(got) != "[443→]" {
		t.Fatalf("no backend yet: %v", got)
	}
	lb.Backends = []khi.HostInfo{torA, ord}
	if _, err := p.EnsureLoadBalancer(ctx, lb); err == nil || !strings.Contains(err.Error(), "one region") {
		t.Fatalf("backends in two regions: %v", err)
	}
	edge := map[string]string{"linode.kevaso.com/nodebalancer": "edge"}
	if _, err := p.EnsureLoadBalancer(ctx, service("uid-2/a", "shop", "a", edge, 80)); err != nil {
		t.Fatal(err)
	}
	far := service("uid-3/b", "shop", "b", edge, 81)
	far.Backends = []khi.HostInfo{ord}
	if _, err := p.EnsureLoadBalancer(ctx, far); !errors.Is(err, driver.ErrConflict) || !strings.Contains(err.Error(), "ca-central") {
		t.Fatalf("a service in another region on edge: %v", err)
	}
}

// A Provider IP following its silo: reserved, shared with the region's Linodes, assigned to the
// first holder's Linode; the silo moves (the confirmed move core makes) and the new holder's
// Linode can announce it at once, since it is shared there already; a host in another region is
// refused (out of reach).
// On an account whose per-Linode IPv4 limit Linode support hasn't raised, the reserved address
// can't be assigned to the holder's Linode: a conflict naming the fix, not Linode's bare 400.
// Linode declares no IPv6 Provider IPs, and says why: core refuses one at apply with that reason.
// Asked anyway (a backstop), nothing is reserved.
func TestNoIPv6ProviderIPs(t *testing.T) {
	f, p := newFakeAPI(t)
	n := Networking()
	if n.ProviderIPv6 || n.NoProviderIPv6 != "a /64 moves as one unit" || !n.ProviderIPs {
		t.Fatalf("declared %+v: want IPv4 Provider IPs only, with the reason", n)
	}
	if err := n.Check(); err != nil {
		t.Fatal(err)
	}
	_, err := p.ReserveAddress(ctx, kai.AddressReservation{Class: ClassSharedIP, ID: "ip6", Namespace: "d", Name: "edge6", Region: "ca-central", Family: "IPv6"})
	if !errors.Is(err, driver.ErrUnsupported) || !strings.Contains(err.Error(), "linode can't float an IPv6 address: a /64 moves as one unit") {
		t.Fatalf("IPv6 reservation: %v", err)
	}
	if len(f.ips) != 0 {
		t.Fatalf("reserved something: %v", f.ips)
	}
}

func TestProviderIPOverTheIPv4Limit(t *testing.T) {
	f, p := newFakeAPI(t)
	f.addLinode(11, "ca-central", "172.105.1.1")
	f.oneIPv4 = true
	st, err := p.ReserveAddress(ctx, kai.AddressReservation{Class: ClassSharedIP, ID: "ip-uid", Namespace: "payments", Name: "api-edge", Region: "ca-central"})
	if err != nil {
		t.Fatal(err)
	}
	_, err = p.EnsureLoadBalancer(ctx, klbi.LoadBalancer{Class: ClassSharedIP, ID: "ip-uid", Address: st.Address, Backends: []khi.HostInfo{torA}, Hosts: []khi.HostInfo{torA}})
	if !errors.Is(err, driver.ErrConflict) || !strings.Contains(err.Error(), "Ask Linode support to allow more IPv4 addresses per Linode") || !strings.Contains(err.Error(), "tor-a") {
		t.Fatalf("over the limit: %v", err)
	}
	if f.ips[st.Address]["linode_id"] != 0 || len(f.shared) != 0 {
		t.Fatalf("assigned or shared all the same: %v %v", f.ips[st.Address], f.shared)
	}
}

func TestProviderIPFollowsTheSilo(t *testing.T) {
	f, p := newFakeAPI(t)
	f.addLinode(11, "ca-central", "172.105.1.1")
	f.addLinode(12, "ca-central", "172.105.2.2")
	f.addLinode(21, "us-ord", "172.232.1.1")
	hosts := []khi.HostInfo{torA, torB, ord}
	st, err := p.ReserveAddress(ctx, kai.AddressReservation{Class: ClassSharedIP, ID: "ip-uid", Namespace: "payments", Name: "api-edge", Region: "ca-central"})
	if err != nil {
		t.Fatal(err)
	}
	lb := klbi.LoadBalancer{Class: ClassSharedIP, ID: "ip-uid", Namespace: "payments", Name: "api-edge", Address: st.Address, Backends: []khi.HostInfo{torA}, Hosts: hosts}
	if _, err := p.EnsureLoadBalancer(ctx, lb); err != nil {
		t.Fatal(err)
	}
	if f.ips[st.Address]["linode_id"] != 11 || fmt.Sprint(f.shared[12]) != "["+st.Address+"]" || len(f.shared[21]) != 0 {
		t.Fatalf("first holder on tor-a: owner %v, shared %v", f.ips[st.Address]["linode_id"], f.shared)
	}
	shares := count(f.calls, "POST /networking/ips/share")
	lb.Backends = []khi.HostInfo{torB}
	if _, err := p.EnsureLoadBalancer(ctx, lb); err != nil || count(f.calls, "POST /networking/ips/share") != shares {
		t.Fatalf("moved to tor-b: %v (shares %d → %d)", err, shares, count(f.calls, "POST /networking/ips/share"))
	}
	lb.Backends = []khi.HostInfo{ord}
	if _, err := p.EnsureLoadBalancer(ctx, lb); err == nil || !strings.Contains(err.Error(), "region only") {
		t.Fatalf("a move out of the region: %v", err)
	}
	if err := p.ReleaseAddress(ctx, kai.AddressRef{Class: ClassSharedIP, ID: "ip-uid", Address: st.Address, Handle: st.Handle}); err != nil {
		t.Fatal(err)
	}
	if _, ok := f.ips[st.Address]; ok || len(f.shared[12]) != 0 {
		t.Fatalf("after release: %v %v", f.ips[st.Address], f.shared)
	}
}
