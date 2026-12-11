package linode

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sort"
	"strconv"
	"strings"
	"testing"

	"kevaso.com/core/sdk/driver"
	"kevaso.com/core/sdk/kai"
	"kevaso.com/core/sdk/kdi"
	"kevaso.com/core/sdk/khi"
	"kevaso.com/core/sdk/klbi"
	"kevaso.com/core/sdk/ksi"
)

var ctx = context.Background()

func TestDescribeHosts(t *testing.T) {
	f, p := newFakeAPI(t)
	f.addLinode(11, "ca-central", "172.105.1.1", "192.168.140.7")
	f.addLinode(12, "us-ord", "172.232.2.2")
	got, err := p.DescribeHosts(ctx, []khi.Host{{Name: "tor", ExternalIP: "172.105.1.1"}, {Name: "chi", InternalIP: "192.168.150.2", ExternalIP: "172.232.2.2"}, {Name: "home", ExternalIP: "203.0.113.4"}})
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 || got[0] != (khi.HostInfo{Name: "tor", ID: "11", Region: "ca-central", PrivateAddress: "192.168.140.7"}) ||
		got[1] != (khi.HostInfo{Name: "chi", ID: "12", Region: "us-ord"}) {
		t.Fatalf("%+v", got)
	}
}

func TestVolumeLifecycle(t *testing.T) {
	f, p := newFakeAPI(t)
	tor := khi.HostInfo{Name: "tor", ID: "11", Region: "ca-central"}
	v := ksi.Volume{Class: ClassBlock, ID: "u/data", Name: "kvo-payments-db-data-abcde", SizeBytes: 3 << 30, Region: "ca-central"}
	st, err := p.EnsureVolume(ctx, v)
	if err != nil || st.Handle == "" || st.SizeBytes != 10<<30 {
		t.Fatalf("ensure: %+v %v (sizes round up to Linode's 10 GiB minimum)", st, err)
	}
	if again, _ := p.EnsureVolume(ctx, v); again.Handle != st.Handle {
		t.Fatalf("ensure twice made another volume: %s vs %s", again.Handle, st.Handle)
	}
	if _, err := p.EnsureVolume(ctx, ksi.Volume{Class: ClassBlock, ID: "u/data", Name: v.Name, SizeBytes: 1, Region: "us-ord"}); err == nil {
		t.Fatal("the same volume in another region")
	}
	id, _, _ := parseHandle(st.Handle)
	label := f.volumes[id]["label"].(string)
	if label != "kvo-payments-db-data-ab-"+identity("u/data")[:8] || len(label) > maxLabel {
		t.Fatalf("label %s", label)
	}
	at, err := p.AttachVolume(ctx, ksi.Attachment{Class: ClassBlock, Handle: st.Handle, Host: tor})
	if err != nil || at.Device != "/dev/disk/by-id/scsi-0Linode_Volume_"+label {
		t.Fatalf("attach: %+v %v", at, err)
	}
	// Attached elsewhere: a conflict, never a silent move.
	chi := khi.HostInfo{Name: "chi", ID: "12", Region: "ca-central"}
	if _, err := p.AttachVolume(ctx, ksi.Attachment{Class: ClassBlock, Handle: st.Handle, Host: chi}); !errors.Is(err, driver.ErrConflict) {
		t.Fatalf("attach while attached elsewhere: %v", err)
	}
	if err := p.DeleteVolume(ctx, ksi.VolumeRef{Class: ClassBlock, Handle: st.Handle}); err == nil {
		t.Fatal("deleted an attached volume")
	}
	// E032: the first detach request goes nowhere. The call doesn't block: in progress, and the
	// request is made again once DetachRetry has passed.
	f.hangDetach = 1
	err = p.DetachVolume(ctx, ksi.Attachment{Class: ClassBlock, Handle: st.Handle, Host: tor})
	if !errors.Is(err, driver.ErrInProgress) {
		t.Fatalf("hung detach: %v", err)
	}
	if err := p.DetachVolume(ctx, ksi.Attachment{Class: ClassBlock, Handle: st.Handle, Host: tor}); err != nil {
		t.Fatalf("detach asked again: %v", err)
	}
	if n := count(f.calls, "POST /volumes/"+strconv.Itoa(id)+"/detach"); n != 2 {
		t.Fatalf("detach requests: %d, want 2 (%v)", n, f.calls)
	}
	if err := p.DetachVolume(ctx, ksi.Attachment{Class: ClassBlock, Handle: st.Handle, Host: tor}); err != nil {
		t.Fatalf("detach when detached: %v", err)
	}
	if err := p.DeleteVolume(ctx, ksi.VolumeRef{Class: ClassBlock, Handle: st.Handle}); err != nil {
		t.Fatal(err)
	}
	if err := p.DeleteVolume(ctx, ksi.VolumeRef{Class: ClassBlock, Handle: st.Handle}); !errors.Is(err, driver.ErrNotFound) {
		t.Fatalf("delete twice: %v", err)
	}
}

func count(l []string, s string) int {
	n := 0
	for _, x := range l {
		if x == s {
			n++
		}
	}
	return n
}

// Linode rejects a NodeBalancer backend label outside 3–32 characters. Host names in the e2e
// are shorter (w1): the real API answered 400 [nodes[0].label] Length must be 3-32 characters,
// so the NodeBalancer's address never appeared.
func TestNodeBalancerNodeLabelFits(t *testing.T) {
	f, p := newFakeAPI(t)
	long := strings.Repeat("h", 40)
	other := strings.Repeat("h", 39) + "z"
	lb := klbi.LoadBalancer{Class: ClassNodeBalancer, ID: "0f8c6a9e-1111-2222-3333-444455556666", Namespace: "shop", Name: "web",
		Ports: []klbi.Port{{Name: "http", Protocol: "TCP", Port: 80, NodePort: 30000}},
		Backends: []khi.HostInfo{
			{Name: "w1", ID: "11", Region: "ca-central", PrivateAddress: "192.168.140.7"},
			{Name: long, ID: "12", Region: "ca-central", PrivateAddress: "192.168.140.8"},
			{Name: other, ID: "13", Region: "ca-central", PrivateAddress: "192.168.140.9"},
		}}
	if _, err := p.EnsureLoadBalancer(ctx, lb); err != nil {
		t.Fatalf("ensure: %v", err)
	}
	var labels []string
	for _, cs := range f.configs {
		for _, c := range cs {
			for _, n := range c["nodes"].([]any) {
				labels = append(labels, n.(map[string]any)["label"].(string))
			}
		}
	}
	if len(labels) != 3 {
		t.Fatalf("labels: %v", labels)
	}
	seen := map[string]bool{}
	for _, l := range labels {
		if len(l) < 3 || len(l) > 32 {
			t.Errorf("label %q is %d characters, Linode wants 3–32", l, len(l))
		}
		if seen[l] {
			t.Errorf("two backends share label %q", l)
		}
		seen[l] = true
	}
	if labels[0] == "w1" {
		t.Errorf("host w1 was sent as the node label: Linode rejects it")
	}
}

func TestNodeBalancer(t *testing.T) {
	f, p := newFakeAPI(t)
	tor := khi.HostInfo{Name: "tor", ID: "11", Region: "ca-central", PrivateAddress: "192.168.140.7"}
	lb := klbi.LoadBalancer{Class: ClassNodeBalancer, ID: "0f8c6a9e-1111-2222-3333-444455556666", Namespace: "shop", Name: "web",
		Ports:    []klbi.Port{{Name: "http", Protocol: "TCP", Port: 80, NodePort: 30000}, {Name: "https", Protocol: "TCP", Port: 443, NodePort: 30001}},
		Backends: []khi.HostInfo{tor}}
	st, err := p.EnsureLoadBalancer(ctx, lb)
	if err != nil || st.Address == "" || st.SourceRanges[0] != NodeBalancerSources {
		t.Fatalf("ensure: %+v %v", st, err)
	}
	if len(f.nbs) != 1 {
		t.Fatalf("NodeBalancers: %v", f.nbs)
	}
	var nb int
	for id, x := range f.nbs {
		nb = id
		if x["label"] != NodeBalancerLabel(lb.ID) || len(x["label"].(string)) > 32 || x["region"] != "ca-central" {
			t.Fatalf("NodeBalancer %v", x)
		}
	}
	nodes := func() string {
		var out []string
		for _, c := range f.configs[nb] {
			for _, n := range c["nodes"].([]any) {
				out = append(out, fmt.Sprint(c["port"])+"→"+n.(map[string]any)["address"].(string))
			}
		}
		return strings.Join(out, " ")
	}
	if got := nodes(); got != "80→192.168.140.7:30000 443→192.168.140.7:30001" {
		t.Fatalf("backends: %s", got)
	}
	// The silo moved to another host and dropped a port: same NodeBalancer, same address.
	lb.Backends = []khi.HostInfo{{Name: "tor2", ID: "13", Region: "ca-central", PrivateAddress: "192.168.150.9"}}
	lb.Ports = lb.Ports[:1]
	st2, err := p.EnsureLoadBalancer(ctx, lb)
	if err != nil || st2.Address != st.Address || len(f.nbs) != 1 {
		t.Fatalf("after the move: %+v %v", st2, err)
	}
	if got := nodes(); got != "80→192.168.150.9:30000" {
		t.Fatalf("backends after the move: %s", got)
	}
	// A host without a private address can't be a backend; UDP isn't forwarded.
	bad := lb
	bad.Backends = []khi.HostInfo{{Name: "pub", ID: "14", Region: "ca-central"}}
	if _, err := p.EnsureLoadBalancer(ctx, bad); err == nil || !strings.Contains(err.Error(), "private IPv4") {
		t.Fatalf("no private address: %v", err)
	}
	udp := lb
	udp.Ports = []klbi.Port{{Name: "dns", Protocol: "UDP", Port: 53, NodePort: 30002}}
	if _, err := p.EnsureLoadBalancer(ctx, udp); err == nil {
		t.Fatal("UDP through a NodeBalancer")
	}
	if err := p.DeleteLoadBalancer(ctx, klbi.LoadBalancerRef{Class: ClassNodeBalancer, ID: lb.ID}); err != nil || len(f.nbs) != 0 {
		t.Fatalf("delete: %v %v", err, f.nbs)
	}
	if err := p.DeleteLoadBalancer(ctx, klbi.LoadBalancerRef{Class: ClassNodeBalancer, ID: lb.ID}); !errors.Is(err, driver.ErrNotFound) {
		t.Fatalf("delete twice: %v", err)
	}
}

func TestSharedIP(t *testing.T) {
	f, p := newFakeAPI(t)
	f.addLinode(10, "ca-central", "172.105.3.63") // the address's owner (a spare Linode, or an extra IP)
	f.addLinode(11, "ca-central", "172.105.1.1")
	f.addLinode(12, "ca-central", "172.105.2.2")
	f.shared[12] = []string{"172.105.9.9"}   // already shares something else: kept
	f.ips["172.105.3.63"]["reserved"] = true // reserved by Kevaso, assigned to 10 (K-044)
	hosts := []khi.HostInfo{{Name: "a", ID: "11", Region: "ca-central"}, {Name: "b", ID: "12", Region: "ca-central"}}
	lb := klbi.LoadBalancer{Class: ClassSharedIP, ID: "u", Address: "172.105.3.63", Backends: hosts[:1], Hosts: hosts,
		Ports: []klbi.Port{{Name: "p2p", Protocol: "UDP", Port: 30303}}}
	st, err := p.EnsureLoadBalancer(ctx, lb)
	if err != nil || st.Address != "172.105.3.63" {
		t.Fatalf("ensure: %+v %v", st, err)
	}
	if fmt.Sprint(f.shared[11]) != "[172.105.3.63]" || fmt.Sprint(f.shared[12]) != "[172.105.9.9 172.105.3.63]" {
		t.Fatalf("shared: %v", f.shared)
	}
	if _, err := p.EnsureLoadBalancer(ctx, lb); err != nil || count(f.calls, "POST /networking/ips/share") != 2 {
		t.Fatalf("ensure again changed the shares: %v %v", err, f.calls)
	}
	lb.Backends = []khi.HostInfo{{Name: "c", ID: "20", Region: "us-ord"}}
	if _, err := p.EnsureLoadBalancer(ctx, lb); err == nil || !strings.Contains(err.Error(), "is in ca-central") {
		t.Fatalf("a host in another region: %v", err)
	}
	lb.Address = ""
	if _, err := p.EnsureLoadBalancer(ctx, lb); err == nil {
		t.Fatal("no address")
	}
	if err := p.DeleteLoadBalancer(ctx, klbi.LoadBalancerRef{Class: ClassSharedIP, ID: "u", Address: "172.105.3.63"}); err != nil {
		t.Fatal(err)
	}
	if len(f.shared[11]) != 0 || fmt.Sprint(f.shared[12]) != "[172.105.9.9]" {
		t.Fatalf("after delete: %v", f.shared)
	}
}

func TestDNS(t *testing.T) {
	f, p := newFakeAPI(t)
	f.domains[1] = map[string]any{"id": 1, "domain": "example.com", "type": "master"}
	f.domains[2] = map[string]any{"id": 2, "domain": "shop.example.com", "type": "master"}
	f.next = 10
	f.records[1] = []map[string]any{{"id": 5, "type": "A", "name": "www", "target": "198.51.100.1", "ttl_sec": 300}}
	r := kdi.Record{Provider: DNSName, Name: "api.shop.example.com", Type: "A", Values: []string{"172.233.0.9"}, TTL: 120, Owner: "kevaso:c/ingress/shop/api"}
	if err := p.EnsureRecord(ctx, r); err != nil {
		t.Fatal(err)
	}
	recs := func(d int) string {
		var out []string
		for _, x := range f.records[d] {
			out = append(out, fmt.Sprintf("%v %v %v", x["type"], x["name"], x["target"]))
		}
		return strings.Join(out, "; ")
	}
	// In the most specific zone, with its owner record.
	if got := recs(2); got != "TXT _kevaso-owner.api kevaso:c/ingress/shop/api; A api 172.233.0.9" {
		t.Fatalf("shop.example.com: %s", got)
	}
	// Changing the value replaces it; a second Ensure changes nothing.
	r.Values = []string{"172.233.0.10"}
	if err := p.EnsureRecord(ctx, r); err != nil {
		t.Fatal(err)
	}
	n := len(f.calls)
	if err := p.EnsureRecord(ctx, r); err != nil || hasWrite(f.calls[n:]) {
		t.Fatalf("idempotent: %v %v", err, f.calls[n:])
	}
	if got := recs(2); got != "TXT _kevaso-owner.api kevaso:c/ingress/shop/api; A api 172.233.0.10" {
		t.Fatalf("after change: %s", got)
	}
	// Someone else's: never touched.
	other := r
	other.Owner = "kevaso:other/ingress/x/y"
	if err := p.EnsureRecord(ctx, other); !errors.Is(err, driver.ErrConflict) {
		t.Fatalf("another owner: %v", err)
	}
	www := kdi.Record{Provider: DNSName, Name: "www.example.com", Type: "A", Values: []string{"172.233.0.9"}, Owner: r.Owner}
	if err := p.EnsureRecord(ctx, www); !errors.Is(err, driver.ErrConflict) || recs(1) != "A www 198.51.100.1" {
		t.Fatalf("a record not made by Kevaso: %v; %s", err, recs(1))
	}
	if err := p.EnsureRecord(ctx, kdi.Record{Name: "x.example.org", Type: "A", Values: []string{"1.2.3.4"}, Owner: "o"}); err == nil {
		t.Fatal("a name in no zone")
	}
	// DNS-01: a TXT, then cleaned up with its owner record.
	txt := kdi.Record{Provider: DNSName, Name: "_acme-challenge.shop.example.com", Type: "TXT", Values: []string{"tok"}, TTL: 60, Owner: "kevaso:c/acme"}
	if err := p.EnsureRecord(ctx, txt); err != nil {
		t.Fatal(err)
	}
	if err := p.DeleteRecord(ctx, txt); err != nil {
		t.Fatal(err)
	}
	// A CNAME beside the A at another name: its own record set; the owner record stays while
	// either is left.
	cname := kdi.Record{Provider: DNSName, Name: "www.shop.example.com", Type: "CNAME", Values: []string{"api.shop.example.com"}, TTL: 120, Owner: r.Owner}
	if err := p.EnsureRecord(ctx, cname); err != nil {
		t.Fatal(err)
	}
	if got := recs(2); !strings.Contains(got, "TXT _kevaso-owner.www kevaso:c/ingress/shop/api; CNAME www api.shop.example.com") {
		t.Fatalf("CNAME: %s", got)
	}
	// A TXT and a CNAME of one owner at one name: deleting the TXT keeps the owner record, as a
	// CNAME is still there.
	note := kdi.Record{Provider: DNSName, Name: "www.shop.example.com", Type: "TXT", Values: []string{"hello"}, Owner: r.Owner}
	if err := p.EnsureRecord(ctx, note); err != nil {
		t.Fatal(err)
	}
	if err := p.DeleteRecord(ctx, note); err != nil {
		t.Fatal(err)
	}
	if got := recs(2); !strings.Contains(got, "TXT _kevaso-owner.www") || !strings.Contains(got, "CNAME www api.shop.example.com") {
		t.Fatalf("after deleting the TXT beside the CNAME: %s", got)
	}
	if err := p.DeleteRecord(ctx, cname); err != nil {
		t.Fatal(err)
	}
	if err := p.DeleteRecord(ctx, r); err != nil {
		t.Fatal(err)
	}
	if got := recs(2); got != "" {
		t.Fatalf("left behind: %s", got)
	}
	if err := p.DeleteRecord(ctx, r); !errors.Is(err, driver.ErrNotFound) {
		t.Fatalf("delete twice: %v", err)
	}
}

func hasWrite(calls []string) bool {
	for _, c := range calls {
		if !strings.HasPrefix(c, "GET ") {
			return true
		}
	}
	return false
}

// A standalone Service's load balancer: one backend per host with endpoints, each on the
// service's node port.
func TestNodeBalancerForAService(t *testing.T) {
	f, p := newFakeAPI(t)
	lb := klbi.LoadBalancer{Class: ClassNodeBalancer, ID: "5e1f0000-aaaa-bbbb-cccc-ddddeeeeffff", Namespace: "web3", Name: "rpc",
		Ports: []klbi.Port{{Name: "rpc", Protocol: "TCP", Port: 8545, NodePort: 32000}},
		Backends: []khi.HostInfo{
			{Name: "tor1", ID: "11", Region: "ca-central", PrivateAddress: "192.168.140.7"},
			{Name: "tor2", ID: "12", Region: "ca-central", PrivateAddress: "192.168.140.8"}}}
	if _, err := p.EnsureLoadBalancer(ctx, lb); err != nil {
		t.Fatal(err)
	}
	var got []string
	for _, cs := range f.configs {
		for _, c := range cs {
			for _, n := range c["nodes"].([]any) {
				got = append(got, fmt.Sprint(c["port"])+"→"+n.(map[string]any)["address"].(string))
			}
		}
	}
	sort.Strings(got)
	if strings.Join(got, " ") != "8545→192.168.140.7:32000 8545→192.168.140.8:32000" {
		t.Fatalf("backends: %v", got)
	}
}

// linode-block is regional: a silo on it can move to another Linode in the region.
func TestBlockIsRegional(t *testing.T) {
	classes, err := (&Provider{}).StorageClasses(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(classes) != 1 || classes[0].Name != ClassBlock || classes[0].Topology != ksi.TopologyRegion {
		t.Fatalf("storage classes %+v", classes)
	}
}

// A label prefix replaces "kvo-" on what the provider creates; a NodeBalancer's label keeps the
// unique end when it has to cut, a volume's ends with its identity hash.
func TestLabelPrefix(t *testing.T) {
	f, p := newFakeAPI(t)
	p.LabelPrefix = "kvt-wk-a1b2c3-"
	for name, want := range map[string]string{
		"kvo-e2e-db-data-abcde":        "kvt-wk-a1b2c3-e2e-db-data-abcde",
		"kvo-payments-db-data-abcde":   "kvt-wk-a1b2c3-ents-db-data-abcde",
		"kvo-payments-ledger-db-12345": "kvt-wk-a1b2c3-ts-ledger-db-12345",
	} {
		if got := p.label(name); got != want || len(got) > maxLabel {
			t.Errorf("label(%s) = %s (%d), want %s", name, got, len(got), want)
		}
	}
	st, err := p.EnsureVolume(ctx, ksi.Volume{Class: ClassBlock, ID: "u/data", Name: "kvo-e2e-db-data-abcde", SizeBytes: 1, Region: "ca-central"})
	if err != nil {
		t.Fatal(err)
	}
	id, _, _ := parseHandle(st.Handle)
	if l := f.volumes[id]["label"]; l != "kvt-wk-a1b2c3-e2e-db-da-"+identity("u/data")[:8] {
		t.Fatalf("volume label %v", l)
	}
	if again, _ := p.EnsureVolume(ctx, ksi.Volume{Class: ClassBlock, ID: "u/data", Name: "kvo-e2e-db-data-abcde", SizeBytes: 1, Region: "ca-central"}); again.Handle != st.Handle {
		t.Fatalf("not found again by its prefixed label: %s vs %s", again.Handle, st.Handle)
	}
	p.LabelPrefix = ""
	if got := p.label("kvo-e2e-db-data-abcde"); got != "kvo-e2e-db-data-abcde" {
		t.Fatalf("no prefix: %s", got)
	}
}

// Provider IPs (IP type: Provider): a reserved IPv4 in a region, shared with the region's hosts
// while a silo holds it (assigned to its first host) so whichever host has the silo announces it,
// unshared when let go, and released (the reservation deleted) when the IP is deleted. Only
// regions with BGP failover; no address asked for; the NodeBalancer class holds no address.
func TestAddresses(t *testing.T) {
	f, p := newFakeAPI(t)
	f.addLinode(11, "ca-central", "172.105.1.1")
	f.addLinode(12, "ca-central", "172.105.2.2")
	hosts := []khi.HostInfo{{Name: "a", ID: "11", Region: "ca-central"}, {Name: "b", ID: "12", Region: "ca-central"}}
	st, err := p.ReserveAddress(ctx, kai.AddressReservation{Class: ClassSharedIP, ID: "ip-uid", Namespace: "web3", Name: "eth", Region: "ca-central"})
	if err != nil || st.Address == "" || st.Region != "ca-central" || !strings.HasPrefix(st.Handle, "reserved:") {
		t.Fatalf("reserve: %+v %v", st, err)
	}
	if _, err := p.ReserveAddress(ctx, kai.AddressReservation{Class: ClassSharedIP, ID: "x"}); err == nil {
		t.Fatal("reserving needs a region")
	}
	if _, err := p.ReserveAddress(ctx, kai.AddressReservation{Class: ClassNodeBalancer, ID: "x", Region: "ca-central"}); !errors.Is(err, driver.ErrUnsupported) {
		t.Fatalf("a NodeBalancer address apart from its balancer: %v", err)
	}
	// A silo on b holds it: assigned to b (nobody had it), shared with a.
	lb := klbi.LoadBalancer{Class: ClassSharedIP, ID: "ip-uid", Address: st.Address, Backends: hosts[1:], Hosts: hosts,
		Ports: []klbi.Port{{Name: "p2p", Protocol: "UDP", Port: 30303}}}
	if got, err := p.EnsureLoadBalancer(ctx, lb); err != nil || got.Address != st.Address {
		t.Fatalf("share: %+v %v", got, err)
	}
	if f.ips[st.Address]["linode_id"] != 12 || fmt.Sprint(f.shared[11]) != "["+st.Address+"]" || len(f.shared[12]) != 0 {
		t.Fatalf("assigned to %v, shared %v", f.ips[st.Address]["linode_id"], f.shared)
	}
	// The silo moves to a: still b's, shared with a already (nothing to change).
	lb.Backends = hosts[:1]
	if _, err := p.EnsureLoadBalancer(ctx, lb); err != nil || f.ips[st.Address]["linode_id"] != 12 {
		t.Fatalf("after the move: %v %v", err, f.ips[st.Address])
	}
	// Let go, then released: unshared and the reservation deleted; twice is NotFound.
	if err := p.DeleteLoadBalancer(ctx, klbi.LoadBalancerRef{Class: ClassSharedIP, ID: "ip-uid", Address: st.Address}); err != nil || len(f.shared[11]) != 0 {
		t.Fatalf("let go: %v %v", err, f.shared)
	}
	if _, ok := f.ips[st.Address]; !ok {
		t.Fatal("letting go released the address")
	}
	ref := kai.AddressRef{Class: ClassSharedIP, ID: "ip-uid", Address: st.Address, Handle: st.Handle}
	if err := p.ReleaseAddress(ctx, ref); err != nil {
		t.Fatalf("release: %v", err)
	}
	if _, ok := f.ips[st.Address]; ok {
		t.Fatal("still reserved after release")
	}
	if err := p.ReleaseAddress(ctx, ref); !errors.Is(err, driver.ErrNotFound) {
		t.Fatalf("release twice: %v", err)
	}
	// Asking for an address, a region without BGP failover, an annotation on the IP: refused.
	if _, err := p.ReserveAddress(ctx, kai.AddressReservation{Class: ClassSharedIP, ID: "own", Region: "ca-central", Address: "172.105.3.63"}); err == nil {
		t.Fatal("a Provider IP with an address asked for")
	}
	if _, err := p.ReserveAddress(ctx, kai.AddressReservation{Class: ClassSharedIP, ID: "y", Region: "mars-1"}); err == nil || !strings.Contains(err.Error(), "BGP") {
		t.Fatalf("a region without BGP: %v", err)
	}
	if _, err := p.ReserveAddress(ctx, kai.AddressReservation{Class: ClassSharedIP, ID: "y", Region: "ca-central",
		Annotations: map[string]string{"linode.kevaso.com/nodebalancer": "edge"}}); err == nil || !strings.Contains(err.Error(), "goes on service") {
		t.Fatalf("a service annotation on an IP: %v", err)
	}
	if err := p.ReleaseAddress(ctx, kai.AddressRef{Class: ClassNodeBalancer, ID: "x"}); !errors.Is(err, driver.ErrNotFound) {
		t.Fatalf("releasing a NodeBalancer nobody has: %v", err)
	}
}

func TestInfoSaysWhatEachClassCan(t *testing.T) {
	_, p := newFakeAPI(t)
	info, _ := p.LoadBalancerInfo(ctx)
	n := info.Networking
	if err := n.Check(); err != nil || n == nil {
		t.Fatalf("networking: %+v %v", n, err)
	}
	if !n.ProviderIPs || !n.LoadBalancers || n.FrontWithIP || !n.KeepsClientIP || n.Reach != klbi.FollowsRegion || !n.OwnHostsOnly ||
		!slices.Contains(n.Regions, "ca-central") || !slices.Contains(n.Regions, "us-ord") {
		t.Errorf("networking: %+v", n)
	}
	for _, a := range n.Annotations {
		if strings.Contains(a.Key, "kevaso.com") || !a.Goes(klbi.OnService) || a.Goes(klbi.OnIP) {
			t.Errorf("annotation %+v: declared without the domain, on services", a)
		}
	}
	for _, c := range info.Classes {
		switch c.Name {
		case ClassSharedIP:
			if !c.Reserve || !c.SendsFrom || c.Follows != klbi.FollowsRegion {
				t.Errorf("%s: %+v", c.Name, c)
			}
		case ClassNodeBalancer:
			if c.Reserve || c.SendsFrom {
				t.Errorf("%s: its address is the balancer's, on no host: %+v", c.Name, c)
			}
		}
	}
}
