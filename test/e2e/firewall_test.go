//go:build e2e

package e2e

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"os"
	"strings"
	"testing"
	"time"
)

// TestHostFirewall is core's built-in host firewall (builtin/hostfirewall, ADR 0015) on real,
// public Linodes: on by default, with nothing asked for it, input policy drop.
//
//   - SSH is never locked out: a fresh connection from this machine (the internet) and from a
//     Linode outside the cluster opens on every host, at every step;
//
//   - a listener of a host's own isn't reachable from the internet (nor over Linode's shared
//     private network, from a Linode that isn't in the cluster);
//
//   - a HostPort Service answers only its sources: the outside Linode, listed, gets in; this
//     machine and the cluster's other hosts, not listed, don't; nor is the port open on the host
//     the silo isn't on;
//
//   - a LoadBalancer Service's NodeBalancer still reaches its backend through the input drop,
//     while the node port stays closed to the internet;
//
//   - the mesh works between the Linodes: the hosts ping each other's mesh addresses, and a silo
//     on one worker reaches another's Internal service (its allowFrom lists it) on the other;
//
//   - a restart of kevasod keeps it all (the kept rules are loaded again).
//
//     cp      system node (Linode)
//     w1, w2  docker workers (Linodes)
//     client  a Linode outside the cluster: "the internet", with an address a HostPort lists
//
//     KEVASO_LINODE_TOKEN_FILE=~/linode-token.txt go test -tags e2e -v -run TestHostFirewall -timeout 90m ./test/e2e/
func TestHostFirewall(t *testing.T) {
	tokenFile := os.Getenv("KEVASO_LINODE_TOKEN_FILE")
	if tokenFile == "" {
		t.Skip("KEVASO_LINODE_TOKEN_FILE not set: this test creates real Linodes")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 85*time.Minute)
	defer cancel()
	b := newBed(t, tokenFile, "kvt-fw-")
	t.Logf("run tag %s, region %s", b.Tag, b.Region)
	b.CleanupAtEnd(t)
	start := time.Now()
	clientCh := make(chan machine, 1)
	go func() { clientCh <- b.CreateSteady(ctx, "client") }()
	c := newCluster(t, ctx, b)
	client := <-clientCh
	if t.Failed() {
		t.FailNow()
	}
	t.Logf("cluster up in %s; client (outside the cluster) at %s, private %s", time.Since(start).Round(time.Second), client.Public, client.Private)
	hosts := map[string]machine{"cp": c.cp, "w1": c.w1, "w2": c.w2}
	names := []string{"cp", "w1", "w2"}

	// fromHere: a fresh TCP connection from this machine.
	fromHere := func(addr string, port int) bool {
		conn, err := net.DialTimeout("tcp", net.JoinHostPort(addr, fmt.Sprint(port)), 5*time.Second)
		if err != nil {
			return false
		}
		_ = conn.Close()
		return true
	}
	// from: a fresh TCP connection from Linode m.
	from := func(m machine, addr string, port int) bool {
		out, _ := b.SSH(ctx, m, fmt.Sprintf(`timeout 5 bash -c 'exec 3<>/dev/tcp/%s/%d' 2>/dev/null && echo open || echo closed`, addr, port))
		return strings.TrimSpace(out) == "open"
	}
	sshOpen := func(step string) {
		t.Helper()
		for _, n := range names {
			if !fromHere(hosts[n].Public, 22) {
				t.Fatalf("%s: SSH to %s (%s) from here is closed: locked out", step, n, hosts[n].Public)
			}
			if !from(client, hosts[n].Public, 22) {
				t.Fatalf("%s: SSH to %s (%s) from the outside Linode is closed: locked out", step, n, hosts[n].Public)
			}
		}
		t.Logf("%s: SSH open on cp, w1 and w2, from here and from the outside Linode", step)
	}
	condition := func(host string) (status, reason, msg string) {
		out, err := c.sh("", c.kvo, "get", "host", host, "-o", "json")
		var h hostView
		if err != nil || json.Unmarshal([]byte(out), &h) != nil {
			return "", "", firstLine(out)
		}
		for _, x := range h.Status.Conditions {
			if x.Type == "HostFirewall" {
				return x.Status, x.Reason, x.Message
			}
		}
		return "", "", "no HostFirewall condition"
	}
	table := func(n string) string {
		out, _ := b.SSH(ctx, hosts[n], "nft list table inet kevaso-hostfirewall 2>&1")
		return out
	}

	// 1. On, on every host, with nothing asked for it.
	for _, n := range names {
		c.eventually(t, n+": HostFirewall Applied", 4*time.Minute, func() (bool, string) {
			st, r, m := condition(n)
			return st == "True" && r == "Applied", r + ": " + m
		})
		if r := table(n); !strings.Contains(r, "policy drop") {
			t.Fatalf("%s: no input drop in table inet kevaso-hostfirewall:\n%s", n, r)
		}
	}
	_, _, msg := condition("cp")
	t.Logf("HostFirewall Applied on cp, w1 and w2 (cp: %s)", msg)
	if strings.Contains(table("w1"), "6443") {
		t.Errorf("w1, a worker, opens 6443:\n%s", table("w1"))
	}
	if !fromHere(c.cp.Public, 6443) {
		t.Error("the API (6443) on cp is closed from here")
	}
	sshOpen("installed")

	// 2. A listener of the host's own: answered on the host, refused from the internet and from
	// the shared private network.
	if out, err := b.SSH(ctx, c.w1, "systemd-run --unit=kvt-fw-listen python3 -m http.server 8099"); err != nil {
		t.Fatalf("listener on w1: %v %s", err, out)
	}
	ownListener := func(step string) {
		t.Helper()
		c.eventually(t, step+": w1's own listener answers on w1", time.Minute, func() (bool, string) {
			return from(c.w1, "127.0.0.1", 8099), "closed"
		})
		if fromHere(c.w1.Public, 8099) {
			t.Errorf("%s: a listener of w1's own (8099) answered here, from the internet", step)
		}
		if from(client, c.w1.Public, 8099) {
			t.Errorf("%s: a listener of w1's own (8099) answered the outside Linode on its public address", step)
		}
		if client.Private != "" && c.w1.Private != "" && from(client, c.w1.Private, 8099) {
			t.Errorf("%s: a listener of w1's own (8099) answered the outside Linode over the shared private network", step)
		}
		t.Logf("%s: a listener of w1's own is refused from the internet and the shared private network", step)
	}
	ownListener("installed")

	// 3. A HostPort to the outside Linode only, on w1 (its external address); and an Internal
	// service for the mesh check.
	c.fresh(t, "silo", "fwweb", "fwlb", "fwprobe")
	c.apply(t, `apiVersion: kevaso/v1
kind: Silo
metadata: { name: fwweb }
spec:
  runtime: docker
  container: { image: docker.io/library/python:3.12-alpine, command: [python3, -m, http.server, "8080"] }
  resources: { requests: { cpu: 1, memory: 128Mi } }
  placement: { hostSelector: { kevaso.com/hostname: w1 } }
  ports: [{ name: http, port: 8080 }]
  services:
    - name: fwweb-out
      type: HostPort
      ports: [{ port: http, sources: ["`+client.Public+`/32"] }]
    - name: fwweb
      ports: [{ port: http, allowFrom: [fwprobe] }]   # Internal: only the silos it lists
`)
	web := c.running(t, "fwweb", 10*time.Minute)
	if web.Status.Host != "w1" {
		t.Fatalf("fwweb on %s, not w1", web.Status.Host)
	}
	c.eventually(t, "the HostPort answers the outside Linode (listed)", 3*time.Minute, func() (bool, string) {
		return from(client, c.w1.Public, 8080), "closed"
	})
	if fromHere(c.w1.Public, 8080) {
		t.Error("the HostPort on w1 answered here, which its sources don't list")
	}
	if from(c.cp, c.w1.Public, 8080) {
		t.Error("the HostPort on w1 answered cp (a cluster host, not listed) on w1's public address")
	}
	if from(client, c.w2.Public, 8080) {
		t.Error("port 8080 open on w2, where fwweb isn't")
	}
	t.Logf("the HostPort on w1:8080 answers %s (its source) only: not here, not cp, and w2:8080 is closed", client.Public)
	sshOpen("HostPort")

	// 4. A LoadBalancer service: its NodeBalancer reaches the backend through the input drop; the
	// node port isn't open to the internet.
	c.apply(t, `apiVersion: kevaso/v1
kind: Silo
metadata: { name: fwlb }
spec:
  runtime: docker
  container: { image: docker.io/library/nginx:1.27-alpine }
  resources: { requests: { cpu: 1, memory: 64Mi } }
  ports: [{ name: http, port: 80 }]
  services:
    - name: fwlb
      type: LoadBalancer
      loadBalancer: { provider: linode }
      ports: [{ port: http }]
`)
	var lb siloStatus
	c.eventually(t, "fwlb running with its NodeBalancer", 10*time.Minute, func() (bool, string) {
		out, err := c.kvoe("get", "silo", "fwlb", "-o", "json")
		lb = siloStatus{}
		if err == nil {
			_ = json.Unmarshal([]byte(out), &lb)
		}
		return lb.Status.Phase == "Running" && lb.Status.Service.LoadBalancerIP != "", fmt.Sprintf("%+v", lb.Status)
	})
	c.eventually(t, "the page through the NodeBalancer", 6*time.Minute, func() (bool, string) {
		body, err := get("http://" + lb.Status.Service.LoadBalancerIP + "/")
		return strings.Contains(body, "nginx"), fmt.Sprint(firstLine(body), err)
	})
	t.Logf("http://%s/ answers from fwlb on %s through the NodeBalancer, with input dropped", lb.Status.Service.LoadBalancerIP, lb.Status.Host)
	if np := lb.Status.Service.NodePorts; len(np) == 1 {
		if fromHere(hosts[lb.Status.Host].Public, np[0].NodePort) {
			t.Errorf("node port %d on %s answered from the internet", np[0].NodePort, lb.Status.Host)
		} else {
			t.Logf("node port %d on %s: closed to the internet", np[0].NodePort, lb.Status.Host)
		}
	}

	// 5. The mesh between the Linodes: host to host, and silo to silo across workers.
	mesh := map[string]string{}
	for _, n := range names {
		c.eventually(t, n+" has a mesh address", 2*time.Minute, func() (bool, string) {
			out, err := c.sh("", c.kvo, "get", "host", n, "-o", "json")
			var h struct {
				Status struct {
					Network struct {
						MeshIP string `json:"meshIP"`
					} `json:"network"`
				} `json:"status"`
			}
			if err == nil {
				_ = json.Unmarshal([]byte(out), &h)
			}
			mesh[n] = h.Status.Network.MeshIP
			return mesh[n] != "", firstLine(out)
		})
	}
	for _, p := range [][2]string{{"cp", "w1"}, {"cp", "w2"}, {"w1", "w2"}, {"w2", "cp"}} {
		c.eventually(t, p[0]+" pings "+p[1]+" over the mesh", 2*time.Minute, func() (bool, string) {
			out, err := b.SSH(ctx, hosts[p[0]], "ping -c1 -W2 "+mesh[p[1]])
			return err == nil, firstLine(out)
		})
	}
	t.Logf("the hosts ping each other over the mesh (cp %s, w1 %s, w2 %s)", mesh["cp"], mesh["w1"], mesh["w2"])
	c.apply(t, `apiVersion: kevaso/v1
kind: Silo
metadata: { name: fwprobe }
spec:
  runtime: docker
  container: { image: docker.io/library/busybox:1.36, command: [sleep, "86400"] }
  resources: { requests: { memory: 32Mi } }
  placement: { hostSelector: { kevaso.com/hostname: w2 } }
`)
	c.running(t, "fwprobe", 8*time.Minute)
	c.eventually(t, "fwprobe on w2 reaches fwweb on w1 over the mesh", 3*time.Minute, func() (bool, string) {
		out, err := c.kvoe("exec", "silo", "fwprobe", "--", "wget", "-qO-", "-T", "5", "http://fwweb.e2e.kevaso:8080/")
		return err == nil && strings.Contains(out, "Directory listing"), fmt.Sprint(firstLine(out), err)
	})
	t.Log("fwprobe on w2 reaches fwweb's Internal service on w1 (fwweb.e2e.kevaso:8080) over the mesh")

	// 6. A restart of kevasod on w1: the kept rules come back, the openings with them.
	if out, err := b.SSH(ctx, c.w1, "systemctl restart kevasod"); err != nil {
		t.Fatalf("restart kevasod on w1: %v %s", err, out)
	}
	c.eventually(t, "w1: HostFirewall Applied after a restart", 4*time.Minute, func() (bool, string) {
		st, r, m := condition("w1")
		return st == "True" && r == "Applied" && strings.Contains(table("w1"), "policy drop"), r + ": " + m
	})
	sshOpen("after a restart of w1's kevasod")
	ownListener("after a restart")
	c.eventually(t, "the HostPort answers the outside Linode after the restart", 3*time.Minute, func() (bool, string) {
		return from(client, c.w1.Public, 8080), "closed"
	})
	if fromHere(c.w1.Public, 8080) {
		t.Error("after the restart, the HostPort on w1 answered here, which its sources don't list")
	}
	t.Log("after the restart: the HostPort still answers its source only")
	_, _ = b.SSH(ctx, c.w1, "systemctl stop kvt-fw-listen")
	for _, s := range []string{"fwprobe", "fwlb", "fwweb"} {
		_, _ = c.kvoe("delete", "silo", s)
	}
	c.eventually(t, "fwlb's NodeBalancer gone", 6*time.Minute, func() (bool, string) {
		nbs, err := b.API.ListNodeBalancers(ctx, nil)
		if err != nil {
			return false, err.Error()
		}
		for _, n := range nbs {
			if n.IPv4 != nil && *n.IPv4 == lb.Status.Service.LoadBalancerIP {
				return false, *n.Label
			}
		}
		return true, ""
	})
	t.Logf("Linodes up for %s", time.Since(start).Round(time.Minute))
}
