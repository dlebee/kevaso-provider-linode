//go:build e2e

package e2e

import (
	"bufio"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"go.yaml.in/yaml/v3"
	v1 "kevaso.com/core/api/v1"
	"kevaso.com/core/testbed/registry"
)

// ── 4. Operators ───────────────────────────────────────────────────────────────────────────────

const operatorPkg = "kevaso.com/core/examples/operator-session/cmd/kevaso-operator-session"

// operator installs core's example operator as a cluster admin does, with kvo only: its kinds,
// and its controller as a SiloSet of two docker silos under its own service account. The
// controller's image is built here and pushed to a registry in this process (testbed/registry);
// each worker reaches it on its own 127.0.0.1:5000 through a reverse SSH tunnel, and the SiloSet
// pulls it with a pull secret.
func (c *fleet) operator(t *testing.T) {
	const ns, pullSecret = "sessions-system", "test-registry"
	// Core's example, wherever the workspace has core. Its root holds no Go files, so its command
	// is listed and the example's folder is two up.
	dir, err := exec.CommandContext(c.ctx, "go", "list", "-f", "{{.Dir}}", operatorPkg).Output()
	if err != nil {
		t.Fatalf("go list the operator-session example: %v", err)
	}
	ex := filepath.Dir(filepath.Dir(strings.TrimSpace(string(dir))))
	read := func(name string) string {
		t.Helper()
		b, err := os.ReadFile(filepath.Join(ex, name))
		if err != nil {
			t.Fatal(err)
		}
		return string(b)
	}
	// On a reused cluster an earlier run may have left its session behind.
	if _, err := c.kvoe("get", "sessions"); err == nil {
		c.fresh(t, "session", "dev")
		c.fresh(t, "sessiontemplate", "py")
	}

	// The image, in a registry only this test can push to, reached by w1 and w2 on loopback.
	reg := registry.Start(t)
	prog, err := os.ReadFile(build(t, c.ctx, t.TempDir(), "kevaso-operator-session", operatorPkg, true))
	if err != nil {
		t.Fatal(err)
	}
	img, err := registry.Image("kevaso-operator-session", prog, "amd64")
	if err != nil {
		t.Fatal(err)
	}
	digest, err := reg.Push("kevaso-operator-session", "e2e", img)
	if err != nil {
		t.Fatal(err)
	}
	ref := registry.Remote + "/kevaso-operator-session@" + digest
	for _, m := range []machine{c.w1, c.w2} {
		reg.Tunnel(t, c.b.SSHClient(t, m))
	}
	t.Logf("pushed %s; w1 and w2 reach the registry on their %s", ref, registry.Remote)

	// Its pull secret, in the controller's namespace; the password goes by file, never in YAML.
	// An earlier run's is another registry's: it goes first.
	c.must(t, "apiVersion: kevaso/v1\nkind: Namespace\nmetadata: { name: "+ns+" }\n", c.kvo, "apply", "-f", "-")
	_, _ = c.kvoe("delete", "secret", pullSecret, "-n", ns)
	sec := reg.Secret(ns, pullSecret)
	pw := filepath.Join(t.TempDir(), "pw")
	if err := os.WriteFile(pw, sec.Spec.Data[v1.PasswordKey], 0o600); err != nil {
		t.Fatal(err)
	}
	c.mustKvo(t, "create", "secret", pullSecret, "-n", ns, "--type", "registry", "--server", sec.Spec.Server,
		"--username", sec.Spec.Username, "--from-file", v1.PasswordKey+"="+pw)

	// Its kinds, then the controller: operator.yaml with the image named and pulled with the secret.
	kinds := read("kinds.yaml") + "\n---\n" + read("policies.yaml")
	c.must(t, kinds, c.kvo, "apply", "-f", "-")
	op := read("operator.yaml")
	const image = "      image: IMAGE\n"
	if strings.Count(op, image) != 1 {
		t.Fatalf("operator.yaml has no single %q to fill in:\n%s", image, op)
	}
	op = strings.Replace(op, image, "      image: "+ref+"\n      pull: { secrets: ["+pullSecret+"] }\n", 1)
	c.must(t, op, c.kvo, "apply", "-f", "-")
	controllers := func() ([]haSilo, string) {
		out, err := c.kvoe("get", "silos", "-n", ns, "-o", "json")
		l, derr := decodeList[haSilo](out)
		if err != nil || derr != nil {
			return nil, firstLine(out)
		}
		return l, ""
	}
	c.eventually(t, "the controller's two silos Running", 10*time.Minute, func() (bool, string) {
		l, why := controllers()
		n, seen := 0, []string{why}
		for _, s := range l {
			seen = append(seen, s.Metadata.Name+"="+s.Status.Phase+"@"+s.Status.Host)
			if s.Status.Phase == "Running" {
				n++
			}
		}
		return n == 2, strings.Join(seen, " ")
	})
	// A Running silo's controller takes its lease a moment later.
	var lease string
	c.eventually(t, "the controller's LeaderLease", 2*time.Minute, func() (bool, string) {
		out, err := c.kvoe("get", "leaderleases", "-n", ns)
		lease = out
		return err == nil && strings.Contains(out, "sessions-controller"), firstLine(out)
	})
	t.Logf("the controller runs, two copies pulled from the test's registry; its lease:\n%s", lease)

	// A Session gets its silo and a status.
	c.apply(t, `apiVersion: example.dev/v1
kind: SessionTemplate
metadata: { name: py }
spec:
  silo:
    runtime: docker
    container:
      image: `+pyImage+`
      command: [python3, -c, "import time\nwhile True: time.sleep(3600)"]
    resources: { requests: { memory: 64Mi } }
---
apiVersion: example.dev/v1
kind: Session
metadata: { name: dev }
spec:
  template: py
  prompt: prove operators on real hosts
`)
	c.eventually(t, "session dev running with its silo", 6*time.Minute, func() (bool, string) {
		out, err := c.kvoe("get", "session", "dev", "-o", "json")
		var s struct {
			Status struct {
				Phase    string `json:"phase"`
				Replicas int    `json:"replicas"`
				Silos    []struct{ Name, Phase string }
			} `json:"status"`
		}
		if err != nil || json.Unmarshal([]byte(out), &s) != nil {
			return false, out
		}
		return s.Status.Phase == "Running" && s.Status.Replicas == 1 && len(s.Status.Silos) == 1 && s.Status.Silos[0].Name == "dev-0" &&
			s.Status.Silos[0].Phase == "Running", fmt.Sprintf("%+v", s.Status)
	})
	if out := c.mustKvo(t, "get", "sessions"); !strings.Contains(out, "dev") {
		t.Fatalf("kvo get sessions:\n%s", out)
	}
	t.Log("session dev made silo dev-0 and reports it Running")

	// The controller's service account holds its own roles only.
	tok := strings.TrimSpace(c.mustKvo(t, "create", "token", "sessions-controller", "-n", ns, "--duration", "10m"))
	asController := func(stdin string, args ...string) (string, error) {
		out, err := c.cmd(stdin, []string{"KVO_TOKEN=" + tok}, c.kvo, args...).CombinedOutput()
		return string(out), err
	}
	for _, args := range [][]string{{"get", "sessions", "-n", "e2e"}, {"get", "silos", "-n", "e2e"}} {
		if out, err := asController("", args...); err != nil {
			t.Fatalf("as the controller, kvo %s: %v %s", strings.Join(args, " "), err, out)
		}
	}
	for _, try := range []struct {
		stdin string
		args  []string
	}{
		{"", []string{"get", "secrets", "-n", "kevaso-system"}},
		{"", []string{"get", "hosts"}},
		{"", []string{"exec", "silo", "dev-0", "-n", "e2e", "--", "true"}},
		{"apiVersion: kevaso/v1\nkind: ClusterRoleBinding\nmetadata: { name: escalate }\nroleRef: { kind: ClusterRole, name: cluster-admin }\n" +
			"subjects: [{ kind: ServiceAccount, name: sessions-controller, namespace: " + ns + " }]\n", []string{"apply", "-f", "-"}},
	} {
		out, err := asController(try.stdin, try.args...)
		if err == nil || !strings.Contains(strings.ToLower(out), "forbidden") && !strings.Contains(out, "403") {
			t.Fatalf("as the controller, kvo %s: allowed or not a refusal: %v %s", strings.Join(try.args, " "), err, out)
		}
	}
	t.Log("the controller's service account: its kinds and silos yes; secrets, hosts, exec and making itself cluster-admin refused")

	// Removal, sessions first (the controller holds their finalizer): the controller's objects,
	// then its kinds. kvo deletes by kind and name, so each object of the files goes in turn.
	c.mustKvo(t, "delete", "session", "dev")
	c.eventually(t, "dev-0 deleted with its session", 3*time.Minute, func() (bool, string) {
		_, err := c.silo("dev-0")
		_, serr := c.kvoe("get", "session", "dev")
		return err != nil && serr != nil, fmt.Sprint(err, serr)
	})
	c.mustKvo(t, "delete", "sessiontemplate", "py")
	c.deleteManifest(t, op)
	c.eventually(t, "the controller's silos gone", 5*time.Minute, func() (bool, string) {
		out, err := c.kvoe("get", "silos", "-n", ns, "-o", "json")
		l, _ := decodeList[haSilo](out)
		return err != nil || len(l) == 0, firstLine(out)
	})
	c.deleteManifest(t, kinds)
	if out, err := c.kvoe("get", "sessions"); err == nil {
		t.Fatalf("the Session kind outlived its KindDefinition: %s", out)
	}
	t.Log("removed: the session and its silo, then the controller, its namespace and its kinds")
}

// deleteManifest deletes each object of a multi-document manifest by kind and name, last first,
// a namespace with what is in it.
func (c *fleet) deleteManifest(t *testing.T, manifest string) {
	t.Helper()
	type obj struct{ kind, name, ns string }
	var objs []obj
	dec := yaml.NewDecoder(strings.NewReader(manifest))
	for {
		var d struct {
			Kind     string `yaml:"kind"`
			Metadata struct{ Name, Namespace string }
		}
		if err := dec.Decode(&d); err == io.EOF {
			break
		} else if err != nil {
			t.Fatalf("read the manifest: %v", err)
		}
		if d.Kind != "" {
			objs = append(objs, obj{d.Kind, d.Metadata.Name, d.Metadata.Namespace})
		}
	}
	for i := len(objs) - 1; i >= 0; i-- {
		o := objs[i]
		args := []string{"delete", strings.ToLower(o.kind), o.name}
		if o.ns != "" {
			args = append(args, "-n", o.ns)
		}
		if o.kind == "Namespace" {
			args = append(args, "--yes")
		}
		t.Log(strings.TrimSpace(c.mustKvo(t, args...)))
	}
}

// ── 2. Moves ───────────────────────────────────────────────────────────────────────────────────

// watcher samples, on each worker, how many running containers a silo has there.
type watcher struct {
	mu      sync.Mutex
	samples map[string][]sample // host → samples
	cancel  context.CancelFunc
	wg      sync.WaitGroup
}

type sample struct {
	at time.Time // the host's clock (NTP on Linodes)
	n  int
}

func (c *fleet) watch(t *testing.T, silo string) *watcher {
	ctx, cancel := context.WithCancel(c.ctx)
	w := &watcher{samples: map[string][]sample{}, cancel: cancel}
	for _, name := range []string{"w1", "w2"} {
		m := c.host(name)
		w.wg.Add(1)
		go func() {
			defer w.wg.Done()
			cmd := c.b.SSHCmd(ctx, m, "while :; do echo $(date +%s.%N) $(docker ps -q --filter label=kevaso.com/namespace=e2e --filter label=kevaso.com/name="+
				silo+" --filter status=running | wc -l); sleep 0.25; done")
			out, err := cmd.StdoutPipe()
			if err != nil || cmd.Start() != nil {
				t.Errorf("watch %s: %v", name, err)
				return
			}
			sc := bufio.NewScanner(out)
			for sc.Scan() {
				f := strings.Fields(sc.Text())
				if len(f) != 2 {
					continue
				}
				sec, err1 := strconv.ParseFloat(f[0], 64)
				n, err2 := strconv.Atoi(f[1])
				if err1 != nil || err2 != nil {
					continue
				}
				w.mu.Lock()
				w.samples[name] = append(w.samples[name], sample{time.Unix(0, int64(sec*1e9)), n})
				w.mu.Unlock()
			}
			_ = cmd.Wait()
		}()
	}
	return w
}

// stop ends the watch and fails if both hosts ever ran a copy at once: the last time the one
// left ran it must be before the first time the other did. Returns the gap.
func (w *watcher) stop(t *testing.T, from, to string) time.Duration {
	t.Helper()
	w.cancel()
	w.wg.Wait()
	w.mu.Lock()
	defer w.mu.Unlock()
	both := map[string][]sample{}
	for h, ss := range w.samples {
		both[h] = append([]sample(nil), ss...)
		sort.Slice(both[h], func(i, j int) bool { return both[h][i].at.Before(both[h][j].at) })
	}
	if len(both[to]) == 0 {
		t.Fatalf("no samples from %s", to)
	}
	var lastFrom, firstTo time.Time
	for _, s := range both[from] {
		if s.n > 0 {
			lastFrom = s.at
		}
	}
	for _, s := range both[to] {
		if s.n > 0 {
			firstTo = s.at
			break
		}
	}
	for _, ss := range both {
		for _, s := range ss {
			if s.n > 1 {
				t.Fatalf("two copies on one host at %s", s.at)
			}
		}
	}
	if firstTo.IsZero() {
		t.Fatalf("it never ran on %s while watched (%d samples)", to, len(both[to]))
	}
	if !lastFrom.IsZero() && !lastFrom.Before(firstTo) {
		t.Fatalf("two copies: still running on %s at %s, already on %s at %s", from, lastFrom.Format("15:04:05.000"), to, firstTo.Format("15:04:05.000"))
	}
	if lastFrom.IsZero() {
		return 0
	}
	return firstTo.Sub(lastFrom)
}

func (c *fleet) moves(t *testing.T) {
	c.fresh(t, "silo", "roam", "keep", "ha")
	// A docker silo with nothing local moves anywhere, as a fresh copy: a plain move is refused
	// (its own files are never kept) unless onHostLoss is Recreate and the move says --recreate.
	c.apply(t, `apiVersion: kevaso/v1
kind: Silo
metadata: { name: roam }
spec:
  runtime: docker
  availability: { onHostLoss: Recreate }
  container:
    image: `+pyImage+`
    command: [python3, -c, "import time\nwhile True: time.sleep(3600)"]
  resources: { requests: { memory: 64Mi } }
`)
	roam := c.running(t, "roam", 6*time.Minute)
	if !strings.HasPrefix(roam.Status.Movable, "yes: any worker") {
		t.Errorf("roam's movable: %q, want yes: any worker (…)", roam.Status.Movable)
	}
	c.moveBy(t, "roam", roam.Status.Host, other(roam.Status.Host))

	// A silo on a linode-block volume (its claim's, NAME-data) moves within the region, and its
	// file with it.
	vol := func(name, policy string) string {
		return claimYAML("", name+"-data", "10Gi") + "---\n" + fmt.Sprintf(`apiVersion: kevaso/v1
kind: Silo
metadata: { name: %s }
spec:
  runtime: docker
  container:
    image: %s
    command: [python3, -c, "import time\nwhile True: time.sleep(3600)"]
  resources: { requests: { memory: 64Mi } }
  availability: { %s }
  volumes:
    - { name: data, claim: %s-data, mountPath: /data }
`, name, pyImage, policy, name)
	}
	// A container moves only as a fresh copy (onHostLoss: Recreate, kvo move --recreate). The
	// linode-block volume still follows, so the file on it is kept. keep has no Stop opt-in, so a
	// lost host never starts it elsewhere. ha asks to stop without the control plane; it is
	// started elsewhere only after its host reports FenceStopped, which a powered-off machine
	// cannot do.
	c.apply(t, vol("keep", "onHostLoss: Recreate"))
	c.apply(t, vol("ha", "onHostLoss: Recreate, onControlPlaneLoss: Stop, after: 30s"))
	proof := map[string]string{}
	for _, name := range []string{"keep", "ha"} {
		s := c.running(t, name, 10*time.Minute)
		if !strings.HasPrefix(s.Status.Movable, "yes: within ") {
			t.Errorf("%s's movable: %q, want yes: within … (its region)", name, s.Status.Movable)
		}
		r := make([]byte, 8)
		_, _ = rand.Read(r)
		proof[name] = hex.EncodeToString(r)
		c.mustKvo(t, "exec", "silo", name, "--", "sh", "-c", "echo "+proof[name]+" > /data/proof && sync")
	}
	keep, _ := c.silo("keep")
	hasProof := func(name string) {
		t.Helper()
		if out := c.mustKvo(t, "exec", "silo", name, "--", "cat", "/data/proof"); strings.TrimSpace(out) != proof[name] {
			t.Fatalf("%s's file after the move: %q, want %s", name, out, proof[name])
		}
	}
	c.moveBy(t, "keep", keep.Status.Host, other(keep.Status.Host))
	hasProof("keep")
	t.Log("keep moved with its linode-block volume; its file is there")

	// keep and ha on one host, H; H powered off through the Linode API. The machine cannot report
	// FenceStopped, so ha is not started elsewhere by itself, and keep (no Stop opt-in) stays.
	// A person moves each once the machine is off (--confirm-fenced --recreate); the volume's
	// file comes along.
	keep, _ = c.silo("keep")
	ha, _ := c.silo("ha")
	h := keep.Status.Host
	if ha.Status.Host != h {
		c.moveBy(t, "ha", ha.Status.Host, h)
		hasProof("ha")
	}
	o := other(h)
	if err := c.b.API.ShutdownInstance(c.ctx, c.host(h).ID); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { // back on, for whatever runs next on this cluster
		if err := c.b.API.BootInstance(context.Background(), c.host(h).ID, 0); err != nil {
			t.Logf("boot %s again: %v", h, err)
			return
		}
		c.eventually(t, h+" Ready again", 6*time.Minute, func() (bool, string) {
			out, _ := c.sh("", c.kvo, "get", "host", h)
			return strings.Contains(out, "Ready") && !strings.Contains(out, "NotReady"), firstLine(out)
		})
		t.Logf("%s is back", h)
	})
	t.Logf("%s (Linode %d) powered off", h, c.host(h).ID)
	var unreachable, why string
	c.eventually(t, "ha stays on lost "+h+" (no FenceStopped)", 3*time.Minute, func() (bool, string) {
		s, err := c.silo("ha")
		st, r := s.cond("HostUnreachable")
		if st == "True" && unreachable == "" {
			unreachable = r
		}
		for _, cnd := range s.Status.Conditions {
			if cnd.Type == "HostUnreachable" {
				why = cnd.Message
			}
		}
		return err == nil && st == "True" && s.Status.Host == h && s.Status.Phase != "Running" && saysNoOtherCopy(why),
			fmt.Sprintf("%+v %s", s.Status, why)
	})
	if unreachable == "" {
		t.Error("ha never said HostUnreachable while its host was powered off")
	} else {
		t.Logf("ha said HostUnreachable (%s) and was not started elsewhere: %s", unreachable, why)
	}
	if out, err := c.kvoe("move", "silo", "ha", "--to", o, "--recreate"); err == nil || !strings.Contains(out, "--confirm-fenced") {
		t.Fatalf("ha off the lost host without --confirm-fenced: %v %s", err, out)
	}
	out := c.mustKvo(t, "move", "silo", "ha", "--to", o, "--confirm-fenced", "--recreate")
	t.Logf("kvo move ha --confirm-fenced --recreate: %s", strings.TrimSpace(out))
	c.eventually(t, "ha running on "+o, 8*time.Minute, func() (bool, string) {
		s, err := c.silo("ha")
		return err == nil && s.Status.Host == o && s.Status.Phase == "Running", fmt.Sprintf("%+v %v", s.Status, err)
	})
	hasProof("ha")
	t.Logf("ha stayed on powered-off %s until --confirm-fenced --recreate, then came up on %s with its file", h, o)

	keep, _ = c.silo("keep")
	if keep.Status.Host != h || keep.Status.Phase != "Unknown" {
		t.Fatalf("keep (onHostLoss: Recreate, no Stop) should stay on lost %s: %+v", h, keep.Status)
	}
	if out, err := c.kvoe("move", "silo", "keep", "--to", o, "--recreate"); err == nil || !strings.Contains(out, "--confirm-fenced") {
		t.Fatalf("a move off the lost host without --confirm-fenced: %v %s", err, out)
	}
	out = c.mustKvo(t, "move", "silo", "keep", "--to", o, "--confirm-fenced", "--recreate")
	t.Logf("kvo move --confirm-fenced --recreate: %s", strings.TrimSpace(out))
	c.eventually(t, "keep running on "+o, 8*time.Minute, func() (bool, string) {
		s, err := c.silo("keep")
		return err == nil && s.Status.Host == o && s.Status.Phase == "Running", fmt.Sprintf("%+v %v", s.Status, err)
	})
	hasProof("keep")
	t.Logf("keep: refused off lost %s without --confirm-fenced; with it, up on %s with its file", h, o)
	for _, name := range []string{"roam", "keep", "ha"} {
		c.mustKvo(t, "delete", "silo", name)
	}
	// The volumes are their claims': deleted silos let go of them (detached), and deleting the
	// claims, then their Released Volumes (Retain), deletes them at Linode.
	c.eventually(t, "keep and ha gone, their claims' volumes detached", 6*time.Minute, func() (bool, string) {
		_, e1 := c.kvoe("get", "silo", "keep")
		_, e2 := c.kvoe("get", "silo", "ha")
		vols, _ := c.b.API.ListVolumes(c.ctx, nil)
		var attached []string
		for _, v := range vols {
			if c.b.RunOwns(v.Label, v.Tags) && v.LinodeID != nil {
				attached = append(attached, v.Label)
			}
		}
		return e1 != nil && e2 != nil && len(attached) == 0, fmt.Sprintf("keep err=%v ha err=%v attached=%v", e1, e2, attached)
	})
	dropClaims(t, func(args ...string) (string, error) { return c.sh("", c.kvo, args...) }, "e2e", "keep-data", "ha-data")
	c.eventually(t, "the claims' volumes deleted with their Volumes", 6*time.Minute, func() (bool, string) {
		var left []string
		for _, l := range c.b.Remaining(c.ctx) {
			if strings.HasPrefix(l, "volume ") {
				left = append(left, l)
			}
		}
		return len(left) == 0, strings.Join(left, ", ")
	})
}

// moveBy moves a silo by hand between two live hosts, watching both: never two copies, and
// status.movingFrom says the old host is stopping it, then clears.
func (c *fleet) moveBy(t *testing.T, name, from, to string) {
	t.Helper()
	w := c.watch(t, name)
	time.Sleep(2 * time.Second) // a few samples of before
	start := time.Now()
	out := c.mustKvo(t, "move", "silo", name, "--to", to, "--recreate")
	if !strings.Contains(out, "moving to "+to) {
		t.Fatalf("kvo move: %s", out)
	}
	sawMovingFrom := strings.Contains(out, from+" stops it first")
	c.eventually(t, name+" running on "+to, 8*time.Minute, func() (bool, string) {
		s, err := c.silo(name)
		if s.Status.MovingFrom == from {
			sawMovingFrom = true
		}
		return err == nil && s.Status.Host == to && s.Status.Phase == "Running" && s.Status.MovingFrom == "", fmt.Sprintf("%+v %v", s.Status, err)
	})
	time.Sleep(2 * time.Second)
	gap := w.stop(t, from, to)
	if !sawMovingFrom {
		t.Errorf("%s: never saw status.movingFrom %s", name, from)
	}
	t.Logf("%s moved %s → %s in %s, never two copies (%s between them)", name, from, to, time.Since(start).Round(time.Second), gap.Round(time.Millisecond))
}

// saysNoOtherCopy reports whether a HostUnreachable message says Kevaso starts no other copy of
// the silo by itself ("…so Kevaso starts no other copy"; before, "…nothing is started elsewhere").
func saysNoOtherCopy(msg string) bool {
	return strings.Contains(msg, "starts no other copy") || strings.Contains(msg, "started elsewhere")
}
