package linodetest

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"os"
	"path"
	"sort"
	"strings"
	"time"

	"go.yaml.in/yaml/v3"
)

// ServePort is where ServeProvider's HTTP server listens on the machine that serves the builds.
const ServePort = 8099

// Provider is a provider installed the way a cluster admin installs one: its builds served where
// the hosts can fetch them, its secret in kevaso-system, then kvo apply -f of its repo's
// provider.yaml with the URLs and sha256s filled in.
type Provider struct {
	// Manifest is the provider repo's provider.yaml (its first document): its sources' URLs are
	// a BASE_URL placeholder (BASE_URL, @BASE_URL@) and a file name, their sha256 a placeholder. Only the linux/amd64 sources are kept (the Linodes'); the
	// others are left out.
	Manifest string
	Binary   string            // its linux/amd64 build (Kit.Build), served under each source's file name
	Config   map[string]string // spec.config: replaces the manifest's example
	// Secret is the Provider's secret (spec.secretRef) in kevaso-system, made from SecretFiles
	// (key: a local file, passed by path: kvo reads it, the test never does). "" for none.
	Secret      string
	SecretFiles map[string]string
	Serve       Machine  // the machine whose HTTP server serves Binary, on its public address
	Workers     []string // the hosts whose node side must register (none: every node entry counts)
}

// InstallProvider makes p's secret, applies its manifest and waits until every side is
// Registered. kvo runs kvo as the cluster's admin. It returns the provider's name.
func (b *Bed) InstallProvider(kvo func(stdin string, args ...string) (string, error), p Provider) string {
	b.T.Helper()
	m, name, controller := b.providerManifest(kvo, p)
	if p.Secret != "" {
		if out, err := kvo("apiVersion: kevaso/v1\nkind: Namespace\nmetadata: { name: kevaso-system }\n", "apply", "-f", "-"); err != nil {
			b.T.Fatalf("kvo apply namespace kevaso-system: %v\n%s", err, out)
		}
		args := []string{"create", "secret", p.Secret, "-n", "kevaso-system"}
		keys := make([]string, 0, len(p.SecretFiles))
		for k := range p.SecretFiles {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			args = append(args, "--from-file", k+"="+p.SecretFiles[k])
		}
		if out, err := kvo("", args...); err != nil {
			b.T.Fatalf("kvo create secret %s -n kevaso-system: %v\n%s", p.Secret, err, out)
		}
	}
	if out, err := kvo(m, "apply", "-f", "-"); err != nil {
		b.T.Fatalf("kvo apply -f provider %s: %v\n%s\n%s", name, err, out, m)
	}
	b.WaitProvider(kvo, name, p.Workers, controller, 5*time.Minute)
	return name
}

// providerManifest serves p.Binary on p.Serve and returns p.Manifest filled in for it, its name,
// and whether it has a controller side.
func (b *Bed) providerManifest(kvo func(stdin string, args ...string) (string, error), p Provider) (string, string, bool) {
	b.T.Helper()
	raw, err := os.ReadFile(p.Manifest)
	if err != nil {
		b.T.Fatal(err)
	}
	m, err := ParseManifest(raw)
	if err != nil {
		b.T.Fatalf("%s: %v", p.Manifest, err)
	}
	base := b.ServeBuild(p.Serve, m.Name, p.Binary, m.Files)
	if mesh := meshAddress(kvo, p.Serve); mesh != "" {
		// Core's host firewall drops new connections from outside on the serving host's public
		// and private addresses; the mesh is an inside interface, so the workers fetch over it.
		base = strings.Replace(base, "//"+p.Serve.Public+":", "//"+mesh+":", 1)
	}
	out, err := m.Fill(base, fileSHA256(b, p.Binary), p.Config)
	if err != nil {
		b.T.Fatalf("%s: %v", p.Manifest, err)
	}
	return out, m.Name, m.Controller
}

// Manifest is a provider repo's provider.yaml, read.
type Manifest struct {
	Name       string
	Files      []string // the file names its linux/amd64 sources fetch under BASE_URL/
	Controller bool     // it has a controller side
	doc        map[string]any
}

// ParseManifest reads the Provider of a provider.yaml (its first document) whose sources' URLs
// are a BASE_URL placeholder and a file name.
func ParseManifest(raw []byte) (*Manifest, error) {
	var doc map[string]any
	if err := yaml.Unmarshal(raw, &doc); err != nil {
		return nil, err
	}
	meta, _ := doc["metadata"].(map[string]any)
	m := &Manifest{doc: doc}
	m.Name, _ = meta["name"].(string)
	spec, _ := doc["spec"].(map[string]any)
	if doc["kind"] != "Provider" || m.Name == "" || spec == nil {
		return nil, fmt.Errorf("not a Provider with a metadata.name and a spec")
	}
	_, m.Controller = spec["controllerSide"]
	seen := map[string]bool{}
	for _, e := range amd64Sources(spec) {
		u, _ := e["url"].(string)
		if !strings.Contains(u, "BASE_URL") {
			return nil, fmt.Errorf("source %q has no BASE_URL placeholder", u)
		}
		if f := path.Base(u); !seen[f] {
			seen[f] = true
			m.Files = append(m.Files, f)
		}
	}
	if len(m.Files) == 0 {
		return nil, fmt.Errorf("no linux/amd64 source")
	}
	return m, nil
}

// Fill is the Provider with each side's sources the linux/amd64 one alone, fetched under base
// with sha256 sum, and spec.config replaced by config (left out when nil).
func (m *Manifest) Fill(base, sum string, config map[string]string) (string, error) {
	spec := m.doc["spec"].(map[string]any)
	for _, side := range []string{"nodeSide", "controllerSide"} {
		s, _ := spec[side].(map[string]any)
		if s == nil {
			continue
		}
		var kept []any
		for _, e := range amd64Sources(map[string]any{side: s}) {
			u, _ := e["url"].(string)
			kept = append(kept, map[string]any{"os": "linux", "arch": "amd64", "url": base + "/" + path.Base(u), "sha256": sum})
		}
		if len(kept) == 0 {
			return "", fmt.Errorf("%s has no linux/amd64 source", side)
		}
		s["sources"] = kept
	}
	if config != nil {
		spec["config"] = config
	} else {
		delete(spec, "config")
	}
	out, err := yaml.Marshal(m.doc)
	return string(out), err
}

func amd64Sources(spec map[string]any) []map[string]any {
	var out []map[string]any
	for _, side := range []string{"nodeSide", "controllerSide"} {
		s, _ := spec[side].(map[string]any)
		src, _ := s["sources"].([]any)
		for _, x := range src {
			if e, _ := x.(map[string]any); e["os"] == "linux" && e["arch"] == "amd64" {
				out = append(out, e)
			}
		}
	}
	return out
}

// ServeBuild copies bin to m under each of files, in a folder of the provider's own, and makes
// sure an HTTP server serves it on m (every address; one server for every provider of the run,
// started once). It returns the base URL on m's public address; InstallProvider uses m's mesh
// address instead when m is a host of the cluster.
func (b *Bed) ServeBuild(m Machine, name, bin string, files []string) string {
	b.T.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	dir := "/srv/kvt-builds/" + name
	f, err := os.Open(bin)
	if err != nil {
		b.T.Fatal(err)
	}
	defer func() { _ = f.Close() }()
	first := files[0]
	cp := b.SSHCmd(ctx, m, fmt.Sprintf("install -d -m 755 %s && cat > %s/%s && chmod 644 %s/%s", dir, dir, first, dir, first))
	cp.Stdin = f
	if out, err := cp.CombinedOutput(); err != nil {
		b.T.Fatalf("copy %s to %s: %v\n%s", name, m.Public, err, out)
	}
	for _, fn := range files[1:] {
		if out, err := b.SSH(ctx, m, fmt.Sprintf("cp %s/%s %s/%s", dir, first, dir, fn)); err != nil {
			b.T.Fatalf("serve %s: %v\n%s", fn, err, out)
		}
	}
	start := fmt.Sprintf("ss -ltn 'sport = :%d' | grep -q LISTEN || { { cd /srv/kvt-builds && setsid nohup python3 -m http.server %d --bind 0.0.0.0; } >/var/log/kvt-builds.log 2>&1 </dev/null & }; "+
		"for i in $(seq 1 20); do ss -ltn 'sport = :%d' | grep -q LISTEN && exit 0; sleep 0.5; done; cat /var/log/kvt-builds.log; exit 1",
		ServePort, ServePort, ServePort)
	if out, err := b.SSH(ctx, m, start); err != nil {
		b.T.Fatalf("HTTP server for the builds on %s: %v\n%s", m.Public, err, out)
	}
	return fmt.Sprintf("http://%s:%d/%s", m.Public, ServePort, name)
}

// ProviderHost is one side of a Provider on one host (from its HostDaemon).
type ProviderHost struct {
	Host    string            `json:"host"`
	Side    string            `json:"side"`
	Phase   string            `json:"phase"`
	Message string            `json:"message"`
	Drivers map[string]string `json:"drivers"`
	Active  bool              `json:"active"`
}

// ProviderHosts are the Provider's sides on each host: its HostDaemons (one per side per host,
// kevaso/v1 HostDaemon, where core keeps them since the Provider's status became a summary). Phase
// is the side's state as the tests name it: Registered when it runs (Running), Refused, or the
// HostDaemon's state otherwise (Fetching, Starting, Failed), with its reason and message.
func ProviderHosts(kvo func(stdin string, args ...string) (string, error), name string) ([]ProviderHost, error) {
	out, err := kvo("", "get", "hostdaemons", "-o", "json")
	if err != nil {
		return nil, fmt.Errorf("%v: %s", err, strings.TrimSpace(out))
	}
	type daemon struct {
		Spec struct {
			Provider string `json:"provider"`
			Side     string `json:"side"`
			Host     string `json:"host"`
		} `json:"spec"`
		Status struct {
			State   string            `json:"state"`
			Reason  string            `json:"reason"`
			Message string            `json:"message"`
			Drivers map[string]string `json:"drivers"`
			Active  bool              `json:"active"`
		} `json:"status"`
	}
	ds, err := DecodeList[daemon](out)
	if err != nil {
		return nil, err
	}
	var hs []ProviderHost
	for _, d := range ds {
		if d.Spec.Provider != name {
			continue
		}
		phase := d.Status.State
		if phase == "Running" {
			phase = "Registered"
		}
		msg := d.Status.Message
		if d.Status.Reason != "" {
			msg = strings.TrimSpace(d.Status.Reason + ": " + msg)
		}
		hs = append(hs, ProviderHost{Host: d.Spec.Host, Side: d.Spec.Side, Phase: phase, Message: msg, Drivers: d.Status.Drivers, Active: d.Status.Active})
	}
	return hs, nil
}

// WaitProvider waits until the Provider's node side is Registered on each of workers (on every
// host that lists one, when workers is empty) and, when it has one (controller), one controller
// side is Registered and active.
// A Refused side (a sha256 mismatch, no source for the host's OS and CPU) fails at once.
func (b *Bed) WaitProvider(kvo func(stdin string, args ...string) (string, error), name string, workers []string, controller bool, d time.Duration) {
	b.T.Helper()
	Eventually(b.T, "provider "+name+" registered", d, func() (bool, string) {
		hs, err := ProviderHosts(kvo, name)
		if err != nil {
			return false, err.Error()
		}
		node, active := map[string]bool{}, false
		var seen []string
		for _, h := range hs {
			seen = append(seen, fmt.Sprintf("%s/%s=%s %s", h.Host, h.Side, h.Phase, h.Message))
			if h.Phase == "Refused" {
				b.T.Fatalf("provider %s refused on %s (%s side): %s", name, h.Host, h.Side, h.Message)
			}
			switch {
			case h.Side == "node" && h.Phase == "Registered":
				node[h.Host] = true
			case h.Side == "node":
				if _, ok := node[h.Host]; !ok {
					node[h.Host] = false
				}
			case h.Side == "controller" && h.Phase == "Registered" && h.Active:
				active = true
			}
		}
		ok := active || !controller
		if len(workers) > 0 {
			for _, w := range workers {
				ok = ok && node[w]
			}
		} else {
			for _, r := range node {
				ok = ok && r
			}
		}
		return ok, strings.Join(seen, "; ")
	})
}

func fileSHA256(b *Bed, p string) string {
	b.T.Helper()
	f, err := os.Open(p)
	if err != nil {
		b.T.Fatal(err)
	}
	defer func() { _ = f.Close() }()
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		b.T.Fatal(err)
	}
	return hex.EncodeToString(h.Sum(nil))
}

// meshAddress is the mesh address of the cluster's Host on m (matched by its external or internal
// address), or "" when m isn't one of the cluster's hosts or has none yet.
func meshAddress(kvo func(stdin string, args ...string) (string, error), m Machine) string {
	out, err := kvo("", "get", "hosts", "-o", "json")
	if err != nil {
		return ""
	}
	hs, err := DecodeList[struct {
		Spec struct {
			InternalIP string `json:"internalIP"`
			ExternalIP string `json:"externalIP"`
		} `json:"spec"`
		Status struct {
			Network struct {
				MeshIP string `json:"meshIP"`
			} `json:"network"`
		} `json:"status"`
	}](out)
	if err != nil {
		return ""
	}
	for _, h := range hs {
		// A host installed without --internal-ip/--external-ip has its public address as its
		// internal IP: match either of the host's addresses to either of the machine's.
		for _, a := range []string{h.Spec.InternalIP, h.Spec.ExternalIP} {
			if a != "" && (a == m.Public || a == m.Private) {
				return h.Status.Network.MeshIP
			}
		}
	}
	return ""
}
