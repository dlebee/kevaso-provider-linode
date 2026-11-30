package linodetest

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"go.yaml.in/yaml/v3"
	v1 "kevaso.com/core/api/v1"
)

// The repo's own provider.yaml, filled in as InstallProvider fills it.
func TestManifestFill(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("..", "provider.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	m, err := ParseManifest(raw)
	if err != nil {
		t.Fatal(err)
	}
	if m.Name != "linode" || !m.Controller || len(m.Files) != 1 || m.Files[0] != "kevaso-provider-linode-linux-amd64" {
		t.Fatalf("parsed: %+v", m)
	}
	sum := strings.Repeat("ab", 32)
	out, err := m.Fill("http://203.0.113.1:8099/linode", sum, map[string]string{"tags": "kvt-x", "labelPrefix": "kvt-x-", "region": "us-east"})
	if err != nil {
		t.Fatal(err)
	}
	var got struct {
		Kind string
		Spec struct {
			Drivers        []string
			SecretRef      struct{ Name string } `yaml:"secretRef"`
			DevicePrefixes []string              `yaml:"devicePrefixes"`
			Config         map[string]string
			NodeSide       struct{ Sources []map[string]string } `yaml:"nodeSide"`
			ControllerSide struct {
				Placement map[string]any
				Sources   []map[string]string
			} `yaml:"controllerSide"`
		}
	}
	if err := yaml.Unmarshal([]byte(out), &got); err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
	want := map[string]string{"os": "linux", "arch": "amd64", "url": "http://203.0.113.1:8099/linode/kevaso-provider-linode-linux-amd64", "sha256": sum}
	for side, src := range map[string][]map[string]string{"node": got.Spec.NodeSide.Sources, "controller": got.Spec.ControllerSide.Sources} {
		if len(src) != 1 || len(src[0]) != 4 {
			t.Fatalf("%s sources: %v", side, src)
		}
		for k, v := range want {
			if src[0][k] != v {
				t.Errorf("%s source %s = %q, want %q", side, k, src[0][k], v)
			}
		}
	}
	if got.Kind != "Provider" || got.Spec.SecretRef.Name != "linode" || len(got.Spec.Drivers) == 0 || got.Spec.ControllerSide.Placement["on"] != "workers" ||
		got.Spec.Config["region"] != "us-east" || got.Spec.Config["tags"] != "kvt-x" || len(got.Spec.DevicePrefixes) != 1 {
		t.Errorf("kept: %+v", got)
	}
	// core's own type takes it, field for field.
	var doc any
	if err := yaml.Unmarshal([]byte(out), &doc); err != nil {
		t.Fatal(err)
	}
	j, _ := json.Marshal(doc)
	d := json.NewDecoder(bytes.NewReader(j))
	d.DisallowUnknownFields()
	var p v1.Provider
	if err := d.Decode(&p); err != nil {
		t.Fatalf("not a v1.Provider: %v\n%s", err, out)
	}
	if src, ok := p.Side("node").Source("linux", "amd64"); !ok || src.SHA256 != sum {
		t.Errorf("node side's linux/amd64 source: %+v %v", src, ok)
	}
	if src, ok := p.Side("controller").Source("linux", "amd64"); !ok || src.SHA256 != sum {
		t.Errorf("controller side's linux/amd64 source: %+v %v", src, ok)
	}
	if strings.Contains(out, "BASE_URL") || strings.Contains(out, "SHA256_") || strings.Contains(out, "ca-central") {
		t.Errorf("a placeholder or the example config left:\n%s", out)
	}
}

// provider-juicefs's placeholders, and a StorageClass after the Provider: only the Provider is
// taken, with no controller side's config, and no arm64 source.
func TestManifestFillOtherPlaceholders(t *testing.T) {
	raw := []byte(`apiVersion: kevaso/v1
kind: Provider
metadata: { name: juicefs }
spec:
  version: 0.2.0
  drivers: [ksi]
  nodeSide:
    needs: { root: true, capabilities: [CAP_SYS_ADMIN], devices: [/dev/fuse], hostMounts: true }
    sources:
    - {os: linux, arch: amd64, url: "@BASE_URL@/kevaso-provider-juicefs-linux-amd64", sha256: "@SHA256_LINUX_AMD64@"}
    - {os: linux, arch: arm64, url: "@BASE_URL@/kevaso-provider-juicefs-linux-arm64", sha256: "@SHA256_LINUX_ARM64@"}
---
apiVersion: kevaso/v1
kind: StorageClass
metadata: { name: juicefs }
spec: { provider: juicefs, driver: juicefs }
`)
	m, err := ParseManifest(raw)
	if err != nil {
		t.Fatal(err)
	}
	if m.Name != "juicefs" || m.Controller || len(m.Files) != 1 || m.Files[0] != "kevaso-provider-juicefs-linux-amd64" {
		t.Fatalf("parsed: %+v", m)
	}
	out, err := m.Fill("http://203.0.113.1:8099/juicefs", strings.Repeat("cd", 32), map[string]string{"juicefsBinary": "/usr/local/bin/juicefs"})
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(out, "@") || strings.Contains(out, "arm64") || strings.Contains(out, "StorageClass") ||
		!strings.Contains(out, "http://203.0.113.1:8099/juicefs/kevaso-provider-juicefs-linux-amd64") || !strings.Contains(out, "juicefsBinary") {
		t.Errorf("filled:\n%s", out)
	}
}
