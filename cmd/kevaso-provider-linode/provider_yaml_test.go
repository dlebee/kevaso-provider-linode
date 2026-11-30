package main

import (
	"context"
	"encoding/json"
	"os"
	"slices"
	"sort"
	"strings"
	"testing"

	"go.yaml.in/yaml/v3"

	v1 "kevaso.com/core/api/v1"
	"kevaso.com/core/sdk/ksi"
	"kevaso.com/core/sdk/provider"
	"kevaso.com/provider-linode/linode"
)

// decode reads a YAML manifest as the API reads its JSON.
func decode(t *testing.T, file string, into any) {
	t.Helper()
	b, err := os.ReadFile(file)
	if err != nil {
		t.Fatal(err)
	}
	var m map[string]any
	if err := yaml.Unmarshal(b, &m); err != nil {
		t.Fatal(err)
	}
	j, err := json.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	dec := json.NewDecoder(strings.NewReader(string(j)))
	dec.DisallowUnknownFields()
	if err := dec.Decode(into); err != nil {
		t.Fatalf("%s: %v", file, err)
	}
}

// The Provider says what the binary is: the drivers its two sides serve, the secret the token is
// in, where its Block Storage volumes' devices are (the only place kevasod accepts its
// AttachVolume answers: core's K-038), a source per Linux CPU for make provider to fill in, and
// nothing beyond the default hardening on either side.
func TestProviderYAML(t *testing.T) {
	var p v1.Provider
	decode(t, "../../provider.yaml", &p)
	if p.Kind != "Provider" || p.Name != Name || p.Spec.Version != linode.Version {
		t.Fatalf("%s %s %s (want Provider %s %s)", p.Kind, p.Name, p.Spec.Version, Name, linode.Version)
	}
	t.Setenv("CREDENTIALS_DIRECTORY", t.TempDir())
	if err := os.WriteFile(os.Getenv("CREDENTIALS_DIRECTORY")+"/"+TokenKey, []byte("not-a-real-token"), 0o600); err != nil {
		t.Fatal(err)
	}
	ctrl, err := controller(context.Background(), p.Spec.Config)
	if err != nil {
		t.Fatal(err)
	}
	nd, err := nodeSide(context.Background(), p.Spec.Config)
	if err != nil {
		t.Fatal(err)
	}
	served := map[string]bool{}
	for _, impl := range []any{ctrl, nd} {
		for _, s := range provider.Side(Name, linode.Version, impl).Services {
			served[strings.TrimSuffix(s.Interface, ".node")] = true
		}
	}
	var want []string
	for i := range served {
		want = append(want, i)
	}
	got := slices.Clone(p.Spec.Drivers)
	sort.Strings(want)
	sort.Strings(got)
	if !slices.Equal(got, want) {
		t.Errorf("drivers %v; the sides serve %v", p.Spec.Drivers, want)
	}
	if p.Spec.SecretRef == nil || p.Spec.SecretRef.Name != "linode" {
		t.Errorf("secretRef %+v", p.Spec.SecretRef)
	}
	const dev = "/dev/disk/by-id/scsi-0Linode_Volume_kvo-shop-db-data-0f3a2" // the API's filesystem_path
	for _, pfx := range p.Spec.DevicePrefixes {
		if err := ksi.DevicePrefixProblem(pfx); err != nil {
			t.Error(err)
		}
	}
	if err := ksi.DeviceUnder(dev, p.Spec.DevicePrefixes); err != nil {
		t.Error(err)
	}
	for _, side := range []string{v1.SideNode, v1.SideController} {
		s := p.Side(side)
		if s == nil {
			t.Fatalf("no %s side", side)
		}
		if err := s.Needs.Check(Name, side); err != nil || s.Needs.Privileged() {
			t.Errorf("%s side needs %+v (%v): it needs nothing beyond the default", side, s.Needs, err)
		}
		for _, arch := range []string{"amd64", "arm64"} {
			src, ok := s.Source("linux", arch)
			if !ok || src.URL != "BASE_URL/kevaso-provider-linode-linux-"+arch || src.SHA256 != "SHA256_"+strings.ToUpper(arch) {
				t.Errorf("%s side, linux/%s: %+v (make provider fills BASE_URL and SHA256_%s)", side, arch, src, strings.ToUpper(arch))
			}
		}
	}
	if p.Spec.ControllerSide.PlacedOn() != v1.PlacementWorkers {
		t.Errorf("controller side on %s", p.Spec.ControllerSide.PlacedOn())
	}
}

// The example StorageClass names the block driver the controller side serves, and takes no
// parameters (the driver tolerates none).
func TestExampleStorageClass(t *testing.T) {
	var sc v1.StorageClass
	decode(t, "../../examples/storageclass.yaml", &sc)
	classes, _ := (&linode.Provider{}).StorageClasses(context.Background())
	if sc.Kind != "StorageClass" || sc.Spec.Provider != Name || len(classes) != 1 || sc.Spec.Driver != classes[0].Name {
		t.Fatalf("%+v; the driver's classes %+v", sc, classes)
	}
}
