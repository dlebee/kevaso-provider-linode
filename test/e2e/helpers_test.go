//go:build e2e

package e2e

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"kevaso.com/provider-linode/linodetest"
)

// The tests' names for linodetest's helpers (one set, shared with other providers' e2e tests).
type (
	bed      = linodetest.Bed
	machine  = linodetest.Machine
	kit      = linodetest.Kit
	cluster  = linodetest.Cluster
	hostView = linodetest.HostView
)

var (
	newBed     = linodetest.NewBed
	newKit     = linodetest.NewKit
	lookup     = linodetest.Lookup
	eventually = linodetest.Eventually

	initArgs            = linodetest.InitArgs
	systemInstallArgs   = linodetest.SystemInstallArgs
	workerInstallArgs   = linodetest.WorkerInstallArgs
	controlPlaneAddArgs = linodetest.ControlPlaneAddArgs
	hostArg             = linodetest.HostArg
)

func decodeList[T any](out string) ([]T, error) { return linodetest.DecodeList[T](out) }

// TestSweep deletes what runs of a family that died left behind (linodetest.SweepFamily):
//
//	KEVASO_E2E_SWEEP=kvt-ha- KEVASO_LINODE_TOKEN_FILE=… go test -tags e2e -run TestSweep ./test/e2e/
func TestSweep(t *testing.T) {
	prefix, tokenFile := os.Getenv("KEVASO_E2E_SWEEP"), os.Getenv("KEVASO_LINODE_TOKEN_FILE")
	if prefix == "" || tokenFile == "" {
		t.Skip("KEVASO_E2E_SWEEP and KEVASO_LINODE_TOKEN_FILE not set")
	}
	linodetest.SweepFamily(t, prefix, tokenFile)
}

// TestLeftovers lists (deletes nothing) every kvt- or kevaso-e2e- resource in the account, of any
// run, and the IPv6 ranges and additional IPv4s that aren't on the account's other Linodes: what
// each turn ends with, to show the account is clean.
//
//	KEVASO_LINODE_TOKEN_FILE=… go test -tags e2e -run TestLeftovers -v ./test/e2e/
func TestLeftovers(t *testing.T) {
	tokenFile := os.Getenv("KEVASO_LINODE_TOKEN_FILE")
	if tokenFile == "" {
		t.Skip("KEVASO_LINODE_TOKEN_FILE not set")
	}
	b := newBed(t, tokenFile, "kvt-list-")
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	left, reserved, err := b.Leftovers(ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("instances, volumes, NodeBalancers, domains, firewalls, VPCs, buckets, Object Storage keys labelled kvt-/kevaso-e2e-: %d %v", len(left), left)
	t.Logf("reserved IPv4 addresses in the account: %d", reserved)
	extras, others, err := b.Extras(ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("IPv6 ranges and additional IPv4s on kvt-/kevaso-e2e- Linodes or on none: %d %v (on the account's other Linodes, untouched: %d)", len(extras), extras, others)
	if left = append(left, extras...); len(left) > 0 {
		t.Errorf("left in the account: %v", left)
	}
}

// repoFile is a file of this repository, from test/e2e.
func repoFile(t *testing.T, name string) string {
	t.Helper()
	p, err := filepath.Abs(filepath.Join("..", "..", name))
	if err != nil {
		t.Fatal(err)
	}
	return p
}

// installLinode installs this repo's provider the way a cluster admin does: the token as the
// Secret linode in kevaso-system (by path: never read here), then kvo apply -f of provider.yaml
// with binary served from serve (the system node), its config the run's tags, label prefix and
// region; then the block StorageClass, linode-block (examples/storageclass.yaml). It waits until
// the node side is Registered on each of workers and the controller side is active.
func installLinode(t *testing.T, b *bed, kvo func(stdin string, args ...string) (string, error), binary string, serve machine, workers ...string) {
	t.Helper()
	b.InstallProvider(kvo, linodetest.Provider{
		Manifest:    repoFile(t, "provider.yaml"),
		Binary:      binary,
		Config:      map[string]string{"tags": b.Tag, "labelPrefix": b.Tag + "-", "region": b.Region},
		Secret:      "linode",
		SecretFiles: map[string]string{"token": os.Getenv("KEVASO_LINODE_TOKEN_FILE")},
		Serve:       serve,
		Workers:     workers,
	})
	if out, err := kvo("", "apply", "-f", repoFile(t, filepath.Join("examples", "storageclass.yaml"))); err != nil {
		t.Fatalf("kvo apply -f examples/storageclass.yaml: %v\n%s", err, out)
	}
}

// claimYAML is a VolumeClaim on linode-block, made before the silo that names it
// (spec.volumes[].claim): a provider's class takes no inline volume (core b1425e6e). ns "" leaves
// the namespace to kvo apply -n.
func claimYAML(ns, name, size string) string {
	meta := "{ name: " + name + " }"
	if ns != "" {
		meta = "{ name: " + name + ", namespace: " + ns + " }"
	}
	return "apiVersion: kevaso/v1\nkind: VolumeClaim\nmetadata: " + meta + "\nspec: { class: linode-block, size: " + size + " }\n"
}

// statusOf reads one object's status (kvo get KIND NAME [-n NS] -o json) into a fresh T.
func statusOf[T any](kvo func(args ...string) (string, error), args ...string) (T, string) {
	var zero T
	out, err := kvo(append(append([]string{"get"}, args...), "-o", "json")...)
	if err != nil {
		return zero, out
	}
	l, err := decodeList[struct {
		Status T `json:"status"`
	}](out)
	if err != nil || len(l) != 1 {
		return zero, out
	}
	return l[0].Status, out
}

// claimVolume is the Volume claim name of ns is bound to ("" while it isn't).
func claimVolume(kvo func(args ...string) (string, error), ns, name string) string {
	st, _ := statusOf[struct {
		Volume string `json:"volume"`
	}](kvo, "volumeclaim", name, "-n", ns)
	return st.Volume
}

// dropClaims deletes the claims of ns, as a user does once their silos are gone: on linode-block
// (no StorageClass object: reclaimPolicy Retain) each Volume is then Released, its data kept, and
// kvo delete volume deletes it at Linode. It waits for each step.
func dropClaims(t *testing.T, kvo func(args ...string) (string, error), ns string, claims ...string) {
	t.Helper()
	vols := map[string]string{}
	for _, c := range claims {
		v := claimVolume(kvo, ns, c)
		if v == "" {
			t.Fatalf("claim %s/%s isn't bound to a Volume", ns, c)
		}
		vols[c] = v
		if out, err := kvo("delete", "volumeclaim", c, "-n", ns); err != nil {
			t.Fatalf("kvo delete volumeclaim %s -n %s: %v\n%s", c, ns, err, out)
		}
	}
	for c, v := range vols {
		linodetest.Eventually(t, "Volume "+v+" Released (claim "+c+" deleted, Retain)", 3*time.Minute, func() (bool, string) {
			st, out := statusOf[struct {
				Phase string `json:"phase"`
			}](kvo, "volume", v)
			return st.Phase == "Released", st.Phase + " " + firstLine(out)
		})
		if out, err := kvo("delete", "volume", v); err != nil {
			t.Fatalf("kvo delete volume %s: %v\n%s", v, err, out)
		}
	}
	t.Logf("claims %v of %s deleted; their Volumes Released, then deleted: %v", claims, ns, vols)
}
