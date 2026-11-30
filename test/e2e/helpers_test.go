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
