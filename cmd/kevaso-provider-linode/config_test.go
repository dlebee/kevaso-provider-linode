package main

import (
	"context"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"kevaso.com/core/sdk/kai"
	"kevaso.com/core/sdk/provider"
	"kevaso.com/provider-linode/linode"
	"kevaso.com/provider-linode/node"
)

func TestSettingsFromSpecConfig(t *testing.T) {
	cfg, err := settings(provider.Config{"tags": " team-a, ,prod ", "labelPrefix": "kvt-"})
	if err != nil || !slices.Equal(cfg.Tags, []string{"team-a", "prod"}) || cfg.LabelPrefix != "kvt-" {
		t.Fatalf("%+v %v", cfg, err)
	}
	if cfg, err := settings(provider.Config{}); err != nil || cfg.Tags != nil || cfg.LabelPrefix != "" {
		t.Fatalf("none: %+v %v", cfg, err)
	}
	if _, err := settings(provider.Config{"tag": "x"}); err == nil || !strings.Contains(err.Error(), "unknown tag") {
		t.Fatalf("a misspelled key: %v", err)
	}
}

// The token is the Provider's secret's key token, as systemd hands it to the controller side.
func TestTokenFromTheProvidersSecret(t *testing.T) {
	t.Setenv("CREDENTIALS_DIRECTORY", t.TempDir())
	if _, err := controller(context.Background(), provider.Config{}); err == nil || !strings.Contains(err.Error(), "secretRef") {
		t.Fatalf("no token: %v", err)
	}
	dir := t.TempDir()
	t.Setenv("CREDENTIALS_DIRECTORY", dir)
	if err := os.WriteFile(filepath.Join(dir, TokenKey), []byte("\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := controller(context.Background(), provider.Config{}); err == nil || !strings.Contains(err.Error(), "empty") {
		t.Fatalf("an empty token: %v", err)
	}
	if err := os.WriteFile(filepath.Join(dir, TokenKey), []byte("not-a-real-token\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	impl, err := controller(context.Background(), provider.Config{"tags": "a"})
	if err != nil {
		t.Fatal(err)
	}
	p, ok := impl.(*linode.Provider)
	if !ok || !slices.Equal(p.Tags, []string{"kevaso", "a"}) {
		t.Fatalf("%T %+v", impl, impl)
	}
	// Built only, never called: no request reaches Linode.
	if s := provider.Side(Name, linode.Version, impl); len(s.Services) != 5 {
		t.Fatalf("controller side serves %d interfaces, want khi, klbi, kai, ksi, kdi", len(s.Services))
	}
}

func TestNodeSide(t *testing.T) {
	impl, err := nodeSide(context.Background(), provider.Config{"region": "ca-central"})
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := impl.(kai.Announcer); !ok {
		t.Fatalf("%T is no announcer", impl)
	}
	if s := provider.Side(Name, linode.Version, impl); len(s.Services) != 1 {
		t.Fatalf("node side serves %d interfaces, want kai.node alone", len(s.Services))
	}
	for _, c := range []provider.Config{{"dcid": "x"}, {"dcid": "1"}, {"region": "mars-1"}, {"token": "x"}} {
		if _, err := nodeSide(context.Background(), c); err == nil {
			t.Errorf("%v accepted", c)
		}
	}
	if node.ClassSharedIP != linode.ClassSharedIP {
		t.Fatalf("the node side announces %s, the controller side's class is %s", node.ClassSharedIP, linode.ClassSharedIP)
	}
}
