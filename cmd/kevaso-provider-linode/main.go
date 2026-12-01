// Command kevaso-provider-linode is Kevaso's Linode provider: one binary with both sides of the
// Provider (provider.yaml). kevasod runs each side as a hardened systemd unit:
//
//	kevaso-provider-linode controller --socket /run/kevaso/providers/linode/controller.sock --config FILE
//	kevaso-provider-linode node       --socket /run/kevaso/providers/linode/node.sock       --config FILE
//
// The controller side serves KHI, KLBI, KAI's addresses, KSI (linode-block) and KDI, calling the
// Linode API with the token from the Provider's secret (its key token, which systemd hands to that
// side alone: never argv or the environment). The node side, on every worker, is KAI's announcer:
// it announces shared IPs over BGP and holds no token.
//
// FILE is the Provider's spec.config, every value a string (Keys).
package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"sort"
	"strconv"
	"strings"

	"kevaso.com/core/sdk/provider"
	"kevaso.com/provider-linode/linode"
	"kevaso.com/provider-linode/node"
)

// Name is the provider's name (its Provider's metadata.name, and the side's in GetInfo).
const Name = "linode"

// TokenKey is the key of the Provider's secret that holds the Linode API token.
const TokenKey = "token"

// Keys are the spec.config keys it reads: tags and labelPrefix (controller side), region and dcid
// (node side). Both sides get the whole config, so both know every key.
var Keys = map[string]string{
	"tags":        "comma-separated tags for everything it creates, besides kevaso",
	"labelPrefix": `replaces "kvo-" at the start of the labels of the volumes and NodeBalancers it creates`,
	"region":      "the workers' Linode region, for the BGP route servers when kevasod doesn't say the host's",
	"dcid":        "the BGP data-center ID of the route servers (overrides region)",
}

func main() {
	if len(os.Args) == 2 && os.Args[1] == "version" {
		fmt.Println(linode.Version)
		return
	}
	provider.Main(Name, linode.Version, provider.Sides{Controller: controller, Node: nodeSide})
}

// check refuses a key it doesn't know (a misspelling would otherwise go unnoticed).
func check(c provider.Config) error {
	var unknown []string
	for k := range c {
		if _, ok := Keys[k]; !ok {
			unknown = append(unknown, k)
		}
	}
	if len(unknown) > 0 {
		sort.Strings(unknown)
		known := make([]string, 0, len(Keys))
		for k := range Keys {
			known = append(known, k)
		}
		sort.Strings(known)
		return fmt.Errorf("spec.config: unknown %s (known: %s)", strings.Join(unknown, ", "), strings.Join(known, ", "))
	}
	return nil
}

// settings are the controller side's settings from spec.config.
func settings(c provider.Config) (linode.Config, error) {
	if err := check(c); err != nil {
		return linode.Config{}, err
	}
	var cfg linode.Config
	for _, t := range strings.Split(c["tags"], ",") {
		if t = strings.TrimSpace(t); t != "" {
			cfg.Tags = append(cfg.Tags, t)
		}
	}
	cfg.LabelPrefix = c["labelPrefix"]
	return cfg, nil
}

// controller is the controller side: the Linode API, with the token of the Provider's secret.
func controller(_ context.Context, c provider.Config) (any, error) {
	cfg, err := settings(c)
	if err != nil {
		return nil, err
	}
	token, err := provider.Credential(TokenKey)
	if errors.Is(err, provider.ErrNoCredential) {
		return nil, errors.New("no Linode token: the Provider's secretRef names a Secret in kevaso-system with the key token " +
			"(kvo create secret linode -n kevaso-system --from-file token=FILE)")
	}
	if err != nil {
		return nil, err
	}
	t := strings.TrimSpace(string(token))
	if t == "" {
		return nil, errors.New("the Linode token (the Provider's secret, key token) is empty")
	}
	return linode.New(t, cfg), nil
}

// nodeSide is the node side: KAI's announcer, over BGP until the side stops.
func nodeSide(ctx context.Context, c provider.Config) (any, error) {
	if err := check(c); err != nil {
		return nil, err
	}
	id := 0
	if s := c["dcid"]; s != "" {
		n, err := strconv.Atoi(s)
		if err != nil || n <= 1 {
			return nil, fmt.Errorf("spec.config dcid %q: a Linode BGP data-center ID (a number, e.g. 15)", s)
		}
		id = n
	}
	if r := c["region"]; r != "" && id == 0 && node.DCIDs[r] == 0 {
		return nil, fmt.Errorf("spec.config region %q: no BGP data-center ID for it (set dcid)", r)
	}
	return node.New(ctx, id, c["region"], log.Printf), nil
}
