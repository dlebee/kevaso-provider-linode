package linode

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"kevaso.com/core/sdk/ksi"
)

// linode-block takes no parameters: a StorageClass that gives it some is refused, not ignored.
func TestBlockTakesNoParameters(t *testing.T) {
	_, p := newFakeAPI(t)
	v := ksi.Volume{Class: ClassBlock, ID: "u1/data", Name: "data", SizeBytes: 10 << 30, Region: "ca-central",
		Parameters: json.RawMessage(`{"size": "fast"}`)}
	if _, err := p.EnsureVolume(context.Background(), v); err == nil || !strings.Contains(err.Error(), "takes no parameters") {
		t.Fatalf("parameters: %v", err)
	}
	v.Parameters = json.RawMessage(`{}`)
	if _, err := p.EnsureVolume(context.Background(), v); err != nil {
		t.Fatalf("none: %v", err)
	}
}
