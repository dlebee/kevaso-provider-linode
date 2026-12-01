package linodetest

import "testing"

// A run doesn't keep a Linode on an address of the avoid list: the default one, or
// KEVASO_E2E_AVOID_IPS's (comma- or space-separated; set and empty: none).
func TestAvoidedAddresses(t *testing.T) {
	if !avoided("172.105.97.156") || avoided("172.105.97.157") || avoided("") {
		t.Fatal("the default list")
	}
	t.Setenv("KEVASO_E2E_AVOID_IPS", "10.0.0.1, 10.0.0.2 10.0.0.3")
	for ip, want := range map[string]bool{"10.0.0.1": true, "10.0.0.2": true, "10.0.0.3": true, "172.105.97.156": false} {
		if avoided(ip) != want {
			t.Errorf("%s: avoided %v, want %v", ip, !want, want)
		}
	}
	t.Setenv("KEVASO_E2E_AVOID_IPS", "")
	if avoided("172.105.97.156") {
		t.Error("set and empty: nothing is avoided")
	}
}
