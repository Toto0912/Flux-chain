package httpapi

import (
	"context"
	"testing"

	"github.com/Toto0912/Flux-chain/panel/internal/cutover"
	"github.com/Toto0912/Flux-chain/panel/internal/store"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
)

func TestCutoverReplacementEvidence(t *testing.T) {
	for _, c := range []struct {
		instance, state string
		changed         bool
	}{
		{"approved", "present", false},
		{"approved", "new", false},
		{"different", "present", true},
		{"", "new", true},
		{"", "unverified", false},
	} {
		if changedInstance("approved", c.instance, c.state) != c.changed {
			t.Errorf("instance %q, startup %s", c.instance, c.state)
		}
	}
}

func TestCutoverRequiresOriginalInstance(t *testing.T) {
	// Even with no kernel resources or unreported traffic a fresh machine
	// cannot collect a receipt on behalf of the surveyed machine.
	info := wire.Hello{Session: wire.Session{NodeID: 1}, Agent: store.BuildID, Startup: wire.Startup{State: "new", Survey: &wire.Survey{}}}
	if reason, err := cutover.Check(context.Background(), nil, info); err != nil || reason != "ORIGINAL_INSTANCE_REQUIRED" {
		t.Fatal("clean replacement allowed during migration", reason, err)
	}
}
