package httpapi

import (
	"testing"
	"time"

	"github.com/Toto0912/Flux-chain/shared/protocol/nft"
)

func TestRecoveryFailuresScopedToGeneration(t *testing.T) {
	n := recoveryNote{generation: 7}
	now := time.Unix(1000, 0)
	for i := range 4 {
		n = n.failed(now, "forward", "UNCONFIRMED", false)
		if n.failures != 0 || n.inWindow != 0 {
			t.Fatal(i)
		}
		now = n.due
	}
	for i, wait := range []time.Duration{10 * time.Second, 30 * time.Second, 10 * time.Minute, 5 * time.Minute} {
		n = n.failed(now, "forward", "UNCONFIRMED", true)
		if n.due.Sub(now) != wait || (i == 2) != (n.issue == "CIRCUIT_OPEN") {
			t.Fatal(i, n)
		}
		now = n.due
	}
	var q recoveryQueue
	o := nft.OwnerRef{Kind: "forward", ID: 21}
	q.candidates.Store(o, n)
	q.hint(o, 7)
	q.hint(o, 6)
	if old, _ := q.candidates.Load(o); old != n {
		t.Fatal("discarded active cooldown")
	}
	q.hint(o, 8)
	if next, _ := q.candidates.Load(o); next != (recoveryNote{generation: 8}) {
		t.Fatal("new generation inherited old circuit")
	}
}
