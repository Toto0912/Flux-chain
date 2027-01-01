//go:build dbtest

package httpapi

import (
	"errors"
	"testing"

	"github.com/Toto0912/Flux-chain/panel/internal/engine"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"github.com/Toto0912/Flux-chain/shared/protocol/nft"
)

func TestColdRecoveryAuthority(t *testing.T) {
	x, node, id := confirmAfterReplay(t, "recovery")
	o := nft.OwnerRef{Kind: "forward", ID: id}
	x.online[node] = false
	check := func(st wire.Startup, accepted bool) {
		t.Helper()
		if err := x.authorizeStartup(x.ctx, node, st); (err == nil) != accepted {
			t.Fatal(st.State, accepted, err)
		}
	}
	check(wire.Startup{State: "new"}, false)
	check(wire.Startup{State: "unverified"}, false)
	good := wire.Startup{State: "present", InventoryDigest: "opaque", InstanceID: "inst-1"}
	check(good, true)
	wrong := good
	wrong.InstanceID = "wrong"
	check(wrong, false)
	x.online[node] = true
	info, _ := x.info(node)
	complete := false
	inv := wire.Inventory{Complete: &complete, Instance: "inst-1"}
	if err := x.nftInventory(x.ctx, info, inv); err != nil {
		t.Fatal(err)
	}
	if _, ok := x.recovery.candidates.Load(o); ok {
		t.Fatal("partial inventory led to recovery")
	}
	complete = true
	inv.Instance = "wrong"
	if err := x.nftInventory(x.ctx, info, inv); !errors.Is(err, engine.ErrIdentity) {
		t.Fatal("untrusted inventory", err)
	}
	inv.Instance = "inst-1"
	if err := x.nftInventory(x.ctx, info, inv); err != nil {
		t.Fatal(err)
	}
	if hint, ok := x.recovery.candidates.Load(o); !ok || hint.(recoveryNote).generation != 1 {
		t.Fatal("complete inventory should cause a readback")
	}
	p, e := engine.RecoverySource(x.ctx, x.DB, o, 1, 0)
	if e != nil || len(p.Rows) != 2 {
		t.Fatal(e)
	}
	x.exec("UPDATE engine_resource SET meter_blocked=1 WHERE protocol='tcp'")
	if _, e = engine.RecoverySource(x.ctx, x.DB, o, 1, 0); !errors.Is(e, engine.ErrAccounting) {
		t.Fatal(e)
	}
	x.exec("UPDATE engine_resource SET meter_blocked=0")
	x.exec("UPDATE user_tunnel SET status=0 WHERE user_id=?", x.uid)
	if why, _ := x.recoverOwner(x.ctx, o, 1); why != "" {
		t.Fatal(why)
	}
	if x.int("SELECT status FROM forward WHERE id=?", id) != -2 || x.int("SELECT count(*) FROM forward_operation WHERE forward_id=? AND operation_type='pause'", id) != 1 || x.int("SELECT count(*) FROM engine_operation WHERE operation_kind='lease_recover'") != 0 {
		t.Fatal("restarted revoked grant")
	}
}
