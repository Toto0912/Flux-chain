//go:build dbtest

package httpapi

import (
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/Toto0912/Flux-chain/panel/internal/engine"
	"github.com/Toto0912/Flux-chain/panel/internal/route"
	"github.com/Toto0912/Flux-chain/shared/protocol/nft"
)

func (x *testSite) nftNode(n int) int64 {
	ip := fmt.Sprintf("192.0.2.%d", n)
	id := x.node(fmt.Sprintf("nft-%d", n), ip).I("id")
	x.exec("UPDATE node SET nft_enabled=1,nft_admin_state='READY',nft_policy_epoch=1 WHERE id=?", id)
	i, _ := x.info(id)
	live := nft.CapabilityReport{SessionID: i.ID, NodeID: id, BootID: "boot", NetNS: "test-net", InstanceID: fmt.Sprint("inst-", n), State: "READY", CapabilityRevision: 1, ActiveVerified: true, LocalAddresses: []string{ip, "192.0.2.77"},
		Features:      nft.FeatureSupport{NAT: true, IPv4: true, IPv4Forwarding: true, NamedCounter: true, CtMark: true, TimedSet: true, DirectionMatch: true, NumgenInc: true, NumgenRandom: true, Conntrack: true, FibLocal: true, ConcatMap: true, ObjRefMap: true, VMap: true, ProtocolBlockIPv4: true},
		ProtocolState: nft.ProtocolState{Status: "applied", Revision: 1}}
	if !x.recordCapability(i, live) {
		x.t.Fatal("missing active capability")
	}
	return id
}
func TestPreflight(t *testing.T) {
	x := site(t, "preflight")
	var ns []int64
	for i := 1; i <= 5; i++ {
		ns = append(ns, x.nftNode(i))
	}
	tid := x.tunnel("nft-forward", ns[0], 0)
	b := Row{"remoteAddr": "example.test:443", "strategy": "fifo", "tunnelId": tid, "inPort": 17001}
	no := x.member("forward/preflight", b, 0).row()
	if no.Bool("eligible") || strings.Contains(route.Encode(no), "nft-1") || strings.Contains(route.Encode(no), "192.0.2.") {
		t.Fatal("disclosure", no)
	}
	x.grant(tid)
	yes := x.member("forward/preflight", b, 0).row()
	if !yes.Bool("eligible") || !yes.Bool("requiresDomain") || strings.Contains(route.Encode(yes), "nodeId") || strings.Contains(route.Encode(yes), "192.0.2.") {
		t.Fatal("grant", yes)
	}
	id := x.rule(tid, "existing", 17001)
	path := fmt.Sprint("forward/preflight?excludeId=", id)
	if x.member("forward/preflight", b, 0).row().Bool("eligible") || !x.member(path, b, 0).row().Bool("eligible") {
		t.Fatal("wrong port owner")
	}
	x.exec("UPDATE forward SET interface_name='eth1' WHERE id=?", id)
	if x.adminAPI(path, b, 0).row().Bool("eligible") {
		t.Fatal("ignored stored interface")
	}
	x.exec("UPDATE forward SET interface_name=NULL WHERE id=?", id)
	x.exec("UPDATE user_tunnel SET speed_id=6 WHERE user_id=?", x.uid)
	if x.adminAPI(path, b, 0).row().Bool("eligible") || x.member(path, b, 0).row().Bool("eligible") {
		t.Fatal("ignored owner limit")
	}
	x.exec("UPDATE forward SET user_id=1 WHERE id=?", id)
	x.member(path, b, 403)
	x.exec("UPDATE user_tunnel SET speed_id=NULL WHERE user_id=?", x.uid)
	b["tunnelId"] = x.tunnel("double", ns[0], ns[4])
	if x.adminAPI("forward/preflight", b, 0).row().Bool("eligible") {
		t.Fatal("accepted dual")
	}
	ch := Row{"protocol": "udp", "inNodeId": ns[0], "strategy": "latency", "remoteAddr": "192.0.2.25:333,192.0.2.26:333", "hops": []route.Hop{{NodeIDs: ns[1:3]}, {NodeIDs: ns[3:]}}}
	r := x.adminAPI("forward-chain/preflight", ch, 0).row()
	if !r.Bool("eligible") || r.I("portCost") != 13 || r.I("probeCost") != 6 {
		t.Fatal(r)
	}
	c, _ := x.live(ns[4])
	x.exec("UPDATE node SET nft_exit_ip='192.0.2.77' WHERE id=?", ns[4])
	data, err := chainInput(Row{"name": "test", "protocol": "udp", "chainEngine": "nftables", "inNodeId": ns[0], "remoteAddr": "192.0.2.25:333", "hops": ch["hops"]}, nil)
	if err != nil {
		t.Fatal(err)
	}
	d, _ := definition(x.ctx, x.DB, data)
	pf := x.chainCheck(d)
	if !pf.current(x.App) {
		t.Fatal("check should pass", pf)
	}
	c.LocalAddresses = c.LocalAddresses[:1]
	c.CapabilityRevision++
	info, _ := x.info(ns[4])
	x.recordCapability(info, c.CapabilityReport)
	if pf.current(x.App) || x.adminAPI("forward-chain/preflight", ch, 0).row().Bool("eligible") {
		t.Fatal("accepted missing egress IP")
	}
	if n := x.int("SELECT COUNT(*) FROM node_port_reservation"); n != 0 {
		t.Fatalf("preflight wrote %d reservations", n)
	}
}

func TestAtomicPortClaims(t *testing.T) {
	x := site(t, "ports")
	for attempt := 0; attempt < 8; attempt++ {
		launch := make(chan struct{})
		done := make(chan error, 2)
		for i := int64(1); i <= 2; i++ {
			go func() {
				<-launch
				done <- x.DB.Tx(x.ctx, func(tx *sql.Tx) error {
					op := fmt.Sprintf("op-fwd-%d-1", i)
					if e := engine.Reserve(x.ctx, tx, nft.OwnerRef{ID: i, Kind: "forward"}, op, engine.Ports{1: {int(14000 + i)}, 2: {17201}}, millis()); e != nil {
						return e
					}
					if _, err := tx.Exec("INSERT INTO engine_usage_binding(binding_id,node_id,owner_id,owner_kind) VALUES(?,1,?,'forward')", op, i); err != nil {
						return err
					}
					return engine.ConfirmPorts(x.ctx, tx, op, millis())
				})
			}()
		}
		close(launch)
		errorsN := 0
		for j := 0; j < 2; j++ {
			if e := <-done; e != nil {
				if !errors.Is(e, engine.ErrOccupied) {
					t.Fatal(e)
				}
				errorsN++
			}
		}
		if errorsN != 1 || x.int("SELECT COUNT(*) FROM node_port_reservation") != 2 || x.int("SELECT COUNT(*) FROM engine_usage_binding WHERE settlement_status='ACTIVE'") != 1 {
			t.Fatal("conflict leaked resources")
		}
		owner := x.int("SELECT owner_id FROM node_port_reservation WHERE node_id=2")
		op := fmt.Sprintf("op-fwd-%d-2", owner)
		claim := func(tx *sql.Tx) error {
			return engine.Reserve(x.ctx, tx, nft.OwnerRef{ID: owner, Kind: "forward"}, op, engine.Ports{2: {17201, 17202}}, millis())
		}
		if e := x.DB.Tx(x.ctx, claim); e != nil {
			t.Fatal(e)
		}
		if e := x.DB.Tx(x.ctx, func(tx *sql.Tx) error { return engine.AbortPorts(x.ctx, tx, op) }); e != nil {
			t.Fatal(e)
		}
		if x.int("SELECT COUNT(*) FROM node_port_reservation WHERE phase='ACTIVE' AND resource_ref IS NULL") != 2 || x.int("SELECT COUNT(*) FROM node_port_reservation WHERE port=17202") != 0 {
			t.Fatal("rollback damaged incumbent")
		}
		x.exec("UPDATE node_port_reservation SET phase='DRAINING' WHERE node_id=2")
		if e := x.DB.Tx(x.ctx, claim); !errors.Is(e, engine.ErrOccupied) {
			t.Fatal("draining port reused", e)
		}
		x.exec("DELETE FROM node_port_reservation")
		x.exec("DELETE FROM engine_usage_binding")
	}
}
