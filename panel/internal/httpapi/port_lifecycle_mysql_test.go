//go:build dbtest

package httpapi

import (
	"context"
	"fmt"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"github.com/Toto0912/Flux-chain/shared/protocol/gost"
	"testing"

	"github.com/Toto0912/Flux-chain/panel/internal/route"
)

func TestChainEntryPromotion(t *testing.T) {
	x := site(t, "port_move")
	n1, n2, n3 := x.nftNode(1), x.nftNode(2), x.nftNode(3)
	chain := Row{"name": "port-safety", "protocol": "tcp", "remoteAddr": "203.0.113.7:1234", "inNodeId": n1, "hops": []route.Hop{{NodeIDs: []int64{n2}}, {NodeIDs: []int64{n3}}}}
	x.adminAPI("forward-chain/create", chain, 0)
	old := x.one("SELECT * FROM forward_chain")
	id := old.I("id")
	chain["id"] = id
	if old.I("in_port") != 11000 {
		t.Fatal("unexpected range")
	}
	for _, n := range []int64{n1, n2, n3} {
		x.adminAPI("node/delete", Row{"id": n}, -1)
	}
	chain["inNodeId"] = n2
	chain["inPort"] = nil // explicitly clear when moving to another entry
	chain["hops"] = []route.Hop{{NodeIDs: []int64{n1}}, {NodeIDs: []int64{n3}}}
	x.adminAPI("forward-chain/update", x.preparedEdit(x.admin, "forward-chain", chain), 0)
	changed := x.one("SELECT * FROM forward_chain")
	if changed.I("in_node_id") != n2 || changed.I("in_port") != 11001 {
		t.Errorf("new entry reused its old relay port: %d", changed.I("in_port"))
	}
	occupied := occupied{}
	occupied.endpoints(changed.S("endpoint_ports_json"))
	if occupied[n1][11000] {
		t.Error("new relay used the old entry port")
	}
	chain["inPort"] = 11000
	chain["remoteAddr"] = "203.0.113.7:1235"
	r, e := chainInput(chain, changed)
	if e != nil {
		t.Fatal(e)
	}
	d, e := definition(x.ctx, x.DB, r)
	if e != nil {
		t.Fatal(e)
	}
	if _, e = prepareChain(x.ctx, x.DB, &d, changed); e == nil {
		t.Error("entry accepted a still-retired port")
	}
	delete(chain, "inPort")
	chain["inNodeId"] = n1
	chain["hops"] = []route.Hop{{NodeIDs: []int64{n3}}}
	chain["protocol"] = "udp"
	x.exec("UPDATE node SET port_end=11002 WHERE id=?", n3)
	pf := x.adminAPI(fmt.Sprintf("forward-chain/preflight?excludeId=%d", id), chain, 0).row()
	if pf.Bool("eligible") {
		t.Error("preflight ignored retired endpoints needed for replacement")
	}
	if x.int("SELECT COUNT(*) FROM chain_cleanup") != 0 || x.int("SELECT COUNT(*) FROM node_port_reservation") != 0 {
		t.Fatal("leaked claims")
	}
}

func TestSharedPortSpace(t *testing.T) {
	x := site(t, "port_claims")
	base := x.rpc
	x.rpc = func(ctx context.Context, n int64, sid, method string, in, out any) error {
		if method == "ConfirmPause" {
			m := Row{}
			for _, name := range in.(gost.PauseServicesRequest).Services {
				m[name] = "stopped"
			}
			return wire.Convert(m, out)
		}
		return base(ctx, n, sid, method, in, out)
	}
	a, b := x.nftNode(1), x.nftNode(2)
	local := x.tunnel("local", a, 0)
	x.grant(local)
	one := Row{"name": "ordinary", "tunnelId": local, "remoteAddr": "[::1]:11000,EDGE.test:8080,192.0.2.1:11001", "strategy": "round"}
	// Self-addresses are a valid input only for administrators. Retain
	// the allocation/loop checks under that role, and check both denials.
	x.member("forward/create", one, -1)
	if x.int("SELECT COUNT(*) FROM forward") != 0 {
		t.Fatal("member used local service")
	}
	x.adminAPI("forward/create", one, 0)
	id := x.int("SELECT id FROM forward")
	if x.int("SELECT in_port FROM forward") != 11002 {
		t.Fatal("local target not skipped")
	}
	one["id"] = id
	one["remoteAddr"] = "127.1.2.3:11002"
	x.previewEdit(x.admin, "forward", one, -1)
	if x.int("SELECT in_port FROM forward") != 11002 || x.one("SELECT remote_addr FROM forward").S("remote_addr") == one.S("remoteAddr") {
		t.Fatal("blocked edit persisted")
	}
	one["remoteAddr"] = "127.0.0.1:11000"
	x.adminAPI("forward/update", x.preparedEdit(x.admin, "forward", one), 0)
	if x.int("SELECT in_port FROM forward") != 11002 {
		t.Fatal("blank port lost current value")
	}
	chain := Row{"name": "chain-01", "inNodeId": b, "protocol": "tcp", "remoteAddr": "192.0.2.2:11000,127.0.0.1:11001", "hops": []route.Hop{{NodeIDs: []int64{a}}}}
	x.adminAPI("forward-chain/create", chain, 0)
	f := x.one("SELECT * FROM forward_chain")
	if f.I("in_port") != 11001 {
		t.Fatal("loopback on different exit or public self-loop")
	}
	x.adminAPI("forward-chain/set-status", Row{"id": f.I("id"), "status": 0}, 0)
	for _, n := range []int64{a, b} {
		x.adminAPI("node/delete", Row{"id": n}, -1)
	}
	chain["id"] = f.I("id")
	chain["inPort"] = 11000
	x.previewEdit(x.admin, "forward-chain", chain, -1)
	if x.int("SELECT in_port FROM forward_chain") != 11001 {
		t.Fatal("invalid edit touched saved chain")
	}
	u, e := ports(x.ctx, x.DB, "forward", id)
	if e != nil || !u[b][11001] || !u[a][11000] || u[a][11002] {
		t.Fatal("same id confused between forward and chain", u, e)
	}
	dual := x.tunnel("dual", a, b)
	x.grant(dual)
	target := Row{"name": "dual-forward", "tunnelId": dual, "remoteAddr": "localhost:11000"}
	x.member("forward/create", target, -1)
	x.adminAPI("forward/create", target, 0)
	f = x.one("SELECT * FROM forward WHERE name='dual-forward'")
	if f.I("in_port") != 11001 || f.I("out_port") != 11002 {
		t.Fatal("tunnel did not respect endpoint and disabled entry reservations", f.I("in_port"), f.I("out_port"))
	}
	x.exec("UPDATE node SET port_end=11002")
	delete(one, "id")
	one["name"] = "full"
	x.adminAPI("forward/create", one, -1)
	if x.int("SELECT COUNT(*) FROM forward") != 2 || x.int("SELECT COUNT(*) FROM node_port_reservation") != 0 {
		t.Fatal("failed allocation leaked")
	}
}
