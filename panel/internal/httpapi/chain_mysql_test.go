//go:build dbtest

package httpapi

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Toto0912/Flux-chain/panel/internal/permission"
	"github.com/Toto0912/Flux-chain/panel/internal/route"
	"github.com/Toto0912/Flux-chain/panel/internal/session"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"github.com/Toto0912/Flux-chain/shared/protocol/gost"
)

// A pending switch is revisited every second. A stop submitted during that
// short inspection must still supersede nft-deploy before the node returns.
func TestChainStopDuringSwitchRecheck(t *testing.T) {
	x := site(t, "chain_cancel")
	from := x.node("entry", "192.0.2.14").I("id")
	to := x.node("exit", "192.0.2.15").I("id")
	for i, action := range []string{"set-status", "delete"} {
		t.Run(action, func(t *testing.T) {
			s := *x
			s.t = t
			b := Row{"name": action, "inNodeId": from, "inPort": 21480 + i, "protocol": "udp",
				"targetHost": "192.0.2.16", "targetPort": 443, "hops": []route.Hop{{NodeIDs: []int64{to}}}}
			s.adminAPI("forward-chain/create", b, 0)
			id := s.int("SELECT id FROM forward_chain WHERE name=?", action)
			s.exec("INSERT INTO chain_cleanup(chain_id,kind,resources) VALUES(?,'nft-deploy','[]')", id)
			entered, release := make(chan struct{}), make(chan struct{})
			done := make(chan error, 1)
			s.nftChainRecovery = func(ctx context.Context, f, j Row) error {
				if f.I("id") != id || j.S("kind") != "nft-deploy" {
					return fmt.Errorf("wrong journal")
				}
				close(entered)
				select {
				case <-release:
				case <-ctx.Done():
				}
				return session.ErrUnknown
			}
			go func() { done <- s.chainCleanup(s.ctx) }()
			select {
			case <-entered:
			case err := <-done:
				t.Fatal("missed reconciliation", err)
			case <-time.After(2 * time.Second):
				t.Fatal("reconciliation did not start")
			}
			time.AfterFunc(120*time.Millisecond, func() { close(release) })
			defer func() {
				if err := <-done; err != nil {
					t.Error(err)
				}
			}()
			s.adminAPI("forward-chain/"+action, Row{"id": id, "status": 0}, 0)
			if s.int("SELECT COUNT(*) FROM chain_cleanup WHERE chain_id=?", id) != 0 {
				t.Fatal("pending deployment could still be resumed")
			}
			if action == "delete" {
				if s.int("SELECT COUNT(*) FROM forward_chain WHERE id=?", id) != 0 {
					t.Fatal("deleted chain remains")
				}
			} else if s.int("SELECT status FROM forward_chain WHERE id=?", id) != 0 {
				t.Fatal("pause not committed")
			}
		})
	}
}

func TestChainCoordination(t *testing.T) {
	x := site(t, "chain")
	var nodes []int64
	for n := 1; n <= 5; n++ {
		nodes = append(nodes, x.node(fmt.Sprint("node-", n), fmt.Sprintf("192.0.2.%d", n)).I("id"))
	}
	b := Row{"name": "multi", "inNodeId": nodes[0], "inPort": 21001, "targetHost": "game.test", "targetPort": 8848, "protocol": "tcp", "hops": []route.Hop{{NodeIDs: nodes[1:3]}, {NodeIDs: nodes[3:]}}, "probePlan": "full"}
	x.member("forward-chain/create", b, 403)
	x.adminAPI("forward-chain/create", b, 0)
	f := x.one("SELECT * FROM forward_chain WHERE name='multi'")
	id := f.I("id")
	b["id"] = id
	if f.S("strategy") != "fifo" || f.I("probe_interval_ms") != 300000 || f.I("probe_timeout_ms") != 3000 || f.I("switch_threshold_ms") != 1000 {
		t.Fatal("normalization", f)
	}
	// A lost ingress receipt cannot promote the selected path, even though
	// every new section has been positively measured.
	var lose, missing atomic.Bool
	var calls atomic.Int32
	var current atomic.Int64
	var wait, ready chan struct{}
	var once sync.Once
	x.rpc = func(ctx context.Context, node int64, sid, method string, in, out any) error {
		switch method {
		case "PrepareChainSegmentV1", "ProbeChainSegmentV1":
			calls.Add(1)
			if wait != nil {
				once.Do(func() { close(ready) })
				select {
				case <-wait:
				case <-ctx.Done():
					return ctx.Err()
				}
			}
			q := in.(wire.SegmentCommand)
			return wire.Convert(wire.SegmentReply{ChainID: id, DeploymentID: q.DeploymentID, RoundID: q.RoundID, EdgeID: q.EdgeID, State: "UP", LatencyMS: route.Num(3), Ticket: "fixture"}, out)
		case "TcpPing":
			arg := in.(wire.TcpPingRequest)
			down := strings.HasSuffix(arg.Chain, "_0")
			return wire.Convert(wire.TcpPingResponse{Success: !down, AverageTime: 20}, out)
		case "UpdateService":
			if node == nodes[0] {
				current.Add(1)
				if missing.CompareAndSwap(true, false) {
					return &wire.RemoteError{Kind: "missing"}
				}
				if lose.CompareAndSwap(true, false) {
					return session.ErrUnknown
				}
			}
		}
		return nil
	}
	run := func() string {
		x.routes.submit(id, true)
		p := x.routes.pop()
		if p == nil {
			t.Fatal("not scheduled")
		}
		x.routes.execute(p)
		return x.routes.manual[id].S("state")
	}
	lose.Store(true)
	if state := run(); state != "FAILED" || current.Load() != 1 || x.one("SELECT kind FROM chain_cleanup WHERE chain_id=?", id).S("kind") != "probe" {
		t.Fatal(state)
	}
	if x.int("SELECT selected_path_index FROM forward_chain WHERE id=?", id) != 0 {
		t.Fatal("unconfirmed path saved")
	}
	if err := x.reconcileChain(x.ctx, id); err != nil || current.Load() != 2 || x.int("SELECT COUNT(*) FROM chain_cleanup") != 0 {
		t.Fatal("no repair", err)
	}
	lose.Store(true)
	if run() != "FAILED" {
		t.Fatal("ambiguous switch")
	}
	missing.Store(true)
	if err := x.reconcileChain(x.ctx, id); err != nil || x.one("SELECT kind FROM chain_cleanup WHERE chain_id=?", id).S("kind") != "repair" {
		t.Fatal("no recovery after node lost its entry", err)
	}
	if err := x.reconcileChain(x.ctx, id); err != nil || x.int("SELECT COUNT(*) FROM chain_cleanup") != 0 {
		t.Fatal("entry repair failed", err)
	}
	if run() != "SWITCHED" {
		t.Fatal(x.routes.manual[id])
	}
	selected := x.int("SELECT selected_path_index FROM forward_chain WHERE id=?", id)
	if selected == 0 {
		t.Fatal("old path retained")
	}
	top := x.adminAPI("forward-chain/topology", Row{"id": id}, 0).row()
	if top.S("state") != "READY" || top.S("snapshotId") == "" {
		t.Fatal(top)
	}
	previous := x.routes.cache[id]
	b["name"] = "renamed"
	x.adminAPI("forward-chain/update", x.preparedEdit(x.admin, "forward-chain", b), 0)
	renamed := x.adminAPI("forward-chain/topology", Row{"id": id}, 0).row()
	if renamed.S("snapshotId") != top.S("snapshotId") || renamed.I("finishedAt") != top.I("finishedAt") ||
		x.routes.cache[id].sampled != previous.sampled || x.routes.cache[id].updated <= previous.updated {
		t.Fatal("display edit discarded or refreshed the measurement", renamed)
	}
	// Same generation with a missing segment feature: no legacy fallback.
	original := x.info
	x.info = func(n int64) (session.Info, bool) {
		i, on := original(n)
		if n == nodes[3] {
			i.Hello.Features = slices.DeleteFunc(i.Hello.Features, func(k string) bool { return k == "chainSegmentProbeV1" })
		}
		return i, on
	}
	count := calls.Load()
	if state := run(); state != "FAILED" || calls.Load() != count {
		t.Fatal("untrusted evidence", state)
	}
	x.info = original
	x.adminAPI("forward-chain/topology", Row{"id": id, "snapshotId": top.S("snapshotId")}, -1)
	wait = make(chan struct{})
	ready = make(chan struct{})
	req := Row{"id": id}
	for j := 0; j < 3; j++ {
		x.adminAPI("forward-chain/probe", req, 0)
	}
	if len(x.routes.queue) != 1 {
		t.Fatal("manual queue duplicated")
	}
	p := x.routes.pop()
	done := make(chan struct{})
	go func() { defer close(done); x.routes.execute(p) }()
	select {
	case <-ready:
	case <-time.After(3 * time.Second):
		t.Fatal("probe not started")
	}
	if x.adminAPI("forward-chain/probe", req, 0).row().S("state") != "RUNNING" {
		t.Fatal("manual status")
	}
	b["targetHost"] = "new.test"
	b["remoteAddr"] = route.Addr("new.test", int(b.I("targetPort")))
	x.adminAPI("forward-chain/update", x.preparedEdit(x.admin, "forward-chain", b), 0)
	close(wait)
	<-done
	updated := x.one("SELECT * FROM forward_chain WHERE id=?", id)
	if updated.S("target_host") != "new.test" || updated.I("last_probe_time") != 0 || updated.I("selected_path_index") != selected || x.routes.cache[id] != nil {
		t.Fatal("old probe escaped cancellation")
	}
	wait = nil
	if state := run(); state != "KEPT" {
		t.Fatal(state)
	}
	x.routes.submit(id, false)
	auto := x.routes.pop()
	if auto == nil || auto.manual || x.routes.manual[id].S("state") != "KEPT" {
		t.Fatal("manual status lost while automatic cycle was starting")
	}
	x.routes.execute(auto)
	if _, exists := x.routes.manual[id]; exists {
		t.Fatal("manual status outlived next automatic cycle")
	}
	// Session replacement invalidates a live snapshot even if the row is unchanged.
	snapshot := x.adminAPI("forward-chain/topology", req, 0).row().S("snapshotId")
	if snapshot == "" {
		t.Fatal("missing replacement snapshot")
	}
	x.info = func(n int64) (session.Info, bool) {
		i, on := original(n)
		if n == nodes[4] {
			i.ID = "new-session"
		}
		return i, on
	}
	x.adminAPI("forward-chain/topology", Row{"id": id, "snapshotId": snapshot}, -1)
	x.info = original
	x.exec("INSERT INTO chain_cleanup(chain_id,kind,resources) VALUES(?,'repair','[]')", id)
	x.adminAPI("forward-chain/delete", req, 409)
	x.adminAPI("forward-chain/set-status", Row{"id": id, "status": 0}, 409)
	if task := x.one("SELECT kind FROM chain_cleanup WHERE chain_id=?", id); task.S("kind") != "repair" {
		t.Fatal("overwrote an active repair")
	}
	x.exec("DELETE FROM chain_cleanup WHERE chain_id=?", id)
	if !x.chains.claim(id) {
		t.Fatal("claim unavailable")
	}
	x.adminAPI("forward-chain/delete", req, 409)
	x.chains.release(id)
	if !x.chains.claimBackground(id) {
		t.Fatal("probe claim unavailable")
	}
	timer := time.AfterFunc(40*time.Millisecond, func() { x.chains.release(id) })
	defer timer.Stop()
	x.adminAPI("forward-chain/delete", req, 0)
	if x.int("SELECT COUNT(*) FROM node_port_reservation WHERE owner_kind='chain'") != 0 {
		t.Fatal("leaked ports")
	}
}

func TestProbeEntryRotation(t *testing.T) {
	x := site(t, "probe_rotation")
	in := x.node("entry", "192.0.2.11")
	out := x.node("exit", "192.0.2.12")
	entry := in.I("id")
	x.adminAPI("forward-chain/create", Row{"name": "udp", "inNodeId": entry,
		"inPort": 22301, "protocol": "udp", "probeMode": "udp_stun",
		"targetHost": "192.0.2.16", "targetPort": 443,
		"hops": []route.Hop{{NodeIDs: []int64{out.I("id")}}},
	}, 0)
	id := x.int("SELECT id FROM forward_chain WHERE name='udp'")
	layout := func() route.Layout {
		v, err := loadLayout(x.ctx, x.DB, x.one("SELECT * FROM forward_chain WHERE id=?", id))
		if err != nil {
			t.Fatal(err)
		}
		return v
	}
	deployed := layout().StunKey()
	x.permissions.Connected = func(n int64) (wire.Site, string, bool) {
		info, on := x.info(n)
		return wire.Site{NodeID: n, InstallationID: "lab", InstanceID: fmt.Sprint("probe-", n)}, info.ID, on
	}
	members := func(rev int64) *publication {
		p := &publication{Op: wire.ID(), Revision: rev}
		if err := x.chainMembers(layout(), p, rev); err != nil {
			t.Fatal(err)
		}
		return p
	}
	var prior []permission.Target
	for _, m := range members(1).Members {
		prior = append(prior, m.Target)
	}
	r := x.adminAPI("node/update", Row{"id": in.I("id"), "rotateSecret": true}, -1)
	if !strings.Contains(Row(r).S("msg"), "UDP") || layout().StunKey() != deployed {
		t.Fatal("active probe key changed")
	}
	oldRPC := x.rpc
	x.rpc = func(ctx context.Context, node int64, session, method string, req, reply any) error {
		if method == "ResumeService" {
			return wire.Convert(map[string]string{"status": "resumed"}, reply)
		}
		if method == "ConfirmPause" {
			states := map[string]string{}
			for _, name := range req.(gost.PauseServicesRequest).Services {
				states[name] = "stopped"
			}
			return wire.Convert(states, reply)
		}
		return oldRPC(ctx, node, session, method, req, reply)
	}
	x.adminAPI("forward-chain/set-status", Row{"id": id, "status": 0}, 0)
	x.adminAPI("node/update", Row{"id": in.I("id"), "rotateSecret": true}, 0)
	x.adminAPI("forward-chain/set-status", Row{"id": id, "status": 1}, 0)
	// Production builds the publication on resume. Its probe listener
	// must be replaced rather than reused after the key has changed.
	if layout().StunKey() == deployed || members(2).reuse(prior, 2, 1) {
		t.Fatal("stale probe reused after rotation")
	}

	// A paused service may retain its authenticator throughout publication.
	// A new exit secret must not collide with that name on resume or rollback.
	exit := out.I("id")
	assertRelay := func(rev int64) string {
		t.Helper()
		name := layout().Auther(exit)
		for _, member := range members(rev).Members {
			if member.Target.Scope.Object.Role == "exit" {
				b := member.Config
				if len(b.Authers) != 1 || b.Authers[0].Name != name || b.Services[0].Handler.Auther != name ||
					!validResource(id, route.Resource{Node: exit, Kind: "auth", Name: name}) {
					t.Fatal("relay, journal and authenticator disagree")
				}
				return name
			}
		}
		t.Fatal("missing exit")
		return ""
	}
	old := assertRelay(3)
	if old != assertRelay(4) {
		t.Fatal("unchanged credentials got a new name")
	}
	x.managed = true
	x.adminAPI("node/update", Row{"id": out.I("id"), "rotateSecret": true}, 0)
	if next := assertRelay(5); next == old {
		t.Fatal("new credential would overwrite the previous generation")
	}
	legacy := fmt.Sprintf("fc_auth_%d_%d", id, exit)
	if !validResource(id, route.Resource{Node: exit, Kind: "auth", Name: legacy}) ||
		validResource(id, route.Resource{Node: entry, Kind: "auth", Name: old}) ||
		validResource(id, route.Resource{Node: exit, Kind: "auth", Name: legacy + "_other"}) {
		t.Fatal("unexpected cleanup ownership")
	}
}
