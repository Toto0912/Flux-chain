//go:build dbtest

package httpapi

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/Toto0912/Flux-chain/panel/internal/cutover"
	"github.com/Toto0912/Flux-chain/panel/internal/store"
)

func TestActivationWriterIsExclusiveUnderParallelChecks(t *testing.T) {
	x := site(t, "takeover")
	w, err := store.Exclusive(x.ctx, x.DB)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	if other, e := store.Exclusive(x.ctx, x.DB); e == nil {
		other.Close()
		t.Fatal("second writer admitted")
	}
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			for j := 0; j < 24; j++ {
				if e := w.Check(x.ctx); e != nil {
					t.Error("lost the lock while verifying independent rules", e)
					return
				}
			}
		}()
	}
	close(start)
	wg.Wait()
	ctx, stop := context.WithCancel(x.ctx)
	stop()
	if w.Check(ctx) == nil {
		t.Fatal("cancelled request accepted")
	}
	if w.Check(x.ctx) != nil {
		t.Fatal("cancelled request released the lock")
	}
	ctx2, cancel := context.WithTimeout(x.ctx, time.Second)
	defer cancel()
	if n, e := store.Scalar(ctx2, x.DB, "SELECT GET_LOCK(CONCAT('fc2:',SHA1(DATABASE())),0)"); e != nil || n != 0 {
		t.Fatalf("writer was not exclusive, result %d err %v", n, e)
	}
	if w.Check(x.ctx) != nil {
		t.Fatal("second lock claim changed ownership")
	}
}

func TestLegacyStopsAreRecognizedBeforeAnyWrite(t *testing.T) {
	x := site(t, "legacy_stop")
	node := x.node("entry", "192.0.2.7").I("id")
	tid := x.tunnel("test", node, 0)
	x.grant(tid)
	id := x.rule(tid, "expired", 21000)
	x.exec("UPDATE forward SET status=-2 WHERE id=?", id)
	x.exec(`INSERT INTO forward_operation(forward_id, token, target_tunnel, old_entry, old_name,new_entry,new_name,remaining,operation_type,rule_name)
 VALUES(990, 'sample-token',?,?,'990_1_0',?,'990_1_0',3,'deploy','detached')`, tid, node, node)
	x.exec(`INSERT INTO forward_chain(id,name,in_node_id,in_port,target_host,target_port,hops_json,paths_json,endpoint_ports_json,created_time,updated_time,chain_engine,effective_engine) VALUES(991,'pause during upgrade',?,21002,'192.0.2.8',443,'[]','[]','{}',1,1,'nftables','nftables')`, node)
	x.exec(`INSERT INTO chain_cleanup(chain_id,kind,resources) VALUES(991,'pause','[]')`)
	review := func() *assessment {
		q := &assessment{Report: &cutover.Report{Nodes: []cutover.NodeView{{ID: node}}}, groups: map[string]cutover.Group{
			groupKey("forward", id): {Kind: "forward", ID: id, Engine: "gost", Step: "review", Nodes: []int64{node}},
			"chain:991":             {Kind: "chain", ID: 991, Engine: "nftables", Enabled: true, Step: "review", Nodes: []int64{node}},
		}}
		if err := x.checkLegacyTasks(x.ctx, q); err != nil {
			t.Fatal(err)
		}
		return q
	}
	q := review()
	if len(q.Blockers) != 0 || len(q.groups) != 3 || q.groups["chain:991"].Enabled || q.groups["forward:990"].Enabled || q.groups["forward:990"].Name != "detached" {
		t.Fatalf("unexpected review: %v / %+v", q.Blockers, q.groups)
	}
	if x.int("SELECT COUNT(*) FROM chain_cleanup WHERE kind='pause'") != 1 || x.int("SELECT COUNT(*) FROM forward_operation WHERE operation_type='deploy'") != 1 {
		t.Fatal("read-only review changed journals")
	}
	x.exec("UPDATE forward_operation SET old_name='988_1_0' WHERE forward_id=990")
	if len(review().Blockers) == 0 {
		t.Fatal("accepted a service owned by a different rule")
	}
	x.exec("UPDATE forward_operation SET old_name=new_name WHERE forward_id=990")
	x.exec("UPDATE forward SET status=-3 WHERE id=?", id)
	if len(review().Blockers) == 0 {
		t.Fatal("legacy deploy was interpreted as a stop")
	}
	x.exec("UPDATE forward SET status=-2 WHERE id=?", id)
	if _, issue := x.advanceTransfer(x.ctx, q.groups["forward:990"], nil); issue != "" {
		t.Fatal(issue)
	}
	if x.int("SELECT COUNT(*) FROM forward_operation WHERE forward_id=990") != 0 {
		t.Fatal("detached service not cleaned")
	}
	if _, issue := x.advanceTransfer(x.ctx, q.groups["chain:991"], nil); issue != "" {
		t.Fatal(issue)
	}
	if x.int("SELECT status FROM forward_chain WHERE id=991") != 0 || x.int("SELECT count(*) FROM chain_cleanup") != 0 {
		t.Fatal("chain could reactivate after legacy pause")
	}
}

func TestTransferRechecksPublishedGenerationWithoutLegacyRecovery(t *testing.T) {
	x, node, id := confirmAfterReplay(t, "transfer_readback")
	x.managed = true
	x.Control = &cutover.Control{}
	x.rpc = func(_ context.Context, _ int64, _, method string, _, _ any) error {
		t.Fatal("unexpected legacy recovery during takeover", method)
		return nil
	}
	g := cutover.Group{Kind: "forward", ID: id, Enabled: true, Step: "verified", Engine: "nftables", Nodes: []int64{node}}
	step, issue := x.advanceTransfer(x.ctx, g, nil)
	if step != "publishing" || issue != "LEASE_UNCONFIRMED" && issue != "METER_UNCONFIRMED" {
		t.Fatal("must wait for the current grant and meter", step, issue)
	}
	if x.int("SELECT COUNT(*) FROM forward WHERE id=? AND desired_rev=1 AND confirmed_rev=1", id) != 1 {
		t.Fatal("rechecking a published rule changed the approved generation")
	}
}
