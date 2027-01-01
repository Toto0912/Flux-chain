//go:build dbtest && frozen199

package httpapi

import (
	"context"
	"github.com/Toto0912/Flux-chain/panel/internal/engine"
	"github.com/Toto0912/Flux-chain/panel/internal/settings"
	"github.com/Toto0912/Flux-chain/panel/internal/store"
	"os"
	"reflect"
	"testing"
)

func TestTransitionHistory(t *testing.T) {
	if os.Getenv("FC_DISPOSABLE_DB") != "1" {
		t.Fatal("requires isolated database")
	}
	ctx := context.Background()
	db, e := store.Open(ctx, settings.Config{Host: "127.0.0.1:3306", User: "fixture", Password: os.Getenv("FC_PASS"), Name: "fresh126", Pool: 5, Zone: store.Shanghai})
	if e != nil {
		t.Fatal(e)
	}
	defer db.Close()
	a := &App{DB: db}
	c := &Call{App: a, Ctx: ctx}
	for _, q := range []struct {
		kind, table string
		n           int
	}{{"forward", "forward", 1}, {"chain", "forward_chain", 2}} {
		task, err := c.One("SELECT * FROM engine_switch WHERE owner_kind=? AND phase='SUCCEEDED' ORDER BY started_at DESC LIMIT 1", q.kind)
		if err != nil {
			t.Fatal(err)
		}
		f, e := c.One("SELECT * FROM "+q.table+" WHERE id=?", task.I("owner_id"))
		if e != nil {
			t.Fatal(e)
		}
		if err = a.engineList(c, q.kind, []Row{f}); err != nil {
			t.Fatal(err)
		}
		t.Log(q.kind, task.I("revision"), f.I("desired_rev"), f.I("confirmed_rev"), f.S("effective_engine"), f.S("engine_operation_phase"))
		card, ok := f["switch_task"].(Row)
		if !ok {
			t.Fatal("missing card")
		}
		list, ok := card["nodes"].([]Row)
		if !ok || len(list) != q.n || card.I("startedAt") != task.I("started_at") || card.I("startedAt") < 1 || card.S("phase") != task.S("phase") || card.Bool("pending") {
			t.Fatal("incomplete trace")
		}
		for _, n := range list {
			name, e := c.One("SELECT name FROM node WHERE id=?", n.I("nodeId"))
			if e != nil || name.S("name") == "" || name.S("name") != n.S("nodeName") || !n.Bool("acknowledged") {
				t.Fatal("incorrect node")
			}
		}
		c.Query = map[string][]string{"operationId": {f.S("engine_operation_id")}}
		v := operationStatus(c)
		if v.Code != 0 {
			t.Fatal(v.Msg)
		}
		if !reflect.DeepEqual(v.Data.(Row)["switchTask"], card) {
			t.Fatal("operation view mismatch")
		}
		t.Logf("legacy %s: %d nodes, startedAt=%d, both views consistent", q.kind, len(list), card.I("startedAt"))
		bad := task.Copy()
		bad["finished_at"] = nil
		if _, e = engine.TransitionRow(bad); e == nil {
			t.Fatal("unfinished unversioned task")
		}
		old := f.Copy()
		delete(old, "switch_task")
		old["desired_rev"] = task.I("revision") + 1
		if e = a.engineList(c, q.kind, []Row{old}); e != nil || old.Has("switch_task") {
			t.Fatal("stale task")
		}
		bad = task.Copy()
		bad["node_details"] = `{"1":{"nodeId":2,"acknowledged":true}}`
		if z, e := engine.TransitionRow(bad); e == nil && len(z.Details.Nodes) > 0 {
			t.Fatal("mismatched node")
		}
		bad["node_details"] = `{"v2Receipts":{"1":{"nodeId":1,"acknowledged":true}}}`
		if z, e := engine.TransitionRow(bad); e != nil || len(z.Details.Nodes) != 1 {
			t.Fatal("v2 task")
		}
	}
}
