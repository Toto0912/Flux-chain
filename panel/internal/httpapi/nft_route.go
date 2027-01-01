package httpapi

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"

	"github.com/Toto0912/Flux-chain/panel/internal/engine"
	"github.com/Toto0912/Flux-chain/panel/internal/route"
	"github.com/Toto0912/Flux-chain/panel/internal/store"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"github.com/Toto0912/Flux-chain/shared/protocol/nft"
)

// Repoint only the entry pair. All suffixes (including per-target ports
// for latency routing) were installed by the confirmed deployment.
var errColdEntry = errors.New("route entry awaits recovery")

type routeChoice struct {
	Step                string
	Rev, Epoch, Started int64
	Index               int
	Target              string
	Paths               []route.Path
}

func (a *App) choosePath(ctx context.Context, b *probeCycle, idx int, target string, paths []route.Path) error {
	if !b.current() {
		return store.ErrConflict
	}
	choice := routeChoice{wire.ID(), b.state.rev, b.Rule.I("policy_epoch"), b.state.started, idx, target, paths}
	job, q, peer, deadline, e := a.choiceRequest(ctx, b.Rule, choice, nil)
	if e != nil {
		return e
	}
	if !b.current() {
		return store.ErrConflict
	}
	e = a.DB.Tx(ctx, func(tx *sql.Tx) error {
		if e := lockChain(ctx, tx, b.Rule); e != nil {
			return e
		}
		_, e := store.Insert(ctx, tx, "chain_cleanup", Row{"chain_id": b.ID, "kind": "nft-route", "resources": "[]", "previous_config": route.Encode(choice)})
		return e
	})
	if e != nil {
		return e
	}
	if !b.current() {
		return store.ErrConflict
	}
	updated, e := a.commitChoice(ctx, choice, job, q, peer, deadline)
	if e == nil {
		b.state.updated = updated
	}
	return e
}
func (a *App) resumeChoice(ctx context.Context, r, j Row) error {
	var choice routeChoice
	if wire.Decode([]byte(j.S("previous_config")), &choice) != nil {
		return store.ErrConflict
	}
	// Never issue an old probe decision after a restart. The newly chosen
	// downstream may be cold itself, and its recovery waits for this journal.
	// Read the actual entry mapping, then schedule a new measurement.
	id := r.I("id")
	cmd := "switch-" + choice.Step + ":activate"
	sent, e := exists(ctx, a.DB, "SELECT 1 FROM engine_operation_command WHERE command_id=?", cmd)
	if e != nil {
		return e
	}
	if !sent {
		return a.finishJournal(ctx, id, "nft-route", false)
	}
	var proof engine.ResumeStep
	job, q, peer, _, e := a.choiceRequest(ctx, r, choice, &proof)
	if errors.Is(e, errColdEntry) {
		return a.finishJournal(ctx, id, "nft-route", false)
	}
	if e != nil {
		return e
	}
	if proof.EntryTarget == "" || proof.Readback == "" {
		return engine.ErrEvidence
	}
	_, e = a.saveChoice(ctx, choice, job, q, peer, &proof)
	if e == nil {
		a.routes.forget(id)
		a.recovery.hint(job.Owner, job.Rev)
		a.routes.submit(id, false)
	}
	return e
}

func (a *App) choiceRequest(ctx context.Context, r Row, c routeChoice, inspect *engine.ResumeStep) (*engine.Job, nft.PlanRequest, engine.Peer, int64, error) {
	fail := func(e error) (*engine.Job, nft.PlanRequest, engine.Peer, int64, error) {
		return nil, nft.PlanRequest{}, engine.Peer{}, 0, e
	}
	if c.Step == "" || r.I("status") != 1 || c.Rev != r.I("confirmed_rev") || r.I("desired_rev") != c.Rev || c.Epoch != r.I("policy_epoch") || r.S("effective_engine") != "nftables" {
		return fail(store.ErrConflict)
	}
	l, e := loadLayout(ctx, a.DB, r)
	if e != nil {
		return fail(e)
	}
	if c.Index < 0 || c.Index >= len(l.Paths) || len(c.Paths) != len(l.Paths) || len(l.Paths[c.Index].Hops) == 0 {
		return fail(store.ErrConflict)
	}
	var meta Row
	if wire.Decode([]byte(r.S("endpoint_ports_json")), &meta) != nil {
		return fail(store.ErrConflict)
	}
	j, e := engine.Load(ctx, a.DB, meta.S("deploymentId"))
	if e != nil {
		return fail(e)
	}
	if !j.Chain() || j.Owner.ID != r.I("id") || j.Entry != l.Entry || j.Paused || j.Rev != c.Rev || j.Epoch != c.Epoch || len(j.Items[l.Entry]) != 2 {
		return fail(store.ErrConflict)
	}
	deadline, e := chainDeadline(ctx, a.DB, r.I("user_id"))
	if e != nil {
		return fail(e)
	}
	for i, path := range l.Paths {
		if !slices.Equal(path.Hops, c.Paths[i].Hops) || path.Name != c.Paths[i].Name {
			return fail(store.ErrConflict)
		}
	}
	path := l.Paths[c.Index]
	// An offline unselected candidate does not invalidate a freshly verified
	// alternative. Every member of that alternative needs a live binding.
	var p engine.Peer
	nodes := []int64{l.Entry}
	if inspect == nil {
		nodes = append(nodes, path.IDs()...)
	}
	for _, id := range nodes {
		n := l.Nodes[id]
		cap, online := a.live(id)
		if !online || !cap.ActiveVerified || cap.InstanceID != j.Origins[id].InstanceID || !n.Bool("nft_enabled") || n.S("nft_admin_state") == "DRAINING" || !confirmed(cap.ProtocolState, mask(n), nil) {
			return fail(engine.ErrIdentity)
		}
		bind, e := binding(n, cap.LocalAddresses, id == path.Exit().ID)
		if e != nil {
			return fail(e)
		}
		for _, it := range j.Items[id] {
			if it.Listen.IP != bind.Listen || it.Role == "exit" && it.SNAT != bind.SNAT {
				return fail(engine.ErrIdentity)
			}
		}
		// A restart invalidates the monotonic lease even if the last
		// reported wall-clock deadline is still a minute in the future.
		peer, err := a.peer(id)
		if err != nil || peer.SID != cap.SessionID {
			return fail(engine.ErrIdentity)
		}
		live, err := j.InspectAction(ctx, peer)
		if err != nil {
			return fail(err)
		}
		if live.Action == "restart" {
			a.recovery.hint(j.Owner, j.Rev)
			if id == j.Entry {
				return fail(errColdEntry)
			}
		}
		if live.Action != "activate" || live.Command != "" {
			return fail(engine.ErrEvidence)
		}
		if id == l.Entry {
			p = peer
			if inspect != nil {
				*inspect = live
				continue
			}
		}
		total, e := store.Scalar(ctx, a.DB, `SELECT COUNT(*) FROM engine_resource WHERE node_id=? AND op_id=? AND state='active' AND generation=? AND meter_blocked=0 AND lease_until>?`, id, j.Op, j.Rev, millis()+1500)
		if e != nil || total != int64(len(j.Items[id])) {
			return fail(engine.ErrEvidence)
		}
	}
	first := path.Hops[0]
	pin := 0
	if c.Target != "" && l.Strategy == "latency" && l.Multi() {
		pin = l.Target(c.Target)
		if pin < 0 {
			return fail(store.ErrConflict)
		}
	}
	port := l.TargetPort(first, pin)
	entry := slices.Clone(j.Items[l.Entry])
	if l.Find(first) == nil || port <= 0 || route.HostKey(first.Host) != route.HostKey(l.Host(first.ID)) {
		return fail(store.ErrConflict)
	}
	for i := range entry {
		entry[i].Next = &nft.EndpointAddr{IP: route.HostKey(first.Host), Port: port}
	}
	q, e := j.Request(p, "activate", entry)
	if e != nil {
		return fail(e)
	}
	q.RequireActive = true
	q.OperationID = "switch-" + c.Step
	q.CommandID = q.OperationID + ":activate"
	q.StepID = c.Step
	return j, q, p, min(deadline, millis()+120000), nil
}
func (a *App) commitChoice(ctx context.Context, c routeChoice, j *engine.Job, q nft.PlanRequest, p engine.Peer, deadline int64) (int64, error) {
	if e := j.StartCommand(ctx, a.DB, p, q); e != nil {
		return 0, e
	}
	r, until, e := p.Send(ctx, q, deadline, func() (int64, error) {
		return chainDeadline(ctx, a.DB, j.Next.I("user_id"))
	})
	if err := j.FinishCommand(ctx, a.DB, q, r, until, e); err != nil {
		return 0, err
	}
	if e != nil {
		var no *engine.Rejection
		if errors.As(e, &no) && no.Category == nft.ErrCatDefiniteNotApplied {
			_ = a.finishJournal(ctx, j.Owner.ID, "nft-route", false)
		}
		return 0, e
	}
	return a.saveChoice(ctx, c, j, q, p, nil)
}
func (a *App) saveChoice(ctx context.Context, c routeChoice, j *engine.Job, q nft.PlanRequest, p engine.Peer, proof *engine.ResumeStep) (int64, error) {
	at := millis()
	e := a.DB.Tx(ctx, func(tx *sql.Tx) error {
		if !a.current(p.Node, p.SID) {
			return engine.ErrIdentity
		}
		if proof != nil {
			matched, err := confirmRouteReadback(ctx, tx, j, q, p, *proof, at)
			if err != nil {
				return err
			}
			if !matched {
				return finishJournal(ctx, tx, j.Owner.ID, "nft-route", false)
			}
		}
		if err := store.RequireOne(ctx, tx, `UPDATE forward_chain SET selected_path_index=?,paths_json=?,last_probe_time=?,updated_time=? WHERE id=? AND desired_rev=? AND confirmed_rev=? AND policy_epoch=? AND status=1`, c.Index, route.Encode(c.Paths), c.Started, at, j.Owner.ID, j.Rev, j.Rev, j.Epoch); err != nil {
			return err
		}
		for _, it := range q.Items {
			if err := store.RequireOne(ctx, tx, "UPDATE engine_resource SET target_json=? WHERE node_id=? AND resource_id=? AND op_id=? AND state='active'", route.Encode(it.Next), p.Node, it.ResourceID, j.Op); err != nil {
				return err
			}
		}
		return finishJournal(ctx, tx, j.Owner.ID, "nft-route", false)
	})
	return at, e
}

func routeTarget(ep nft.EndpointAddr) string {
	return fmt.Sprintf("%s:%d", nft.NormalizeAddr(ep.IP), ep.Port)
}

// An inspection is evidence of the current mapping, not a replacement for
// the original command receipt. Never infer a result from active conntrack.
func confirmRouteReadback(ctx context.Context, tx *sql.Tx, j *engine.Job, q nft.PlanRequest, p engine.Peer, proof engine.ResumeStep, at int64) (bool, error) {
	if len(q.Items) != 2 || proof.Action != "activate" || proof.Command != "" || proof.EntryTarget == "" || proof.Readback == "" {
		return false, engine.ErrEvidence
	}
	applied, prior := true, true
	for _, it := range q.Items {
		row, e := store.One(ctx, tx, "SELECT target_json FROM engine_resource WHERE node_id=? AND resource_id=? AND op_id=? AND generation=? AND state='active' FOR UPDATE", p.Node, it.ResourceID, j.Op, j.Rev)
		if e != nil {
			return false, e
		}
		var previous nft.EndpointAddr
		if it.Next == nil || wire.Decode([]byte(row.S("target_json")), &previous) != nil || previous.IP == "" || previous.Port <= 0 {
			return false, engine.ErrEvidence
		}
		prior = prior && routeTarget(previous) == proof.EntryTarget
		applied = applied && routeTarget(*it.Next) == proof.EntryTarget
	}
	if !applied && !prior {
		return false, engine.ErrEvidence
	}
	phase := "CONFIRMED"
	if !applied {
		phase = "ROLLED_BACK"
	}
	if e := store.RequireOne(ctx, tx, `UPDATE engine_operation_command SET phase=?,actual_digest=IFNULL(actual_digest,?),failure_code=NULL,failure_category=NULL,updated_at=?
 WHERE command_id=? AND op_id=? AND node_id=? AND request_digest=? AND step_id=?`, phase, proof.Readback, at, q.CommandID, j.Op, p.Node, q.RequestDigest, q.StepID); e != nil {
		return false, e
	}
	if e := store.RequireOne(ctx, tx, `UPDATE engine_operation_node SET phase='CONFIRMED',session_id=?,boot_id=?,actual_digest=?,error=NULL,ack=1,updated_at=? WHERE op_id=? AND node_id=?`, p.SID, p.BootID, proof.Readback, at, j.Op, p.Node); e != nil {
		return false, e
	}
	return applied, nil
}
