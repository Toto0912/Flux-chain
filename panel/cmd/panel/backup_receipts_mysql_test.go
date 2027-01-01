//go:build dbtest

package main

import (
	"context"
	"encoding/json"
	"os"
	"testing"

	"github.com/Toto0912/Flux-chain/panel/internal/billing"
	"github.com/Toto0912/Flux-chain/panel/internal/settings"
	"github.com/Toto0912/Flux-chain/panel/internal/store"
	"github.com/Toto0912/Flux-chain/shared/handoff"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
)

// The node no longer lists retired meters. A matching digest alone must
// not let a partial restoration of the panel pass its per-node check.
func TestBackupReceiptTail(t *testing.T) {
	ctx := context.Background()
	cfg, err := settings.Load()
	if err != nil || cfg.Name != "fc2_test_http" || os.Getenv("FC_DISPOSABLE_DB") != "1" {
		t.Fatal("disposable DB required")
	}
	cfg.Name = "fc2_test_billing"
	must := func(e error) {
		t.Helper()
		if e != nil {
			t.Fatal(e)
		}
	}
	db, err := store.Open(ctx, cfg)
	must(err)
	defer db.Close()
	tx, err := db.BeginTx(ctx, nil)
	must(err)
	defer tx.Rollback()
	jsonText := func(value any) string { t.Helper(); data, e := json.Marshal(value); must(e); return string(data) }
	exec := func(q string, args ...any) { t.Helper(); _, e := tx.ExecContext(ctx, q, args...); must(e) }
	site := wire.Site{InstallationID: "lab", NodeID: 93401, InstanceID: "backup"}
	stream := wire.StreamKey{Site: site, StreamID: wire.ID(), MeterEpoch: 1}
	m := wire.Meter{Stream: stream, Owner: wire.Owner{OwnerKind: "forward", OwnerID: 2}, Generation: 1, Engine: "gost", MeterBasis: "gost_payload", UserID: 3, TunnelID: 4, BindingID: wire.ID(), ResourceID: "entry", OriginRef: "initial", ServiceName: "2_3_tcp"}
	key := stream.Key()
	_, err = store.Insert(ctx, tx, "meter_stream", store.Row{"stream_key": key, "node_id": site.NodeID, "instance_id": site.InstanceID,
		"binding_id": m.BindingID, "meter_epoch": 1, "user_id": 3, "tunnel_id": 4, "owner_kind": "forward", "owner_id": 2, "generation": 1,
		"engine": "gost", "identity_json": jsonText(m), "state": "active", "pricing_rev": 1, "raw_d": 0, "raw_u": 0, "updated_at": 1})
	must(err)
	check := func(want bool, positions ...handoff.StreamPosition) {
		t.Helper()
		if e := checkNode(ctx, tx, handoff.Backup{Site: site, Streams: positions}); (e == nil) != want {
			t.Fatalf("want valid=%t, got %v", want, e)
		}
	}
	// Other billing fixtures may have left retired streams in this DB.
	listed := map[int64]bool{}
	nodes, err := store.Rows(ctx, tx, "SELECT DISTINCT node_id FROM meter_stream WHERE node_id<>?", site.NodeID)
	must(err)
	for _, n := range nodes {
		listed[n.I("node_id")] = true
	}
	// A negative expectation requires rejection, even without a node index.
	retired := func(want int) {
		t.Helper()
		n, e := checkRetiredMeters(ctx, tx, site.InstallationID, listed)
		if (e != nil) != (want < 0) || e == nil && n != want {
			t.Fatalf("want %d retired gaps, got %d, err=%v", want, n, e)
		}
	}
	retired(-1) // Active without registration.
	exec("UPDATE meter_stream SET state='draining' WHERE stream_key=?", key)
	retired(-1)
	exec("UPDATE meter_stream SET state='active' WHERE stream_key=?", key)
	x := handoff.StreamPosition{Stream: stream, Identity: wire.Fingerprint("backup-meter", m), Cursor: wire.Cursor{Stream: stream}}
	check(true, x)
	delta := wire.Position{D: 16, U: 8}
	p := wire.Settlement{Meter: m, Price: wire.Price{PricingRev: 1, Ratio: "1", FlowMode: 1}, Seq: 1, PolicyEpoch: 1,
		Samples: []wire.MeterSample{{Raw: delta, Order: 1, StartAt: 10, EndAt: 20}}, RawEnd: delta, DueAt: 20, UserPeriod: wire.Period{SubjectID: 3, PeriodID: 1}}
	p.Digest = p.Sum()
	must(p.Validate())
	x.Raw = delta
	x.Pending = 1
	x.Sent = &wire.Cursor{Stream: stream, Seq: 1, Digest: p.Digest, Raw: delta, Charged: delta}
	check(true, x) // Durable original, not yet received.
	exec("INSERT INTO meter_receipt(stream_key,seq,digest,result_json,created_at) VALUES(?,1,?,?,21)", key, p.Digest, jsonText(store.Row{"pending": p}))
	check(true, x)
	x.Sent.Digest = handoff.Hash("unrelated")
	check(false, x)
	x.Sent.Digest = p.Digest
	compact := jsonText(store.Row{"charged": delta})
	ack := p.ACK(delta)
	exec("UPDATE meter_receipt SET result_json=? WHERE stream_key=?", compact, key)
	exec("UPDATE meter_stream SET last_seq=1,last_digest=?,raw_d=16,raw_u=8,charged_d=16,charged_u=8,last_end=20 WHERE stream_key=?", p.Digest, key)
	check(false, x) // Same digest, missing last_ack.
	exec("UPDATE meter_stream SET last_ack=? WHERE stream_key=?", jsonText(ack), key)
	check(true, x) // The node lost the response.
	exec("UPDATE meter_stream SET last_ack=NULL WHERE stream_key=?", key)
	exec("UPDATE meter_receipt SET result_json=? WHERE stream_key=?", jsonText(store.Row{"ack": ack}), key)
	check(true, x) // Self-contained ACK.

	// A destroyed host has no terminal packet. Preserve its previous success
	// and require both the administrator's review and physical retirement.
	g := billing.GapRecord{Previous: "active", At: 25, MissingTerminal: true, VerifiedBy: 1, VerifiedAt: 26,
		Detail: wire.MeterGap{Stream: stream, BindingID: m.BindingID, LastACK: 1, LastTrusted: delta, LastAt: 20,
			Missing: "terminal", Permanent: true, Reason: "originals lost"}}
	// The original decommission and the accounting review may have different actors.
	obj := wire.Object{Site: site, Engine: m.Engine, ResourceID: m.ResourceID, Generation: m.Generation,
		Role: "entry", Protocol: "tcp", Address: "0.0.0.0", Port: 1234}
	scope := wire.Scope{Owner: m.Owner, Object: obj, PolicyEpoch: 1, PathRev: 1, ConfigDigest: wire.Fingerprint("config", obj), MemberDigest: wire.Fingerprint("members", obj)}
	host := billing.HostRetirement{OwnerID: m.Owner.OwnerID, NodeID: site.NodeID, Operation: wire.ID(), LastOnline: 20,
		Actor: 2, At: g.At, Reason: "host destroyed", Scopes: []wire.Scope{scope}, Gaps: map[string]int64{key: g.At}}
	proof := billing.RetiredHostProof{Source: "admin-retirement", ActorID: host.Actor, RequestID: host.RequestID(),
		Digest: host.Digest(), StreamKey: key, BindingID: m.BindingID, ResourceID: m.ResourceID,
		Generation: m.Generation, GapAt: g.At, At: 27}
	exec("UPDATE meter_stream SET state='gap',gap=?,cleanup_proof=? WHERE stream_key=?", jsonText(g), jsonText(proof), key)
	claim := store.Row{"actor_id": host.Actor, "kind": "retire-gost", "request_id": proof.RequestID, "digest": proof.Digest,
		"result_id": host.OwnerID, "stage": "completed", "detail": jsonText(host), "created_at": host.At, "updated_at": proof.At}
	restore := func() {
		t.Helper()
		_, err := store.Insert(ctx, tx, "operation_request", claim)
		must(err)
		retired(1)
	}
	restore()
	const original = " WHERE actor_id=? AND kind='retire-gost' AND request_id=?"
	exec("DELETE FROM operation_request"+original, host.Actor, proof.RequestID)
	retired(-1)
	restore()
	exec("UPDATE operation_request SET digest=?"+original, handoff.Hash("other"), host.Actor, proof.RequestID)
	retired(-1)
	// A self-consistent record under the same request ID still has to be
	// the exact record referenced by the meter's cleanup proof.
	replaced := host
	replaced.Reason = "a different host report"
	exec("UPDATE operation_request SET detail=?,digest=?"+original, jsonText(replaced), replaced.Digest(), host.Actor, proof.RequestID)
	retired(-1)
	exec("UPDATE operation_request SET detail=?,digest=?,stage='awaiting-gap'"+original, jsonText(host), proof.Digest, host.Actor, proof.RequestID)
	retired(-1)
	exec("UPDATE operation_request SET stage='completed'"+original, host.Actor, proof.RequestID)
	retired(1)
	check(false, x) // A listed node must still reconcile its own gap.
	exec("DELETE FROM meter_receipt WHERE stream_key=? AND seq=1", key)
	retired(-1)
	exec("INSERT INTO meter_receipt(stream_key,seq,digest,result_json,created_at) VALUES(?,1,?,?,21)", key, p.Digest, jsonText(store.Row{"ack": ack}))
	retired(1)
	exec("UPDATE meter_stream SET cleanup_proof=NULL WHERE stream_key=?", key)
	retired(-1)
	other := proof
	other.Generation++
	exec("UPDATE meter_stream SET cleanup_proof=? WHERE stream_key=?", jsonText(other), key)
	retired(-1)
	unverified := g
	unverified.VerifiedBy = 0
	exec("UPDATE meter_stream SET gap=?,cleanup_proof=? WHERE stream_key=?", jsonText(unverified), jsonText(proof), key)
	retired(-1)
	g.Detail.Permanent = false
	exec("UPDATE meter_stream SET gap=? WHERE stream_key=?", jsonText(g), key)
	retired(-1)
	exec("UPDATE meter_stream SET state='active',gap=NULL,cleanup_proof=NULL WHERE stream_key=?", key)

	finish := func(n int64) {
		t.Helper()
		stop := wire.StopEvidence{StepID: "retire", Proof: "stopped", StoppedAt: 30, Final: delta}
		end := wire.SettlementACK{Stream: stream, Seq: n, Digest: handoff.Hash("end"), RawStart: delta, RawEnd: delta, StreamFinal: true}
		if n == 1 {
			end.RawStart = wire.Position{}
			end.Charged = delta
		}
		exec("INSERT INTO meter_receipt(stream_key,seq,digest,result_json,created_at,final_flag) VALUES(?,?,?,?,30,1)", key, n, end.Digest, jsonText(store.Row{"ack": end}))
		exec("UPDATE meter_stream SET state='ended',last_seq=?,last_digest=?,final_proof=? WHERE stream_key=?", n, end.Digest, jsonText(stop), key)
	}
	finish(2)
	check(true)
	retired(0)
	exec("DELETE FROM meter_receipt WHERE stream_key=? AND seq=1", key)
	check(false)
	retired(-1)
	exec("DELETE FROM meter_receipt WHERE stream_key=? AND seq=2", key)
	check(false)
	finish(1)
	check(true) // A one-packet stream has no predecessor.
	exec("UPDATE meter_stream SET final_proof=NULL WHERE stream_key=?", key)
	check(false)
}
