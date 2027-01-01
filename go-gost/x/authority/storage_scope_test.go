package authority

import (
	"encoding/binary"
	"fmt"
	"sort"
	"strconv"
	"testing"

	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"github.com/Toto0912/Flux-chain/shared/testkit"
	bolt "go.etcd.io/bbolt"
)

// A second resource can commit while the first is outside of T1/T2.
// The short transaction for the first must not overwrite the second.
type waitingEngine struct {
	blocked string
	entered chan struct{}
	release chan struct{}
}

func (e waitingEngine) ReadBack(wire.Authority) bool { return true }
func (e waitingEngine) Install(a wire.Authority, w wire.Wallet, end int64, check func() bool) (string, error) {
	if e.blocked == a.Step.CommandID {
		close(e.entered)
		<-e.release
	}
	if !check() {
		return "", wire.ErrRestricted
	}
	return "observed", nil
}
func (waitingEngine) Stop(wire.Restriction) (string, error) { return "stopped", nil }

func rowVersions(t *testing.T, d *Disk) map[string]int64 {
	t.Helper()
	result := map[string]int64{}
	if err := d.db.View(func(tx *bolt.Tx) error {
		return tx.Bucket(controlBucket).ForEach(func(k, v []byte) error {
			if k[0] != 0 {
				result[string(k[1:])] = int64(binary.BigEndian.Uint64(v))
			}
			return nil
		})
	}); err != nil {
		t.Fatal(err)
	}
	return result
}
func TestStorageScopeAndWallet(t *testing.T) {
	m, opts, _, _, _ := setup(t)
	var grants []wire.Authority
	var owners []string
	wallets := make(map[int64]wire.Wallet)
	for i, uid := range []int64{7, 7, 9} {
		a, w := testkit.Sample()
		a.Scope.Owner.OwnerID = 100 + int64(i)
		a.Scope.Object.ResourceID = fmt.Sprintf("%d_%d_%d_tcp", a.Scope.Owner.OwnerID, uid, uid)
		a.Scope.Object.Port += i
		mt := &a.Meters[0]
		mt.Owner, mt.ResourceID, mt.ServiceName = a.Scope.Owner, a.Scope.Object.ResourceID, a.Scope.Object.ResourceID
		mt.BindingID = "physical-" + strconv.Itoa(i)
		mt.Stream.StreamID = "stream-" + strconv.Itoa(i)
		mt.UserID, mt.GrantID = uid, uid
		a.Permit.UserID, a.Permit.GrantID = uid, uid
		w.UserBalance.Period.SubjectID = uid
		w.GrantBalances[0].Period.SubjectID = uid
		w.Cursors = append(wallets[uid].Cursors, wire.Cursor{Stream: mt.Stream})
		w.SnapshotID = w.Sum()
		wallets[uid] = w
		owners = append(owners, a.Scope.Owner.Key())
		grants = append(grants, a)
	}
	sort.Strings(owners)
	gate := wire.AdmissionScope{ModeEpoch: 1, State: "READY", Revision: 2, Ready: owners}
	if r, err := m.Sync("one", wire.SyncAuthority{Site: opts.Site, Gate: &gate, Page: wire.Part{BatchID: "ready", Part: 1, Parts: 1, SyncRev: 1, Full: true, Complete: true}}); err != nil || !r.Complete {
		t.Fatal(err)
	}
	send := func(i int) error {
		a := grants[i]
		r, e := m.apply("one", a, wallets[a.Permit.UserID], true)
		if e == nil && r.Result != "APPLIED" {
			return wire.ErrReconcile
		}
		return e
	}
	sign := func(i int) {
		a := &grants[i]
		a.Permit.SnapshotID = wallets[a.Permit.UserID].SnapshotID
		testkit.Sign(a, "op-"+strconv.Itoa(i))
	}
	for i := range grants {
		sign(i)
		if e := send(i); e != nil {
			t.Fatal(i, e)
		}
	}
	before := rowVersions(t, m.disk)
	for _, id := range []int64{7, 9} {
		w := wallets[id]
		w.UserBalance.BalanceRev++
		w.UserBalance.RemainingBytes -= 1024
		w.SnapshotID = w.Sum()
		wallets[id] = w
	}
	for i := range grants {
		grants[i].Permit.AuthorityRev++
		sign(i)
	}
	engine := waitingEngine{grants[0].Step.CommandID, make(chan struct{}), make(chan struct{})}
	m.Adapter = engine
	result := make(chan error, 1)
	go func() { result <- send(0) }()
	select {
	case <-engine.entered:
	case e := <-result:
		t.Fatal("no T1", e)
	}
	middle := rowVersions(t, m.disk)
	if middle["w7"] == before["w7"] || middle["w9"] != before["w9"] {
		t.Fatal("wrong T1 wallet")
	}
	err1, err2 := send(1), send(2)
	after := rowVersions(t, m.disk)
	close(engine.release)
	if err := <-result; err != nil || err1 != nil || err2 != nil {
		t.Fatal(err, err1, err2)
	}
	last := rowVersions(t, m.disk)
	if middle["w7"] != last["w7"] || middle["w9"] == last["w9"] || last["w9"] != after["w9"] {
		t.Fatal("rewrote shared or independent wallet")
	}
	for k, v := range after {
		if v != last[k] && k != "r"+grants[0].Scope.Key() && k != "s"+grants[0].Step.CommandID {
			t.Fatal("unrelated write", k)
		}
	}
	if len(m.data.Wallets) != 2 || len(m.data.Records) != 3 {
		t.Fatal("lost data")
	}
	for _, a := range grants {
		if m.data.Records[a.Scope.Key()].Authority.Step != a.Step {
			t.Fatal("lost concurrent update")
		}
	}
	equalOnDisk(t, m)
	// A normal renewal changes no wallet. No other stream or intent is touched.
	grants[0].Permit.AuthorityRev++
	sign(0)
	if err := send(0); err != nil {
		t.Fatal(err)
	}
	renewed := rowVersions(t, m.disk)
	for k, v := range renewed {
		if v != last[k] && k != "r"+grants[0].Scope.Key() && k != "s"+grants[0].Step.CommandID {
			t.Fatal("unexpected renewal write", k)
		}
	}
	equalOnDisk(t, m)
}
