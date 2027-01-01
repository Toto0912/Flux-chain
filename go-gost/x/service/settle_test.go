package service

import (
	"context"
	"encoding/json"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"github.com/Toto0912/Flux-chain/shared/testkit"
	"os"
	"testing"
)

func TestSettlementEmitter(t *testing.T) {
	ep := os.Getenv("FC_RECEIVER")
	if ep == "" {
		t.Skip("called by isolated panel fixture")
	}
	var page wire.SyncAuthority
	if wire.Strict([]byte(os.Getenv("FC_SYNC")), &page) != nil || !page.Page.Complete || !page.Page.Full || !page.Site.Valid() || len(page.Items) != 1 || page.Wallet == nil {
		t.Fatal("panel payload")
	}
	a, w := page.Items[0], *page.Wallet
	until, e := a.Permit.Deadline(a.Scope, w)
	if e != nil || until != testkit.At+120000 || a.Validate(w) != nil || w.UserBalance.Period.PeriodID == w.GrantBalances[0].Period.PeriodID {
		t.Fatal("downstream date")
	}
	s := testkit.Empty(a, w)
	s.RawStart = wire.Position{D: 1<<53 + 7, U: 124}
	s.RawEnd = s.RawStart
	s.Meter.Origin = s.RawStart
	s.Price.Base = s.RawStart
	s.Stop.Final = s.RawStart
	s.Digest = s.Sum()
	SetHTTPReportURL(ep, "settle-test")
	SetReportSession("current")
	defer ClearReportSession("current")
	if !FitsSettlement(s) || s.Validate() != nil {
		t.Fatal("packet", s.Validate())
	}
	for i := 0; i < 4; i++ {
		ack, e := SendSettlement(context.Background(), s)
		if i < 3 && e == nil {
			t.Fatal("accepted unconfirmed", i)
		}
		if i == 3 && (e != nil || !ack.Matches(s) || !ack.StreamFinal) {
			t.Fatal("confirmation", i, e)
		}
	}
	b, _ := json.Marshal(s)
	if wire.Strict(append(b[:len(b)-1], []byte(`,"unrecognized":1}`)...), &s) == nil {
		t.Fatal("unknown field")
	}
}
