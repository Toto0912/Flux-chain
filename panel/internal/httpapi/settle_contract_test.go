package httpapi

import (
	"context"
	"encoding/json"
	"github.com/Toto0912/Flux-chain/panel/internal/billing"
	"github.com/Toto0912/Flux-chain/panel/internal/session"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"github.com/Toto0912/Flux-chain/shared/testkit"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"sync/atomic"
	"testing"
)

func TestSettlementOnly(t *testing.T) {
	a, w := testkit.Sample()
	x := testkit.Empty(a, w)
	b, _ := json.Marshal(x)
	info := session.Info{Session: wire.Session{NodeID: 1, ID: "current"}, Hello: wire.Hello{Features: wire.Features()}, Active: true}
	app := &App{info: func(int64) (session.Info, bool) { return info, true }}
	for _, tc := range []struct {
		kind, sid string
		body      []byte
		status    int
	}{
		{wire.Upload, "current", b, 400}, {wire.Usage, "current", b, 400}, {wire.Settle, "old", b, 401},
		{wire.Settle, "current", append(append([]byte{}, b[:len(b)-1]...), []byte(`,"unknown":3}`)...), 400}, {wire.Settle, "current", b, 503},
	} {
		if r := app.reports(context.Background(), info, wire.NewReport(tc.sid, tc.kind, tc.body)); r.Status != tc.status {
			t.Fatal(tc.kind, r.Status)
		}
	}
	for _, ver := range []string{"1.9.9", "2.0.0"} {
		app.ready.Store(true)
		perm, e := app.admit(context.Background(), session.Identity{}, wire.Hello{Agent: ver, Features: []string{"encryptedCommands", "protocolStateV1", "pauseReceipts"}})
		if e == nil && perm.Active {
			t.Fatal("unnegotiated admission")
		}
	}
}
func TestPairedSender(t *testing.T) {
	path := os.Getenv("FC_SERVICE_TEST")
	if path == "" {
		t.Skip("separate module binary required")
	}
	a, w := testkit.Sample()
	a.Permit.Downstream = true
	a.Permit.DownstreamUntil = testkit.At + 120000
	testkit.Sign(&a, "issue")
	pages, e := wire.SplitSync(wire.SyncAuthority{Site: a.Scope.Object.Site, Page: wire.Part{SyncRev: 17, BatchID: "one", Full: true}, Wallet: &w, Items: []wire.Authority{a}}, 10)
	if e != nil {
		t.Fatal(e)
	}
	payload, _ := json.Marshal(pages[0])
	info := session.Info{Session: wire.Session{NodeID: 1, ID: "current"}, Hello: wire.Hello{Features: wire.Features()}, Active: true}
	app := &App{info: func(int64) (session.Info, bool) { return info, true }}
	var calls atomic.Int32
	app.settle = func(ctx context.Context, i session.Info, s wire.Settlement) (wire.SettlementResult, error) {
		if s.Meter.Origin.D != 1<<53+7 || s.RawEnd != s.RawStart || s.GrantPeriod == nil || s.UserPeriod != w.UserBalance.Period || *s.GrantPeriod != w.GrantBalances[0].Period || !s.StreamFinal {
			t.Error("changed semantics")
		}
		n := calls.Add(1)
		if n == 1 {
			return wire.SettlementResult{}, billing.ErrRollback
		}
		ack := s.ACK(wire.Position{})
		if n == 2 {
			ack.Seq++
		}
		return wire.SettlementResult{ACK: &ack}, nil
	}
	box, _ := wire.NewAESCrypto("settle-test")
	srv := httptest.NewServer(http.HandlerFunc(func(out http.ResponseWriter, r *http.Request) {
		data, e := io.ReadAll(r.Body)
		var report wire.Report
		if e != nil || r.URL.Path != wire.Settle || wire.Unseal(box, data, wire.SettleLimit, &report) != nil || report.Validate(info.ID, r.URL.Path) != nil || report.ID != r.Header.Get(wire.RequestHeader) {
			t.Error("unexpected channel or envelope")
			out.WriteHeader(400)
			return
		}
		result := app.reports(r.Context(), info, report)
		for _, h := range []string{wire.SessionHeader, wire.ProtocolHeader, wire.RequestHeader} {
			out.Header().Set(h, r.Header.Get(h))
		}
		if calls.Load() == 3 {
			out.Header().Set(wire.SessionHeader, "stale")
		}
		if result.RolledBack {
			out.Header().Set("X-FluxChain-Accounting", "rolled-back")
		}
		out.WriteHeader(result.Status)
		out.Write(result.Body)
	}))
	defer srv.Close()
	cmd := exec.Command(path, "-test.run", "^TestSettlementEmitter$", "-test.v")
	cmd.Env = append(os.Environ(), "FC_SYNC="+string(payload), "FC_RECEIVER="+srv.URL)
	body, e := cmd.CombinedOutput()
	if e != nil || calls.Load() != 4 {
		t.Fatal(calls.Load(), e, string(body))
	}
	t.Log("separate node binary, encrypted settle only, rollback, wrong seq, late session, terminal ACK")
}
