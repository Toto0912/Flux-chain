//go:build dbtest

package billing

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"strings"
	"sync"
	"testing"
	"time"
)

type exercise struct {
	Meter               wire.Meter
	Wallet              wire.Wallet
	Price               wire.Price
	Protocol, Operation string
	Dual                bool
}

func TestSettlementDBRealEntries(t *testing.T) {
	binary := os.Getenv("FC_ENTRY_TEST")
	if binary == "" {
		t.Skip("paired GOST test binary required")
	}
	at := time.Now().UnixMilli() - 5000
	var cases []exercise
	var sites []*billTest
	for _, net := range []string{"tcp", "udp"} {
		for _, dual := range []bool{false, true} {
			for _, op := range []string{"pause", "port", "delete", "tunnel", "shutdown", "switch", "ongoing"} {
				u := billSite(t, "gost", "1", 1, 1, 15, at, net)
				sites = append(sites, u)
				cases = append(cases, exercise{u.m, u.wallet(), u.p, net, op, dual})
			}
		}
	}
	owner := sites[0]
	box, e := wire.NewAESCrypto("test-entries")
	owner.ok(e)
	var mu sync.Mutex
	seen := map[string]int{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, e := io.ReadAll(io.LimitReader(r.Body, 65537))
		var env wire.Report
		var p wire.Settlement
		if e != nil || r.URL.Path != wire.Settle || wire.Unseal(box, body, wire.SettleLimit, &env) != nil || env.Validate("client", wire.Settle) != nil || wire.Strict(env.Data, &p) != nil {
			t.Error("bad request")
			w.WriteHeader(400)
			return
		}
		receipt, e := Settle(r.Context(), owner.db, owner.m.Stream.Site, p, time.Now().UnixMilli())
		if e != nil || receipt.ACK == nil {
			t.Error("settlement", e, receipt.Reason, p.Meter.ServiceName)
			w.WriteHeader(409)
			return
		}
		mu.Lock()
		seen[p.Digest]++
		n := seen[p.Digest]
		mu.Unlock()
		if n == 1 {
			w.WriteHeader(503)
			return
		}
		for _, h := range []string{wire.ProtocolHeader, wire.SessionHeader, wire.RequestHeader} {
			w.Header().Set(h, r.Header.Get(h))
		}
		json.NewEncoder(w).Encode(receipt)
	}))
	defer srv.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 110*time.Second)
	defer cancel()
	req, _ := json.Marshal(cases)
	child := exec.CommandContext(ctx, binary, "-test.run=^TestMeterRealListeners$", "-test.v", "-test.timeout=105s")
	child.Dir = t.TempDir()
	child.Stdin = bytes.NewReader(req)
	child.Env = []string{"FC_BILLING_URL=" + srv.URL, "GOMAXPROCS=3"}
	out, e := child.CombinedOutput()
	if e != nil || !strings.Contains(string(out), "--- PASS: TestMeterRealListeners") {
		t.Fatalf("entry: %v %s", e, out[max(0, len(out)-2600):])
	}
	for i, v := range cases {
		u := sites[i]
		n := int64(128)
		if v.Operation == "pause" || v.Operation == "shutdown" || v.Operation == "ongoing" {
			n *= 2
		}
		u.totals(2*n, 2*n, 2*n)
		for _, col := range []string{"in_flow", "out_flow"} {
			u.eq(n, "SELECT "+col+" FROM forward WHERE id=?", u.fid)
		}
		for _, col := range []string{"raw_d", "raw_u", "charged_d", "charged_u"} {
			u.eq(n, "SELECT "+col+" FROM meter_stream WHERE stream_key=?", u.m.Stream.Key())
		}
		t.Logf("%s dual=%t %s rule=%d D=%d U=%d", v.Protocol, v.Dual, v.Operation, u.fid, n, n)
	}
	mu.Lock()
	defer mu.Unlock()
	for _, n := range seen {
		if n != 2 {
			t.Fatal("wrong retry count", n)
		}
	}
	t.Log(fmt.Sprintf("real entries=%d receipts=%d one lost ACK each", len(cases), len(seen)))
}
