//go:build dbtest

package httpapi

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	wire "github.com/Toto0912/Flux-chain/shared/protocol"
)

func TestDiagnosisLimits(t *testing.T) {
	x := site(t, "diagnose")
	n := x.node("ingress", "192.0.2.49").I("id")
	tid := x.tunnel("local", n, 0)
	x.grant(tid)
	id := x.rule(tid, "diagnosis", 13005)
	x.exec("UPDATE forward SET probe_mode='tcp' WHERE id=?", id)
	body, _ := json.Marshal(Row{"forwardId": id})
	probe := func(ctx context.Context, token string) Row {
		r := httptest.NewRequestWithContext(ctx, "POST", "/api/v1/forward/diagnose", bytes.NewReader(body))
		r.Header.Set("Authorization", token)
		w := httptest.NewRecorder()
		x.ServeHTTP(w, r)
		var out Row
		if wire.Decode(w.Body.Bytes(), &out) != nil || !out.Has("code") {
			t.Error("invalid diagnosis response")
		}
		return out
	}
	ready := make(chan struct{}, 10)
	release := make(chan struct{})
	x.rpc = func(ctx context.Context, node int64, sid, method string, in, out any) error {
		if method != "TcpPing" {
			t.Errorf("unexpected %s", method)
		}
		if end, ok := ctx.Deadline(); !ok || time.Until(end) > 20*time.Second {
			t.Error("missing time limit")
		}
		ready <- struct{}{}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-release:
			return wire.Convert(wire.TcpPingResponse{Success: true, AverageTime: 11}, out)
		}
	}
	ctx, cancel := context.WithCancel(x.ctx)
	defer cancel()
	done := make(chan Row, 8)
	for j := 0; j < 8; j++ {
		token := x.admin
		if j == 0 {
			token = x.user
		}
		go func() { done <- probe(ctx, token) }()
		select {
		case <-ready:
		case r := <-done:
			t.Fatal("unexpected early return", r)
		case <-time.After(2 * time.Second):
			t.Fatal("missing probe")
		}
		if j == 0 {
			if r := probe(ctx, x.user); r.I("code") != -1 || !strings.Contains(r.S("msg"), "正在进行") {
				t.Error("duplicate user diagnosis", r)
			}
		}
	}
	short, stop := context.WithTimeout(ctx, 300*time.Millisecond)
	r := probe(short, x.admin)
	stop()
	if r.I("code") != -1 || !strings.Contains(r.S("msg"), "繁忙") {
		t.Error("ninth diagnosis reached node", r)
	}
	close(release)
	for j := 0; j < 8; j++ {
		if r := <-done; r.I("code") != 0 {
			t.Fatal(r)
		}
	}
	if r := probe(ctx, x.user); r.I("code") != -1 || !strings.Contains(r.S("msg"), "5 秒") {
		t.Error("cooldown not enforced", r)
	}
	if r := probe(ctx, x.admin); r.I("code") != 0 {
		t.Error("admin retry", r)
	}
	expired, end := context.WithCancel(ctx)
	x.rpc = func(ctx context.Context, _ int64, _, _ string, _, _ any) error { end(); return ctx.Err() }
	r = probe(expired, x.admin)
	report := answer(r).row()
	if !report.Bool("truncated") || report.S("warningMessage") == "" {
		t.Error("last target timed out silently", r)
	}
}
