package service

import (
	"context"
	"errors"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-gost/core/handler"
	"github.com/go-gost/core/metadata"
	"github.com/go-gost/core/observer/stats"
	xlogger "github.com/go-gost/x/logger"
	xstats "github.com/go-gost/x/observer/stats"
)

func TestSwitchFinalTraffic(t *testing.T) {
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var item TrafficReportItem
		var report wire.Report
		raw, e := io.ReadAll(r.Body)
		if e != nil || wire.Unseal(httpAESCrypto, raw, 1<<20, &report) != nil || report.Validate("tail-session", wire.Upload) != nil || wire.Decode(report.Data, &item) != nil || item.N != "1_2_3_udp" || item.D != 123 || item.U != 456 {
			t.Errorf("wrong increment %+v", item)
		}
		for _, h := range []string{"X-FluxChain-Protocol", "X-FluxChain-Session-Id", "X-FluxChain-Request-Id"} {
			w.Header().Set(h, r.Header.Get(h))
		}
		switch calls.Add(1) {
		case 1:
			w.Header().Set("X-FluxChain-Accounting", "rolled-back")
			w.WriteHeader(409)
			_, _ = w.Write([]byte("rolled-back"))
		case 2:
			_, _ = w.Write([]byte("ok"))
		case 3:
			c, _, err := w.(http.Hijacker).Hijack()
			if err != nil {
				t.Error(err)
				return
			}
			c.Close()
		default:
			t.Error("replayed uncertain increment")
		}
	}))
	defer srv.Close()
	SetHTTPReportURL(srv.URL, "test-only")
	SetReportSession("tail-session")
	defer ClearReportSession("tail-session")
	st := xstats.NewStats(false).(*xstats.Stats)
	tail := &TrafficTail{name: "1_2_3_udp", counters: st, done: make(chan struct{})}
	add := func() { st.Add(stats.KindInputBytes, 123); st.Add(stats.KindOutputBytes, 456) }
	add()
	ctx := context.Background()
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if !errors.Is(tail.legacyFlush(cancelled), context.Canceled) || calls.Load() != 0 {
		t.Fatal("sampled before listener drained")
	}
	close(tail.done)
	if e := tail.legacyFlush(ctx); e == nil || errors.Is(e, ErrTailUnconfirmed) || st.Get(stats.KindInputBytes) != 123 {
		t.Fatal("rollback lost", e)
	}
	if e := tail.legacyFlush(ctx); e != nil {
		t.Fatal(e)
	}
	if e := tail.legacyFlush(ctx); e != nil || calls.Load() != 2 || st.Get(stats.KindInputBytes) != 0 || st.Get(stats.KindOutputBytes) != 0 {
		t.Fatal("duplicate flush", e)
	}
	add()
	for i := 0; i < 2; i++ {
		if e := tail.legacyFlush(ctx); !errors.Is(e, ErrTailUnconfirmed) {
			t.Fatal(e)
		}
	}
	if calls.Load() != 3 || st.WithheldInput.Load() != 123 || st.WithheldOutput.Load() != 456 {
		t.Fatal("unconfirmed not retained")
	}
}

func TestUnmeteredRelayCanClose(t *testing.T) {
	st := xstats.NewStats(false).(*xstats.Stats)
	st.Add(stats.KindInputBytes, 123)
	tail := &TrafficTail{name: "relay_tls", counters: st, done: make(chan struct{})}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if e := tail.WaitClosed(ctx); !errors.Is(e, context.Canceled) {
		t.Fatal(e)
	}
	close(tail.done)
	if e := tail.WaitClosed(context.Background()); e != nil {
		t.Fatal(e)
	}
	if e := tail.Flush(context.Background()); !errors.Is(e, ErrTailUnconfirmed) {
		t.Fatal("missing ingress counter must still fail", e)
	}
}

type handoffListener struct{ net.Listener }

func (handoffListener) Init(metadata.Metadata) error { return nil }

type pendingHandler struct {
	handler.Handler
	entered chan context.Context
}

func (h *pendingHandler) Handle(ctx context.Context, c net.Conn, _ ...handler.HandleOption) error {
	defer c.Close()
	h.entered <- ctx
	<-ctx.Done()
	return ctx.Err()
}

func TestDialLifetimeFollowsConnectionPool(t *testing.T) {
	ln, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	h := &pendingHandler{entered: make(chan context.Context, 1)}
	svc := NewService("handoff", handoffListener{ln}, h, LoggerOption(xlogger.Nop())).(*defaultService)
	pool := svc.Connections()
	defer pool.CloseActiveTCP()
	done := make(chan error, 1)
	go func() { done <- svc.Serve() }()
	c, err := net.DialTimeout("tcp", ln.Addr().String(), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	var ctx context.Context
	select {
	case ctx = <-h.entered:
	case <-time.After(time.Second):
		t.Fatal("handler did not start")
	}
	if err = svc.Close(); err != nil {
		t.Fatal(err)
	}
	if pool.DrainNew() != 1 || ctx.Err() != nil {
		t.Fatal("listener handoff or drain canceled the pending dial")
	}
	pool.CloseActiveTCP()
	select {
	case err := <-done:
		if !errors.Is(err, net.ErrClosed) || ctx.Err() != context.Canceled {
			t.Fatal("unclean stop", err, ctx.Err())
		}
	case <-time.After(time.Second):
		t.Fatal("hard stop did not interrupt the pending dial")
	}
}
