package service

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-gost/core/observer"
	"github.com/go-gost/core/observer/stats"
	xstats "github.com/go-gost/x/observer/stats"
)

type receiptObserver struct{}

func (receiptObserver) Observe(context.Context, []observer.Event, ...observer.Option) error {
	return nil
}

// Use the real service loop and HTTP trace, not a mocked decision function.
// First transaction rolls back, second may have committed (last reply lost),
// subsequent bytes must progress independently of the withheld sample.
func TestServiceFinalIncrement(t *testing.T) {
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		for _, h := range []string{"X-FluxChain-Protocol", "X-FluxChain-Session-Id", "X-FluxChain-Request-Id"} {
			w.Header().Set(h, r.Header.Get(h))
		}
		switch calls.Add(1) {
		case 1:
			w.Header().Set("X-FluxChain-Accounting", "rolled-back")
			w.WriteHeader(409)
			_, _ = w.Write([]byte("rolled-back"))
		case 2:
			conn, _, e := w.(http.Hijacker).Hijack()
			if e != nil {
				t.Error(e)
				return
			}
			conn.Close()
		default:
			_, _ = w.Write([]byte("ok"))
		}
	}))
	defer srv.Close()
	SetHTTPReportURL(srv.URL, "test-only")
	SetReportSession("test-session")
	defer ClearReportSession("test-session")
	st := xstats.NewStats(false).(*xstats.Stats)
	s := defaultService{name: "1_2_3_tcp", status: &Status{stats: st}, options: options{observer: receiptObserver{}, observerPeriod: time.Second}}
	st.Add(stats.KindInputBytes, 31)
	st.Add(stats.KindOutputBytes, 26)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); s.legacyObserveStats(ctx) }()
	defer func() { cancel(); <-done }()
	wait := func(predicate func() bool) {
		t.Helper()
		until := time.Now().Add(6 * time.Second)
		for !predicate() {
			if time.Now().After(until) {
				t.Fatalf("calls=%d stats=%+v", calls.Load(), StatusStats(st))
			}
			time.Sleep(20 * time.Millisecond)
		}
	}
	wait(func() bool { return calls.Load() == 1 })
	if st.Get(stats.KindInputBytes) != 31 || st.WithheldInput.Load() != 0 {
		t.Fatal("rollback incorrectly acknowledged")
	}
	wait(func() bool { return st.WithheldInput.Load() == 31 && st.WithheldOutput.Load() == 26 })
	time.Sleep(2350 * time.Millisecond)
	if calls.Load() != 2 {
		t.Fatal("replayed ambiguous increment")
	}
	st.Add(stats.KindInputBytes, 7)
	st.Add(stats.KindOutputBytes, 13)
	wait(func() bool {
		return calls.Load() == 3 && st.Get(stats.KindInputBytes) == 31 && st.Get(stats.KindOutputBytes) == 26
	})
	if st.WithheldInput.Load() != 31 || st.WithheldOutput.Load() != 26 {
		t.Fatal("new receipt consumed withheld bytes")
	}
}
