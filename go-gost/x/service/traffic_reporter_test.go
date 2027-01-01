package service

import (
	"context"
	"errors"
	"github.com/go-gost/core/observer/stats"
	"github.com/go-gost/x/internal/util/panelurl"
	xstats "github.com/go-gost/x/observer/stats"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"
)

func TestReportConfirmationAndRejectedOrUncertainReceipts(t *testing.T) {
	for _, tc := range []struct {
		name                 string
		status               int
		body                 string
		confirmed, uncertain bool
	}{
		{"confirmed", 200, "ok", true, false},
		{"authentication", 401, "unauthorized", false, false},
		{"ownership", 403, "forbidden", false, false},
		{"bad request", 400, "invalid service", false, false},
		{"rolled back", 409, "rolled-back", false, false},
		{"incomplete rollback", 409, "rolled-bac", false, true},
		{"untrusted conflict", 409, "error", false, true},
		{"ambiguous body", 200, "unexpected", false, true},
		{"ambiguous status", 500, "error", false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != "/node/v2/flow/upload" || r.Header.Get("X-Node-Secret") != "test-only" {
					t.Error("unexpected report routing")
				}
				if tc.name == "rolled back" || tc.name == "incomplete rollback" {
					w.Header().Set("X-FluxChain-Accounting", "rolled-back")
				}
				for _, header := range []string{"X-FluxChain-Protocol", "X-FluxChain-Request-Id", "X-FluxChain-Session-Id"} {
					if r.Header.Get(header) == "" {
						t.Errorf("missing %s", header)
					}
					w.Header().Set(header, r.Header.Get(header))
				}
				w.WriteHeader(tc.status)
				_, _ = w.Write([]byte(tc.body))
			}))
			defer server.Close()
			SetHTTPReportURL(server.URL, "test-only")
			SetReportSession("test-session")
			defer ClearReportSession("test-session")
			ok, err := sendTrafficReport(context.Background(), TrafficReportItem{N: "1_2_3_tcp", D: 1, U: 2})
			if ok != tc.confirmed || (err == nil) != ok || errors.Is(err, errReportUnconfirmed) != tc.uncertain {
				t.Fatalf("confirmed=%v error=%v", ok, err)
			}
		})
	}
}

type writeFaultConn struct {
	net.Conn
	fault atomic.Int32
}

func (c *writeFaultConn) Write(p []byte) (int, error) {
	switch c.fault.Load() {
	case 1:
		return 0, io.ErrClosedPipe
	case 2:
		n, err := c.Conn.Write(p[:1])
		if err != nil {
			return n, err
		}
		return n, io.ErrClosedPipe
	}
	return c.Conn.Write(p)
}
func TestReportAttemptsAndCompleteReceipts(t *testing.T) {
	for _, tc := range []struct {
		name      string
		warm      bool
		fault     int32
		status    int
		complete  int32
		uncertain bool
	}{
		{"first dial", false, 0, 0, 0, false}, {"reuse zero write", true, 1, 0, 0, true}, {"partial write", true, 2, 0, 0, true},
		{"302 refused", false, 0, 302, 1, true}, {"307 refused", false, 0, 307, 1, true}, {"308 refused", false, 0, 308, 1, true},
		{"receipt lost", false, 0, 200, 1, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var bodies, dials atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/warm" {
					w.WriteHeader(204)
					return
				}
				data, err := io.ReadAll(r.Body)
				if err != nil || int64(len(data)) != r.ContentLength {
					return
				}
				bodies.Add(1)
				if r.URL.Path != "/node/v2/flow/upload" {
					t.Errorf("unexpected delivery to next hop")
					return
				}
				if tc.status == 200 {
					conn, _, _ := w.(http.Hijacker).Hijack()
					conn.Close()
					return
				}
				w.Header().Set("Connection", "close")
				w.Header().Set("Location", "/next")
				for _, header := range []string{"X-FluxChain-Protocol", "X-FluxChain-Request-Id", "X-FluxChain-Session-Id"} {
					if r.Header.Get(header) == "" {
						t.Errorf("missing %s", header)
					}
					w.Header().Set(header, r.Header.Get(header))
				}
				w.WriteHeader(tc.status)
			}))
			defer srv.Close()
			client := panelurl.NewHTTPClient(2 * time.Second)
			var chosen *writeFaultConn
			tr := &http.Transport{DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
				if dials.Add(1) > 1 || (tc.status == 0 && !tc.warm) {
					return nil, io.ErrClosedPipe
				}
				conn, err := (&net.Dialer{}).DialContext(ctx, network, addr)
				if err != nil {
					return nil, err
				}
				chosen = &writeFaultConn{Conn: conn}
				return chosen, nil
			}}
			client.Transport = tr
			defer tr.CloseIdleConnections()
			if tc.warm {
				r, err := client.Get(srv.URL + "/warm")
				if err != nil {
					t.Fatal(err)
				}
				r.Body.Close()
				chosen.fault.Store(tc.fault)
			}
			SetHTTPReportURL(srv.URL, "fixture-only")
			SetReportSession("test-session")
			defer ClearReportSession("test-session")
			confirmed, err := sendTrafficReportWithClient(context.Background(), TrafficReportItem{N: "1_2_3_tcp", D: 2}, client)
			if confirmed || err == nil || errors.Is(err, errReportUnconfirmed) != tc.uncertain || bodies.Load() != tc.complete {
				t.Fatalf("dials=%d complete=%d confirmed=%v err=%v", dials.Load(), bodies.Load(), confirmed, err)
			}
			if (tc.status == 307 || tc.status == 308) && dials.Load() != 1 {
				t.Fatal("credential-bearing request redirected")
			}
			if tc.fault == 1 && dials.Load() < 2 {
				t.Fatal("missing second dial")
			}
			if tc.uncertain {
				if reportTraceSummary(err) == "trace unavailable" {
					t.Fatal("missing transport counts")
				}
				t.Log(reportTraceSummary(err))
			}
			t.Logf("dials=%d complete=%d uncertain=%v", dials.Load(), bodies.Load(), tc.uncertain)
		})
	}
}

func TestStatusStatsWithheldBytesAreIndependentAndReadOnly(t *testing.T) {
	counters := &xstats.Stats{}
	counters.Add(stats.KindInputBytes, 12)
	counters.Add(stats.KindOutputBytes, 15)
	counters.WithheldInput.Store(7)
	counters.WithheldOutput.Store(9)
	for i := 0; i < 2; i++ {
		s := StatusStats(counters)
		if s.InputBytes != 12 || s.OutputBytes != 15 || s.WithheldInput != 7 || s.WithheldOutput != 9 {
			t.Fatal(s)
		}
	}
}
