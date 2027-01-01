package wrapper

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"testing"
	"time"

	"github.com/go-gost/core/limiter"
	"github.com/go-gost/core/limiter/traffic"
)

type waitingLimit struct {
	traffic.Limiter
	waiting chan struct{}
	first   int
}

func (w *waitingLimit) Limit() int { return 1 }
func (w *waitingLimit) Wait(ctx context.Context, n int) int {
	if w.first > 0 {
		first := w.first
		w.first = 0
		return min(first, n)
	}
	close(w.waiting)
	<-ctx.Done()
	return 0
}
func (w *waitingLimit) In(context.Context, string, ...limiter.Option) traffic.Limiter  { return w }
func (w *waitingLimit) Out(context.Context, string, ...limiter.Option) traffic.Limiter { return w }

func TestCloseWakesRateWaiters(t *testing.T) {
	for _, mode := range []string{"read", "write"} {
		t.Run(mode, func(t *testing.T) {
			a, b := net.Pipe()
			defer b.Close()
			w := &waitingLimit{waiting: make(chan struct{})}
			c := WrapConn(a, w, "service")
			defer c.Close()
			var n int
			var err error
			done := make(chan struct{})
			if mode == "read" {
				go func() { _, _ = b.Write([]byte("ab")) }()
				go func() { defer close(done); n, err = c.Read(make([]byte, 2)) }()
			} else {
				w.first = 1
				go func() { _, _ = io.Copy(io.Discard, b) }()
				go func() { defer close(done); n, err = c.Write([]byte("ab")) }()
			}
			select {
			case <-w.waiting:
			case <-time.After(time.Second):
				t.Fatal("rate wait not reached")
			}
			_ = c.Close()
			select {
			case <-done:
			case <-time.After(time.Second):
				t.Fatal("close did not cancel rate wait")
			}
			want := 0
			if mode == "write" {
				want = 1
			}
			if n != want || !errors.Is(err, net.ErrClosed) {
				t.Fatalf("got %d, %v", n, err)
			}
		})
	}
}

func TestReadPendingBeforeUnboundSource(t *testing.T) {
	r := bytes.NewBufferString("abcdef")
	var pending bytes.Buffer
	dst := make([]byte, 6)
	n, err := readLimited(context.Background(), r, &pending, dst, &waitingLimit{first: 2})
	if err != nil || n != 2 {
		t.Fatal(n, err)
	}
	r.WriteString("gh")
	for _, want := range []string{"cdef", "gh"} {
		n, err = readLimited(context.Background(), r, &pending, dst, nil)
		if err != nil || string(dst[:n]) != want {
			t.Fatalf("want %s, got %q, %v", want, dst[:n], err)
		}
	}
}
