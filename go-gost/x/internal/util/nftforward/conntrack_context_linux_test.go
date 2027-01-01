package nftforward

import (
	"context"
	"errors"
	"os"
	"testing"
	"time"
)

func TestConntrackSocketCancellation(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	conn, done, err := openConntrack(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer done()
	// An idle socket has no pending replies. Cancellation should wake Receive
	// without a netfilter write or a second goroutine reading the socket.
	timer := time.AfterFunc(50*time.Millisecond, cancel)
	defer timer.Stop()
	start := time.Now()
	_, err = conn.Con.Receive()
	if !errors.Is(err, os.ErrDeadlineExceeded) || time.Since(start) >= 3*time.Second {
		t.Fatalf("receive after cancellation: %v", err)
	}
	if _, err = listConntrack(ctx); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}
