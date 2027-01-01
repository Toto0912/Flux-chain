package meter

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestRetireWaitsForDurableFinalReceipt(t *testing.T) {
	h := newBook(t, "gost", "1")
	if err := h.Sample(h.read(5000, 37, 45)); len(err) > 0 {
		t.Fatal(err)
	}
	p := h.next()
	h.must(h.Seal(h.read(6000, 37, 45), true, "delete", "stopped"))
	pending := func() {
		t.Helper()
		ctx, stop := context.WithCancel(context.Background())
		stop()
		if err := h.AwaitFinal(ctx, h.m); !errors.Is(err, context.Canceled) {
			t.Fatalf("released without terminal receipt: %v", err)
		}
	}
	pending()
	h.confirm(p)
	pending()
	end := h.next()
	if !end.StreamFinal || end.RawStart != end.RawEnd {
		t.Fatal("missing zero delta terminal")
	}
	h.restart()
	pending()
	ctx, stop := context.WithTimeout(context.Background(), time.Second)
	defer stop()
	ch := make(chan error, 1)
	go func() { ch <- h.AwaitFinal(ctx, h.m) }()
	h.confirm(end)
	h.must(<-ch)
	h.restart()
	h.must(h.AwaitFinal(ctx, h.m))
}
