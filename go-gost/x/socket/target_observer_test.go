package socket

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestDisplayObserver(t *testing.T) {
	var o targetObserver
	var group sync.WaitGroup
	var calls atomic.Int32
	release := make(chan struct{})
	read := func(ctx context.Context) (map[string]string, error) {
		calls.Add(1)
		select {
		case <-release:
		case <-ctx.Done():
		}
		return map[string]string{"rule": "one"}, nil
	}
	for i := 0; i < 3; i++ {
		if o.sample(context.Background(), &group, read) != nil {
			t.Fatal("unconfirmed observation")
		}
	}
	close(release)
	group.Wait()
	if o.sample(context.Background(), &group, read)["rule"] != "one" || calls.Load() != 1 {
		t.Fatal("repeated dump")
	}
	until := o.until
	o.next = time.Time{}
	o.sample(context.Background(), &group, func(context.Context) (map[string]string, error) { return nil, context.DeadlineExceeded })
	group.Wait()
	if o.values["rule"] != "one" || o.until != until || o.failures != 1 || o.lastWarning.IsZero() {
		t.Fatal("failed read changed the last confirmed sample or its expiration")
	}
	o.next = time.Time{}
	o.sample(context.Background(), &group, func(context.Context) (map[string]string, error) { return map[string]string{}, nil })
	group.Wait()
	if o.values == nil || len(o.values) > 0 || o.failures != 0 {
		t.Fatal("empty successful read must clear prior target")
	}
	o.until = time.Now().Add(-time.Second)
	if o.sample(context.Background(), &group, read) != nil {
		t.Fatal("expired observation")
	}
}
