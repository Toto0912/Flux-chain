package chain

import (
	"sync"
	"testing"
)

func TestMultiplexedRouteCopiesDoNotSharePredecessors(t *testing.T) {
	base := NewTransport(nil, nil)
	parent := NewRoute()
	base.Options().Route = parent
	copy := base.Copy()
	if copy.Options() == base.Options() || copy.Options().Route != parent {
		t.Fatal("missing route or shared transport options")
	}
	var wg sync.WaitGroup
	// A client and its health check can dial different branches at once.
	for _, name := range []string{"client", "probe"} {
		wg.Add(1)
		go func() {
			defer wg.Done()
			own := base.Copy()
			path := NewRoute()
			own.Options().Route = path
			if own.Options().Route != path || base.Options().Route != parent || copy.Options().Route != parent {
				t.Errorf("%s altered a shared route", name)
			}
		}()
	}
	wg.Wait()
}
