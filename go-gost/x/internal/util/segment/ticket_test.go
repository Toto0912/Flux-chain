package segment

import (
	"bytes"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestSingleUseAndScope(t *testing.T) {
	token, err := Issue("fcx_7_1", "deployment/round/edge")
	if err != nil {
		t.Fatal(err)
	}
	req, ack, err := Challenge(token, "deployment/round/edge")
	if err != nil || len(req) > 128 {
		t.Fatal(err)
	}
	wrong, _, _ := Challenge(token, "old")
	if Answer("fcx_7_2", req) != nil || Answer("fcx_7_1", wrong) != nil {
		t.Fatal("bad scope accepted")
	}
	var wg sync.WaitGroup
	var good atomic.Int32
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if bytes.Equal(ack, Answer("fcx_7_1", req)) {
				good.Add(1)
			}
		}()
	}
	wg.Wait()
	if good.Load() != 1 || Answer("fcx_7_1", req) != nil {
		t.Fatal("replay")
	}
	_, other, _ := Challenge(token, "deployment/round/edge")
	if bytes.Equal(other, ack) {
		t.Fatal("nonce reused")
	}
}
func TestExpired(t *testing.T) {
	token, _ := Issue("s", "d")
	req, _, _ := Challenge(token, "d")
	id := string(req[4:20])
	mu.Lock()
	g := grants[id]
	g.expires = time.Now().Add(-time.Second)
	grants[id] = g
	mu.Unlock()
	if Answer("s", req) != nil {
		t.Fatal("expired")
	}
}
