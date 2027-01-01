package service

import (
	"net"
	"testing"
	"time"

	xstats "github.com/go-gost/x/observer/stats"
	"github.com/go-gost/x/observer/stats/wrapper"
)

// Hold the last write just after delivery, before WriteTo can return to
// the counter. The peer can initiate shutdown in precisely this interval.
type deliveredPacket struct {
	net.PacketConn
	seen, release chan struct{}
}

func (p *deliveredPacket) WriteTo(b []byte, _ net.Addr) (int, error) {
	close(p.seen)
	<-p.release
	return len(b), nil
}

func TestTerminalCounterWaitsForDeliveredPacket(t *testing.T) {
	p := &deliveredPacket{seen: make(chan struct{}), release: make(chan struct{})}
	st := &xstats.Stats{}
	socket := wrapper.WrapPacketConn(p, st)
	v := &TrafficTail{collector: NewCollector(nil), counters: st}
	wrote := make(chan error, 1)
	go func() { _, err := socket.WriteTo(make([]byte, 128), nil); wrote <- err }()
	<-p.seen
	done := make(chan struct{})
	go func() { v.captureClose(); close(done) }()
	select {
	case <-done:
		close(p.release)
		t.Fatal("captured before the delivered reply reached the counter")
	case <-time.After(20 * time.Millisecond):
		close(p.release)
	}
	if err := <-wrote; err != nil {
		t.Fatal(err)
	}
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("terminal observation did not complete")
	}
	if cut := v.closed.Load(); cut == nil || cut.pos.U != 128 {
		t.Fatalf("wrong terminal observation: %+v", cut)
	}
	if _, err := socket.WriteTo([]byte{1}, nil); err != net.ErrClosed {
		t.Fatal("late write", err)
	}
}
