package tls

import (
	"crypto/tls"
	"errors"
	"io"
	"net"
	"net/http/httptest"
	"os"
	"testing"
	"time"
)

func TestHandshakeIsolationAndClose(t *testing.T) {
	server := httptest.NewTLSServer(nil)
	defer server.Close()
	raw, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	cfg := server.TLS.Clone()
	cfg.NextProtos = nil
	l := newSilentTLSListener(raw, cfg)
	defer l.Close()
	dial := func() net.Conn {
		c, err := net.DialTimeout("tcp", l.Addr().String(), time.Second)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { c.Close() })
		return c
	}
	// An idle connection first, followed by a malformed and a valid peer.
	idle := dial()
	bad := dial()
	_, _ = bad.Write([]byte("plain HTTP"))
	bad.Close()
	accepted := make(chan net.Conn, 1)
	go func() { conn, _ := l.Accept(); accepted <- conn }()
	client := tls.Client(dial(), &tls.Config{InsecureSkipVerify: true})
	defer client.Close()
	_ = client.SetDeadline(time.Now().Add(3 * time.Second))
	if err = client.Handshake(); err != nil {
		t.Fatal(err)
	}
	var peer net.Conn
	select {
	case peer = <-accepted:
		if peer == nil {
			t.Fatal("valid connection refused")
		}
	case <-time.After(time.Second):
		t.Fatal("pending handshake blocked Accept")
	}
	defer peer.Close()
	done := make(chan error, 1)
	go func() { _, err := l.Accept(); done <- err }()
	if err = l.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case err = <-done:
		if !errors.Is(err, net.ErrClosed) {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("close waited on a stalled handshake")
	}
	_ = idle.SetReadDeadline(time.Now().Add(time.Second))
	var b [1]byte
	if n, err := idle.Read(b[:]); n != 0 || err == nil || errors.Is(err, os.ErrDeadlineExceeded) {
		t.Fatalf("idle connection still open: %d, %v", n, err)
	}
	// Already handed-off connections are owned by their handlers.
	if _, err = peer.Write([]byte("x")); err != nil {
		t.Fatal(err)
	}
	if _, err = io.ReadFull(client, b[:]); err != nil || b[0] != 'x' {
		t.Fatal("handed-off connection lost", err)
	}
}
