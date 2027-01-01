package main

import (
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestHealthAddress(t *testing.T) {
	for bind, want := range map[string]string{":6365": "127.0.0.1:6365", "[::]:6366": "[::1]:6366", "[::1]:6721": "[::1]:6721", "192.0.2.1:1008": "192.0.2.1:1008", "localhost:1003": "localhost:1003"} {
		if address, err := healthURL(bind); err != nil || address != "http://"+want+"/flow/test" {
			t.Fatalf("%q: %q, %v", bind, address, err)
		}
	}
}

func TestHealthUsesPanelListen(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodHead || r.URL.Path != "/flow/test" {
			t.Errorf("unexpected liveness request %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()
	host, port, err := net.SplitHostPort(server.Listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	for _, ip := range []string{host, "", "0.0.0.0"} {
		t.Setenv("PANEL_LISTEN", net.JoinHostPort(ip, port))
		if err := run([]string{"health"}); err != nil {
			t.Errorf("bind %q: %v", ip, err)
		}
	}
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, server.URL+"/flow/test", http.StatusTemporaryRedirect)
	}))
	defer target.Close()
	t.Setenv("PANEL_LISTEN", strings.TrimPrefix(target.URL, "http://"))
	if err := health(); err == nil {
		t.Error("redirect was accepted as live")
	}
	t.Setenv("PANEL_LISTEN", "bad addr")
	if err := health(); err == nil {
		t.Error("incorrect bind address was accepted")
	}
}
