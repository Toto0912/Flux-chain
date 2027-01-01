package httpapi

import (
	"bytes"
	"context"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestSafeAudit(t *testing.T) {
	var log bytes.Buffer
	var level slog.LevelVar
	old := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&log, &slog.HandlerOptions{Level: &level})))
	defer slog.SetDefault(old)
	a := &App{mux: http.NewServeMux()}
	a.ready.Store(true)
	a.route("POST", "forward/create", Public, func(c *Call) Result { return OK(Row{"secret": "private-output"}) })
	a.route("POST", "forward/list", Public, func(c *Call) Result { return OK("private-read") })
	a.route("POST", "forward/delete", Public, func(c *Call) Result { panic("private-panic") })
	request := func(op string) {
		r := httptest.NewRequest("POST", "/api/v1/forward/"+op+"?s=private-param", strings.NewReader(`{"password":"private-password"}`))
		r.Header.Set("Authorization", "private-header")
		a.ServeHTTP(httptest.NewRecorder(), r)
	}
	request("list")
	if log.Len() != 0 {
		t.Fatal("poll created an info log")
	}
	request("create")
	if !strings.Contains(log.String(), "level=INFO") || !strings.Contains(log.String(), "path=forward/create") {
		t.Fatal("write audit lost")
	}
	level.Set(slog.LevelDebug)
	request("list")
	request("delete")
	auditRequest("forward/confirm-retired", &Call{Ctx: context.Background(), Body: Row{"id": 24, "nodeId": 18, "secret": "private-node"}}, 0, time.Second)
	for _, expected := range []string{"forward/list", "handler panic", "forward=24", "node=18"} {
		if !strings.Contains(log.String(), expected) {
			t.Error("missing metadata", expected)
		}
	}
	if strings.Contains(log.String(), "private-") {
		t.Fatal("non-metadata leaked")
	}
}
