//go:build dbtest

package httpapi

import (
	"encoding/json"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
)

// Probe the actual mux, middleware and account checks without invoking business
// handlers. A malformed body is rejected only after the correct access checks.
func TestBrowserHTTPContract(t *testing.T) {
	x := site(t, "contract")
	raw, err := os.ReadFile("../../../tests/contracts/baseline.json")
	if err != nil {
		t.Fatal(err)
	}
	var catalog struct{ HTTP [][]string }
	if json.Unmarshal(raw, &catalog) != nil || len(catalog.HTTP) != 76 {
		t.Fatal("expected the frozen v1.2.7 browser inventory")
	}
	visit := func(method, path, token string) int {
		t.Helper()
		req := httptest.NewRequest(method, "/api/v1"+path, strings.NewReader("{"))
		if token != "" {
			req.Header.Set("Authorization", token)
		}
		w := httptest.NewRecorder()
		x.App.ServeHTTP(w, req)
		var r struct{ Code int }
		if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &r) != nil {
			t.Fatalf("HTTP %d %s %s", w.Code, method, path)
		}
		return r.Code
	}
	seen := map[string]bool{}
	for _, row := range catalog.HTTP {
		if len(row) != 5 || seen[row[1]] {
			t.Fatal("duplicate or malformed manifest entry")
		}
		seen[row[1]] = true
		method, path, ok := strings.Cut(row[1], " ")
		if !ok {
			t.Fatal("bad endpoint")
		}
		want, ok := map[string][3]int{"公": {400, 400, 400}, "登": {401, 400, 400}, "管": {401, 403, 400}}[row[2]]
		if !ok {
			t.Fatal("unknown permission")
		}
		got := [3]int{visit(method, path, ""), visit(method, path, x.user), visit(method, path, x.admin)}
		if got != want {
			t.Errorf("%s %s anonymous/member/admin %v, want %v", row[0], row[1], got, want)
		}
	}
	t.Log("H01-H76: checked 228 method, route and role outcomes")
	node := x.node("gate", "192.0.2.14").I("id")
	tid := x.tunnel("h09", node, 0)
	x.grant(tid)
	id := x.rule(tid, "owner", 23145)
	x.exec("UPDATE forward SET effective_engine='nftables',forward_engine='nftables',desired_rev=3,confirmed_rev=3 WHERE id=?", id)
	x.exec("INSERT INTO engine_operation (op_id,owner_kind,owner_id,operation_kind,rev,phase) VALUES ('h09','forward',?,'edit',3,'CONFIRMED')", id)
	count := len(x.calls)
	x.member("engine-operation/rollback?operationId=h09&expectedRevision=3", Row{}, 409)
	x.exec("UPDATE forward SET user_id=1 WHERE id=?", id)
	x.member("engine-operation/rollback?operationId=h09&expectedRevision=3", Row{}, 403)
	if len(x.calls) != count || x.int("SELECT count(*) FROM engine_switch") != 0 {
		t.Fatal("unauthorized operation was dispatched")
	}
}
