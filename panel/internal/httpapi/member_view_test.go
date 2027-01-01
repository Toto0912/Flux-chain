package httpapi

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestMemberSwitchView(t *testing.T) {
	for _, value := range []any{[]Row{{"resourceId": "secret", "reason": "USAGE_PENDING", "activeFlows": 2}}, []any{map[string]any{"resourceId": "secret", "activeFlows": float64(2), "reason": "USAGE_PENDING"}}} {
		v := Row{"nodes": []Row{{"nodeId": 5, "nodeName": "出口", "resources": value, "problem": "TIMEOUT", "ackAt": 123, "raw": "secret"}, {"retired": true}, {"problem": "secret diagnostic", "resources": []Row{{"reason": "secret diagnostic"}}}}, "waiting": Row{"nodeId": 5, "problem": "TIMEOUT", "raw": "secret diagnostic"}}
		memberSwitchView(v)
		b, e := json.Marshal(v)
		if e != nil || strings.Contains(string(b), "secret") || strings.Contains(string(b), "nodeId") || strings.Contains(string(b), "resourceId") {
			t.Fatal(string(b), e)
		}
		nodes := v["nodes"].([]Row)
		if nodes[2].S("problem") != "UNCONFIRMED" || nodes[2]["resources"].([]Row)[0].S("reason") != "UNCONFIRMED" {
			t.Fatal("raw diagnostic")
		}
		items := nodes[0]["resources"].([]Row)
		if len(items) != 1 || items[0].I("activeFlows") != 2 || items[0].S("reason") != "USAGE_PENDING" || nodes[0].S("problem") != "TIMEOUT" || nodes[0].I("ackAt") != 123 || !nodes[1].Bool("retired") || nodes[1]["resources"].([]Row) == nil {
			t.Fatal(string(b))
		}
	}
}

func TestMemberHealthError(t *testing.T) {
	for raw, want := range map[string]string{
		"": "",
		"lookup example.test on 192.0.2.5:53: timed out": "地址解析失败",
		"read udp 192.0.2.6:1234: i/o timeout":           "探测超时",
		"dial tcp [2001:db8::1]:443: connection refused": "连接被拒绝",
		"unknown failure 192.0.2.2":                      "探测失败",
	} {
		if got := memberHealthError(raw); got != want {
			t.Fatalf("got %q, want %q", got, want)
		}
	}
}

func TestMemberForwardEditDescription(t *testing.T) {
	s := forwardSpec{Rule: Row{"in_port": 13001, "out_port": 17571}, Tunnel: Row{"type": 2, "protocol": "tls"}, Entry: Row{"name": "entry"}, Exit: Row{"name": "internal"}}
	var c Call
	if v := c.editDescription(s, "gost"); !strings.Contains(v, "internal:17571") {
		t.Fatal("missing admin details", v)
	}
	c.Actor.Role = 1
	if v := c.editDescription(s, "gost"); v != "GOST · entry:13001" {
		t.Fatal("unexpected member details", v)
	}
}
