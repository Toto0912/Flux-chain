package socket

import (
	"context"
	"encoding/json"
	"github.com/go-gost/x/internal/util/segment"
	"net"
	"testing"
	"time"
)

func TestChainSegmentContract(t *testing.T) {
	var q segmentCommand
	if err := json.Unmarshal([]byte(`{"chainId":7,"deploymentId":"d17","roundId":"r41","edgeId":"bc1","kind":"RELAY_LOCAL","transport":"tls","sourceNodeId":3,"destNodeId":4,"sourceService":"fcx_7_3","endpoint":{"service":"fcx_7_4","host":"192.0.2.4","port":31001},"timeoutMs":3000}`), &q); err != nil || !q.valid(true) {
		t.Fatal("prepare")
	}
	q.Ticket, _ = segment.Issue(q.Endpoint.Service, q.scope())
	if !q.valid(false) || q.valid(true) || q.managed(false) {
		t.Fatal("accepted absent service")
	}
	for _, mutate := range []func(*segmentCommand){
		func(c *segmentCommand) { c.RoundID = "" }, func(c *segmentCommand) { c.Kind = "OTHER" },
		func(c *segmentCommand) { c.Transport = "OTHER" }, func(c *segmentCommand) { c.TimeoutMs = 999 },
		func(c *segmentCommand) { c.Endpoint.Service = "fcx_70_4" }, func(c *segmentCommand) { c.SourceService = "unmanaged" },
		func(c *segmentCommand) { c.Endpoint.Host = "0.0.0.0" }, func(c *segmentCommand) { c.TargetRef = "T1" },
	} {
		bad := q
		mutate(&bad)
		if bad.valid(false) {
			t.Error("invalid accepted")
		}
	}
}
func TestSegmentNoAckOnPlainTCP(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	go func() {
		if c, e := ln.Accept(); e == nil {
			c.Close()
		}
	}()
	q := segmentCommand{Transport: "tls", Kind: "RELAY_LOCAL", Endpoint: segmentEndpoint{"fcx_1_2", "127.0.0.1", ln.Addr().(*net.TCPAddr).Port}}
	q.Ticket, _ = segment.Issue(q.Endpoint.Service, q.scope())
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if phase, _, e := q.run(ctx); e == nil || phase != "HANDSHAKE" {
		t.Fatal("plain tcp counted as tls")
	}
}

func TestSegmentMetadataAfterRestart(t *testing.T) {
	for _, key := range []string{"fluxchainStunKey", "fluxchainstunkey"} {
		if !hasSegmentKey(map[string]any{key: "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"}) || hasSegmentKey(map[string]any{key: "invalid"}) {
			t.Fatal(key)
		}
	}
}
