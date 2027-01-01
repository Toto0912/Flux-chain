package chain

import (
	"context"
	"errors"
	"net"
	"testing"
	"time"

	"github.com/Toto0912/Flux-chain/shared/protocol/outbound"
	cchain "github.com/go-gost/core/chain"
	xlogger "github.com/go-gost/x/logger"
)

func TestDirectTCPCandidateCheck(t *testing.T) {
	listener, e := net.Listen("tcp4", "127.0.0.1:0")
	if e != nil {
		t.Fatal(e)
	}
	defer listener.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	route := defaultRoute{checkAddress: (&outbound.Policy{}).CheckDialAddress}
	_, port, _ := net.SplitHostPort(listener.Addr().String())
	// Exercise the socket callback independently of the early localhost check.
	conn, err := route.Dial(ctx, "tcp4", net.JoinHostPort("localhost", port), cchain.LoggerDialOption(xlogger.Nop()))
	if conn != nil {
		conn.Close()
		t.Fatal("connected to a local address")
	}
	if !errors.Is(err, outbound.ErrDenied) {
		t.Fatal(err)
	}
	router := NewRouter(cchain.LoggerRouterOption(xlogger.Nop()))
	admin, err := router.Dial(ctx, "tcp4", listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	admin.Close()
	router.TargetPolicy = &outbound.Policy{}
	if _, err = router.Dial(ctx, "tcp", listener.Addr().String()); !errors.Is(err, outbound.ErrDenied) {
		t.Fatal(err)
	}
}
