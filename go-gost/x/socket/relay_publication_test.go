package socket

import (
	"context"
	"errors"
	"net"
	"os"
	"testing"
	"time"

	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"github.com/Toto0912/Flux-chain/shared/protocol/gost"
	"github.com/go-gost/core/chain"
	"github.com/go-gost/core/logger"
	xchain "github.com/go-gost/x/chain"
	"github.com/go-gost/x/config"
	parser "github.com/go-gost/x/config/parsing/chain"
	xlogger "github.com/go-gost/x/logger"
	"github.com/go-gost/x/registry"
)

func TestManagedRouteRequiresEveryHop(t *testing.T) {
	if logger.Default() == nil {
		logger.SetDefault(xlogger.NewLogger())
	}
	ln, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	addr := ln.Addr().String()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	dial := func(ch chain.Chainer, blocked bool) {
		t.Helper()
		c, err := xchain.NewRouter(chain.ChainRouterOption(ch)).Dial(ctx, "tcp", addr)
		if c != nil {
			c.Close()
		}
		if blocked && (!errors.Is(err, xchain.ErrEmptyRoute) || c != nil) || !blocked && (err != nil || c == nil) {
			t.Fatalf("blocked=%v: conn=%v err=%v", blocked, c, err)
		}
	}
	const name = "fcroute_801_0"
	ref := registry.ChainRegistry().Get(name)
	dial(ref, true)
	dial(nil, false)
	// A native GOST hop may decline a destination (intentional bypass).
	h := registry.HopRegistry().Get("absent-relay-test")
	local := xchain.NewChain("local")
	local.AddHop(h)
	dial(local, false)
	cfg := config.ChainConfig{Name: name, Hops: []*config.HopConfig{
		{Name: "first", Nodes: []*config.NodeConfig{{Name: "upstream", Addr: addr}}},
	}}
	ch, err := parser.ParseChain(&cfg, logger.Default())
	if err != nil {
		t.Fatal(err)
	}
	if err = registry.ChainRegistry().Register(name, ch); err != nil {
		t.Fatal(err)
	}
	defer registry.ChainRegistry().Unregister(name)
	ch.(*xchain.Chain).AddHop(h)
	dial(ref, true)
	if err = updateChain(updateChainRequest{Chain: name}); err == nil {
		t.Fatal("accepted empty replacement")
	}
	if registry.ChainRegistry().GetAll()[name] != ch {
		t.Fatal("parse failure replaced working chain")
	}
}

func TestRelayCredentialRetirement(t *testing.T) {
	if logger.Default() == nil {
		logger.SetDefault(xlogger.NewLogger())
	}
	cwd, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	if err = os.Chdir(t.TempDir()); err != nil {
		t.Fatal(err)
	}
	defer os.Chdir(cwd)
	defer config.Set(config.Global())
	config.Set(&config.Config{})
	bundle := func(password string) wire.Bundle {
		return wire.Bundle{Authers: []config.AutherConfig{{
			Name:  gost.ChainAutherName(801, 7, password),
			Auths: []*config.AuthConfig{{Username: "fc_801_7", Password: password}},
		}}}
	}
	old, next := bundle("previous"), bundle("current")
	reg := registry.AutherRegistry()
	a, b := old.Authers[0].Name, next.Authers[0].Name
	defer reg.Unregister(a)
	defer reg.Unregister(b)
	for _, v := range []wire.Bundle{old, next, old} {
		if err := ensureBundle(v); err != nil {
			t.Fatal(err)
		}
	}
	for _, v := range []wire.Bundle{old, next} {
		auth := v.Authers[0]
		if !reg.IsRegistered(auth.Name) {
			t.Fatal("missing authenticator")
		}
		for _, password := range []string{"previous", "current"} {
			_, ok := reg.Get(auth.Name).Authenticate(context.Background(), "fc_801_7", password)
			if ok != (password == auth.Auths[0].Password) {
				t.Fatal("credential crossover")
			}
		}
	}
	engine := &runtimeEngine{}
	config.OnUpdate(func(c *config.Config) error {
		c.Services = []*config.ServiceConfig{{Name: "fcx_801_7", Handler: &config.HandlerConfig{Auther: a}}}
		return nil
	})
	if err := engine.removeUnused(old); err != nil || !reg.IsRegistered(a) {
		t.Fatalf("live credential removed: %v", err)
	}
	if err := engine.removeUnused(next); err != nil || !reg.IsRegistered(a) || reg.IsRegistered(b) {
		t.Fatalf("candidate rollback: %v", err)
	}
}
