package main

import (
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"sync"

	"context"
	"errors"
	"github.com/go-gost/core/auth"
	"github.com/go-gost/core/logger"
	"github.com/go-gost/core/service"
	api_service "github.com/go-gost/x/api/service"
	xauth "github.com/go-gost/x/auth"
	"github.com/go-gost/x/config"
	"github.com/go-gost/x/config/loader"
	auth_parser "github.com/go-gost/x/config/parsing/auth"
	"github.com/go-gost/x/config/parsing/parser"
	xmetrics "github.com/go-gost/x/metrics"
	metrics "github.com/go-gost/x/metrics/service"
	"github.com/go-gost/x/registry"
	xservice "github.com/go-gost/x/service"
	"github.com/judwhite/go-svc"
	"net/http"
	"os"

	"strings"

	"time"
)

type program struct {
	startReporter func([]string, func(wire.Admission) error) func()
	mu            sync.Mutex
	stopped       bool
	started       bool
	startErr      error
	stopReporter  func()
	srvApi        service.Service
	srvMetrics    service.Service
	srvProfiling  *http.Server

	cancel context.CancelFunc
}

func (p *program) Init(env svc.Environment) error {
	parser.Init(parser.Args{
		CfgFile:     cfgFile,
		Services:    services,
		Nodes:       nodes,
		Debug:       debug,
		Trace:       trace,
		ApiAddr:     apiAddr,
		MetricsAddr: metricsAddr,
	})

	return nil
}

func (p *program) Start() error {
	cfg, err := parser.Parse()
	if err != nil {
		return err
	}

	if outputFormat != "" {
		if err := cfg.Write(os.Stdout, outputFormat); err != nil {
			return err
		}
		os.Exit(0)
	}

	if p.startReporter == nil {
		return errors.New("missing panel admission handler")
	}
	var names []string
	for _, svc := range cfg.Services {
		if svc != nil {
			names = append(names, svc.Name)
		}
	}
	p.stopReporter = p.startReporter(names, func(a wire.Admission) error {
		p.mu.Lock()
		defer p.mu.Unlock()
		if p.stopped {
			return context.Canceled
		}
		if !a.Active {
			return errors.New("maintenance")
		}
		if p.started || p.startErr != nil {
			return p.startErr
		}
		p.startErr = p.activate(cfg, a.Services)
		p.started = p.startErr == nil
		return p.startErr
	})
	return nil
}

// Startup authorization is per service. Keep inactive records editable, but
// never bind a listener simply because a legacy file contains it.
func (p *program) activate(cfg *config.Config, names []string) error {
	allowed := make(map[string]bool, len(names))
	for _, name := range names {
		allowed[name] = true
	}
	for _, svc := range cfg.Services {
		if svc == nil {
			return errors.New("invalid service in stored config")
		}
		if !allowed[svc.Name] {
			if svc.Metadata == nil {
				svc.Metadata = make(map[string]any)
			}
			svc.Metadata["paused"] = true
		}
	}
	config.Set(cfg)
	if err := loader.Load(cfg); err != nil {
		return err
	}
	if err := p.run(cfg, registry.ServiceRegistry().GetAll()); err != nil {
		return err
	}
	ctx, cancel := context.WithCancel(context.Background())
	p.cancel = cancel
	xservice.StartNftCoordinator(ctx)
	go func() {
		select {
		case <-time.After(2 * time.Second):
			xservice.StartConfigReporter(ctx)
		case <-ctx.Done():
		}
	}()
	return nil
}

func (p *program) run(cfg *config.Config, services map[string]service.Service) error {
	for _, svc := range services {
		svc := svc
		go func() {
			svc.Serve()
		}()
	}

	if p.srvApi != nil {
		p.srvApi.Close()
		p.srvApi = nil
	}
	if cfg.API != nil {
		s, err := buildApiService(cfg.API)
		if err != nil {
			return err
		}

		p.srvApi = s

		go func() {
			defer s.Close()

			log := logger.Default().WithFields(map[string]any{"kind": "service", "service": "@api"})

			log.Info("listening on ", s.Addr())
			if err := s.Serve(); !errors.Is(err, http.ErrServerClosed) {
				log.Error(err)
			}
		}()
	}

	xmetrics.Enable(false)
	if p.srvMetrics != nil {
		p.srvMetrics.Close()
		p.srvMetrics = nil
	}
	if cfg.Metrics != nil && cfg.Metrics.Addr != "" {
		s, err := buildMetricsService(cfg.Metrics)
		if err != nil {
			return err
		}

		p.srvMetrics = s

		xmetrics.Enable(true)

		go func() {
			defer s.Close()

			log := logger.Default().WithFields(map[string]any{"kind": "service", "service": "@metrics"})

			log.Info("listening on ", s.Addr())
			if err := s.Serve(); !errors.Is(err, http.ErrServerClosed) {
				log.Error(err)
			}
		}()
	}

	if p.srvProfiling != nil {
		p.srvProfiling.Close()
		p.srvProfiling = nil
	}
	if cfg.Profiling != nil {
		addr := cfg.Profiling.Addr
		if addr == "" {
			addr = ":6060"
		}
		s := &http.Server{
			Addr: addr,
		}
		p.srvProfiling = s

		go func() {
			defer s.Close()

			log := logger.Default().WithFields(map[string]any{"kind": "service", "service": "@profiling"})

			log.Info("listening on ", addr)
			if err := s.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
				log.Error(err)
			}
		}()
	}

	return nil
}

func (p *program) Stop() error {
	if p.stopReporter != nil {
		p.stopReporter()
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.stopped = true
	if p.cancel != nil {
		p.cancel()
	}
	var shutdown error
	if p.started {
		shutdown = xservice.StopNftCoordinator()
	}

	for name, srv := range registry.ServiceRegistry().GetAll() {
		if owner, ok := srv.(interface {
			Connections() *xservice.TCPConnections
		}); ok {
			owner.Connections().CloseActiveTCP()
		}
		srv.Close()
		logger.Default().Debugf("service %s shutdown", name)
	}

	if p.srvApi != nil {
		p.srvApi.Close()
		logger.Default().Debug("service @api shutdown")
	}
	if p.srvMetrics != nil {
		p.srvMetrics.Close()
		logger.Default().Debug("service @metrics shutdown")
	}
	if p.srvProfiling != nil {
		p.srvProfiling.Close()
		logger.Default().Debug("service @profiling shutdown")
	}

	if c := xservice.CurrentCollector(); c != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		flushErr := c.Flush(ctx)
		if flushErr == nil {
			flushErr = c.Book.Compact()
		}
		if shutdown == nil && flushErr == nil && c.Seal != nil {
			shutdown = c.Seal()
		}
		shutdown = errors.Join(shutdown, flushErr, c.Book.Close())
		if c.CloseControl != nil {
			shutdown = errors.Join(shutdown, c.CloseControl())
		}
		xservice.SetCollector(nil)
	}
	return shutdown
}

func buildApiService(cfg *config.APIConfig) (service.Service, error) {
	var authers []auth.Authenticator
	if auther := auth_parser.ParseAutherFromAuth(cfg.Auth); auther != nil {
		authers = append(authers, auther)
	}
	if cfg.Auther != "" {
		authers = append(authers, registry.AutherRegistry().Get(cfg.Auther))
	}

	var auther auth.Authenticator
	if len(authers) > 0 {
		auther = xauth.AuthenticatorGroup(authers...)
	}

	network := "tcp"
	addr := cfg.Addr
	if strings.HasPrefix(addr, "unix://") {
		network = "unix"
		addr = strings.TrimPrefix(addr, "unix://")
	}
	return api_service.NewService(
		network, addr,
		api_service.PathPrefixOption(cfg.PathPrefix),
		api_service.AccessLogOption(cfg.AccessLog),
		api_service.AutherOption(auther),
	)
}

func buildMetricsService(cfg *config.MetricsConfig) (service.Service, error) {
	auther := auth_parser.ParseAutherFromAuth(cfg.Auth)
	if cfg.Auther != "" {
		auther = registry.AutherRegistry().Get(cfg.Auther)
	}

	network := "tcp"
	addr := cfg.Addr
	if strings.HasPrefix(addr, "unix://") {
		network = "unix"
		addr = strings.TrimPrefix(addr, "unix://")
	}
	return metrics.NewService(
		network, addr,
		metrics.PathOption(cfg.Path),
		metrics.AutherOption(auther),
	)
}
