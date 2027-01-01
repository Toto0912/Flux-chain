package loader

import (
	"errors"
	"fmt"
	"os"

	"github.com/go-gost/core/logger"
	"github.com/go-gost/core/service"
	"github.com/go-gost/x/config"
	"github.com/go-gost/x/config/parsing"
	admission_parser "github.com/go-gost/x/config/parsing/admission"
	auth_parser "github.com/go-gost/x/config/parsing/auth"
	bypass_parser "github.com/go-gost/x/config/parsing/bypass"
	chain_parser "github.com/go-gost/x/config/parsing/chain"
	hop_parser "github.com/go-gost/x/config/parsing/hop"
	hosts_parser "github.com/go-gost/x/config/parsing/hosts"
	ingress_parser "github.com/go-gost/x/config/parsing/ingress"
	limiter_parser "github.com/go-gost/x/config/parsing/limiter"
	observer_parser "github.com/go-gost/x/config/parsing/observer"
	resolver_parser "github.com/go-gost/x/config/parsing/resolver"
	router_parser "github.com/go-gost/x/config/parsing/router"
	sd_parser "github.com/go-gost/x/config/parsing/sd"
	"github.com/go-gost/x/config/servicestate"
	xlogger "github.com/go-gost/x/logger"
	"github.com/go-gost/x/registry"
)

var (
	defaultLoader *loader = &loader{}
)

func Load(cfg *config.Config) error {
	return servicestate.WithConfigLock(func() error {
		_, err := defaultLoader.load(cfg, false)
		return err
	})
}

// Reload serializes reading the file, publishing it and rebuilding the registries
// with panel-side changes. Return only services created by this reload.
func Reload(read func() (*config.Config, error)) (*config.Config, map[string]service.Service, error) {
	var cfg *config.Config
	var services map[string]service.Service
	err := servicestate.WithConfigLock(func() error {
		var err error
		cfg, err = read()
		if err != nil {
			return err
		}
		// Some service parsers fill defaults in place. Publish the original
		// snapshot only after the replacement has successfully loaded.
		services, err = defaultLoader.load(config.Clone(cfg), true)
		if err != nil {
			return err
		}
		config.Set(cfg)
		return nil
	})
	return cfg, services, err
}

type loader struct {
	active          *outputs
	defaultCertFile bool
}

func (l *loader) load(cfg *config.Config, reload bool) (map[string]service.Service, error) {
	if cfg == nil {
		return nil, errors.New("missing configuration")
	}
	next := new(outputs)
	if err := next.prepare(cfg, reload || l.active != nil); err != nil {
		next.close()
		return nil, err
	}
	// BuildDefaultTLSConfig also checks cert.pem when no TLS block is set.
	// Adding or removing that file must still trigger normal TLS loading.
	var defaultCertFile bool
	if cfg.TLS == nil {
		_, err := os.Stat("cert.pem")
		defaultCertFile = !os.IsNotExist(err)
	}
	if reload && l.active != nil && !l.defaultCertFile && !defaultCertFile && canKeepListeners(cfg) {
		// Even an identical file can follow external log rotation. Reopen
		// outputs as usual, but never call Serve twice on a live listener.
		next.commit(l.active, next.bind(l.active))
		l.active = next
		return nil, nil
	}
	previousDefault := logger.Default()
	previousNames := registry.LoggerRegistry().GetAll()
	previousTLS := parsing.DefaultTLSConfig()
	bindings := next.bind(l.active)

	var defs registry.Batch
	listeners := listenerChange{reload: reload}
	tlsCfg, err := parsing.BuildDefaultTLSConfig(cfg.TLS)
	if err == nil {
		parsing.SetDefaultTLSConfig(tlsCfg)
		err = prepare(cfg, &defs, &listeners)
	}
	if err != nil {
		err = errors.Join(err, listeners.discard())
		defs.Finish(false)
		if previousDefault != nil {
			logger.SetDefault(previousDefault)
		} else {
			logger.SetDefault(xlogger.Nop())
		}
		registry.SetLoggers(previousNames)
		parsing.SetDefaultTLSConfig(previousTLS)
		for _, out := range next.loggers {
			out.Replace(new(xlogger.Output))
		}
		next.close()
		return nil, errors.Join(err, listeners.restore())
	}
	defs.Finish(true)
	next.commit(l.active, bindings)
	listeners.commit()
	l.defaultCertFile = defaultCertFile
	l.active = next
	return listeners.next, nil
}

func prepare(cfg *config.Config, defs *registry.Batch, listeners *listenerChange) error {
	nextAuthers := registry.Stage(defs, registry.AutherRegistry())
	for _, autherCfg := range cfg.Authers {
		if autherCfg == nil {
			return fmt.Errorf("invalid entry in Authers")
		}
		if err := nextAuthers.Add(autherCfg.Name, auth_parser.ParseAuther(autherCfg)); err != nil {
			return err
		}
	}

	nextAdmissions := registry.Stage(defs, registry.AdmissionRegistry())
	for _, admissionCfg := range cfg.Admissions {
		if admissionCfg == nil {
			return fmt.Errorf("invalid entry in Admissions")
		}
		if err := nextAdmissions.Add(admissionCfg.Name, admission_parser.ParseAdmission(admissionCfg)); err != nil {
			return err
		}
	}

	nextBypasses := registry.Stage(defs, registry.BypassRegistry())
	for _, bypassCfg := range cfg.Bypasses {
		if bypassCfg == nil {
			return fmt.Errorf("invalid entry in Bypasses")
		}
		if err := nextBypasses.Add(bypassCfg.Name, bypass_parser.ParseBypass(bypassCfg)); err != nil {
			return err
		}
	}

	nextResolvers := registry.Stage(defs, registry.ResolverRegistry())
	for _, resolverCfg := range cfg.Resolvers {
		if resolverCfg == nil {
			return fmt.Errorf("invalid entry in Resolvers")
		}
		r, err := resolver_parser.ParseResolver(resolverCfg)
		if err != nil {
			return err
		}
		if err := nextResolvers.Add(resolverCfg.Name, r); err != nil {
			return err
		}
	}

	nextHosts := registry.Stage(defs, registry.HostsRegistry())
	for _, hostsCfg := range cfg.Hosts {
		if hostsCfg == nil {
			return fmt.Errorf("invalid entry in Hosts")
		}
		if err := nextHosts.Add(hostsCfg.Name, hosts_parser.ParseHostMapper(hostsCfg)); err != nil {
			return err
		}
	}

	nextIngresses := registry.Stage(defs, registry.IngressRegistry())
	for _, ingressCfg := range cfg.Ingresses {
		if ingressCfg == nil {
			return fmt.Errorf("invalid entry in Ingresses")
		}
		if err := nextIngresses.Add(ingressCfg.Name, ingress_parser.ParseIngress(ingressCfg)); err != nil {
			return err
		}
	}

	nextRouters := registry.Stage(defs, registry.RouterRegistry())
	for _, routerCfg := range cfg.Routers {
		if routerCfg == nil {
			return fmt.Errorf("invalid entry in Routers")
		}
		if err := nextRouters.Add(routerCfg.Name, router_parser.ParseRouter(routerCfg)); err != nil {
			return err
		}
	}

	nextSDs := registry.Stage(defs, registry.SDRegistry())
	for _, sdCfg := range cfg.SDs {
		if sdCfg == nil {
			return fmt.Errorf("invalid entry in SDs")
		}
		if err := nextSDs.Add(sdCfg.Name, sd_parser.ParseSD(sdCfg)); err != nil {
			return err
		}
	}

	nextObservers := registry.Stage(defs, registry.ObserverRegistry())
	for _, observerCfg := range cfg.Observers {
		if observerCfg == nil {
			return fmt.Errorf("invalid entry in Observers")
		}
		if err := nextObservers.Add(observerCfg.Name, observer_parser.ParseObserver(observerCfg)); err != nil {
			return err
		}
	}

	nextLimiters := registry.Stage(defs, registry.TrafficLimiterRegistry())
	for _, limiterCfg := range cfg.Limiters {
		if limiterCfg == nil {
			return fmt.Errorf("invalid entry in Limiters")
		}
		if err := nextLimiters.Add(limiterCfg.Name, limiter_parser.ParseTrafficLimiter(limiterCfg)); err != nil {
			return err
		}
	}

	nextCLimiters := registry.Stage(defs, registry.ConnLimiterRegistry())
	for _, limiterCfg := range cfg.CLimiters {
		if limiterCfg == nil {
			return fmt.Errorf("invalid entry in CLimiters")
		}
		if err := nextCLimiters.Add(limiterCfg.Name, limiter_parser.ParseConnLimiter(limiterCfg)); err != nil {
			return err
		}
	}

	nextRLimiters := registry.Stage(defs, registry.RateLimiterRegistry())
	for _, limiterCfg := range cfg.RLimiters {
		if limiterCfg == nil {
			return fmt.Errorf("invalid entry in RLimiters")
		}
		if err := nextRLimiters.Add(limiterCfg.Name, limiter_parser.ParseRateLimiter(limiterCfg)); err != nil {
			return err
		}
	}

	nextHops := registry.Stage(defs, registry.HopRegistry())
	for _, hopCfg := range cfg.Hops {
		if hopCfg == nil {
			return fmt.Errorf("invalid entry in Hops")
		}
		hop, err := hop_parser.ParseHop(hopCfg, logger.Default())
		if err != nil {
			return err
		}
		if err := nextHops.Add(hopCfg.Name, hop); err != nil {
			return err
		}
	}

	nextChains := registry.Stage(defs, registry.ChainRegistry())
	for _, chainCfg := range cfg.Chains {
		if chainCfg == nil {
			return fmt.Errorf("invalid entry in Chains")
		}
		c, err := chain_parser.ParseChain(chainCfg, logger.Default())
		if err != nil {
			return err
		}
		if err := nextChains.Add(chainCfg.Name, c); err != nil {
			return err
		}
	}

	return listeners.prepare(cfg.Services, nextLimiters.Has)
}
