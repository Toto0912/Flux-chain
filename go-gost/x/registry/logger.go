package registry

import (
	"github.com/go-gost/core/logger"
)

type loggerRegistry struct {
	registry[logger.Logger]
}

func (r *loggerRegistry) Register(name string, v logger.Logger) error {
	return r.registry.Register(name, v)
}

// SetLoggers publishes the loader's already validated name bindings.
// File ownership remains with the loader, not the registry.
func SetLoggers(next map[string]logger.Logger) {
	for name, log := range next {
		loggerReg.m.Store(name, log)
	}
	for name := range loggerReg.GetAll() {
		if _, ok := next[name]; !ok {
			loggerReg.m.Delete(name)
		}
	}
}
