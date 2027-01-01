package registry

import (
	"github.com/go-gost/core/service"
)

type serviceRegistry struct {
	registry[service.Service]
}

// ReplaceServices publishes only listeners prepared by the successful reload.
func ReplaceServices(next map[string]service.Service) {
	for _, old := range serviceReg.swap(next) {
		_ = old.Close()
	}
}
