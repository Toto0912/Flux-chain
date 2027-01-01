package serial

import (
	"context"
	"net"

	"github.com/go-gost/core/dialer"
	"github.com/go-gost/core/logger"
	md "github.com/go-gost/core/metadata"
	serial "github.com/go-gost/x/internal/util/serial"
	"github.com/go-gost/x/registry"
)

func init() {
	registry.DialerRegistry().Register("serial", NewDialer)
}

type serialDialer struct {
	logger logger.Logger
}

func NewDialer(opts ...dialer.Option) dialer.Dialer {
	options := &dialer.Options{}
	for _, opt := range opts {
		opt(options)
	}

	return &serialDialer{
		logger: options.Logger,
	}
}

func (*serialDialer) Init(md.Metadata) error {
	return nil
}

func (d *serialDialer) Dial(ctx context.Context, addr string, opts ...dialer.DialOption) (net.Conn, error) {
	var options dialer.DialOptions
	for _, opt := range opts {
		opt(&options)
	}

	cfg := serial.ParseConfigFromAddr(addr)
	port, err := serial.OpenPort(cfg)
	if err != nil {
		return nil, err
	}

	return serial.NewConn(port, &serial.Addr{Port: cfg.Name}, nil), nil
}
