package tls

import (
	"context"
	"crypto/tls"
	"net"
	"sync"
	"time"

	"github.com/go-gost/core/limiter"
	"github.com/go-gost/core/listener"
	"github.com/go-gost/core/logger"
	md "github.com/go-gost/core/metadata"
	admission "github.com/go-gost/x/admission/wrapper"
	xnet "github.com/go-gost/x/internal/net"
	"github.com/go-gost/x/internal/net/proxyproto"
	climiter "github.com/go-gost/x/limiter/conn/wrapper"
	limiter_wrapper "github.com/go-gost/x/limiter/traffic/wrapper"
	metrics "github.com/go-gost/x/metrics/wrapper"
	stats "github.com/go-gost/x/observer/stats/wrapper"
	"github.com/go-gost/x/registry"
)

func init() {
	registry.ListenerRegistry().Register("tls", NewListener)
}

type tlsListener struct {
	ln      net.Listener
	logger  logger.Logger
	md      metadata
	options listener.Options
}

func NewListener(opts ...listener.Option) listener.Listener {
	options := listener.Options{}
	for _, opt := range opts {
		opt(&options)
	}
	return &tlsListener{
		logger:  options.Logger,
		options: options,
	}
}

func (l *tlsListener) Init(md md.Metadata) (err error) {
	if err = l.parseMetadata(md); err != nil {
		return
	}

	network := "tcp"
	if xnet.IsIPv4(l.options.Addr) {
		network = "tcp4"
	}

	lc := net.ListenConfig{}
	if l.md.mptcp {
		lc.SetMultipathTCP(true)
		l.logger.Debugf("mptcp enabled: %v", lc.MultipathTCP())
	}
	ln, err := lc.Listen(context.Background(), network, l.options.Addr)
	if err != nil {
		return
	}
	ln = proxyproto.WrapListener(l.options.ProxyProtocol, ln, 10*time.Second)
	ln = metrics.WrapListener(l.options.Service, ln)
	ln = stats.WrapListener(ln, l.options.Stats)
	ln = admission.WrapListener(l.options.Admission, ln)
	ln = limiter_wrapper.WrapListener(l.options.Service, ln, l.options.TrafficLimiter)
	ln = climiter.WrapListener(l.options.ConnLimiter, ln)

	l.ln = newSilentTLSListener(ln, l.options.TLSConfig)

	return
}

func (l *tlsListener) Accept() (conn net.Conn, err error) {
	conn, err = l.ln.Accept()
	if err != nil {
		return
	}

	conn = limiter_wrapper.WrapConn(
		conn,
		l.options.TrafficLimiter,
		conn.RemoteAddr().String(),
		limiter.ScopeOption(limiter.ScopeConn),
		limiter.ServiceOption(l.options.Service),
		limiter.NetworkOption(conn.LocalAddr().Network()),
		limiter.SrcOption(conn.RemoteAddr().String()),
	)

	return
}

func (l *tlsListener) Addr() net.Addr {
	return l.ln.Addr()
}

func (l *tlsListener) Close() error {
	return l.ln.Close()
}

// Limit concurrent handshakes per listener. A slow client must not hold up
// the next Accept, and closing the listener must interrupt unfinished handshakes.
const maxHandshakes = 64

type acceptResult struct {
	conn net.Conn
	err  error
}

type silentTLSListener struct {
	net.Listener
	config *tls.Config
	ctx    context.Context
	cancel context.CancelFunc
	start  sync.Once
	ready  chan acceptResult
}

func newSilentTLSListener(inner net.Listener, config *tls.Config) net.Listener {
	ctx, cancel := context.WithCancel(context.Background())
	return &silentTLSListener{
		Listener: inner, config: config, ctx: ctx, cancel: cancel,
		ready: make(chan acceptResult),
	}
}

func (l *silentTLSListener) Close() error {
	l.cancel()
	return l.Listener.Close()
}

func (l *silentTLSListener) Accept() (net.Conn, error) {
	l.start.Do(func() { go l.serve() })
	r, ok := <-l.ready
	if !ok || l.ctx.Err() != nil {
		if r.conn != nil {
			_ = r.conn.Close()
		}
		return nil, net.ErrClosed
	}
	return r.conn, r.err
}

func (l *silentTLSListener) serve() {
	var wg sync.WaitGroup
	defer close(l.ready)
	defer wg.Wait()
	slots := make(chan struct{}, maxHandshakes)
	for {
		select {
		case <-l.ctx.Done():
			return
		case slots <- struct{}{}:
		}
		conn, err := l.Listener.Accept()
		if err != nil {
			<-slots
			ne, temporary := err.(net.Error)
			temporary = temporary && ne.Temporary()
			if !temporary {
				wg.Wait()
			}
			select {
			case l.ready <- acceptResult{err: err}:
			case <-l.ctx.Done():
				return
			}
			if !temporary {
				return
			}
			continue
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer func() { <-slots }()
			c := tls.Server(conn, l.config)
			ctx, cancel := context.WithTimeout(l.ctx, 10*time.Second)
			err := c.HandshakeContext(ctx)
			cancel()
			if err != nil {
				_ = conn.Close()
				return
			}
			// Ownership passes to Accept only after a successful handshake.
			select {
			case l.ready <- acceptResult{conn: c}:
			case <-l.ctx.Done():
				_ = conn.Close()
			}
		}()
	}
}
