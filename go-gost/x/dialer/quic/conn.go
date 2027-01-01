package quic

import (
	"context"
	"net"
	"sync"
	"sync/atomic"

	"github.com/quic-go/quic-go"
)

type quicSession struct {
	session quic.EarlyConnection
	retired atomic.Bool
	active  atomic.Int64
}

func (session *quicSession) GetConn(ctx context.Context) (*quicConn, error) {
	stream, err := session.session.OpenStreamSync(ctx)
	if err != nil {
		return nil, err
	}
	session.active.Add(1)
	return &quicConn{pool: session,
		Stream: stream,
		laddr:  session.session.LocalAddr(),
		raddr:  session.session.RemoteAddr(),
	}, nil
}

func (session *quicSession) Close() error {
	return session.session.CloseWithError(quic.ApplicationErrorCode(0), "closed")
}

type quicConn struct {
	quic.Stream
	pool  *quicSession
	done  sync.Once
	laddr net.Addr
	raddr net.Addr
}

func (c *quicConn) LocalAddr() net.Addr {
	return c.laddr
}

func (c *quicConn) RemoteAddr() net.Addr {
	return c.raddr
}

// A restarted relay can lose QUIC state while the local transport still
// accepts new streams. Do not route new calls to that connection after a
// relay handshake timeout. Other established streams can finish normally.
func (c *quicConn) RetireSession() {
	if c.pool != nil {
		c.pool.retired.Store(true)
	}
}
func (c *quicConn) Close() (err error) {
	c.done.Do(func() {
		err = c.Stream.Close()
		if c.pool != nil && c.pool.active.Add(-1) == 0 && c.pool.retired.Load() {
			_ = c.pool.Close()
		}
	})
	return
}
