package wrapper

import (
	"bytes"
	"context"
	"io"
	"net"

	"github.com/go-gost/core/limiter"
	"github.com/go-gost/core/limiter/traffic"
)

// readWriter is an io.ReadWriter with traffic limiter supported.
type readWriter struct {
	io.ReadWriter
	rbuf    bytes.Buffer
	limiter traffic.TrafficLimiter
	opts    []limiter.Option
	key     string
}

func WrapReadWriter(limiter traffic.TrafficLimiter, rw io.ReadWriter, key string, opts ...limiter.Option) io.ReadWriter {
	if limiter == nil {
		return rw
	}

	return &readWriter{
		ReadWriter: rw,
		limiter:    limiter,
		opts:       opts,
		key:        key,
	}
}

func (p *readWriter) Read(b []byte) (int, error) {
	ctx := context.Background()
	return readLimited(ctx, p.ReadWriter, &p.rbuf, b, p.limiter.In(ctx, p.key, p.opts...))
}

func (p *readWriter) Write(b []byte) (int, error) {
	ctx := context.Background()
	return writeLimited(ctx, p.ReadWriter, b, p.limiter.Out(ctx, p.key, p.opts...))
}

func allowance(ctx context.Context, lim traffic.Limiter, size int) (int, error) {
	n := lim.Wait(ctx, size)
	if ctx.Err() != nil {
		return 0, net.ErrClosed
	}
	if n <= 0 || n > size {
		return 0, io.ErrNoProgress
	}
	return n, nil
}

func readLimited(ctx context.Context, r io.Reader, pending *bytes.Buffer, b []byte, lim traffic.Limiter) (int, error) {
	if ctx.Err() != nil {
		return 0, net.ErrClosed
	}
	if len(b) == 0 {
		return 0, nil
	}
	active := lim != nil && lim.Limit() > 0
	// A live limiter change must never bypass bytes already read from the wire.
	if pending.Len() > 0 {
		if !active {
			return pending.Read(b)
		}
		n, err := allowance(ctx, lim, min(len(b), pending.Len()))
		if err != nil {
			return 0, err
		}
		return pending.Read(b[:n])
	}
	n, err := r.Read(b)
	if !active || n == 0 || err != nil {
		return n, err
	}
	allowed, err := allowance(ctx, lim, n)
	if err != nil {
		return 0, err
	}
	if allowed < n {
		pending.Write(b[allowed:n])
	}
	return allowed, nil
}

func writeLimited(ctx context.Context, w io.Writer, b []byte, lim traffic.Limiter) (int, error) {
	if ctx.Err() != nil {
		return 0, net.ErrClosed
	}
	if lim == nil || lim.Limit() <= 0 {
		return w.Write(b)
	}
	total := 0
	for len(b) > 0 {
		burst, err := allowance(ctx, lim, len(b))
		if err != nil {
			return total, err
		}
		n, err := w.Write(b[:burst])
		total += n
		if err != nil {
			return total, err
		}
		if n == 0 {
			return total, io.ErrShortWrite
		}
		b = b[n:]
	}
	return total, nil
}
