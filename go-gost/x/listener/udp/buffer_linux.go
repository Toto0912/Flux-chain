package udp

import (
	"net"
	"os"
	"strconv"
	"strings"
	"sync"

	"github.com/go-gost/core/logger"
	"golang.org/x/sys/unix"
)

const forwardBufferBytes = 256 * 1024

// Read the node-wide policy once. Zero means leave the socket untouched.
var forwardBufferEnabled = sync.OnceValue(func() bool {
	switch strings.TrimSpace(os.Getenv("FLUXCHAIN_UDP_RCVBUF_KIB")) {
	case "", "256":
		return true
	case "0":
		return false
	default:
		logger.Default().Warn("invalid FLUXCHAIN_UDP_RCVBUF_KIB (expected 0 or 256), keeping system default")
		return false
	}
})

// EnableForwardBuffer is called before Init only for panel-managed native UDP.
func (l *udpListener) EnableForwardBuffer() {
	if forwardBufferEnabled() {
		l.configureSocket = configureForwardBuffer
	}
}

func socketReceiveBuffer(conn *net.UDPConn) (int, error) {
	raw, err := conn.SyscallConn()
	if err != nil {
		return 0, err
	}
	var size int
	var readErr error
	err = raw.Control(func(fd uintptr) {
		size, readErr = unix.GetsockoptInt(int(fd), unix.SOL_SOCKET, unix.SO_RCVBUF)
	})
	if err != nil {
		return 0, err
	}
	return size, readErr
}

// Linux reports twice the requested SO_RCVBUF for socket bookkeeping.
// Keep larger defaults and avoid silently applying a capped setting.
func configureForwardBuffer(conn *net.UDPConn, log logger.Logger) {
	before, err := socketReceiveBuffer(conn)
	if err != nil {
		log.Warnf("UDP SO_RCVBUF read failed, keeping system default: %v", err)
		return
	}
	if before >= 2*forwardBufferBytes {
		log.Debugf("UDP SO_RCVBUF already sufficient: %d bytes", before)
		return
	}
	limit, err := os.ReadFile("/proc/sys/net/core/rmem_max")
	if err != nil {
		log.Warnf("UDP rmem_max unavailable, keeping system default: %v", err)
		return
	}
	maxBytes, err := strconv.Atoi(strings.TrimSpace(string(limit)))
	if err != nil {
		log.Warnf("invalid UDP rmem_max, keeping system default: %v", err)
		return
	}
	if maxBytes < forwardBufferBytes {
		log.Warnf("UDP rmem_max=%d below request=%d, keeping SO_RCVBUF=%d", maxBytes, forwardBufferBytes, before)
		return
	}
	if err := conn.SetReadBuffer(forwardBufferBytes); err != nil {
		log.Warnf("UDP SO_RCVBUF request failed, keeping system default: %v", err)
		return
	}
	after, err := socketReceiveBuffer(conn)
	if err != nil {
		log.Warnf("UDP SO_RCVBUF readback failed: %v", err)
		return
	}
	if after < before {
		// The limit may have changed between the check and setsockopt.
		if err := conn.SetReadBuffer((before + 1) / 2); err != nil {
			log.Warnf("UDP SO_RCVBUF decreased from %d to %d, restore failed: %v", before, after, err)
			return
		}
		restored, err := socketReceiveBuffer(conn)
		if err != nil || restored < before {
			log.Warnf("UDP SO_RCVBUF restore unconfirmed: before=%d actual=%d error=%v", before, restored, err)
			return
		}
		log.Warnf("UDP SO_RCVBUF decreased from %d to %d, restored to %d", before, after, restored)
		return
	}
	if after < 2*forwardBufferBytes {
		log.Warnf("UDP SO_RCVBUF limited: requested=%d actual=%d", forwardBufferBytes, after)
		return
	}
	log.Infof("UDP SO_RCVBUF requested=%d before=%d actual=%d", forwardBufferBytes, before, after)
}
