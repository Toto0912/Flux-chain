package service

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os/exec"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/go-gost/core/admission"
	"github.com/go-gost/core/handler"
	"github.com/go-gost/core/listener"
	"github.com/go-gost/core/logger"
	"github.com/go-gost/core/metrics"
	"github.com/go-gost/core/observer"
	"github.com/go-gost/core/observer/stats"
	"github.com/go-gost/core/recorder"
	"github.com/go-gost/core/service"
	ctxvalue "github.com/go-gost/x/ctx"
	xnet "github.com/go-gost/x/internal/net"
	"github.com/go-gost/x/internal/util/forwardhealth"
	xmetrics "github.com/go-gost/x/metrics"
	xstats "github.com/go-gost/x/observer/stats"
	"github.com/rs/xid"
)

type options struct {
	admission       admission.Admission
	recorders       []recorder.RecorderObject
	preUp           []string
	postUp          []string
	preDown         []string
	postDown        []string
	stats           stats.Stats
	observer        observer.Observer
	observerPeriod  time.Duration
	logger          logger.Logger
	preferredTarget func(string) bool
	fifoTarget      func() string
	targetHealth    *forwardhealth.Monitor
}

var protocolFlags atomic.Uint32

func ProtocolMask() int { return int(protocolFlags.Load()) }

func ValidateProtocolFlags(h, t, s int) error {
	for i, v := range []int{h, t, s} {
		if v != 0 && v != 1 {
			return fmt.Errorf("%s must be 0 or 1", []string{"http", "tls", "socks"}[i])
		}
	}
	return nil
}

func SetProtocolBlock(httpOn, tlsOn, socksOn int) {
	protocolFlags.Store(uint32(httpOn | tlsOn<<1 | socksOn<<2))
}

type Option func(opts *options)

func AdmissionOption(admission admission.Admission) Option {
	return func(opts *options) {
		opts.admission = admission
	}
}

func RecordersOption(recorders ...recorder.RecorderObject) Option {
	return func(opts *options) {
		opts.recorders = recorders
	}
}

func PreUpOption(cmds []string) Option {
	return func(opts *options) {
		opts.preUp = cmds
	}
}

func PreDownOption(cmds []string) Option {
	return func(opts *options) {
		opts.preDown = cmds
	}
}

func PostUpOption(cmds []string) Option {
	return func(opts *options) {
		opts.postUp = cmds
	}
}

func PostDownOption(cmds []string) Option {
	return func(opts *options) {
		opts.postDown = cmds
	}
}

func StatsOption(stats stats.Stats) Option {
	return func(opts *options) {
		opts.stats = stats
	}
}

func ObserverOption(observer observer.Observer) Option {
	return func(opts *options) {
		opts.observer = observer
	}
}

func ObserverPeriodOption(period time.Duration) Option {
	return func(opts *options) {
		opts.observerPeriod = period
	}
}

func LoggerOption(logger logger.Logger) Option {
	return func(opts *options) {
		opts.logger = logger
	}
}

func PreferredTargetOption(set func(string) bool) Option {
	return func(opts *options) { opts.preferredTarget = set }
}

func (s *defaultService) SetPreferredTarget(addr string) bool {
	return s.options.preferredTarget != nil && s.options.preferredTarget(addr)
}

func FIFOTargetOption(read func() string) Option {
	return func(opts *options) { opts.fifoTarget = read }
}

func (s *defaultService) FIFOTarget() string {
	if s.options.fifoTarget == nil {
		return ""
	}
	return s.options.fifoTarget()
}

func TargetHealthOption(monitor *forwardhealth.Monitor) Option {
	return func(opts *options) { opts.targetHealth = monitor }
}

type acceptedTCP struct {
	conn   net.Conn
	cancel context.CancelFunc
}
type TCPConnections struct {
	activeMu  sync.Mutex
	activeTCP map[*acceptedTCP]struct{}
	drainTCP  bool
	drainOnly bool
}

type defaultService struct {
	*TCPConnections
	name         string
	listener     listener.Listener
	handler      handler.Handler
	status       *Status
	options      options
	probeContext context.Context
	stopProbes   context.CancelFunc
	tail         *TrafficTail
	listenerOnce sync.Once
	listenerErr  error
}

func NewService(name string, ln listener.Listener, h handler.Handler, opts ...Option) service.Service {
	var options options
	for _, opt := range opts {
		opt(&options)
	}
	s := &defaultService{
		TCPConnections: &TCPConnections{},
		name:           name,
		listener:       ln,
		handler:        h,
		options:        options,
		status: &Status{
			createTime: time.Now(),
			events:     make([]Event, 0, MaxEventSize),
			stats:      options.stats,
		},
	}
	if st, ok := options.stats.(*xstats.Stats); ok && options.observer != nil {
		s.tail = &TrafficTail{name: name, counters: st, done: make(chan struct{})}
	}
	if options.targetHealth != nil {
		s.probeContext, s.stopProbes = context.WithCancel(context.Background())
	}
	s.setState(StateRunning)

	s.execCmds("pre-up", s.options.preUp)

	return s
}

func (s *defaultService) RangeUDPPeers(visit func(net.Addr) bool) {
	if source, ok := s.listener.(interface{ RangeUDPPeers(func(net.Addr) bool) }); ok {
		source.RangeUDPPeers(visit)
	}
}

func (s *defaultService) Addr() net.Addr {
	return s.listener.Addr()
}

func (s *defaultService) Serve() error {

	s.execCmds("post-up", s.options.postUp)
	s.setState(StateReady)
	s.status.addEvent(Event{
		Time:    time.Now(),
		Message: fmt.Sprintf("service %s is listening on %s", s.name, s.listener.Addr()),
	})

	// Stats must outlive every handler, including the last bytes on forced stop.
	statsCtx, cancelStats := context.WithCancel(context.Background())
	defer cancelStats()
	if s.options.targetHealth != nil {
		go s.options.targetHealth.Run(s.probeContext)
	}

	if s.status.Stats() != nil {
		go s.observeStats(statsCtx)
	}

	if v := xmetrics.GetGauge(
		xmetrics.MetricServicesGauge,
		metrics.Labels{}); v != nil {
		v.Inc()
		defer v.Dec()
	}

	var wg sync.WaitGroup
	defer wg.Wait()
	if s.stopProbes != nil {
		defer s.stopProbes()
	}

	var tempDelay time.Duration
	for {
		conn, e := s.listener.Accept()
		if e != nil {

			// TODO: remove Temporary checking
			if ne, ok := e.(net.Error); ok && ne.Temporary() {
				if tempDelay == 0 {
					tempDelay = 1 * time.Second
				} else {
					tempDelay *= 2
				}
				if max := 5 * time.Second; tempDelay > max {
					tempDelay = max
				}

				s.setState(StateFailed)

				s.options.logger.Warnf("accept: %v, retrying in %v", e, tempDelay)
				time.Sleep(tempDelay)
				continue
			}
			s.setState(StateClosed)

			if !errors.Is(e, net.ErrClosed) {
				s.options.logger.Errorf("accept: %v", e)
			}

			return e
		}

		if tempDelay > 0 {
			tempDelay = 0
			s.setState(StateReady)
		}

		clientAddr := conn.RemoteAddr().String()
		if ca, ok := conn.(xnet.ClientAddr); ok {
			if addr := ca.ClientAddr(); addr != nil {
				clientAddr = addr.String()
			}
		}
		clientIP := clientAddr
		if h, _, _ := net.SplitHostPort(clientAddr); h != "" {
			clientIP = h
		}

		sid := xid.New().String()
		ctx := ctxvalue.ContextWithSid(context.Background(), ctxvalue.Sid(sid))
		ctx = ctxvalue.ContextWithClientAddr(ctx, ctxvalue.ClientAddr(clientAddr))
		ctx = ctxvalue.ContextWithHash(ctx, &ctxvalue.Hash{Source: clientIP})

		log := s.options.logger.WithFields(map[string]any{
			"sid": sid,
		})

		for _, rec := range s.options.recorders {
			if rec.Record == recorder.RecorderServiceClientAddress {
				if err := rec.Recorder.Record(ctx, []byte(clientIP)); err != nil {
					log.Errorf("record %s: %v", rec.Record, err)
				}
				break
			}
		}
		if s.options.admission != nil &&
			!s.options.admission.Admit(ctx, clientAddr) {
			conn.Close()
			log.Debugf("admission: %s is denied", clientAddr)
			continue
		}

		// Track accepted TCP streams and UDP peers in the logical service
		// pool. It survives a listener handoff; only a hard stop aborts dials.
		s.activeMu.Lock()
		if s.drainTCP || s.drainOnly {
			s.activeMu.Unlock()
			conn.Close()
			continue
		}
		if s.activeTCP == nil {
			s.activeTCP = make(map[*acceptedTCP]struct{})
		}
		handlerCtx, cancel := context.WithCancel(ctx)
		accepted := &acceptedTCP{conn: conn, cancel: cancel}
		s.activeTCP[accepted] = struct{}{}
		s.activeMu.Unlock()
		wg.Add(1)

		go func() {
			defer wg.Done()
			defer func() { s.activeMu.Lock(); delete(s.activeTCP, accepted); s.activeMu.Unlock() }()
			defer cancel()

			if v := xmetrics.GetCounter(xmetrics.MetricServiceRequestsCounter,
				metrics.Labels{"service": s.name, "client": clientIP}); v != nil {
				v.Inc()
			}

			if v := xmetrics.GetGauge(xmetrics.MetricServiceRequestsInFlightGauge,
				metrics.Labels{"service": s.name, "client": clientIP}); v != nil {
				v.Inc()
				defer v.Dec()
			}

			start := time.Now()
			if v := xmetrics.GetObserver(xmetrics.MetricServiceRequestsDurationObserver,
				metrics.Labels{"service": s.name}); v != nil {
				defer func() {
					v.Observe(float64(time.Since(start).Seconds()))
				}()
			}

			if protocolFlags.Load() != 0 && strings.HasPrefix(conn.RemoteAddr().Network(), "tcp") {
				conn = wrapConnPDetection(conn)
			}

			if err := s.handler.Handle(handlerCtx, conn); err != nil {
				log.Error(err)
				if v := xmetrics.GetCounter(xmetrics.MetricServiceHandlerErrorsCounter,
					metrics.Labels{"service": s.name, "client": clientIP}); v != nil {
					v.Inc()
				}
				if sts := s.status.stats; sts != nil {
					sts.Add(stats.KindTotalErrs, 1)
				}
			}
		}()
	}
}

func (s *defaultService) Status() *Status {
	return s.status
}

func (s *defaultService) LastBusinessTarget() (string, time.Time) {
	if h, ok := s.handler.(interface{ LastBusinessTarget() (string, time.Time) }); ok {
		return h.LastBusinessTarget()
	}
	return "", time.Time{}
}

func (s *defaultService) TargetHealthStatus() map[string]forwardhealth.Snapshot {
	return s.options.targetHealth.Status()
}

// Reuse the accepted sockets only for the same logical service during an update or rollback.
func (s *defaultService) Connections() *TCPConnections     { return s.TCPConnections }
func (s *defaultService) UseConnections(c *TCPConnections) { s.TCPConnections = c }

// Retain existing streams and UDP peers, refusing each new admission.
func (s *TCPConnections) DrainNew() int {
	s.activeMu.Lock()
	defer s.activeMu.Unlock()
	s.drainOnly = true
	return len(s.activeTCP)
}
func (s *TCPConnections) ActiveCount() int {
	s.activeMu.Lock()
	defer s.activeMu.Unlock()
	return len(s.activeTCP)
}

// CloseActiveTCP also closes accepted relay streams and tracked UDP peers.

func (s *TCPConnections) CloseActiveTCP() {
	s.activeMu.Lock()
	s.drainTCP = true
	clients := s.activeTCP
	s.activeTCP = nil
	s.activeMu.Unlock()
	for client := range clients {
		client.cancel()
	}
	for client := range clients {
		client.conn.Close()
	}
}

// Interrupt is scoped to this exact listener. Stop accepting and let
// Serve finish its active handlers and seal counters immediately, even
// if other rules are still persisting their configuration changes.
func (s *defaultService) Interrupt() {
	s.CloseActiveTCP()
	_ = s.stopListener()
}

func (s *defaultService) stopListener() error {
	s.listenerOnce.Do(func() { s.listenerErr = s.listener.Close() })
	return s.listenerErr
}

func (s *defaultService) Close() error {
	if s.stopProbes != nil {
		s.stopProbes()
	}
	s.execCmds("pre-down", s.options.preDown)
	defer s.execCmds("post-down", s.options.postDown)

	if closer, ok := s.handler.(io.Closer); ok {
		closer.Close()
	}
	return s.stopListener()
}

func (s *defaultService) execCmds(phase string, cmds []string) {
	for _, cmd := range cmds {
		cmd := strings.TrimSpace(cmd)
		if cmd == "" {
			continue
		}
		s.options.logger.Info(cmd)

		if err := exec.Command("/bin/sh", "-c", cmd).Run(); err != nil {
			s.options.logger.Warnf("[%s] %s: %v", phase, cmd, err)
		}
	}
}

func (s *defaultService) setState(state State) {
	s.status.setState(state)

	msg := fmt.Sprintf("service %s is %s", s.name, state)
	s.status.addEvent(Event{
		Time:    time.Now(),
		Message: msg,
	})

	if obs := s.options.observer; obs != nil {
		obs.Observe(context.Background(), []observer.Event{ServiceEvent{
			Kind:    "service",
			Service: s.name,
			State:   state,
			Msg:     msg,
		}})
	}
}

// DiscardPrepared releases a listener that never entered Serve. Callers must
// not discard a running service: its final reading follows its last handler.
func DiscardPrepared(svc service.Service) error {
	err := svc.Close()
	if s, ok := svc.(*defaultService); ok && s.tail != nil {
		err = errors.Join(err, s.finishTraffic())
	}
	return err
}

func (s *defaultService) finishTraffic() error {
	s.tail.captureClose()
	close(s.tail.done)
	if c := s.tail.collector; c != nil {
		if err := c.detach(s.tail); err != nil {
			if c.Failure != nil {
				c.Failure(s.tail.point.key, err)
			}
			return err
		}
	}
	return nil
}

func (s *defaultService) observeStats(ctx context.Context) {
	if s.tail != nil {
		// Serve cancellation follows the last handler.
		defer s.finishTraffic()
	}
	if s.options.observer == nil {
		return
	}

	d := s.options.observerPeriod
	if d == 0 {
		d = 5 * time.Second
	}
	if d < time.Second {
		d = 1 * time.Second
	}

	var events []observer.Event
	ticker := time.NewTicker(d)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:

			// First, try to send any pending events
			if len(events) > 0 {
				if err := s.options.observer.Observe(ctx, events); err == nil {
					events = nil
				}
			}

			st := s.status.Stats()
			if st == nil {
				continue
			}

			isUpdated := st.IsUpdated()
			inputBytes := st.Get(stats.KindInputBytes)
			outputBytes := st.Get(stats.KindOutputBytes)
			if isUpdated && len(events) == 0 {

				evs := []observer.Event{
					xstats.StatsEvent{
						Kind:         "service",
						Service:      s.name,
						TotalConns:   st.Get(stats.KindTotalConns),
						CurrentConns: st.Get(stats.KindCurrentConns),
						InputBytes:   inputBytes,
						OutputBytes:  outputBytes,
						TotalErrs:    st.Get(stats.KindTotalErrs),
					},
				}
				if err := s.options.observer.Observe(ctx, evs); err != nil {
					fmt.Printf("发送观察器事件失败: %v", err)
					events = evs
				}
			}

		case <-ctx.Done():
			return
		}
	}
}

type ServiceEvent struct {
	Kind    string
	Service string
	State   State
	Msg     string
}

func (ServiceEvent) Type() observer.EventType {
	return observer.EventStatus
}

func wrapConnPDetection(conn net.Conn) net.Conn {
	return &detectConn{
		Conn:   conn,
		reader: bufio.NewReader(conn),
	}
}

var unconfirmedInput, unconfirmedOutput atomic.Uint64

// UnconfirmedTraffic reports process-lifetime bytes whose accounting receipt was lost.
func UnconfirmedTraffic() (uint64, uint64) {
	return unconfirmedInput.Load(), unconfirmedOutput.Load()
}

type detectConn struct {
	net.Conn
	reader                  *bufio.Reader
	detected                bool
	readMu                  sync.Mutex
	deadlineMu              sync.Mutex
	deadline, probeDeadline time.Time
	detectErr               error
}

func effectiveDeadline(caller, probe time.Time) time.Time {
	if !probe.IsZero() && (caller.IsZero() || probe.Before(caller)) {
		return probe
	}
	return caller
}
func (c *detectConn) setCallerReadLocked(t time.Time) error {
	if err := c.Conn.SetReadDeadline(effectiveDeadline(t, c.probeDeadline)); err != nil {
		return err
	}
	c.deadline = t
	return nil
}
func (c *detectConn) SetReadDeadline(t time.Time) error {
	c.deadlineMu.Lock()
	defer c.deadlineMu.Unlock()
	return c.setCallerReadLocked(t)
}
func (c *detectConn) SetDeadline(t time.Time) error {
	c.deadlineMu.Lock()
	defer c.deadlineMu.Unlock()
	if err := c.Conn.SetWriteDeadline(t); err != nil {
		return err
	}
	return c.setCallerReadLocked(t)
}
func (c *detectConn) setProbeDeadline(t time.Time) error {
	c.deadlineMu.Lock()
	defer c.deadlineMu.Unlock()
	if err := c.Conn.SetReadDeadline(effectiveDeadline(c.deadline, t)); err != nil {
		return err
	}
	c.probeDeadline = t
	return nil
}
func (c *detectConn) Read(b []byte) (int, error) {
	c.readMu.Lock()
	defer c.readMu.Unlock()
	if c.detectErr != nil {
		return 0, c.detectErr
	}
	if !c.detected && len(b) > 0 {
		flags := protocolFlags.Load()
		// Only wait for more data while the bytes could still be a blocked prefix.
		if _, err := c.reader.Peek(1); err != nil {
			return 0, err
		}
		for n := 1; n <= 257; n++ {
			data, err := c.reader.Peek(n)
			if err != nil {
				c.detectErr = fmt.Errorf("incomplete protocol prefix: %w", err)
				return 0, c.detectErr
			}
			blocked := flags&1 != 0 && detectHTTP(data) || flags&2 != 0 && detectTLS(data) || flags&4 != 0 && detectSOCKS(data)
			if blocked {
				c.detectErr = errors.New("connection blocked")
				return 0, c.detectErr
			}
			possible := false
			if flags&1 != 0 {
				for _, method := range []string{"GET", "POST", "PUT", "DELETE", "HEAD", "OPTIONS", "PATCH", "CONNECT"} {
					if bytes.HasPrefix([]byte(method), data) {
						possible = true
						break
					}
				}
			}
			if flags&2 != 0 && data[0] == 0x16 && n < 5 && (n < 2 || data[1] == 3) && (n < 3 || data[2] >= 1 && data[2] <= 4) {
				possible = true
			}
			if flags&4 != 0 && (data[0] == 4 && n < 7 && (n < 2 || data[1] == 1 || data[1] == 2) || data[0] == 5 && (n < 2 || n < 2+int(data[1]))) {
				possible = true
			}
			if !possible {
				break
			}
			if n == 257 {
				c.detectErr = errors.New("protocol prefix exceeds limit")
				return 0, c.detectErr
			}
			if n == 1 {
				if err := c.setProbeDeadline(time.Now().Add(500 * time.Millisecond)); err != nil {
					return 0, err
				}
				defer c.setProbeDeadline(time.Time{})
			}
		}
		c.detected = true
	}
	return c.reader.Read(b)
}

func detectHTTP(data []byte) bool {
	if len(data) < 3 {
		return false
	}
	switch {
	case len(data) >= 3 && data[0] == 'G' && data[1] == 'E' && data[2] == 'T':
		return true
	case len(data) >= 4 && data[0] == 'P' && data[1] == 'O' && data[2] == 'S' && data[3] == 'T':
		return true
	case len(data) >= 3 && data[0] == 'P' && data[1] == 'U' && data[2] == 'T':
		return true
	case len(data) >= 6 && data[0] == 'D' && data[1] == 'E' && data[2] == 'L' &&
		data[3] == 'E' && data[4] == 'T' && data[5] == 'E':
		return true
	case len(data) >= 4 && data[0] == 'H' && data[1] == 'E' && data[2] == 'A' && data[3] == 'D':
		return true
	case len(data) >= 7 && data[0] == 'O' && data[1] == 'P' && data[2] == 'T' &&
		data[3] == 'I' && data[4] == 'O' && data[5] == 'N' && data[6] == 'S':
		return true
	case len(data) >= 5 && data[0] == 'P' && data[1] == 'A' && data[2] == 'T' &&
		data[3] == 'C' && data[4] == 'H':
		return true
	case len(data) >= 7 && data[0] == 'C' && data[1] == 'O' && data[2] == 'N' &&
		data[3] == 'N' && data[4] == 'E' && data[5] == 'C' && data[6] == 'T': // HTTPS proxy
		return true
	default:
		return false
	}
}

func detectTLS(data []byte) bool {
	if len(data) < 5 {
		return false
	}
	if data[0] == 0x16 && data[1] == 0x03 && data[2] >= 0x01 && data[2] <= 0x04 {
		return true
	}
	return false
}

func detectSOCKS(data []byte) bool {
	if len(data) == 0 {
		return false
	}

	switch data[0] {
	case 0x04:
		if len(data) < 7 {
			return false
		}
		cmd := data[1]
		if cmd != 0x01 && cmd != 0x02 {
			return false
		}
		return true
	case 0x05:
		if len(data) < 2 {
			return false
		}
		nMethods := int(data[1])
		if len(data) < 2+nMethods {
			return false
		}
		for _, method := range data[2 : 2+nMethods] {
			if method == 0x00 || method == 0x02 {
				return true
			}
		}
	}
	return false
}
