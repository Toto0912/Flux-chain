// These v1 transport fixtures remain test-only. A v2 service cannot invoke them.
package service

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"github.com/go-gost/core/observer"
	"github.com/go-gost/core/observer/stats"
	"github.com/go-gost/x/internal/util/nftforward"
	"github.com/go-gost/x/internal/util/panelurl"
	xstats "github.com/go-gost/x/observer/stats"
	"io"
	"math/rand"
	"net/http"
	"net/http/httptrace"
	"strings"
	"sync/atomic"
	"time"
)

type uncertainReport struct{ getConn, wroteHeaders, completedWrites int32 }

func (e *uncertainReport) Error() string { return errReportUnconfirmed.Error() }
func (e *uncertainReport) Unwrap() error { return errReportUnconfirmed }
func reportTraceSummary(err error) string {
	var trace *uncertainReport
	if !errors.As(err, &trace) {
		return "trace unavailable"
	}
	return fmt.Sprintf("getConn=%d wroteHeaders=%d completedWrites=%d", trace.getConn, trace.wroteHeaders, trace.completedWrites)
}

// sendTrafficReport 发送流量报告到HTTP接口
func sendTrafficReport(ctx context.Context, reportItems TrafficReportItem) (bool, error) {
	return sendTrafficReportWithClient(ctx, reportItems, panelurl.NewHTTPClient(5*time.Second))
}

func sendTrafficReportWithClient(ctx context.Context, reportItems TrafficReportItem, client *http.Client) (bool, error) {
	jsonData, err := json.Marshal(reportItems)
	if err != nil {
		return false, fmt.Errorf("序列化报告数据失败: %v", err)
	}

	req, err := buildReportRequest(ctx, wire.Upload, jsonData, "GOST-Traffic-Reporter/1.0")
	if err != nil {
		return false, fmt.Errorf("创建HTTP请求失败: %s", panelurl.SanitizeError(err, httpNodeSecret))
	}

	var gotConn atomic.Bool
	var attempts, headers, completed atomic.Int32
	trace := &httptrace.ClientTrace{
		GetConn:      func(string) { attempts.Add(1) },
		GotConn:      func(httptrace.GotConnInfo) { gotConn.Store(true) },
		WroteHeaders: func() { headers.Add(1) },
		WroteRequest: func(info httptrace.WroteRequestInfo) {
			if info.Err == nil {
				completed.Add(1)
			}
		},
	}
	resp, err := client.Do(req.WithContext(httptrace.WithClientTrace(ctx, trace)))
	if err != nil {
		if gotConn.Load() {
			return false, &uncertainReport{attempts.Load(), headers.Load(), completed.Load()}
		}
		return false, fmt.Errorf("发送HTTP请求失败: %s", panelurl.SanitizeError(err, httpNodeSecret))
	}
	defer resp.Body.Close()

	if (resp.StatusCode == 200 || resp.StatusCode == 409) && !confirmsReport(req, resp) {
		return false, &uncertainReport{attempts.Load(), headers.Load(), completed.Load()}
	}
	if resp.Request.Response != nil && resp.StatusCode != http.StatusOK {
		return false, &uncertainReport{attempts.Load(), headers.Load(), completed.Load()}
	}
	if resp.StatusCode == http.StatusConflict && wire.Single(resp.Header, "X-FluxChain-Accounting") == "rolled-back" {
		body, err := io.ReadAll(io.LimitReader(resp.Body, 12))
		if err != nil || string(body) != "rolled-back" {
			return false, &uncertainReport{attempts.Load(), headers.Load(), completed.Load()}
		}
		return false, errors.New("panel confirmed transaction rollback")
	}
	if err := panelurl.ValidateReportResponse(resp.StatusCode, resp.Body); err != nil {
		if resp.StatusCode == 400 || resp.StatusCode == 401 || resp.StatusCode == 403 {
			return false, err
		}
		return false, &uncertainReport{attempts.Load(), headers.Load(), completed.Load()}
	}
	return true, nil
}

// SendUsageV2Batch sends an immutable cumulative nftables usage batch to the v2 usage endpoint.
func SendUsageV2Batch(ctx context.Context, batch nftforward.UsageBatch) error {
	if httpAESCrypto == nil {
		return errors.New("http aes crypto not initialized")
	}
	jsonData, err := json.Marshal(wire.UsageReport{UsageBatch: batch, AckVersion: 2})
	if err != nil {
		return err
	}
	req, err := buildReportRequest(ctx, wire.Usage, jsonData, "GOST-Traffic-Reporter/2.0")
	if err != nil {
		return fmt.Errorf("create usage-v2 request failed: %s", panelurl.SanitizeError(err, httpNodeSecret))
	}
	client := panelurl.NewHTTPClient(5 * time.Second)
	resp, err := client.Do(req)
	if err != nil {
		return fmt.Errorf("send usage-v2 request failed: %s", panelurl.SanitizeError(err, httpNodeSecret))
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusConflict && confirmsReport(req, resp) && wire.Single(resp.Header, "X-FluxChain-Accounting") == "rolled-back" {
		body, err := io.ReadAll(io.LimitReader(resp.Body, 12))
		if err != nil || string(body) != "rolled-back" {
			return errors.New("usage-v2 rollback unconfirmed")
		}
		return errors.New("panel rolled back usage-v2 transaction")
	}
	bodyBytes, readErr := io.ReadAll(io.LimitReader(resp.Body, 8192))
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("usage-v2 rejected: http=%d summary=%s", resp.StatusCode, sanitizeUsageError(bodyBytes))
	}
	if readErr != nil {
		return fmt.Errorf("usage-v2 read ack failed: %w", readErr)
	}
	var ack wire.UsageACK
	if !confirmsReport(req, resp) || json.Unmarshal(bodyBytes, &ack) != nil || ack != wire.ACK(batch) {
		return errors.New("usage-v2 unconfirmed: invalid acknowledgement (http=200)")
	}
	return nil
}

// sanitizeUsageError reduces an HTTP error body to a bounded, safe diagnostic token
// without leaking raw HTML or sensitive response content into node logs.
func sanitizeUsageError(raw []byte) string {
	s := strings.TrimSpace(string(raw))
	if s == "" {
		return "empty"
	}
	lower := strings.ToLower(s)
	if strings.Contains(lower, "<html") || strings.Contains(lower, "<!doctype") || strings.Contains(lower, "<head") {
		return "html_response"
	}
	for _, known := range []string{
		"unauthorized",
		"COUNTER_GAP",
		"invalid usage-v2",
		"invalid usage identity",
		"unknown or closed usage binding",
		"usage resource, epoch or owner mismatch",
		"usage sequence gap",
		"stale or conflicting usage sequence",
		"usage binding conflict",
		"usage charge overflow",
		"usage ledger unavailable",
		"rolled-back",
		"BadSqlGrammar",
	} {
		if strings.Contains(s, known) {
			return known
		}
	}
	var b strings.Builder
	b.Grow(48)
	for i := 0; i < len(s) && b.Len() < 48; i++ {
		ch := s[i]
		if (ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z') || (ch >= '0' && ch <= '9') ||
			ch == '_' || ch == '-' || ch == ':' || ch == '.' || ch == ' ' {
			b.WriteByte(ch)
		}
	}
	out := strings.TrimSpace(b.String())
	if out == "" {
		return "non_ascii_body"
	}
	return out
}

// sendConfigReport 发送配置报告到HTTP接口

func (t *TrafficTail) legacyFlush(ctx context.Context) error {
	if t == nil {
		return nil
	}
	// Serve stops the observer after all the accepted connections exit.
	// Never sample concurrently with the periodic sender.
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.done:
	}

	st := t.counters
	input, output := st.Get(stats.KindInputBytes), st.Get(stats.KindOutputBytes)
	heldIn, heldOut := st.WithheldInput.Load(), st.WithheldOutput.Load()
	if input < heldIn || output < heldOut {
		return ErrTailUnconfirmed
	}
	input -= heldIn
	output -= heldOut
	if input != 0 || output != 0 {
		ok, err := sendTrafficReport(ctx, TrafficReportItem{N: t.name, D: int64(input), U: int64(output)})
		if errors.Is(err, errReportUnconfirmed) {
			// This increment can already be in MySQL. Record the uncertainty once,
			// retaining only the known unacknowledged remainder for any later retry.
			st.WithheldInput.Add(input)
			st.WithheldOutput.Add(output)
			unconfirmedInput.Add(input)
			unconfirmedOutput.Add(output)
			fmt.Printf("服务 %s 切换前计费应答不确定，待核对入 %d 出 %d 字节 %s\n", t.name, input, output, reportTraceSummary(err))
			return ErrTailUnconfirmed
		}
		if err != nil {
			return err
		}
		if !ok {
			return errors.New("原 GOST 服务计量未提交")
		}
		st.AcknowledgeTraffic(input, output)
	}
	if heldIn != 0 || heldOut != 0 {
		return ErrTailUnconfirmed
	}
	return nil
}

func (s *defaultService) legacyObserveStats(ctx context.Context) {
	if s.tail != nil {
		defer close(s.tail.done)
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
	var withheldIn, withheldOut uint64
	var nextAttempt time.Time
	backoff := time.Second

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
			// An ambiguous batch remains visible in stats but is excluded from future sends.
			if (inputBytes > withheldIn || outputBytes > withheldOut) && !time.Now().Before(nextAttempt) {
				input, output := inputBytes-withheldIn, outputBytes-withheldOut
				success, err := sendTrafficReport(context.WithoutCancel(ctx), TrafficReportItem{N: s.name, U: int64(output), D: int64(input)})
				if err != nil {
					nextAttempt = time.Now().Add(backoff/2 + time.Duration(rand.Int63n(int64(backoff/2)+1)))
					backoff = min(2*backoff, 5*time.Minute)
				}
				if errors.Is(err, errReportUnconfirmed) {
					unconfirmedInput.Add(input)
					unconfirmedOutput.Add(output)
					withheldIn += input
					withheldOut += output
					if counters, ok := st.(*xstats.Stats); ok {
						counters.WithheldInput.Store(withheldIn)
						counters.WithheldOutput.Store(withheldOut)
					}
					fmt.Printf("服务 %s 计费应答不确定，待核对入 %d 出 %d 字节 %s\n", s.name, input, output, reportTraceSummary(err))
				} else if err != nil {

					fmt.Printf("服务 %s 流量上报失败，将重试: %v\n", s.name, err)
				} else if success {
					if counters, ok := st.(*xstats.Stats); ok {
						counters.AcknowledgeTraffic(input, output)
					}
					backoff = time.Second
				}
			}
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
