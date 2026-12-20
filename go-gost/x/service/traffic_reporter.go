package service

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptrace"
	"strings"
	"sync/atomic"
	"time"

	"github.com/go-gost/core/observer/stats"
	"github.com/go-gost/x/config"
	"github.com/go-gost/x/internal/util/crypto"
	"github.com/go-gost/x/internal/util/nftforward"
	"github.com/go-gost/x/internal/util/panelurl"
	xstats "github.com/go-gost/x/observer/stats"
	"github.com/go-gost/x/registry"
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

var errReportUnconfirmed = errors.New("计费结果待核对")
var configReportURL string
var httpPanelEndpoint panelurl.Endpoint
var httpNodeSecret string
var useQuerySecret atomic.Bool
var httpAESCrypto *crypto.AESCrypto // 新增：HTTP上报加密器

func SetUseQuerySecret(enabled bool) {
	useQuerySecret.Store(enabled)
}

func StartNftCoordinator(ctx context.Context) {
	coord := nftforward.DefaultCoordinator()
	coord.InitializeProtocol(ProtocolMask())
	coord.SetUsageSender(SendUsageV2Batch)
	coord.Start(ctx)
}

func StopNftCoordinator() {
	nftforward.DefaultCoordinator().Stop()
}

// TrafficReportItem 流量报告项（压缩格式）
type TrafficReportItem struct {
	N string `json:"n"` // 服务名（name缩写）
	U int64  `json:"u"` // 上行流量（up缩写）
	D int64  `json:"d"` // 下行流量（down缩写）
}

func SetHTTPReportURL(addr string, secret string) {
	httpNodeSecret = secret
	ep, err := panelurl.Parse(addr)
	if err != nil {
		fmt.Printf("❌ 解析面板地址失败: %v\n", err)
		httpPanelEndpoint = panelurl.Endpoint{HTTPScheme: "http", WSScheme: "ws", Host: addr}
		configReportURL = "http://" + addr + "/flow/config"
	} else {
		httpPanelEndpoint = ep
		configReportURL = ep.HTTPURL("/flow/config", "")
	}

	// 创建 AES 加密器
	httpAESCrypto, err = crypto.NewAESCrypto(secret)
	if err != nil {
		fmt.Printf("❌ 创建 HTTP AES 加密器失败: %v\n", err)
		httpAESCrypto = nil
	} else {
		fmt.Printf("🔐 HTTP AES 加密器创建成功\n")
	}
}

func buildReportRequest(ctx context.Context, endpointPath string, body []byte, userAgent string) (*http.Request, error) {
	return httpPanelEndpoint.NewReportRequest(ctx, endpointPath, body, httpNodeSecret, userAgent, useQuerySecret.Load())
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

	requestBody, err := httpAESCrypto.Envelope(jsonData)
	if err != nil {
		return false, err
	}

	req, err := buildReportRequest(ctx, "/flow/upload", requestBody, "GOST-Traffic-Reporter/1.0")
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

	if resp.Request.Response != nil && resp.StatusCode != http.StatusOK {
		return false, &uncertainReport{attempts.Load(), headers.Load(), completed.Load()}
	}
	if resp.StatusCode == http.StatusConflict && resp.Header.Get("X-FluxChain-Accounting") == "rolled-back" {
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

// SendUsageV2Batch sends an immutable cumulative nftables usage batch to /flow/usage-v2.
func SendUsageV2Batch(ctx context.Context, batch nftforward.UsageBatch) error {
	if httpAESCrypto == nil {
		return errors.New("http aes crypto not initialized")
	}
	jsonData, err := json.Marshal(struct {
		nftforward.UsageBatch
		AckVersion int `json:"ackVersion"`
	}{batch, 2})
	if err != nil {
		return err
	}
	requestBody, err := httpAESCrypto.Envelope(jsonData)
	if err != nil {
		return err
	}
	req, err := buildReportRequest(ctx, "/flow/usage-v2", requestBody, "GOST-Traffic-Reporter/2.0")
	if err != nil {
		return fmt.Errorf("create usage-v2 request failed: %s", panelurl.SanitizeError(err, httpNodeSecret))
	}
	client := panelurl.NewHTTPClient(5 * time.Second)
	resp, err := client.Do(req)
	if err != nil {
		return fmt.Errorf("send usage-v2 request failed: %s", panelurl.SanitizeError(err, httpNodeSecret))
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusConflict && resp.Header.Get("X-FluxChain-Accounting") == "rolled-back" {
		return errors.New("panel rolled back usage-v2 transaction")
	}
	bodyBytes, readErr := io.ReadAll(io.LimitReader(resp.Body, 8192))
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("usage-v2 rejected: http=%d summary=%s", resp.StatusCode, sanitizeUsageError(bodyBytes))
	}
	if readErr != nil {
		return fmt.Errorf("usage-v2 read ack failed: %w", readErr)
	}
	var ack struct {
		InstanceID string
		ResourceID string
		BindingID  string
		MeterEpoch int64
		AckSeq     int64
		RawD       string
		RawU       string
		Digest     string
	}
	if json.Unmarshal(bodyBytes, &ack) != nil ||
		ack.ResourceID != batch.ResourceID || ack.BindingID != batch.BindingID || ack.InstanceID != batch.InstanceID ||
		ack.MeterEpoch != batch.MeterEpoch || ack.AckSeq != batch.Seq || ack.RawD != batch.RawD || ack.RawU != batch.RawU || ack.Digest != batch.Digest {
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
func sendConfigReport(ctx context.Context) (bool, error) {
	if configReportURL == "" {
		return false, fmt.Errorf("配置上报URL未设置")
	}

	// 获取配置数据
	configData, err := getConfigData()
	if err != nil {
		return false, fmt.Errorf("获取配置数据失败: %v", err)
	}

	requestBody, err := httpAESCrypto.Envelope(configData)
	if err != nil {
		return false, err
	}

	req, err := buildReportRequest(ctx, "/flow/config", requestBody, "Config-Reporter/1.0")
	if err != nil {
		return false, fmt.Errorf("创建HTTP请求失败: %s", panelurl.SanitizeError(err, httpNodeSecret))
	}

	client := panelurl.NewHTTPClient(10 * time.Second)

	resp, err := client.Do(req)
	if err != nil {
		return false, fmt.Errorf("发送HTTP请求失败: %s", panelurl.SanitizeError(err, httpNodeSecret))
	}
	defer resp.Body.Close()

	if err := panelurl.ValidateReportResponse(resp.StatusCode, resp.Body); err != nil {
		return false, err
	}
	return true, nil
}

// StartConfigReporter 启动配置定时上报器（每10分钟上报一次）
func StartConfigReporter(ctx context.Context) {
	if configReportURL == "" {
		fmt.Printf("⚠️ 配置上报URL未设置，跳过定时上报\n")
		return
	}

	fmt.Printf("🚀 配置定时上报器已启动，每10分钟上报一次（WebSocket连接稳定后启动）\n")

	// 创建10分钟定时器
	ticker := time.NewTicker(10 * time.Minute)
	defer ticker.Stop()

	// 立即执行一次配置上报
	go func() {
		success, err := sendConfigReport(ctx)
		if err != nil {
			fmt.Printf("❌ 初始配置上报失败: %v\n", err)
		} else if success {
			fmt.Printf("✅ 初始配置上报成功\n")
		}
	}()

	// 定时上报循环
	for {
		select {
		case <-ticker.C:
			go func() {
				success, err := sendConfigReport(ctx)
				if err != nil {
					fmt.Printf("❌ 定时配置上报失败: %v\n", err)
				} else if success {
					fmt.Printf("✅ 定时配置上报成功\n")
				}
			}()

		case <-ctx.Done():
			fmt.Printf("⏹️ 配置定时上报器已停止\n")
			return
		}
	}
}

// serviceStatus 接口定义
type serviceStatus interface {
	Status() *Status
}

// getConfigResponse 配置响应结构
// getConfigData 获取配置数据（避免循环依赖）
func getConfigData() ([]byte, error) {
	c := config.Global()
	for _, svc := range c.Services {
		if svc == nil {
			continue
		}
		s := registry.ServiceRegistry().Get(svc.Name)
		ss, ok := s.(serviceStatus)
		if ok && ss != nil {
			status := ss.Status()
			svc.Status = &config.ServiceStatus{
				CreateTime: status.CreateTime().Unix(),
				State:      string(status.State()),
			}
			svc.Status.Stats = StatusStats(status.Stats())
			for _, ev := range status.Events() {
				if !ev.Time.IsZero() {
					svc.Status.Events = append(svc.Status.Events, config.ServiceEvent{
						Time: ev.Time.Unix(),
						Msg:  ev.Message,
					})
				}
			}
		}
	}

	cfgBuf := &bytes.Buffer{}
	if err := c.Write(cfgBuf, "json"); err != nil {
		return nil, err
	}
	payload := make(map[string]any)
	if err := json.Unmarshal(cfgBuf.Bytes(), &payload); err != nil {
		return nil, err
	}
	rows, instance, complete := nftforward.DefaultCoordinator().Inventory()
	payload["nftResources"] = rows
	payload["nftInventoryComplete"] = complete
	payload["nftInstanceId"] = instance

	buf := &bytes.Buffer{}
	if err := json.NewEncoder(buf).Encode(payload); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

// StatusStats returns the same byte counters for the local API and panel snapshots.
func StatusStats(st stats.Stats) *config.ServiceStats {
	if st == nil {
		return nil
	}
	snapshot := &config.ServiceStats{
		TotalConns: st.Get(stats.KindTotalConns), CurrentConns: st.Get(stats.KindCurrentConns),
		TotalErrs: st.Get(stats.KindTotalErrs), InputBytes: st.Get(stats.KindInputBytes), OutputBytes: st.Get(stats.KindOutputBytes),
	}
	if counters, ok := st.(*xstats.Stats); ok {
		snapshot.WithheldInput = counters.WithheldInput.Load()
		snapshot.WithheldOutput = counters.WithheldOutput.Load()
	}
	return snapshot
}
