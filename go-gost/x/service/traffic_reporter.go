package service

import (
	wire "github.com/Toto0912/Flux-chain/shared/protocol"

	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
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

var errReportUnconfirmed = errors.New("计费结果待核对")
var configReportURL string
var httpPanelEndpoint panelurl.Endpoint
var httpNodeSecret string
var reportSession atomic.Value
var httpAESCrypto *crypto.AESCrypto

var localEvidence atomic.Value

func SetEvidence(f func() wire.Evidence) { localEvidence.Store(f) }

var inventoryWanted = make(chan struct{}, 1)

func SetReportSession(s string) {
	reportSession.Store(s)
	RequestInventory()
}
func RequestInventory() {
	select {
	case inventoryWanted <- struct{}{}:
	default:
	}
}
func ClearReportSession(s string) { reportSession.CompareAndSwap(s, "") }

func StartNftCoordinator(ctx context.Context) {
	coord := nftforward.DefaultCoordinator()
	coord.RequireLedger()
	coord.InitializeProtocol(ProtocolMask())
	coord.Start(ctx)
}

func StopNftCoordinator() error {
	coord := nftforward.DefaultCoordinator()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	err := coord.Shutdown(ctx)
	if err != nil {
		fmt.Println("nftables 停机阻断未确认，等待剩余租约到期")
	}
	coord.Stop()
	return err
}

func SetHTTPReportURL(addr string, secret string) {
	httpNodeSecret = secret
	ep, err := panelurl.Parse(addr)
	if err != nil {
		fmt.Printf("❌ 解析面板地址失败: %v\n", err)
		httpPanelEndpoint = panelurl.Endpoint{HTTPScheme: "http", WSScheme: "ws", Host: addr}
		configReportURL = "http://" + addr + wire.Config
	} else {
		httpPanelEndpoint = ep
		configReportURL = ep.HTTPURL(wire.Config, "")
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

func buildReportRequest(ctx context.Context, path string, data []byte, userAgent string) (*http.Request, error) {
	sid, _ := reportSession.Load().(string)
	if sid == "" {
		return nil, errors.New("no active v2 control session")
	}
	report := wire.NewReport(sid, path, data)
	limit := 16 << 20
	if path == wire.Settle {
		limit = wire.SettleLimit
	}
	body, err := wire.Encode(httpAESCrypto, report, limit)
	if err != nil {
		return nil, err
	}
	req, err := httpPanelEndpoint.NewReportRequest(ctx, path, body, httpNodeSecret, userAgent)
	if err != nil {
		return nil, err
	}
	req.Header.Set(wire.ProtocolHeader, wire.Version)
	req.Header.Set(wire.SessionHeader, sid)
	req.Header.Set(wire.RequestHeader, report.ID)
	return req, nil
}

func confirmsReport(req *http.Request, resp *http.Response) bool {
	return wire.Single(resp.Header, wire.ProtocolHeader) == wire.Version &&
		wire.Single(resp.Header, wire.SessionHeader) == req.Header.Get(wire.SessionHeader) &&
		wire.Single(resp.Header, wire.RequestHeader) == req.Header.Get(wire.RequestHeader)
}

func sendConfigReport(ctx context.Context) (bool, error) {
	if configReportURL == "" {
		return false, fmt.Errorf("配置上报URL未设置")
	}

	// 获取配置数据
	configData, err := getConfigData()
	if err != nil {
		return false, fmt.Errorf("获取配置数据失败: %v", err)
	}

	req, err := buildReportRequest(ctx, wire.Config, configData, "Config-Reporter/1.0")
	if err != nil {
		return false, fmt.Errorf("创建HTTP请求失败: %s", panelurl.SanitizeError(err, httpNodeSecret))
	}

	client := panelurl.NewHTTPClient(10 * time.Second)

	resp, err := client.Do(req)
	if err != nil {
		return false, fmt.Errorf("发送HTTP请求失败: %s", panelurl.SanitizeError(err, httpNodeSecret))
	}
	defer resp.Body.Close()
	if !confirmsReport(req, resp) {
		return false, errors.New("unconfirmed v2 config")
	}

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
	// Serialize snapshots. A fresh control session must not wait for
	// the next ten-minute tick to discover missing listeners.
	timer := time.NewTimer(10 * time.Minute)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-inventoryWanted:
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
		case <-timer.C:
		}
		delay := 10 * time.Minute
		if sid, _ := reportSession.Load().(string); sid != "" {
			if ok, err := sendConfigReport(ctx); err != nil || !ok {
				delay = 10 * time.Second
			}
		}
		timer.Reset(delay)
	}
}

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
	if reader, ok := localEvidence.Load().(func() wire.Evidence); ok {
		payload["authority"] = reader()
	}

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

type TrafficReportItem = wire.TrafficReportItem
