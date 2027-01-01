package cutover

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/Toto0912/Flux-chain/shared/handoff"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"time"

	"github.com/Toto0912/Flux-chain/panel/internal/settings"
)

type Request struct {
	Verified                                bool
	Records                                 []handoff.Result
	Action, Batch, Review, Isolation, Flows string
	Partial                                 bool
}

type NodeView struct {
	Instance  string   `json:"instance,omitempty"`
	ID        int64    `json:"id"`
	Name      string   `json:"name"`
	Mode      string   `json:"mode"`
	State     string   `json:"state"`
	Agent     string   `json:"version,omitempty"`
	Issue     string   `json:"issue,omitempty"`
	Resources int      `json:"resources"`
	Queued    int      `json:"pendingBatches"`
	Services  []string `json:"localServices,omitempty"`
}
type Report struct {
	Held                           Drift                    `json:"held,omitempty"`
	Rounds                         map[string]handoff.Round `json:"rounds,omitempty"`
	Installation                   string                   `json:"installation"`
	Decided                        int64                    `json:"decided,omitempty"`
	Participants                   map[string]string        `json:"participants,omitempty"`
	Decision                       string                   `json:"decision,omitempty"`
	Missing                        []string                 `json:"missing,omitempty"`
	Blockers                       []string                 `json:"blockers,omitempty"`
	Phase                          string                   `json:"phase"`
	Batch                          string                   `json:"batch"`
	Database                       string                   `json:"database"`
	Plan                           string                   `json:"plan"`
	Review                         string                   `json:"review,omitempty"`
	Rollback                       bool                     `json:"beforeWrites"`
	Nodes                          []NodeView               `json:"nodes"`
	Groups                         []Group                  `json:"groups"`
	Tasks                          map[string]int64         `json:"tasks,omitempty"`
	AtCutover                      []Group                  `json:"verifiedAtCutover,omitempty"`
	Started, Authorized, Completed int64
}
type Response struct {
	Report *Report `json:"result,omitempty"`
	Error  string  `json:"error,omitempty"`
}

func socketName(cfg settings.Config) string {
	hash := fmt.Sprintf("%x", sha256.Sum256([]byte(cfg.Secret+"\x00"+cfg.Host+"\x00"+cfg.Name)))[:24]
	return filepath.Join(os.TempDir(), ".fc-"+hash, "control.sock")
}

type Handler func(context.Context, Request) (*Report, error)

// This socket is confined to the panel process namespace and never registered
// on the public router. The CLI must run inside the same container.
func Listen(cfg settings.Config, fn Handler, maintenance http.Handler) (func(), error) {
	path := socketName(cfg)
	dir := filepath.Dir(path)
	if e := os.Mkdir(dir, 0700); e != nil && !os.IsExist(e) {
		return nil, e
	}
	info, e := os.Lstat(dir)
	if e != nil || !info.IsDir() || info.Mode().Perm()&0077 != 0 {
		return nil, errors.New("接管控制目录权限异常")
	}
	if stat, e := os.Lstat(path); e == nil {
		if stat.Mode()&os.ModeSocket == 0 {
			return nil, errors.New("本地控制地址已占用")
		}
		if e = os.Remove(path); e != nil {
			return nil, e
		}
	}
	l, e := net.Listen("unix", path)
	if e != nil {
		return nil, e
	}
	srv := &http.Server{ReadTimeout: 10 * time.Second, WriteTimeout: 120 * time.Second, Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if (r.URL.Path == "/receipts" || r.URL.Path == "/deployments") && maintenance != nil {
			maintenance.ServeHTTP(w, r)
			return
		}
		var request Request
		if r.Method != http.MethodPost || r.URL.Path != "/" || json.NewDecoder(http.MaxBytesReader(w, r.Body, 16<<20)).Decode(&request) != nil {
			http.Error(w, "invalid", 400)
			return
		}
		result, err := fn(r.Context(), request)
		response := Response{Report: result}
		if err != nil {
			response.Error = err.Error()
		}
		_ = json.NewEncoder(w).Encode(response)
	})}
	go srv.Serve(l)
	return func() { srv.Close() }, nil
}

// InvokeLocal sends a typed request only to the exclusive writer's local socket.
func InvokeLocal(ctx context.Context, cfg settings.Config, path string, req, dst any) error {
	transport := &http.Transport{DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "unix", socketName(cfg))
	}}
	defer transport.CloseIdleConnections()
	data, _ := json.Marshal(req)
	r, err := http.NewRequestWithContext(ctx, "POST", "http://control/"+path, bytes.NewReader(data))
	if err != nil {
		return err
	}
	resp, err := (&http.Client{Transport: transport, Timeout: 120 * time.Second}).Do(r)
	if err != nil {
		return errors.New("请在运行中的 v2 面板容器内执行本地命令")
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 || json.NewDecoder(io.LimitReader(resp.Body, 32<<20)).Decode(dst) != nil {
		return errors.New("本地操作结果未确认，请重新查询 status")
	}
	return nil
}
func Invoke(ctx context.Context, cfg settings.Config, req Request) error {
	var v Response
	if err := InvokeLocal(ctx, cfg, "", req, &v); err != nil {
		return err
	}
	if v.Report != nil {
		enc := json.NewEncoder(os.Stdout)
		enc.SetIndent("", "  ")
		if err := enc.Encode(v.Report); err != nil {
			return err
		}
	}
	if v.Error != "" {
		return errors.New(v.Error)
	}
	return nil
}
