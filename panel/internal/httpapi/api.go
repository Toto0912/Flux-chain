// Package httpapi implements the existing browser API independently of the
// node protocol. Only registered routes are reachable.
package httpapi

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/Toto0912/Flux-chain/panel/internal/billing"
	"github.com/Toto0912/Flux-chain/panel/internal/cutover"
	"github.com/Toto0912/Flux-chain/panel/internal/engine"
	"github.com/Toto0912/Flux-chain/panel/internal/permission"
	"io"
	"log/slog"
	"net/http"
	"runtime/debug"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Toto0912/Flux-chain/panel/internal/auth"
	"github.com/Toto0912/Flux-chain/panel/internal/captcha"
	"github.com/Toto0912/Flux-chain/panel/internal/notify"
	"github.com/Toto0912/Flux-chain/panel/internal/route"
	"github.com/Toto0912/Flux-chain/panel/internal/session"
	"github.com/Toto0912/Flux-chain/panel/internal/settings"
	"github.com/Toto0912/Flux-chain/panel/internal/store"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"github.com/Toto0912/Flux-chain/shared/protocol/nft"
)

type Row = store.Row
type App struct {
	presence  [64]sync.Mutex
	admission admission
	Receipts  *billing.ReceiptRotation

	deploymentCleanup deploymentCleanup
	portHints         portHints
	lastInventory     sync.Map // independent of the transient repair queue
	readings          sync.Map // node ID -> *usageBook

	managed      bool
	speedRefs    sync.Map
	permissions  *permission.Runner
	Control      *cutover.Control
	CheckLock    func(context.Context) error
	transferMu   sync.Mutex
	domainChecks domainChecks

	startupIssues                            sync.Map
	recovery                                 recoveryQueue
	leases                                   leases
	routes                                   *routeMonitor
	nftProbe                                 func(*probeCycle) error
	nftSwitch                                func(context.Context, *probeCycle, int, string, []route.Path) error
	nftChain                                 func(*Call, string, Row, Row) Result
	nftChainRecovery                         func(context.Context, Row, Row) error
	reasons, inventories, repairs, cooldowns sync.Map
	nftChange                                func(*Call, string, string, Row, Row) Result
	settle                                   func(context.Context, session.Info, wire.Settlement) (wire.SettlementResult, error)
	inspectNFT                               func(context.Context, session.Info, wire.Inventory) error
	pendingNFT                               func(context.Context, Row, Row) error
	listEngine                               func(*Call, string, []Row) error
	chainInventory                           func(context.Context, session.Info, wire.Inventory) error

	bot                                             *notify.Bot
	DB                                              *store.DB
	Config                                          settings.Config
	Auth                                            auth.Service
	Captcha                                         *captcha.Service
	Hub                                             *session.Hub
	Monitor                                         *session.Monitor
	ready                                           atomic.Bool
	mu                                              sync.Mutex
	tasks                                           sync.WaitGroup
	regular                                         sync.Once
	ctx                                             context.Context
	cancel                                          context.CancelFunc
	mux                                             *http.ServeMux
	serial                                          chan struct{}
	rules, chains, speeds, operations, limitUpdates claims
	readyKeys                                       func(context.Context, int64, string, ...string) error
	info                                            func(int64) (session.Info, bool)
	capabilities, verifiedSessions                  sync.Map
	dirty                                           sync.Map
	seq                                             atomic.Int64
	nodeDrains                                      sync.Map // node ID -> drainProgress (retry hints only)
	runtime                                         func(context.Context, session.Info, *nft.RuntimeConfig) error
	lastHour                                        atomic.Int64
	refreshReminders                                atomic.Bool
	rpc                                             func(context.Context, int64, string, string, any, any) error
	refresh                                         func(context.Context, int64, string) error
}
type Call struct {
	monitorCredential string
	creation          *createRequest
	replacing         *replacementResume
	source            *engine.RecoveryProof
	restoring         string
	editGuard         *claims
	*App
	Ctx   context.Context
	Actor auth.Account
	Body  Row
	Raw   json.RawMessage
	Query map[string][]string
}
type Result struct {
	Code   int    `json:"code"`
	Msg    string `json:"msg"`
	TS     int64  `json:"ts"`
	Data   any    `json:"data"`
	native bool
}

func OK(data any) Result { return Reply(0, "操作成功", data) }
func Reply(code int, msg string, data any) Result {
	return Result{code, msg, time.Now().UnixMilli(), data, false}
}
func Fail(msg string) Result { return Reply(-1, msg, nil) }
func Raw(v any) Result       { return Result{Data: v, native: true} }
func Failure(err error) Result {
	if errors.Is(err, errImpact) {
		return Reply(409, "影响范围已变化，请核对最新预览", Row{"reviewAgain": true})
	}
	var conflict editConflict
	if errors.As(err, &conflict) {
		return Reply(409, conflict.Error(), nil)
	}
	var msg fault
	if errors.As(err, &msg) {
		return Fail(string(msg))
	}
	if store.Duplicate(err) {
		return Reply(409, "记录已存在", nil)
	}
	if errors.Is(err, store.ErrConflict) {
		return Reply(409, "数据已变更，请刷新后重试", nil)
	}
	if errors.Is(err, sql.ErrNoRows) {
		return Fail("记录不存在")
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return Fail("操作超时，请刷新后核实")
	}
	ref := wire.ID()[:10]
	slog.Error("request failed", "ref", ref, "class", fmt.Sprintf("%T", err))
	return Reply(-2, "请求处理失败 ("+ref+")", nil)
}

func New(db *store.DB, cfg settings.Config) (*App, error) {
	keys, err := auth.New(cfg.Secret)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithCancel(context.Background())
	a := &App{DB: db, Config: cfg, Auth: auth.Service{DB: db, Keys: keys}, Captcha: captcha.New(), ctx: ctx, cancel: cancel, mux: http.NewServeMux(), serial: make(chan struct{}, 1)}
	a.settle = a.settleUsage
	a.Hub = session.New(a.sessionHooks())
	a.Hub.Register(a.mux)
	a.Monitor = &session.Monitor{Hub: a.Hub, Done: ctx.Done(), Authorize: func(ctx context.Context, t string) bool {
		u, err := a.Auth.Check(ctx, t, false)
		return err == nil && u.Role == 0 && !a.maintenance()
	}}
	a.mux.Handle("/system-info", a.Monitor)
	a.route("POST", "node/monitor-ticket", Admin, func(c *Call) Result {
		key := a.Monitor.Issue(c.monitorCredential)
		if key == "" {
			return Reply(429, "请稍后重试监控连接", nil)
		}
		return OK(Row{"ticket": key})
	})
	a.mux.HandleFunc("GET /flow/test", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		io.WriteString(w, "test")
	})
	a.mux.HandleFunc("GET /ready", func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()
		if !a.ready.Load() || a.maintenance() || a.DB.PingContext(ctx) != nil {
			http.Error(w, "unavailable", 503)
			return
		}
		io.WriteString(w, "ready")
	})
	a.info = a.Hub.Info
	a.readyKeys = func(ctx context.Context, node int64, sid string, keys ...string) error {
		if !a.canReconcile() {
			return cutover.ErrScope
		}
		return a.Hub.OpenKeys(ctx, node, sid, a.Control.Snapshot().Installation, keys...)
	}
	a.rpc = func(ctx context.Context, node int64, sid, kind string, in, out any) error {
		if a.ctx.Err() != nil {
			return context.Canceled
		}
		if a.Control.Phase() != cutover.Active {
			if a.Control.Phase() != cutover.Taking || a.CheckLock == nil || a.CheckLock(ctx) != nil {
				return cutover.ErrScope
			}
		}
		return a.Hub.Call(ctx, node, sid, kind, in, out)
	}
	a.permissions = a.authorityRunner()
	a.authRoutes()
	a.management()
	a.refresh = a.refreshForward
	a.forwardRoutes()
	a.chainRoutes()
	a.nftRoutes()
	return a, nil
}

func (a *App) Start() error {
	a.managed = true
	a.bot.RuleStates = a.menuStates
	ctx, cancel := context.WithTimeout(a.ctx, 12*time.Second)
	defer cancel()
	if err := store.Ready(ctx, a.DB); err != nil {
		return err
	}
	rows, err := store.Rows(ctx, a.DB, "SELECT bot_token_enc FROM telegram_config WHERE NULLIF(bot_token_enc,'') IS NOT NULL")
	if err != nil {
		return err
	}
	for _, r := range rows {
		if _, err := a.Auth.Keys.OpenBot(r.S("bot_token_enc")); err != nil {
			return errors.New("JWT_SECRET 与数据库中的 Telegram 凭据不匹配")
		}
	}
	if !a.Config.Maintenance && a.Control.Phase() == cutover.Active {
		if err := billing.RecoverPlans(ctx, a.DB, millis()); err != nil {
			return err
		}
	}
	a.ready.Store(true)
	if !a.Config.Maintenance {
		// The survey is read-only, including calendar processing. Once approved,
		// the same ledger, restriction queue and short online permissions are
		// needed from the first byte of isolated traffic.
		a.startPermissions()
		a.worker("calendar", time.Second, func(ctx context.Context) error {
			if !a.canReconcile() {
				return nil
			}
			return billing.Calendar(ctx, a.DB, millis())
		})
		a.worker("nft-capability", 3*time.Second, a.refreshCapabilities)
	}
	if !a.Config.Maintenance && a.Control.Phase() != cutover.Active {
		a.startTakeover()
	} else if !a.Config.Maintenance {
		a.normalTasks()
	}
	return nil
}
func (a *App) maintenance() bool { return a.Config.Maintenance || a.Control.Phase() != cutover.Active }
func (a *App) canReconcile() bool {
	ph := a.Control.Phase()
	return !a.Config.Maintenance && (ph == cutover.Active || ph == cutover.Taking)
}
func (a *App) normalTasks() {
	if a.maintenance() {
		return
	}
	a.regular.Do(a.launchRegular)
}
func (a *App) launchRegular() {
	a.worker("offline-limits", 500*time.Millisecond, a.syncProtection)
	a.worker("authority-mode", time.Second, a.permissions.RunModes)
	a.startManagement()
	a.startForward()
	a.startChains()
	a.worker("nft-drain", 3*time.Second, a.drainOld)
	if a.Control != nil {
		a.loadDeploymentSetting(a.Control.Snapshot().Installation)
		a.worker("deployment-history", deploymentInterval, a.collectDeployments)
	}
	a.worker("node-drain", nodeDrainPeriod, a.resumeNodeDrains)
}
func (a *App) BeginDrain() { a.ready.Store(false) }
func (a *App) StopWork()   { a.ready.Store(false); a.cancel(); a.Hub.Close() }
func (a *App) Close() {
	a.StopWork()
	a.tasks.Wait()
	if a.permissions != nil {
		a.permissions.Wait()
	}
}
func (a *App) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if strings.HasPrefix(r.URL.Path, "/api/") {
		h := w.Header()
		h.Set("Access-Control-Allow-Origin", "*")
		h.Set("Access-Control-Allow-Headers", "Authorization, Content-Type, X-Requested-With")
		h.Set("Access-Control-Expose-Headers", "Authorization")
		h.Set("Access-Control-Allow-Methods", "GET, POST, OPTIONS, PUT, DELETE")
		h.Set("Cache-Control", "no-store")
		if r.Method == http.MethodOptions {
			w.WriteHeader(http.StatusNoContent)
			return
		}
	}
	a.mux.ServeHTTP(w, r)
}

type Access int

const (
	Public Access = iota
	Signed
	Admin
)

type Handler func(*Call) Result

func (a *App) route(method, path string, access Access, handler Handler) {
	a.mux.HandleFunc(method+" /api/v1/"+path, func(w http.ResponseWriter, r *http.Request) {
		t := time.Now()
		budget := 28 * time.Second
		switch path {
		case "forward/create", "forward/update", "forward/resume", "forward-chain/create", "forward-chain/update", "forward-chain/set-status", "node/update", "engine-operation/retry", "engine-operation/rollback":
			budget = 62 * time.Second
		}
		ctx, cancel := context.WithTimeout(r.Context(), budget)
		defer cancel()
		c := &Call{App: a, Ctx: ctx, Body: Row{}, Query: r.URL.Query()}
		result := func() (result Result) {
			defer func() {
				if err := recover(); err != nil {
					// A panic value or a request can contain credentials. Never log either.
					slog.Error("handler panic", "path", path, "class", fmt.Sprintf("%T", err), "stack", string(debug.Stack()))
					result = Failure(errors.New("internal handler failure"))
				}
			}()
			if !a.ready.Load() || a.maintenance() {
				return Reply(503, "面板维护中", nil)
			}
			if access == Public && (path == "captcha/generate" || path == "captcha/verify" || path == "user/login") {
				if !a.admission.peer(r.RemoteAddr, path) || !a.admission.permit(path, map[string]int{"captcha/generate": 1200, "captcha/verify": 2400, "user/login": 900}[path], time.Minute) {
					return busyAuth()
				}
			}
			if access != Public {
				authHeader := r.Header.Values("Authorization")
				if len(authHeader) != 1 || strings.TrimSpace(authHeader[0]) == "" {
					return Reply(401, "未登录或token已过期", nil)
				}
				u, err := a.Auth.Check(ctx, authHeader[0], path == "user/updatePassword")
				if err != nil {
					return Reply(401, "无效的token或token已过期", nil)
				}
				if access == Admin && u.Role != 0 {
					return Reply(403, "权限不足，仅管理员可操作", nil)
				}
				c.Actor = u
				if path == "node/monitor-ticket" {
					c.monitorCredential = authHeader[0]
				}
			}
			b, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 4<<20))
			if err != nil {
				return Reply(400, "请求内容过大", nil)
			}
			c.Raw = b
			if len(b) != 0 {
				var data any
				if wire.Decode(b, &data) != nil {
					return Reply(400, "请求格式错误", nil)
				}
				if m, ok := data.(map[string]any); ok {
					c.Body = Row(m)
				}
			}
			if path == "user/login" {
				if !a.admission.enter() {
					return busyAuth()
				}
				defer a.admission.leave()
			}
			r := handler(c)
			if r.Code == 0 || r.Code == 202 {
				switch path {
				case "tunnel/user/assign", "tunnel/update":
					a.leases.changed()
				}
			}
			return r
		}()
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		enc := json.NewEncoder(w)
		if result.native {
			_ = enc.Encode(result.Data)
		} else {
			_ = enc.Encode(result)
		}
		auditRequest(path, c, result.Code, time.Since(t))
	})
}

// Only the registered path and numeric operation metadata are loggable.
// Request bodies, headers, URL queries, returned data and errors are private.
func auditRequest(path string, c *Call, code int, d time.Duration) {
	level := slog.LevelDebug
	switch path[strings.LastIndexByte(path, '/')+1:] {
	case "create", "update", "update-order", "update-single", "updatePassword", "delete", "force-delete", "assign", "remove", "pause", "resume", "set-status", "reset", "retry", "retry-speed", "retry-listeners", "rollback", "bind", "unbind", "confirm-retired":
		level = slog.LevelInfo
	}
	if !slog.Default().Enabled(c.Ctx, level) {
		return
	}
	fields := []any{"path", path, "actor", c.Actor.ID, "code", code, "elapsed_ms", d.Milliseconds()}
	if path == "forward/confirm-retired" {
		fields = append(fields, "forward", max(0, c.Body.I("id")), "node", max(0, c.Body.I("nodeId")))
	}
	slog.Log(c.Ctx, level, "request", fields...)
}
func (c *Call) Admin() bool          { return c.Actor.Role == 0 }
func (c *Call) Decode(dst any) error { return wire.Decode(c.Raw, dst) }
func (c *Call) One(stmt string, args ...any) (Row, error) {
	return store.One(c.Ctx, c.DB, stmt, args...)
}
func (c *Call) Rows(stmt string, args ...any) ([]Row, error) {
	return store.Rows(c.Ctx, c.DB, stmt, args...)
}
func (c *Call) Setting(name, fallback string) (string, error) {
	return store.Setting(c.Ctx, c.DB, name, fallback)
}

// serialized protects short local configuration operations only. A DNS lookup
// or other network RPC must not occupy this single permit.
func (c *Call) serialized(fn func() Result) Result {
	timer := time.NewTimer(2 * time.Second)
	defer timer.Stop()
	select {
	case c.serial <- struct{}{}:
		defer func() { <-c.serial }()
		return fn()
	case <-timer.C:
		return Reply(409, "配置操作繁忙，请稍后重试", nil)
	case <-c.Ctx.Done():
		return Failure(c.Ctx.Err())
	}
}
