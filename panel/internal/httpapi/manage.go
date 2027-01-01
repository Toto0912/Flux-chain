package httpapi

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/Toto0912/Flux-chain/panel/internal/store"
)

type fault string

func (f fault) Error() string { return string(f) }
func reject(msg string, args ...any) error {
	if len(args) > 0 {
		msg = fmt.Sprintf(msg, args...)
	}
	return fault(msg)
}
func millis() int64                { return time.Now().UnixMilli() }
func input(r Row, k string) string { return strings.TrimSpace(r.S(k)) }
func validNumber(r Row, k string, lo, hi int64) bool {
	if r[k] == nil {
		return false
	}
	n, err := strconv.ParseInt(r.S(k), 10, 64)
	return err == nil && n >= lo && n <= hi
}
func nullString(s string) any {
	if s == "" {
		return nil
	}
	return s
}
func views(rows []Row, skip ...string) []Row {
	data := make([]Row, 0, len(rows))
	for _, r := range rows {
		data = append(data, r.View(skip...))
	}
	return data
}
func listed(rows []Row, err error) Result {
	if err != nil {
		return Failure(err)
	}
	return OK(views(rows))
}
func (c *Call) local(fn func(*sql.Tx) error) Result {
	return c.serialized(func() Result {
		if err := c.DB.Tx(c.Ctx, fn); err != nil {
			return Failure(err)
		}
		return OK(nil)
	})
}
func exists(ctx context.Context, q store.Queryer, query string, args ...any) (bool, error) {
	n, e := store.Scalar(ctx, q, "SELECT EXISTS("+query+")", args...)
	return n != 0, e
}
func forbid(ctx context.Context, q store.Queryer, msg, query string, args ...any) error {
	found, e := exists(ctx, q, query, args...)
	if e != nil {
		return e
	}
	if found {
		return reject(msg)
	}
	return nil
}
func (a *App) worker(name string, period time.Duration, fn func(context.Context) error) {
	a.tasks.Add(1)
	go func() {
		defer a.tasks.Done()
		timer := time.NewTimer(0)
		defer timer.Stop()
		for {
			select {
			case <-a.ctx.Done():
				return
			case <-timer.C:
			}
			func() {
				defer func() {
					if recover() != nil {
						slog.Error("background task panic", "task", name)
					}
				}()
				if !a.ready.Load() || a.Config.Maintenance {
					return
				}
				if err := fn(a.ctx); err != nil && !errors.Is(err, context.Canceled) {
					slog.Warn("background task failed", "task", name, "class", fmt.Sprintf("%T", err))
				}
			}()
			timer.Reset(period)
		}
	}()
}

// claims guard operations while a remote RPC is in flight. Persistent intents
// and generations separately protect against restarts and late replies.
type claims struct{ keys sync.Map }

func (s *claims) claim(key any) bool { _, taken := s.keys.LoadOrStore(key, true); return !taken }

// An edit can briefly wait for a probe commit, switch recheck or cleanup
// of a drained generation. Edits and recovery keep exclusive claims so
// competing submissions fail fast and stop requests can interrupt recovery.
func (s *claims) claimBackground(key any) bool {
	_, taken := s.keys.LoadOrStore(key, make(chan struct{}))
	return !taken
}
func (s *claims) claimEdit(ctx context.Context, key any) bool {
	if ctx.Err() != nil {
		return false
	}
	held, taken := s.keys.LoadOrStore(key, true)
	if !taken {
		return true
	}
	done, background := held.(chan struct{})
	if !background {
		return false
	}
	timer := time.NewTimer(1500 * time.Millisecond)
	defer timer.Stop()
	select {
	case <-done:
		return ctx.Err() == nil && s.claim(key)
	case <-timer.C:
	case <-ctx.Done():
	}
	return false
}
func (s *claims) release(key any) {
	held, _ := s.keys.LoadAndDelete(key)
	if done, ok := held.(chan struct{}); ok {
		close(done)
	}
}
func (s *claims) busy(key any) bool { _, exists := s.keys.Load(key); return exists }

func (a *App) management() {
	a.route("POST", "billing/adjustments", Admin, listAdjustments)
	a.route("POST", "billing/approve", Admin, approveAdjustment)
	a.route("POST", "billing/gaps", Admin, listGaps)
	a.route("POST", "billing/unrecoverable", Admin, markUnrecoverable)
	for route, h := range map[string]Handler{
		"maintenance/replacement": replaceMachine,
		"maintenance/overview":    maintenanceOverview, "maintenance/preview": reviewMaintenance,
		"maintenance/begin": beginMaintenance, "maintenance/release": releaseMaintenance, "maintenance/status": maintenanceStatus,
		"user/create": createUser, "user/list": listUsers, "user/update": updateUser, "user/delete": deleteUser, "user/reset": reset,
		"tunnel/user/assign": assign, "tunnel/user/list": listGrants, "tunnel/user/update": updateGrant, "tunnel/user/remove": removeGrant, "tunnel/user/retry-speed": retrySpeed,
	} {
		a.route("POST", route, Admin, h)
	}
	a.route("POST", "user/package", Signed, userPackage)
	a.nodeRoutes()
	a.tunnelRoutes()
	a.notifyRoutes()
}
