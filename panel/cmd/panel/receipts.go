package main

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"time"

	"github.com/Toto0912/Flux-chain/panel/internal/billing"
	"github.com/Toto0912/Flux-chain/panel/internal/cutover"
	"github.com/Toto0912/Flux-chain/panel/internal/httpapi"
	"github.com/Toto0912/Flux-chain/panel/internal/settings"
	"github.com/Toto0912/Flux-chain/panel/internal/store"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
)

type receiptRequest struct {
	After   billing.SweepCursor `json:"after"`
	Action  string              `json:"action"`
	Stream  string              `json:"stream,omitempty"`
	Confirm string              `json:"confirm,omitempty"`
}
type receiptReport struct {
	Result *billing.SweepResult   `json:"scan,omitempty"`
	Review *billing.ReceiptReview `json:"review,omitempty"`
	billing.ReceiptStatus
	Problem string `json:"error,omitempty"`
}

func receiptController(ctx context.Context, db *store.DB, cfg settings.Config, state *cutover.Control) *billing.ReceiptRotation {
	r := billing.StartReceiptRotation(ctx, db, cfg.StateDir, state.Snapshot().Installation)
	if state.Phase() == cutover.Active {
		if err := r.PrepareLegacy(ctx, db); err != nil {
			slog.Warn("旧回执核查未完成，已暂停清理", "error", err)
		}
	}
	if s := r.Status(); s.State != "active" {
		slog.Warn("回执清理暂停，正常结算继续", "state", s.State, "error", s.Error)
	}
	return r
}

func receiptHandler(a *httpapi.App) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req receiptRequest
		if r.Method != http.MethodPost || json.NewDecoder(http.MaxBytesReader(w, r.Body, 2048)).Decode(&req) != nil {
			http.Error(w, "invalid", 400)
			return
		}
		var result receiptReport
		err := a.CheckLock(r.Context())
		if err == nil {
			switch req.Action {
			case "status":
			case "pause":
				if a.Control.Phase() == cutover.Survey {
					err = cutover.ErrScope
					break
				}
				err = a.Receipts.SetPaused(true)
			case "resume", "preview", "sweep", "before-rollback", "recheck":
				if a.Control.Phase() != cutover.Active {
					err = cutover.ErrScope
					break
				}
				switch req.Action {
				case "resume":
					err = a.Receipts.SetPaused(false)
				case "recheck":
					v, e := a.Receipts.Recheck(r.Context(), a.DB, req.Stream, req.Confirm)
					result.Review, err = &v, e
				case "before-rollback":
					err = a.BeforeReceiptRollback(r.Context())
				default:
					out := &billing.SweepResult{}
					result.Result = out
					until := time.Now().Add(2 * time.Second)
					for i := 0; i < 64; i++ {
						if i > 0 && req.Action == "sweep" {
							if err = a.CheckLock(r.Context()); err != nil {
								break
							}
						}
						page, e := a.Receipts.Sweep(r.Context(), a.DB, req.After, req.Action == "preview")
						if e != nil {
							err = e
							break
						}
						out.Add(page)
						req.After = page.Next
						if page.Complete || time.Now().After(until) {
							break
						}
					}
				}
			default:
				err = errors.New("未知回执操作")
			}
		}
		result.ReceiptStatus = a.Receipts.Status()
		if err != nil {
			result.Problem = err.Error()
		}
		_ = json.NewEncoder(w).Encode(result)
	})
}
func receiptCommand(ctx context.Context, cfg settings.Config, args []string) error {
	var req receiptRequest
	switch {
	case len(args) == 1 && args[0] != "recheck":
		req.Action = args[0]
	case (len(args) == 2 || len(args) == 4) && args[0] == "recheck" && wire.IsDigest(args[1]):
		req.Action, req.Stream = "recheck", args[1]
		if len(args) == 4 {
			if args[2] != "--confirm" || !wire.IsDigest(args[3]) {
				return errors.New("请使用本次单流复核返回的确认码")
			}
			req.Confirm = args[3]
		}
	default:
		return errors.New("usage: panel receipts status|pause|resume|preview|sweep|before-rollback|recheck <stream> [--confirm <code>]")
	}
	var report receiptReport
	var total billing.SweepResult
	for {
		report = receiptReport{}
		if err := cutover.InvokeLocal(ctx, cfg, "receipts", req, &report); err != nil {
			return err
		}
		if report.Result == nil {
			break
		}
		total.Add(*report.Result)
		report.Result = &total
		if total.Complete || report.Problem != "" {
			break
		}
		if req.After == total.Next {
			return errors.New("回执补扫未推进，请检查状态")
		}
		req.After = total.Next
	}
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	if err := enc.Encode(report); err != nil {
		return err
	}
	if report.Problem != "" {
		return errors.New(report.Problem)
	}
	return nil
}
