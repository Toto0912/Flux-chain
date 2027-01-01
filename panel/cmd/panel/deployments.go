package main

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"os"

	"github.com/Toto0912/Flux-chain/panel/internal/cutover"
	"github.com/Toto0912/Flux-chain/panel/internal/httpapi"
	"github.com/Toto0912/Flux-chain/panel/internal/settings"
	"github.com/Toto0912/Flux-chain/panel/internal/store"
)

// These handlers belong only to the writer's local maintenance socket.
func maintenanceHandlers(a *httpapi.App) http.Handler {
	mux := http.NewServeMux()
	mux.Handle("/receipts", receiptHandler(a))
	mux.HandleFunc("/deployments", func(w http.ResponseWriter, r *http.Request) {
		var req deploymentRequest
		if r.Method != http.MethodPost || json.NewDecoder(http.MaxBytesReader(w, r.Body, 1024)).Decode(&req) != nil {
			http.Error(w, "invalid", 400)
			return
		}
		var out deploymentReply
		ctx := r.Context()
		err := a.CheckLock(ctx)
		if err == nil {
			switch req.Action {
			case "pause", "enable":
				err = a.SetDeploymentCleanup(ctx, req.Action == "enable")
			case "status":
				out.Counts, err = a.DeploymentCounts(ctx)
			case "preview":
				if a.Control.Phase() != cutover.Active || a.Config.Maintenance {
					err = cutover.ErrScope
					break
				}
				out.Scan, err = a.PreviewDeployments(ctx, req.After)
			default:
				err = errors.New("未知部署历史操作")
			}
		}
		if err == nil && req.Action != "preview" {
			out.Status, err = a.DeploymentStatus(ctx)
		}
		if err != nil {
			out.Error = err.Error()
		}
		_ = json.NewEncoder(w).Encode(out)
	})
	return mux
}

type deploymentRequest struct {
	Action string
	After  httpapi.DeploymentCursor
}
type deploymentReply struct {
	Status httpapi.DeploymentStatus `json:"status"`
	Counts store.Row                `json:"counts,omitempty"`
	Scan   httpapi.DeploymentReport `json:"scan"`
	Error  string                   `json:"error,omitempty"`
}

func deploymentCommand(ctx context.Context, cfg settings.Config, args []string) error {
	if len(args) != 1 || (args[0] != "preview" && args[0] != "status" && args[0] != "enable" && args[0] != "pause") {
		return errors.New("usage: panel deployments status|preview|enable|pause")
	}
	req := deploymentRequest{Action: args[0]}
	total := httpapi.DeploymentReport{Skipped: map[string]int{}}
	for {
		var out deploymentReply
		if err := cutover.InvokeLocal(ctx, cfg, "deployments", req, &out); err != nil {
			return err
		}
		if out.Error != "" {
			return errors.New(out.Error)
		}
		if req.Action != "preview" {
			return json.NewEncoder(os.Stdout).Encode(struct {
				httpapi.DeploymentStatus
				Counts store.Row `json:"counts,omitempty"`
			}{out.Status, out.Counts})
		}
		p := out.Scan
		total.Scanned += p.Scanned
		total.Eligible += p.Eligible
		total.Nodes += p.Nodes
		total.Commands += p.Commands
		total.Bytes += p.Bytes
		for why, n := range p.Skipped {
			total.Skipped[why] += n
		}
		if p.Next == nil {
			return json.NewEncoder(os.Stdout).Encode(total)
		}
		req.After = *p.Next
	}
}
