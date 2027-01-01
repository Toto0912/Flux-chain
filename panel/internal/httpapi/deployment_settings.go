package httpapi

import (
	"errors"
	"time"

	"github.com/Toto0912/Flux-chain/panel/internal/store"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
)

// These admin routes use the same single-writer controller as the CLI.
// No browser input can select a maintenance command or delete a deployment.
func (c *Call) deploymentWriter() bool {
	return c.managed && c.CheckLock != nil && c.CheckLock(c.Ctx) == nil
}

func deploymentStatus(c *Call) Result {
	if !c.deploymentWriter() {
		return Reply(503, "暂时无法核实面板管理状态，请稍后刷新", nil)
	}
	state, err := c.DeploymentStatus(c.Ctx)
	if err != nil {
		return Failure(err)
	}
	if state.revision == "" {
		return Reply(503, "部署历史管理尚未就绪，请稍后刷新", nil)
	}
	return OK(struct {
		DeploymentStatus
		Revision string `json:"revision"`
		Keep     int    `json:"keep"`
		Minutes  int    `json:"intervalMinutes"`
		Batch    int    `json:"batchSize"`
	}{state, state.revision, deploymentKeep, int(deploymentInterval / time.Minute), deploymentBatch})
}

func previewDeployments(c *Call) Result {
	var req struct {
		After *DeploymentCursor `json:"after"`
	}
	if len(c.Raw) != 0 && wire.Strict(c.Raw, &req) != nil {
		return Fail("预览参数无效，请重新预览")
	}
	var cursor DeploymentCursor
	if req.After != nil {
		cursor = *req.After
		if !cursor.valid() {
			return Fail("预览位置无效，请重新预览")
		}
	}
	if !c.deploymentWriter() {
		return Reply(503, "暂时无法核实面板管理状态，请稍后刷新", nil)
	}
	scan, err := c.PreviewDeployments(c.Ctx, cursor)
	if err != nil {
		return Failure(err)
	}
	out := Row{"scan": scan}
	if req.After == nil {
		counts, err := c.DeploymentCounts(c.Ctx)
		if err != nil {
			return Failure(err)
		}
		out["counts"] = counts
	}
	return OK(out)
}

func updateDeployments(c *Call) Result {
	var req struct {
		Enabled  *bool  `json:"enabled"`
		Expected string `json:"expectedRevision"`
	}
	if wire.Strict(c.Raw, &req) != nil || req.Enabled == nil || req.Expected == "" {
		return Fail("请刷新并核对部署历史设置后重试")
	}
	if !c.deploymentWriter() {
		return Reply(503, "暂时无法核实面板管理状态，请稍后刷新", nil)
	}
	err := c.setDeploymentCleanup(c.Ctx, *req.Enabled, req.Expected)
	switch {
	case errors.Is(err, store.ErrConflict):
		return Reply(409, "自动回收设置已变化，请核对最新状态后再操作", nil)
	case errors.Is(err, store.ErrRestoring):
		return Fail("恢复资料尚待核实，暂时无法启用自动回收")
	case err != nil:
		return Fail("未能确认设置，请刷新核对面板状态和状态目录")
	}
	return OK(nil)
}
