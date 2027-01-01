package nftforward

import (
	"context"
	"errors"
	"syscall"
	"time"
)

// A successful feature probe cannot attest to the previous installation.
// Keep the gate closed until restoration succeeds on a fresh startup.
// Only expose the failing phase, not an underlying error with local details.
const (
	recoveryStorage  = "nftables 本地记录无法保存，请核对磁盘和目录权限"
	recoveryKernel   = "nftables 内核状态读取失败，请核对转发环境后重启节点服务"
	recoveryGuard    = "nftables 协议保护未就绪，请核对节点配置后重启服务"
	recoveryDomain   = "nftables 域名换址状态待核实，请保留原记录"
	recoveryListener = "nftables 探测端口监听失败，请核对网卡地址和端口占用后重启服务"
	recoveryApply    = "nftables 规则恢复未确认，请核对内核规则和节点日志"
	recoveryJournal  = "nftables 本地记录校验失败，请保留原件并核对备份"
)

func (c *Coordinator) blockStartup(phase string, err error) {
	c.journalCorrupt = true
	c.journalErr = err
	c.restoreIssue = phase
}

func (c *Coordinator) recoveryReason() string {
	if c.restoreIssue != "" {
		return c.restoreIssue
	}
	return recoveryJournal
}

// Retry only idempotent reads, listener creation and in-memory mask setup.
// Never retry a partially submitted netlink transaction here.
func startupRetry(ctx context.Context, run func() error) error {
	for attempt := 1; ; attempt++ {
		err := run()
		if attempt >= 3 || !(errors.Is(err, syscall.EADDRINUSE) || errors.Is(err, syscall.EADDRNOTAVAIL) || errors.Is(err, syscall.EINTR) || errors.Is(err, syscall.ENOBUFS) || errors.Is(err, syscall.EAGAIN)) {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Duration(attempt) * 250 * time.Millisecond):
		}
	}
}
