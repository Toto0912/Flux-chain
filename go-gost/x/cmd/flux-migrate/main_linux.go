//go:build linux

// flux-migrate is a local, deliberately foreground process on each original
// host. It has no remotely accessible listener and does not log credentials.
package main

import (
	"bufio"
	"errors"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"syscall"
)

func main() {
	syscall.Umask(0077)
	if e := start(os.Args[1:]); e != nil {
		fmt.Fprintln(os.Stderr, "未完成。", e)
		os.Exit(1)
	}
}

func start(args []string) error {
	if len(args) < 1 || args[0] != "node" && args[0] != "panel" {
		return errors.New("请在原安装主机通过发布包的 panel_install.sh migrate 或 install.sh migrate 发起")
	}
	if os.Geteuid() != 0 {
		return errors.New("请以 root 身份在原机执行")
	}
	panel := args[0] == "panel"
	dir := "."
	if !panel {
		dir = nodeRoot
	}
	flags := flag.NewFlagSet(args[0], flag.ContinueOnError)
	root := flags.String("root", dir, "original installation")
	pkg := flags.String("bundle", "", "pinned release directory")
	sum := flags.String("digest", "", "verified handoff manifest SHA-256")
	offline := flags.String("offline", "", "verified image archive")
	file := flags.String("request", "", "instruction for this node")
	if e := flags.Parse(args[1:]); e != nil {
		return e
	}
	if flags.NArg() != 0 || *pkg == "" || *sum == "" || panel && *file != "" || !panel && *offline != "" {
		return errors.New("请核对安装目录、发行包及角色参数")
	}
	for _, p := range []*string{root, pkg, offline, file} {
		if *p != "" {
			full, e := filepath.Abs(*p)
			if e != nil {
				return e
			}
			*p = full
		}
	}
	if !panel && *root != nodeRoot {
		return errors.New("请在原节点 /etc/gost 执行")
	}
	real, e := filepath.EvalSymlinks(*root)
	if e != nil || real != *root || os.Chdir(*root) != nil {
		return errors.New("请使用原安装目录的真实路径")
	}
	s := &session{area: roleHome(panel), bundle: *pkg}
	f, e := lock(s.area)
	if e != nil {
		return e
	}
	defer f.Close()
	if panel {
		if e = localCompose(); e != nil {
			return e
		}
		env, e := environment()
		if e != nil {
			return e
		}
		s.key = env["JWT_SECRET"]
	} else if s.key, e = nodeKey(); e != nil {
		return e
	}
	existing, e := s.pin(*root, *sum, panel)
	if e != nil {
		return e
	}
	if panel && !existing {
		if e = s.stagePanel(*offline); e != nil {
			return e
		}
	}
	fmt.Println("交接按批次与步骤有效。每次先复核实际主机和当前步骤，勿传递密钥、配置或备份。输入 status 查看进度，quit 暂离。")
	next := s.nodeCommand
	if panel {
		next = s.panelCommand
	}
	in := bufio.NewScanner(os.Stdin)
	line := "status"
	if *file != "" {
		line = "import " + *file
	}
	for {
		e = next(line)
		if e != nil {
			if errors.Is(e, diskFailure) || s.Phase == "done" || s.Phase == "cancelled" {
				return e
			}
			fmt.Fprintln(os.Stderr, "当前步骤未确认。", e)
			fmt.Fprintln(os.Stderr, "核实后输入 status 或 continue，已隔离时保持隔离。")
		} else if s.Phase == "done" || s.Phase == "cancelled" {
			return nil
		}
		fmt.Printf("flux-migrate %s> \n", args[0])
		if in.Scan() {
			line = strings.TrimSpace(in.Text())
			if line != "quit" && line != "exit" {
				continue
			}
		}
		fmt.Println("已暂离，使用同一发行包和原目录重新发起即可续办。批次记录", s.dir)
		return errors.Join(e, in.Err())
	}
}
