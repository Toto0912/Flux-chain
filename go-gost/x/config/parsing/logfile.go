package parsing

import (
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"sync"

	"github.com/go-gost/x/config"
	"github.com/go-gost/x/internal/lumberjack"
)

var fileRetentionNotice sync.Once

func warnFileRetention(reason string) {
	fileRetentionNotice.Do(func() {
		slog.Warn("GOST 自定义日志或记录文件" + reason + "。请确认外部工具负责轮转和清理，或将 rotation.maxAge（天数）或 rotation.maxBackups（份数）设为正数")
	})
}

// Probe the destination without creating the actual log until its first write.
// In particular Stat returns ENOENT for both a new path and a dangling link.
func checkLogDirectory(path string) error {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0755); err != nil {
		return err
	}
	if target, err := os.Readlink(path); err == nil {
		if !filepath.IsAbs(target) {
			target = filepath.Join(dir, target)
		}
		dir = filepath.Dir(target)
	} else if !os.IsNotExist(err) {
		return err
	}
	probe, err := os.CreateTemp(dir, ".gost-log-check-*")
	if err != nil {
		return err
	}
	closeErr := probe.Close()
	if err := os.Remove(probe.Name()); err != nil {
		return err
	}
	return closeErr
}

// OpenLogFile shares one process-wide notice across loggers, file recorders
// and configuration reloads.
func OpenLogFile(path string, rotation *config.LogRotationConfig) (io.WriteCloser, error) {
	if rotation != nil {
		// The rotating writer opens lazily. Check the destination before a
		// reload can replace working outputs, without rotating a live file.
		info, err := os.Stat(path)
		switch {
		case os.IsNotExist(err):
			if err := checkLogDirectory(path); err != nil {
				return nil, err
			}
		case err != nil:
			return nil, err
		case info.IsDir():
			return nil, fmt.Errorf("log output is a directory: %s", path)
		case info.Mode().IsRegular():
			f, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0)
			if err != nil {
				return nil, err
			}
			if err := f.Close(); err != nil {
				return nil, err
			}
		}
		if (info == nil || info.Mode().IsRegular()) && rotation.MaxAge <= 0 && rotation.MaxBackups <= 0 {
			warnFileRetention("已启用轮转，但未设置历史卷保留上限")
		}
		return &lumberjack.Logger{
			Filename:   path,
			MaxSize:    rotation.MaxSize,
			MaxAge:     rotation.MaxAge,
			MaxBackups: rotation.MaxBackups,
			LocalTime:  rotation.LocalTime,
			Compress:   rotation.Compress,
		}, nil
	}
	os.MkdirAll(filepath.Dir(path), 0755)
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0666)
	if err != nil {
		return nil, err
	}
	if info, err := f.Stat(); err == nil && info.Mode().IsRegular() {
		warnFileRetention("未配置内置轮转")
	}
	return f, nil
}
