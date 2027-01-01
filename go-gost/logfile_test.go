package main

import (
	"bytes"
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"github.com/go-gost/core/logger"
	"github.com/go-gost/x/config"
	"github.com/go-gost/x/config/loader"
	logparser "github.com/go-gost/x/config/parsing/logger"
	recparser "github.com/go-gost/x/config/parsing/recorder"
	xlogger "github.com/go-gost/x/logger"
)

func TestFileRotationNotice(t *testing.T) {
	// Exercise each entry point as the first file opened in a fresh process.
	const plain = "未配置内置轮转"
	const unbounded = "未设置历史卷保留上限"
	copies := &config.LogRotationConfig{MaxSize: 1, MaxBackups: 2}
	age := &config.LogRotationConfig{MaxAge: 7}
	size := &config.LogRotationConfig{MaxSize: 1}
	compressed := &config.LogRotationConfig{MaxSize: 1, Compress: true}
	cases := map[string]struct {
		logger, recorder *config.LogRotationConfig
		warning          string
	}{
		"configured":  {copies, copies, ""},
		"age":         {age, age, ""},
		"logger":      {nil, copies, plain},
		"recorder":    {copies, nil, plain},
		"both":        {nil, nil, plain},
		"size":        {size, copies, unbounded},
		"compressed":  {age, compressed, unbounded},
		"empty":       {&config.LogRotationConfig{}, age, unbounded},
		"nonpositive": {copies, &config.LogRotationConfig{MaxAge: -1, MaxBackups: -1}, unbounded},
		"mixed":       {size, nil, unbounded},
	}
	dir := os.Getenv("FC_LOG_NOTICE_TEST_DIR")
	if dir == "" {
		for name, tc := range cases {
			t.Run(name, func(t *testing.T) {
				tmp := t.TempDir()
				cmd := exec.Command(os.Args[0], "-test.run=^TestFileRotationNotice$")
				cmd.Env = append(os.Environ(), "FC_LOG_NOTICE_TEST_DIR="+tmp, "FC_LOG_NOTICE_MODE="+name)
				out, err := cmd.CombinedOutput()
				want := 0
				if tc.warning != "" {
					want = 1
				}
				if err != nil || bytes.Count(out, []byte("GOST 自定义日志或记录文件")) != want ||
					(want == 1 && !bytes.Contains(out, []byte(tc.warning))) || bytes.Contains(out, []byte(tmp)) {
					t.Fatalf("notice count, reason or file path: %v %s", err, out)
				}
			})
		}
		return
	}
	for _, output := range []string{"", "stderr", "stdout", "none", "null", os.DevNull} {
		logparser.ParseLogger(&config.LoggerConfig{Log: &config.LogConfig{Output: output}})
	}
	logparser.ParseLogger(&config.LoggerConfig{Log: &config.LogConfig{Output: os.DevNull, Rotation: &config.LogRotationConfig{MaxSize: 1}}})
	mode := os.Getenv("FC_LOG_NOTICE_MODE")
	tc := cases[mode]
	for _, kind := range []string{"logger", "recorder"} {
		file := filepath.Join(dir, kind+".log")
		prior := []byte("prior\n")
		if mode == "size" {
			prior = nil // lumberjack has not created this file yet
		} else if err := os.WriteFile(file, prior, 0600); err != nil {
			t.Fatal(err)
		}
		for i := 0; i < 2; i++ {
			if kind == "logger" {
				logparser.ParseLogger(&config.LoggerConfig{Log: &config.LogConfig{Output: file, Rotation: tc.logger}}).Warn("kept-entry")
			} else {
				r := recparser.ParseRecorder(&config.RecorderConfig{File: &config.FileRecorder{Path: file, Rotation: tc.recorder}})
				if err := r.Record(context.Background(), []byte("kept-entry")); err != nil {
					t.Fatal(err)
				}
			}
		}
		got, err := os.ReadFile(file)
		if err != nil || !bytes.HasPrefix(got, prior) || bytes.Count(got, []byte("kept-entry")) != 2 {
			t.Fatal("append semantics changed", kind, err)
		}
	}
}

func TestDisabledLogOutput(t *testing.T) {
	// The default logger and loader are process-wide. Keep the application
	// startup sequence and the disabled Fatal calls in an isolated child.
	if os.Getenv("FC_LOG_DISABLED_TEST") == "" {
		cmd := exec.Command(os.Args[0], "-test.run=^TestDisabledLogOutput$")
		cmd.Env = append(os.Environ(), "FC_LOG_DISABLED_TEST=1")
		out, err := cmd.CombinedOutput()
		if err != nil || bytes.Contains(out, []byte("muted-message")) || bytes.Contains(out, []byte("GOST 自定义日志或记录文件")) {
			t.Fatalf("disabled logging: %v %s", err, out)
		}
		return
	}

	logger.SetDefault(xlogger.NewLogger())
	path := filepath.Join(t.TempDir(), "active.log")
	reload := func(c *config.LogConfig) {
		t.Helper()
		if _, _, err := loader.Reload(func() (*config.Config, error) {
			return &config.Config{Log: c}, nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	for i, mode := range []string{"none", "null"} {
		off := &config.LogConfig{Output: mode}
		if i == 0 {
			if err := loader.Load(&config.Config{Log: off}); err != nil {
				t.Fatal(err)
			}
		} else {
			reload(off)
		}
		lg := logger.Default().WithFields(map[string]any{"mode": mode})
		if lg.GetLevel() != "" || lg.IsLevelEnabled(logger.FatalLevel) || lg.IsLevelEnabled(logger.InfoLevel) {
			t.Fatalf("%s enabled a log level", mode)
		}
		lg.Warn("muted-message")
		lg.Errorf("%s", "muted-message")
		lg.Fatal("muted-message")
		lg.Fatalf("%s", "muted-message")

		reload(&config.LogConfig{Output: path, Rotation: &config.LogRotationConfig{MaxBackups: 1}})
		logger.Default().Info("active-message")
	}
	got, err := os.ReadFile(path)
	if err != nil || bytes.Count(got, []byte("active-message")) != 2 || bytes.Contains(got, []byte("muted-message")) {
		t.Fatalf("logging after re-enabling: %v %s", err, got)
	}
}
