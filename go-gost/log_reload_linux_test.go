package main

import (
	"bytes"
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/go-gost/core/logger"
	"github.com/go-gost/x/config"
	"github.com/go-gost/x/config/loader"
	"github.com/go-gost/x/config/parsing"
	xlogger "github.com/go-gost/x/logger"
	"github.com/go-gost/x/registry"
)

func TestLogFileReload(t *testing.T) {
	if os.Getenv("FC_LOG_RELOAD_CHILD") == "" {
		cmd := exec.Command(os.Args[0], "-test.run=^TestLogFileReload$")
		cmd.Dir = t.TempDir()
		cmd.Env = append(os.Environ(), "FC_LOG_RELOAD_CHILD=1", "GOST_LOGGER_LEVEL=")
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("%v %s", err, out)
		}
		return
	}
	logger.SetDefault(xlogger.NewLogger())
	dir := t.TempDir()
	original := filepath.Join(dir, "previous.log")
	next := filepath.Join(dir, "current.log")
	makeConfig := func(path string) *config.Config {
		policy := &config.LogRotationConfig{MaxSize: 1, MaxBackups: 2}
		return &config.Config{
			Log:       &config.LogConfig{Output: path, Rotation: policy},
			Loggers:   []*config.LoggerConfig{{Name: "named", Log: &config.LogConfig{Output: path, Rotation: policy, Format: "text"}}},
			Recorders: []*config.RecorderConfig{{Name: "sink", File: &config.FileRecorder{Path: path, Rotation: policy, Sep: "\n"}}},
		}
	}
	reload := func(c *config.Config, ok bool) {
		t.Helper()
		_, _, err := loader.Reload(func() (*config.Config, error) { return c, nil })
		if (err == nil) != ok {
			t.Fatalf("reload expected success=%v, got %v", ok, err)
		}
	}
	checkOpen := func(want string) {
		t.Helper()
		fds, err := os.ReadDir("/proc/self/fd")
		if err != nil {
			t.Fatal(err)
		}
		var actual []string
		for _, fd := range fds {
			target, _ := os.Readlink("/proc/self/fd/" + fd.Name())
			if strings.HasPrefix(target, dir+"/") {
				actual = append(actual, target)
			}
		}
		if strings.Join(actual, ",") != want {
			t.Fatalf("open log files: %v, want %q", actual, want)
		}
	}
	checkContent := func(path string, markers ...string) {
		t.Helper()
		data, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		for _, m := range markers {
			if bytes.Count(data, []byte(m)) != 1 {
				t.Fatalf("%s missing or repeated %q", path, m)
			}
		}
	}
	reload(makeConfig(original), true)
	root := logger.Default()
	named := registry.LoggerRegistry().Get("named").WithFields(map[string]any{"service": "kept"})
	sink := registry.RecorderRegistry().Get("sink")
	for i := 0; i < 5; i++ {
		root.Info("before")
		named.Info("named")
		if err := sink.Record(context.Background(), []byte("record")); err != nil {
			t.Fatal(err)
		}
		reload(makeConfig(original), true)
		checkOpen(original)
	}
	// A late registration error must retire only the candidate files.
	bad := makeConfig(next)
	bad.Log.Rotation = nil
	bad.Loggers[0].Log.Rotation = nil
	bad.Recorders[0].File.Rotation = nil
	bad.Authers = []*config.AutherConfig{{Name: "duplicate"}, {Name: "duplicate"}}
	reload(bad, false)
	reload(makeConfig(dir), false)
	broken := filepath.Join(dir, "orphan.log")
	if err := os.Symlink(filepath.Join(dir, "missing", "target.log"), broken); err != nil {
		t.Fatal(err)
	}
	reload(makeConfig(broken), false)
	if config.Global().Log.Output != original {
		t.Fatal("failed reload published to config")
	}
	root.Info("original-after-error")
	registry.LoggerRegistry().Get("named").Warn("named-after-error")
	if err := sink.Record(context.Background(), []byte("record-after-error")); err != nil {
		t.Fatal(err)
	}
	checkOpen(original)
	checkContent(original, "original-after-error", "named-after-error", "record-after-error")

	changed := makeConfig(next)
	changed.Loggers[0].Log.Level = "debug"
	reload(changed, true)
	root.Info("moved-root")
	named.Debug("moved-child")
	if err := sink.Record(context.Background(), []byte("moved-sink")); err != nil {
		t.Fatal(err)
	}
	checkContent(next, "moved-root", "moved-child", "service=kept", "moved-sink")
	checkOpen(next)
	reload(&config.Config{Log: changed.Log}, true)
	named.Warn("removed-name")
	root.Warn("sole-owner")
	checkOpen(next)
	checkContent(next, "sole-owner")
	reload(&config.Config{Log: &config.LogConfig{Output: "none"}}, true)
	root.Warn("disabled-root")
	checkOpen("")
	b, err := os.ReadFile(next)
	if err != nil || bytes.Contains(b, []byte("removed-name")) || bytes.Contains(b, []byte("disabled-root")) {
		t.Fatal("retired logger wrote after shutdown", err)
	}
	// External rotation may replace a file while its configuration stays the same.
	for _, pol := range []*config.LogRotationConfig{nil, {MaxSize: 1, MaxBackups: 2}} {
		c := &config.Config{Log: &config.LogConfig{Output: original, Rotation: pol}}
		reload(c, true)
		logger.Default().Info("prior-inode")
		if err := os.Remove(original); err != nil {
			t.Fatal(err)
		}
		reload(c, true)
		logger.Default().Info("fresh-inode")
		checkOpen(original)
		checkContent(original, "fresh-inode")
		reload(&config.Config{}, true)
		checkOpen("")
	}
}

func TestLogFileAliases(t *testing.T) {
	dir := t.TempDir()
	alias := filepath.Join(dir, "alias")
	if err := os.Symlink(dir, alias); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(dir, "future")
	if err := os.Symlink("current.log", link); err != nil {
		t.Fatal(err)
	}
	for _, pair := range [][2]string{
		{filepath.Join(alias, "subdir", "current.log"), filepath.Join(dir, "subdir", "current.log")},
		{link, filepath.Join(dir, "current.log")},
	} {
		cfg := &config.Config{
			Log:       &config.LogConfig{Output: pair[0], Rotation: &config.LogRotationConfig{MaxBackups: 2}},
			Recorders: []*config.RecorderConfig{{Name: "audit", File: &config.FileRecorder{Path: pair[1]}}},
		}
		if err := parsing.ValidateLogFiles(cfg); err == nil {
			t.Fatal("missed inconsistent policy on alias", pair)
		}
		if _, err := os.Stat(pair[1]); !os.IsNotExist(err) {
			t.Fatal("validation created a file", err)
		}
		cfg.Recorders[0].File.Rotation = cfg.Log.Rotation
		if err := parsing.ValidateLogFiles(cfg); err != nil {
			t.Fatal(err)
		}
	}
}
