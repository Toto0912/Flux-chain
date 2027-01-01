package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/go-gost/core/logger"
	"github.com/go-gost/x/config"
	"github.com/go-gost/x/config/loader"
	"github.com/go-gost/x/config/parsing/parser"
	xlogger "github.com/go-gost/x/logger"
)

// Run in a fresh process because the loader publishes global registries and
// the parser keeps the last configuration file across calls.
func TestTemporaryLogLevel(t *testing.T) {
	if os.Getenv("FC_LOG_LEVEL_CHILD") == "" {
		cmd := exec.Command(os.Args[0], "-test.run=^TestTemporaryLogLevel$")
		cmd.Dir = t.TempDir()
		cmd.Env = append(os.Environ(), "FC_LOG_LEVEL_CHILD=1", "GOST_LOGGER_LEVEL=debug")
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("%v: %s", err, out)
		}
		return
	}
	logger.SetDefault(xlogger.NewLogger())
	path := filepath.Join(t.TempDir(), "logfile.log")
	configPath := filepath.Join(t.TempDir(), "gost.json")
	for _, output := range []string{path, "none", "null", ""} {
		var original *config.LogConfig
		if output != "" {
			original = &config.LogConfig{Output: output, Level: "warn", Format: "text", Rotation: &config.LogRotationConfig{MaxSize: 1, MaxBackups: 2}}
		}
		// With API specified the parser reads the inline JSON only.
		raw, err := json.Marshal(config.Config{Log: original, API: &config.APIConfig{Addr: "127.0.0.1:0"}})
		if err != nil {
			t.Fatal(err)
		}
		parser.Init(parser.Args{CfgFile: string(raw)})
		if _, _, err := loader.Reload(parser.Parse); err != nil {
			t.Fatal(err)
		}
		want := logger.DebugLevel
		if output == "none" || output == "null" {
			want = ""
		}
		if got := logger.Default().GetLevel(); got != want {
			t.Fatalf("output=%q level=%q want %q", output, got, want)
		}
		logger.Default().Debug("runtime-message")
		if err := config.Save(configPath, "json"); err != nil {
			t.Fatal(err)
		}
		saved, err := os.ReadFile(configPath)
		var disk config.Config
		if err != nil || json.Unmarshal(saved, &disk) != nil || !reflect.DeepEqual(disk.Log, original) {
			t.Fatalf("temporary override persisted: %v %s", err, saved)
		}
	}
	got, err := os.ReadFile(path)
	if err != nil || bytes.Count(got, []byte("runtime-message")) != 1 || !bytes.Contains(got, []byte("level=debug")) {
		t.Fatalf("original file output: %v %s", err, got)
	}
	for _, tc := range []struct {
		args parser.Args
		want logger.LogLevel
	}{
		{parser.Args{Debug: true}, logger.DebugLevel},
		{parser.Args{Trace: true, Debug: true}, logger.TraceLevel},
	} {
		t.Setenv("GOST_LOGGER_LEVEL", "error")
		tc.args.CfgFile = `{"api":{"addr":"127.0.0.1:0"},"log":{"level":"warn"}}`
		parser.Init(tc.args)
		if _, _, err := loader.Reload(parser.Parse); err != nil {
			t.Fatal(err)
		}
		if logger.Default().GetLevel() != tc.want || config.Global().Log.Level != "warn" {
			t.Fatal("CLI level precedence or persistence changed")
		}
	}
}

func TestServiceErrorExit(t *testing.T) {
	if output := os.Getenv("FC_LOG_EXIT_MODE"); output != "" {
		logger.SetDefault(xlogger.NewLogger())
		if err := loader.Load(&config.Config{Log: &config.LogConfig{Output: output}}); err != nil {
			t.Fatal(err)
		}
		exitOnServiceError(nil)
		exitOnServiceError(errors.New("seal-failed"))
		return
	}
	for _, output := range []string{"stderr", "none", "null"} {
		cmd := exec.Command(os.Args[0], "-test.run=^TestServiceErrorExit$")
		cmd.Dir = t.TempDir()
		cmd.Env = append(os.Environ(), "FC_LOG_EXIT_MODE="+output)
		out, err := cmd.CombinedOutput()
		want := 0
		if output == "stderr" {
			want = 1
		}
		if exit, ok := err.(*exec.ExitError); !ok || exit.ExitCode() != 1 || bytes.Count(out, []byte("seal-failed")) != want {
			t.Fatalf("output=%s: %v %s", output, err, out)
		}
	}
}
