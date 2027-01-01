package loader

import (
	"fmt"
	"io"
	"log/slog"
	"maps"
	"reflect"

	"github.com/go-gost/core/logger"
	"github.com/go-gost/core/recorder"
	"github.com/go-gost/x/config"
	"github.com/go-gost/x/config/parsing"
	loggerparser "github.com/go-gost/x/config/parsing/logger"
	"github.com/go-gost/x/config/parsing/parser"
	recorderparser "github.com/go-gost/x/config/parsing/recorder"
	xlogger "github.com/go-gost/x/logger"
	"github.com/go-gost/x/registry"
)

// The loader serializes these transitions with other configuration changes.
// A candidate holds its own references until every registration succeeds.
type outputs struct {
	loggers   map[string]*xlogger.Output // "" is the default
	files     []io.Closer
	recorders map[string]recorder.Recorder
}

func (o *outputs) close() {
	for _, c := range o.files {
		if err := c.Close(); err != nil {
			slog.Warn("关闭 GOST 日志文件失败", "error", err)
		}
	}
	for _, r := range o.recorders {
		if c, ok := r.(io.Closer); ok {
			c.Close()
		}
	}
}

func (o *outputs) prepare(cfg *config.Config, reload bool) error {
	if err := parsing.ValidateLogFiles(cfg); err != nil {
		return err
	}
	o.loggers = make(map[string]*xlogger.Output)
	o.recorders = make(map[string]recorder.Recorder)
	// At initial startup keep the existing stderr/discard fallback. On a
	// reload never displace working outputs with a failed file open.
	check := func(err error) error {
		if err != nil && !reload {
			slog.Warn("GOST 自定义日志或记录文件无法打开", "error", err)
			return nil
		}
		return err
	}
	add := func(c *config.LoggerConfig) error {
		if _, exists := o.loggers[c.Name]; exists {
			return fmt.Errorf("logger %q: %w", c.Name, registry.ErrDup)
		}
		target, file, err := loggerparser.Prepare(c)
		if file != nil {
			o.files = append(o.files, file)
		}
		o.loggers[c.Name] = target
		return check(err)
	}
	if err := add(&config.LoggerConfig{Log: parser.RuntimeLog(cfg.Log)}); err != nil {
		return err
	}
	for _, c := range cfg.Loggers {
		if c == nil || c.Name == "" || c.Log == nil {
			continue
		}
		if err := add(c); err != nil {
			return err
		}
	}
	for _, c := range cfg.Recorders {
		if c == nil || c.Name == "" {
			continue
		}
		if _, exists := o.recorders[c.Name]; exists {
			return fmt.Errorf("recorder %q: %w", c.Name, registry.ErrDup)
		}
		r, err := recorderparser.Prepare(c)
		o.recorders[c.Name] = r
		if err := check(err); err != nil {
			return err
		}
	}
	return nil
}

// New services must capture the same logger bindings as existing users.
// Reuse live bindings while parsing and switch their targets only on success.
func (o *outputs) bind(old *outputs) map[string]*xlogger.Output {
	var bindings map[string]*xlogger.Output
	if old != nil {
		bindings = maps.Clone(old.loggers)
	}
	named := make(map[string]logger.Logger)
	for name, output := range o.loggers {
		if old != nil {
			// A newly named logger may have a different rotation policy for
			// a live file. Do not let listener initialization write to it.
			if bindings[name] == nil {
				bindings[name] = new(xlogger.Output)
			}
			output = bindings[name]
		}
		if name == "" {
			logger.SetDefault(output.Logger())
		} else {
			named[name] = output.Logger()
		}
	}
	registry.SetLoggers(named)
	return bindings
}

func (o *outputs) commit(old *outputs, bindings map[string]*xlogger.Output) {
	// All old owners of a shared file must stop writing before any owner
	// uses a new rotation policy. No new file writes happen during setup.
	for name, live := range bindings {
		next := o.loggers[name]
		resume := live.HoldReplacement(next)
		defer resume()
		if next != nil {
			o.loggers[name] = live
		}
	}
	if old != nil {
		old.close()
	}
	registry.ReplaceRecorders(o.recorders)
	o.recorders = nil // ownership passed to the registry
}

// Compare the entire configuration except destinations already reached via
// stable output handles. Names, service bindings, recorder kinds and all
// routing, authentication and limiter settings must still match.
func onlyOutputChanges(next *config.Config) bool {
	old := config.Global() // private snapshot
	if old == nil || len(old.Loggers) != len(next.Loggers) || len(old.Recorders) != len(next.Recorders) {
		return false
	}
	old.Log = next.Log
	for i, prev := range old.Loggers {
		cur := next.Loggers[i]
		if prev != nil && cur != nil && prev.Log != nil && cur.Log != nil {
			prev.Log = cur.Log
		}
	}
	for i, prev := range old.Recorders {
		cur := next.Recorders[i]
		if prev != nil && cur != nil && prev.Plugin == nil && cur.Plugin == nil &&
			prev.File != nil && cur.File != nil && prev.File.Path != "" && cur.File.Path != "" {
			prev.File = cur.File
		}
	}
	return reflect.DeepEqual(old, next) && !hasExternalInput(reflect.ValueOf(next))
}

// File, Redis and HTTP loaders can refresh authentication, limits and
// routing without changing a single field in the main configuration.
// Check typed inputs even in nested hops, without treating output files,
// HTTP recorders or arbitrary metadata as external configuration.
func hasExternalInput(v reflect.Value) bool {
	switch v.Kind() {
	case reflect.Pointer:
		if v.IsNil() {
			return false
		}
		switch c := v.Interface().(type) {
		case *config.FileLoader, *config.RedisLoader, *config.HTTPLoader:
			return true
		case *config.TLSConfig:
			return c.CertFile != "" || c.KeyFile != "" || c.CAFile != ""
		}
		return hasExternalInput(v.Elem())
	case reflect.Struct:
		for i := 0; i < v.NumField(); i++ {
			if v.Field(i).CanInterface() && hasExternalInput(v.Field(i)) {
				return true
			}
		}
	case reflect.Slice:
		for i := 0; i < v.Len(); i++ {
			if hasExternalInput(v.Index(i)) {
				return true
			}
		}
	}
	return false
}
