package logger

import (
	"fmt"
	"io"
	"maps"
	"path/filepath"
	"runtime"
	"sync"
	"sync/atomic"

	"github.com/go-gost/core/logger"
	"github.com/sirupsen/logrus"
)

type Options struct {
	Name   string
	Output io.Writer
	Format logger.LogFormat
	Level  logger.LogLevel
}

type Option func(opts *Options)

func NameOption(name string) Option {
	return func(opts *Options) {
		opts.Name = name
	}
}

func OutputOption(out io.Writer) Option {
	return func(opts *Options) {
		opts.Output = out
	}
}

func FormatOption(format logger.LogFormat) Option {
	return func(opts *Options) {
		opts.Format = format
	}
}

func LevelOption(level logger.LogLevel) Option {
	return func(opts *Options) {
		opts.Level = level
	}
}

// Output is shared by a configured logger and all its WithFields children.
// Only the configuration loader owns its destination. A zero Output is silent.
type Output struct {
	mu   sync.RWMutex
	base *logrus.Entry
}

func (o *Output) Logger() logger.Logger { return &logrusLogger{output: o} }

// Replace waits for in-flight writes. The caller can then release the old file.
// next is a freshly prepared output, never modified while publishing it.
func (o *Output) Replace(next *Output) {
	resume := o.HoldReplacement(next)
	resume()
}

// HoldReplacement drains prior writes and blocks new ones until the caller
// has switched all owners of a shared file. A removed name becomes silent.
// Only the serialized configuration loader acquires more than one at a time.
func (o *Output) HoldReplacement(next *Output) func() {
	o.mu.Lock()
	o.base = nil
	if next != nil {
		o.base = next.base
	}
	return o.mu.Unlock
}

type logrusLogger struct {
	output *Output
	fields logrus.Fields
	cached atomic.Pointer[logrus.Entry]
}

func NewLogger(opts ...Option) logger.Logger {
	return NewOutput(opts...).Logger()
}

func NewOutput(opts ...Option) *Output {
	var options Options
	for _, opt := range opts {
		opt(&options)
	}

	log := logrus.New()
	if options.Output != nil {
		log.SetOutput(options.Output)
	}

	switch options.Format {
	case logger.TextFormat:
		log.SetFormatter(&logrus.TextFormatter{
			FullTimestamp: true,
		})
	default:
		log.SetFormatter(&logrus.JSONFormatter{
			DisableHTMLEscape: true,
			// PrettyPrint:       true,
			TimestampFormat: "2006-01-02T15:04:05.000Z07:00",
		})
	}

	switch options.Level {
	case logger.TraceLevel,
		logger.DebugLevel,
		logger.InfoLevel,
		logger.WarnLevel,
		logger.ErrorLevel,
		logger.FatalLevel:
		lvl, _ := logrus.ParseLevel(string(options.Level))
		log.SetLevel(lvl)
	default:
		log.SetLevel(logrus.InfoLevel)
	}

	base := logrus.NewEntry(log)
	if options.Name != "" {
		base = base.WithField("logger", options.Name)
	}
	return &Output{base: base}
}

func (l *logrusLogger) WithFields(fields map[string]any) logger.Logger {
	all := make(logrus.Fields, len(l.fields)+len(fields))
	maps.Copy(all, l.fields)
	maps.Copy(all, fields)
	return &logrusLogger{output: l.output, fields: all}
}

// The caller holds the read lock through the write. Rebuild a derived entry
// only when its destination changes, never on every packet or connection.
func (l *logrusLogger) entry() *logrus.Entry {
	base := l.output.base
	if base == nil || len(l.fields) == 0 {
		return base
	}
	if e := l.cached.Load(); e != nil && e.Logger == base.Logger {
		return e
	}
	e := base.WithFields(l.fields)
	l.cached.Store(e)
	return e
}

// Trace logs a message at level Trace.
func (l *logrusLogger) Trace(args ...any) {
	l.log(logrus.TraceLevel, args...)
}

// Tracef logs a message at level Trace.
func (l *logrusLogger) Tracef(format string, args ...any) {
	l.logf(logrus.TraceLevel, format, args...)
}

// Debug logs a message at level Debug.
func (l *logrusLogger) Debug(args ...any) {
	l.log(logrus.DebugLevel, args...)
}

// Debugf logs a message at level Debug.
func (l *logrusLogger) Debugf(format string, args ...any) {
	l.logf(logrus.DebugLevel, format, args...)
}

// Info logs a message at level Info.
func (l *logrusLogger) Info(args ...any) {
	l.log(logrus.InfoLevel, args...)
}

// Infof logs a message at level Info.
func (l *logrusLogger) Infof(format string, args ...any) {
	l.logf(logrus.InfoLevel, format, args...)
}

// Warn logs a message at level Warn.
func (l *logrusLogger) Warn(args ...any) {
	l.log(logrus.WarnLevel, args...)
}

// Warnf logs a message at level Warn.
func (l *logrusLogger) Warnf(format string, args ...any) {
	l.logf(logrus.WarnLevel, format, args...)
}

// Error logs a message at level Error.
func (l *logrusLogger) Error(args ...any) {
	l.log(logrus.ErrorLevel, args...)
}

// Errorf logs a message at level Error.
func (l *logrusLogger) Errorf(format string, args ...any) {
	l.logf(logrus.ErrorLevel, format, args...)
}

// Fatal logs and exits with status 1 unless logging is disabled.
func (l *logrusLogger) Fatal(args ...any) {
	l.log(logrus.FatalLevel, args...)
}

// Fatalf logs and exits with status 1 unless logging is disabled.
func (l *logrusLogger) Fatalf(format string, args ...any) {
	l.logf(logrus.FatalLevel, format, args...)
}

func (l *logrusLogger) GetLevel() logger.LogLevel {
	l.output.mu.RLock()
	defer l.output.mu.RUnlock()
	if l.output.base == nil {
		return ""
	}
	return logger.LogLevel(l.output.base.Logger.GetLevel().String())
}

func (l *logrusLogger) IsLevelEnabled(level logger.LogLevel) bool {
	l.output.mu.RLock()
	defer l.output.mu.RUnlock()
	if l.output.base == nil {
		return false
	}
	lvl, _ := logrus.ParseLevel(string(level))
	return l.output.base.Logger.IsLevelEnabled(lvl)
}

func (l *logrusLogger) log(level logrus.Level, args ...any) {
	l.output.mu.RLock()
	defer l.output.mu.RUnlock()
	lg := l.entry()
	if lg == nil {
		return
	}
	if lg.Logger.IsLevelEnabled(logrus.DebugLevel) {
		lg = lg.WithField("caller", l.caller(3))
	}
	lg.Log(level, args...)
	if level == logrus.FatalLevel {
		lg.Logger.Exit(1)
	}
}

func (l *logrusLogger) logf(level logrus.Level, format string, args ...any) {
	l.output.mu.RLock()
	defer l.output.mu.RUnlock()
	lg := l.entry()
	if lg == nil {
		return
	}
	if lg.Logger.IsLevelEnabled(logrus.DebugLevel) {
		lg = lg.WithField("caller", l.caller(3))
	}
	lg.Logf(level, format, args...)
	if level == logrus.FatalLevel {
		lg.Logger.Exit(1)
	}
}

func (l *logrusLogger) caller(skip int) string {
	_, file, line, ok := runtime.Caller(skip)
	if !ok {
		file = "<???>"
	} else {
		file = filepath.Join(filepath.Base(filepath.Dir(file)), filepath.Base(file))
	}
	return fmt.Sprintf("%s:%d", file, line)
}
