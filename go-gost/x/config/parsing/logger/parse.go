package logger

import (
	"io"
	"os"

	"github.com/go-gost/core/logger"
	"github.com/go-gost/x/config"
	"github.com/go-gost/x/config/parsing"
	xlogger "github.com/go-gost/x/logger"
	"github.com/go-gost/x/registry"
)

func ParseLogger(cfg *config.LoggerConfig) logger.Logger {
	if cfg == nil || cfg.Log == nil {
		return nil
	}
	log, _, err := parse(cfg, parsing.OpenLogFile)
	if err != nil && logger.Default() != nil {
		logger.Default().Warn(err)
	}
	return log.Logger()
}

// Prepare returns the output and its separately owned file handle. Only the
// configuration loader releases that handle, never the loggers derived from it.
func Prepare(cfg *config.LoggerConfig) (*xlogger.Output, io.Closer, error) {
	return parse(cfg, parsing.AcquireLogFile)
}

func parse(cfg *config.LoggerConfig, open func(string, *config.LogRotationConfig) (io.WriteCloser, error)) (*xlogger.Output, io.Closer, error) {
	opts := []xlogger.Option{
		xlogger.NameOption(cfg.Name),
		xlogger.FormatOption(logger.LogFormat(cfg.Log.Format)),
		xlogger.LevelOption(logger.LogLevel(cfg.Log.Level)),
	}

	var out io.Writer = os.Stderr
	var file io.WriteCloser
	var err error
	switch cfg.Log.Output {
	case "none", "null":
		return new(xlogger.Output), nil, nil
	case "stdout":
		out = os.Stdout
	case "stderr", "":
		out = os.Stderr
	default:
		file, err = open(cfg.Log.Output, cfg.Log.Rotation)
		if err == nil {
			out = file
		}
	}
	opts = append(opts, xlogger.OutputOption(out))

	return xlogger.NewOutput(opts...), file, err
}

func List(name string, names ...string) []logger.Logger {
	var loggers []logger.Logger
	if adm := registry.LoggerRegistry().Get(name); adm != nil {
		loggers = append(loggers, adm)
	}
	for _, s := range names {
		if lg := registry.LoggerRegistry().Get(s); lg != nil {
			loggers = append(loggers, lg)
		}
	}

	return loggers
}
