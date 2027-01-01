package logger

import "github.com/go-gost/core/logger"

// The core stores the default logger in an atomic.Value. Keep the same
// concrete type when switching between normal and disabled output.
var nop = new(Output).Logger()

func Nop() logger.Logger {
	return nop
}
