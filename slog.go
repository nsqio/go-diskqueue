package diskqueue

import (
	"context"
	"fmt"
	"log/slog"
)

// defaultLogFunc looks up slog.Default() on every call so that it follows
// later calls to slog.SetDefault
func defaultLogFunc(lvl LogLevel, f string, args ...interface{}) {
	SlogLogFunc(slog.Default())(lvl, f, args...)
}

// SlogLogFunc adapts a *slog.Logger to an AppLogFunc, for use with New.
// The formatted line is used as the message.
func SlogLogFunc(logger *slog.Logger) AppLogFunc {
	return func(lvl LogLevel, f string, args ...interface{}) {
		var level slog.Level
		switch lvl {
		case DEBUG:
			level = slog.LevelDebug
		case INFO:
			level = slog.LevelInfo
		case WARN:
			level = slog.LevelWarn
		case ERROR:
			level = slog.LevelError
		default:
			// FATAL has no slog equivalent; rank it above LevelError
			level = slog.LevelError + 4
		}

		ctx := context.Background()
		if logger.Enabled(ctx, level) {
			logger.Log(ctx, level, fmt.Sprintf(f, args...))
		}
	}
}
