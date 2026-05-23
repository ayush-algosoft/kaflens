// Package obs holds cross-service observability glue: structured logging,
// Prometheus metrics, and the /healthz + /readyz HTTP endpoints.
package obs

import (
	"fmt"

	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
)

// NewLogger returns a configured zap logger. JSON output by default — friendly
// to log aggregators — and a console encoder when LOG_JSON=false for local dev.
func NewLogger(level string, jsonOut bool, service string) (*zap.Logger, error) {
	lvl := zap.InfoLevel
	if err := lvl.UnmarshalText([]byte(level)); err != nil {
		return nil, fmt.Errorf("invalid log level %q: %w", level, err)
	}

	encCfg := zap.NewProductionEncoderConfig()
	encCfg.TimeKey = "ts"
	encCfg.MessageKey = "msg"
	encCfg.LevelKey = "level"
	encCfg.EncodeTime = zapcore.ISO8601TimeEncoder
	encCfg.EncodeLevel = zapcore.LowercaseLevelEncoder

	var enc zapcore.Encoder
	if jsonOut {
		enc = zapcore.NewJSONEncoder(encCfg)
	} else {
		enc = zapcore.NewConsoleEncoder(encCfg)
	}

	core := zapcore.NewCore(enc, zapcore.AddSync(zapStdout{}), lvl)
	return zap.New(core, zap.AddCaller(), zap.Fields(zap.String("service", service))), nil
}

// zapStdout exists only so we can pass an io.Writer-compatible sync target
// without pulling in zap's bundled file-rotation code.
type zapStdout struct{}

func (zapStdout) Write(p []byte) (int, error) { return stdoutWrite(p) }
