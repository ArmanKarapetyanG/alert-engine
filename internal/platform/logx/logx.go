// Package logx is a thin structured-logging layer over zap.
package logx

import (
	"errors"
	"fmt"
	"syscall"

	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
)

const (
	formatJSON    = "json"
	formatConsole = "console"
)

// Field aliases zap's field so call sites depend on this package only.
type Field = zap.Field

//nolint:gochecknoglobals // Constructors re-exported from zap.
var (
	String     = zap.String
	Strings    = zap.Strings
	Int        = zap.Int
	Int64      = zap.Int64
	Uint64     = zap.Uint64
	Float64    = zap.Float64
	Bool       = zap.Bool
	Duration   = zap.Duration
	ByteString = zap.ByteString
	Any        = zap.Any
	Error      = zap.Error
)

// Logger writes structured records. The zero value is not usable; call New or Noop.
type Logger struct {
	zap *zap.Logger
}

// New builds a logger; format is "json", the default, or "console", and level is a zap level name.
func New(format, level string) (*Logger, error) {
	minLevel, err := zapcore.ParseLevel(level)
	if err != nil {
		return nil, fmt.Errorf("parse log level: %w", err)
	}
	cfg, err := baseConfig(format)
	if err != nil {
		return nil, err
	}
	cfg.Level = zap.NewAtomicLevelAt(minLevel)
	// Without sampling no record is dropped, however often it repeats.
	cfg.Sampling = nil
	cfg.EncoderConfig.TimeKey = "time"
	cfg.EncoderConfig.EncodeTime = zapcore.RFC3339NanoTimeEncoder
	built, err := cfg.Build(zap.AddCallerSkip(1))
	if err != nil {
		return nil, err
	}

	return &Logger{zap: built}, nil
}

func baseConfig(format string) (zap.Config, error) {
	switch format {
	case "", formatJSON:
		return zap.NewProductionConfig(), nil
	case formatConsole:
		return zap.NewDevelopmentConfig(), nil
	default:
		return zap.Config{}, fmt.Errorf("unsupported log format %q", format)
	}
}

// Noop returns a logger that discards everything.
func Noop() *Logger {
	return &Logger{zap: zap.NewNop()}
}

// Named returns a child logger with a dotted name segment.
func (l *Logger) Named(name string) *Logger {
	return &Logger{zap: l.zap.Named(name)}
}

// Level reports the minimum enabled level.
func (l *Logger) Level() zapcore.Level {
	return l.zap.Level()
}

// Debug writes a record at the debug level.
func (l *Logger) Debug(msg string, fields ...Field) { l.zap.Debug(msg, fields...) }

// Info writes a record at the info level.
func (l *Logger) Info(msg string, fields ...Field) { l.zap.Info(msg, fields...) }

// Warn writes a record at the warn level.
func (l *Logger) Warn(msg string, fields ...Field) { l.zap.Warn(msg, fields...) }

// Error writes a record at the error level.
func (l *Logger) Error(msg string, fields ...Field) { l.zap.Error(msg, fields...) }

// Log writes at a level chosen at run time.
func (l *Logger) Log(level zapcore.Level, msg string, fields ...Field) {
	l.zap.Log(level, msg, fields...)
}

// Close flushes buffered records. Terminals and pipes reject fsync; that is not a failure.
func (l *Logger) Close() error {
	err := l.zap.Sync()
	if errors.Is(err, syscall.EINVAL) || errors.Is(err, syscall.ENOTTY) || errors.Is(err, syscall.EBADF) {
		return nil
	}

	return err
}
