// Package observability provides the application logger (LoggerModule) and
// Service, which writes JSON records that carry the telemetry values of their
// context (trace and span IDs, correlation and request IDs).
package observability

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"sync"
	"time"

	"github.com/0x626f/author"
	"github.com/0x626f/gioc"
	"github.com/0x626f/react"
)

var (
	// ErrNoLogger reports a Service whose logger was never set.
	ErrNoLogger = errors.New("observability: logger is not set")
	// ErrLoggerSet rejects setting the logger of a Service a second time.
	ErrLoggerSet = errors.New("observability: logger is already set")
)

// Service writes JSON records through the logger it is given once. Every
// record holds its message and the telemetry values of its context. Through
// an *author.Logger it is author's JSON record (with its level and
// timestamp); through another react.ILogger the JSON is the message.
type Service struct {
	mu     sync.RWMutex
	logger react.ILogger
}

// ServiceInjections are the dependencies of a Service: none. Its logger is
// set by its consumer (BaseService sets the service's own logger).
var ServiceInjections = gioc.Inject()

// NewService builds a Service without a logger.
func NewService(injections gioc.Injections) (*Service, error) {
	gioc.Require(injections, ServiceInjections...)
	return &Service{}, nil
}

// SetLogger sets the logger the service writes through. It can be set once:
// a second call is ErrLoggerSet, a nil logger ErrNoLogger.
func (service *Service) SetLogger(logger react.ILogger) error {
	if service == nil || logger == nil {
		return ErrNoLogger
	}
	service.mu.Lock()
	defer service.mu.Unlock()
	if service.logger != nil {
		return ErrLoggerSet
	}
	service.logger = logger
	return nil
}

func (service *Service) current() (react.ILogger, error) {
	if service == nil {
		return nil, ErrNoLogger
	}
	service.mu.RLock()
	logger := service.logger
	service.mu.RUnlock()
	if logger == nil {
		return nil, ErrNoLogger
	}
	return logger, nil
}

type level int

const (
	levelLog level = iota
	levelTrace
	levelDebug
	levelInfo
	levelWarning
	levelError
	levelFatal
	levelPanic
)

func (service *Service) write(ctx context.Context, at level, msg string, args []any) error {
	logger, err := service.current()
	if err != nil {
		return err
	}
	if native, ok := logger.(*author.Logger); ok {
		record := native.JSON()
		for _, key := range ContextKeys {
			if value := Value(ctx, key); value != "" {
				record.String(string(key), value)
			}
		}
		emit(record, at, msg, args)
		return nil
	}
	body := map[string]string{"message": msg}
	if len(args) > 0 {
		body["message"] = fmt.Sprintf(msg, args...)
	}
	for name, value := range Fields(ctx) {
		body[name] = value
	}
	encoded, err := json.Marshal(body)
	if err != nil {
		return err
	}
	emit(logger, at, "%s", []any{string(encoded)})
	return nil
}

func emit(logger react.ILogger, at level, msg string, args []any) {
	switch at {
	case levelTrace:
		logger.Trace(msg, args...)
	case levelDebug:
		logger.Debug(msg, args...)
	case levelInfo:
		logger.Info(msg, args...)
	case levelWarning:
		logger.Warning(msg, args...)
	case levelError:
		logger.Error(msg, args...)
	case levelFatal:
		logger.Fatal(msg, args...)
	case levelPanic:
		logger.Panic(msg, args...)
	default:
		logger.Log(msg, args...)
	}
}

// Log writes a record at the logger's unconditional level.
func (service *Service) Log(ctx context.Context, msg string, args ...any) error {
	return service.write(ctx, levelLog, msg, args)
}

// Trace writes a trace record.
func (service *Service) Trace(ctx context.Context, msg string, args ...any) error {
	return service.write(ctx, levelTrace, msg, args)
}

// Debug writes a debug record.
func (service *Service) Debug(ctx context.Context, msg string, args ...any) error {
	return service.write(ctx, levelDebug, msg, args)
}

// Info writes an info record.
func (service *Service) Info(ctx context.Context, msg string, args ...any) error {
	return service.write(ctx, levelInfo, msg, args)
}

// Warning writes a warning record.
func (service *Service) Warning(ctx context.Context, msg string, args ...any) error {
	return service.write(ctx, levelWarning, msg, args)
}

// Error writes an error record.
func (service *Service) Error(ctx context.Context, msg string, args ...any) error {
	return service.write(ctx, levelError, msg, args)
}

// Fatal writes a fatal record; the logger then ends the process, as its
// Fatal does.
func (service *Service) Fatal(ctx context.Context, msg string, args ...any) error {
	return service.write(ctx, levelFatal, msg, args)
}

// Panic writes a panic record; the logger then panics, as its Panic does.
func (service *Service) Panic(ctx context.Context, msg string, args ...any) error {
	return service.write(ctx, levelPanic, msg, args)
}

// Millis formats a duration as milliseconds with three decimals.
func Millis(duration time.Duration) string {
	return strconv.FormatFloat(float64(duration.Microseconds())/1000, 'f', 3, 64)
}
