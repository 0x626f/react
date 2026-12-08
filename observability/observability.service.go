// Package observability provides the application logger (Register) and
// Service, which writes JSON records (JsonLogRecord) that carry the
// application's identity (name, instance ID, deployment tag) and the telemetry
// values of their context (trace and span IDs, correlation and request IDs).
package observability

import (
	"context"
	"maps"
	"strconv"
	"sync"
	"time"

	"github.com/0x626f/author"
	"github.com/0x626f/gioc"
	"github.com/0x626f/react"
)

// JsonLogRecord is one JSON record of the service's logger.
type JsonLogRecord = *author.JsonLogRecord

const (
	// ServiceField is the record object of the application:
	// {"name": …, "instance": {"id": …}, "tag": …}, where name and instance.id
	// are the OpenTelemetry resource attributes service.name and
	// service.instance.id and tag is the deployment tag.
	ServiceField = "service"
	// AttributesField is the record object of the context's Attributes.
	AttributesField = "attributes"
)

// Service writes JSON records (JsonLogRecord) through the *author.Logger it
// is given once. Every record holds the application's "service" object
// ({"name", "instance": {"id"}, "tag"}, each when set), the telemetry values of
// its context, the "attributes" object (the service's fixed attributes and the
// attributes of its context) and its message, with the logger's level and
// timestamp.
type Service struct {
	name, id, tag string

	mu         sync.RWMutex
	logger     *author.Logger
	attributes Attributes
}

// ServiceInjections are the dependencies of a Service: the application's
// name, instance ID and deployment tag, any of which may be empty or nil. Its
// logger is set by its consumer (BaseService sets the service's own logger).
var ServiceInjections = gioc.Inject(react.ApplicationNameToken, react.ApplicationIdToken, react.ApplicationTagToken)

// NewService builds a Service for the application, without a logger.
func NewService(injections gioc.Injections) (*Service, error) {
	injections.Require(ServiceInjections...)
	service := &Service{}
	service.name, _ = gioc.Resolve[string](react.ApplicationNameToken, injections)
	if id, _ := gioc.Resolve[*string](react.ApplicationIdToken, injections); id != nil {
		service.id = *id
	}
	if tag, _ := gioc.Resolve[*string](react.ApplicationTagToken, injections); tag != nil {
		service.tag = *tag
	}
	return service, nil
}

// SetLogger sets the logger the service writes through. It can be set once:
// a second call is ErrLoggerSet, a nil logger ErrNoLogger and a logger that is
// not an *author.Logger ErrUnsupportedLogger.
func (service *Service) SetLogger(logger react.ILogger) error {
	if service == nil || logger == nil {
		return ErrNoLogger
	}
	native, ok := logger.(*author.Logger)
	if !ok || native == nil {
		return ErrUnsupportedLogger
	}
	service.mu.Lock()
	defer service.mu.Unlock()
	if service.logger != nil {
		return ErrLoggerSet
	}
	service.logger = native
	return nil
}

// WithAttribute sets key to value in the attributes every record of the
// service writes in its "attributes" object, replacing any value set before
// for key, and returns the service for chaining. An attribute of a record's
// context with the same key takes precedence. Records already started keep
// the attributes they were started with.
func (service *Service) WithAttribute(key string, value any) *Service {
	if service == nil {
		return nil
	}
	service.mu.Lock()
	defer service.mu.Unlock()
	// Copy on write: a record being built reads the previous map unlocked.
	attributes := make(Attributes, len(service.attributes)+1)
	maps.Copy(attributes, service.attributes)
	attributes[key] = value
	service.attributes = attributes
	return service
}

// Record starts a JSON record holding the application's "service" object
// (each of its name, instance ID and tag that is set), the telemetry values of
// ctx and the "attributes" object of the service's fixed attributes and those
// of ctx; add fields and write it at a level, for example
// Record(ctx).String("pair", pair).Info(msg).
func (service *Service) Record(ctx context.Context) (JsonLogRecord, error) {
	if service == nil {
		return nil, ErrNoLogger
	}
	service.mu.RLock()
	logger, fixed := service.logger, service.attributes
	service.mu.RUnlock()
	if logger == nil {
		return nil, ErrNoLogger
	}
	record := logger.JSON()
	if service.name != "" || service.id != "" || service.tag != "" {
		record.Object(ServiceField, serviceObject{name: service.name, id: service.id, tag: service.tag})
	}
	for _, key := range ContextKeys {
		if value := Value(ctx, key); value != "" {
			record.String(string(key), value)
		}
	}
	if attributes := mergeAttributes(fixed, ContextAttributes(ctx)); len(attributes) > 0 {
		record.Object(AttributesField, attributes)
	}
	return record, nil
}

// Strict is Record that panics with Record's error instead of returning it,
// for a caller that has set the logger: Strict(ctx).String("pair", pair).Info(msg).
func (service *Service) Strict(ctx context.Context) JsonLogRecord {
	record, err := service.Record(ctx)
	if err != nil {
		panic(err)
	}
	return record
}

// mergeAttributes returns fixed overridden by contextual, without changing
// either.
func mergeAttributes(fixed, contextual Attributes) Attributes {
	if len(fixed) == 0 {
		return contextual
	}
	if len(contextual) == 0 {
		return fixed
	}
	merged := maps.Clone(fixed)
	maps.Copy(merged, contextual)
	return merged
}

// Log writes a record at the logger's unconditional level.
func (service *Service) Log(ctx context.Context, msg string, args ...any) error {
	record, err := service.Record(ctx)
	if err == nil {
		record.Log(msg, args...)
	}
	return err
}

// Trace writes a trace record.
func (service *Service) Trace(ctx context.Context, msg string, args ...any) error {
	record, err := service.Record(ctx)
	if err == nil {
		record.Trace(msg, args...)
	}
	return err
}

// Debug writes a debug record.
func (service *Service) Debug(ctx context.Context, msg string, args ...any) error {
	record, err := service.Record(ctx)
	if err == nil {
		record.Debug(msg, args...)
	}
	return err
}

// Info writes an info record.
func (service *Service) Info(ctx context.Context, msg string, args ...any) error {
	record, err := service.Record(ctx)
	if err == nil {
		record.Info(msg, args...)
	}
	return err
}

// Warning writes a warning record.
func (service *Service) Warning(ctx context.Context, msg string, args ...any) error {
	record, err := service.Record(ctx)
	if err == nil {
		record.Warning(msg, args...)
	}
	return err
}

// Error writes an error record.
func (service *Service) Error(ctx context.Context, msg string, args ...any) error {
	record, err := service.Record(ctx)
	if err == nil {
		record.Error(msg, args...)
	}
	return err
}

// Fatal writes a fatal record; the logger then ends the process, as its
// Fatal does.
func (service *Service) Fatal(ctx context.Context, msg string, args ...any) error {
	record, err := service.Record(ctx)
	if err == nil {
		record.Fatal(msg, args...)
	}
	return err
}

// Panic writes a panic record; the logger then panics, as its Panic does.
func (service *Service) Panic(ctx context.Context, msg string, args ...any) error {
	record, err := service.Record(ctx)
	if err == nil {
		record.Panic(msg, args...)
	}
	return err
}

// Millis formats a duration as milliseconds with three decimals.
func Millis(duration time.Duration) string {
	return strconv.FormatFloat(float64(duration.Microseconds())/1000, 'f', 3, 64)
}
