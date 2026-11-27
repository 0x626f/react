// Package observability provides the application logger and structured,
// identity-tagged log records. Module provides the logger (LoggerModule) and,
// for every consumer, a Service whose records carry the application's name
// and instance ID.
package observability

import (
	"errors"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/0x626f/author"
)

// Identity names the application a Service logs for.
type Identity struct {
	Name string
	// ID is the instance ID; nil when not configured.
	ID *string
}

// ErrorFields adds the fields that describe err to record, for example a
// public error code and a redacted trace. DefaultErrorFields adds the error
// text under "error".
type ErrorFields func(record *author.JsonLogRecord, err error) *author.JsonLogRecord

// DefaultErrorFields adds err's text under "error".
func DefaultErrorFields(record *author.JsonLogRecord, err error) *author.JsonLogRecord {
	return record.String("error", err.Error())
}

// Service carries the application identity and an instance-local logger.
// Changing its logger never changes another consumer's instance.
type Service struct {
	identity Identity
	base     *author.Logger
	errors   ErrorFields
	logger   atomic.Pointer[author.Logger]
}

// New builds a service for identity over logger. errorFields may be nil for
// DefaultErrorFields.
func New(identity Identity, logger *author.Logger, errorFields ErrorFields) (*Service, error) {
	if identity.Name == "" || logger == nil {
		return nil, errors.New("observability: application name and logger are required")
	}
	if errorFields == nil {
		errorFields = DefaultErrorFields
	}
	service := &Service{identity: identity, base: logger, errors: errorFields}
	service.logger.Store(logger)
	return service, nil
}

// UseLogger overrides only this service instance. Nil restores its
// application logger.
func (service *Service) UseLogger(logger *author.Logger) {
	if logger == nil {
		logger = service.base
	}
	service.logger.Store(logger)
}

// Logger is the instance's logger.
func (service *Service) Logger() *author.Logger {
	if service == nil {
		return nil
	}
	return service.logger.Load()
}

// Identity is the application the service logs for.
func (service *Service) Identity() Identity {
	if service == nil {
		return Identity{}
	}
	return service.identity
}

// Level is the logger's level; INFO without a logger.
func (service *Service) Level() author.LogLevel {
	if logger := service.Logger(); logger != nil {
		return logger.Level
	}
	return author.INFO
}

// Tracing reports whether debug records are written.
func (service *Service) Tracing() bool { return service.Level() >= author.DEBUG }

// Info starts a record with component, event, service and, when configured,
// applicationId.
func (service *Service) Info(component, event string) *author.JsonLogRecord {
	logger := service.Logger()
	if logger == nil {
		return nil
	}
	record := logger.JSON().String("component", component).String("event", event).String("service", service.identity.Name)
	if service.identity.ID != nil {
		record.String("applicationId", *service.identity.ID)
	}
	return record
}

// Debug is Info while tracing, and nil otherwise, so a debug record costs
// nothing when it is not written.
func (service *Service) Debug(component, event string) *author.JsonLogRecord {
	if !service.Tracing() {
		return nil
	}
	return service.Info(component, event)
}

// TraceError adds err's fields to record; a nil record or err is returned as
// it is.
func (service *Service) TraceError(record *author.JsonLogRecord, err error) *author.JsonLogRecord {
	if record == nil || err == nil {
		return record
	}
	return service.errors(record, err)
}

// Fork is a copy of the service with the same identity and current logger.
func (service *Service) Fork() *Service {
	if service == nil {
		return nil
	}
	copied := &Service{identity: service.identity, base: service.base, errors: service.errors}
	copied.logger.Store(service.Logger())
	return copied
}

// Millis formats a duration as milliseconds with three decimals.
func Millis(duration time.Duration) string {
	return strconv.FormatFloat(float64(duration.Microseconds())/1000, 'f', 3, 64)
}
