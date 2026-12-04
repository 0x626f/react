package outbox

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/0x626f/author"
	"github.com/0x626f/gioc"
	"github.com/0x626f/react"
	"github.com/0x626f/react/application"
	"github.com/0x626f/react/application/config"
	"github.com/0x626f/react/application/runtime"
)

// Service appends records inside the consumer's unit of work and
// delivers them through the consumer's sink. It is a runtime.IDynamicService:
// the ConfigurationService starts, stops and updates it, and stops it at
// application shutdown, before the infrastructure it uses closes. Append and Replay
// work in every status; each reads one snapshot of the current config per
// call, so an update never races with them.
type Service[Tx any] struct {
	store  IStore[Tx]
	sink   ISink
	logger react.ILogger
	appCtx context.Context
	config atomic.Pointer[Config]

	// mu serializes Start and Stop and guards run and draining.
	mu  sync.Mutex
	run *outboxRun
	// draining is a stopped run whose Stop returned at its context before the
	// run's loops and deliveries ended: Start and Stop wait for it first.
	draining *outboxRun
}

var _ runtime.IDynamicService = (*Service[struct{}])(nil)

// newOutboxService resolves and validates the ports, registers the service
// with the runtime after the sink's dependency keys and starts it. A failed
// start is logged: the key stays Failed and management repairs it.
func newOutboxService[Tx any](values gioc.Injections) (*Service[Tx], error) {
	values.Require(ServiceInjections...)
	store, err := gioc.Resolve[IStore[Tx]](StoreToken, values)
	if err != nil || react.IsNil(store) {
		return nil, fmt.Errorf("%w: no IStore under %s", ErrInvalid, StoreToken)
	}
	sink, err := gioc.Resolve[ISink](SinkToken, values)
	if err != nil || react.IsNil(sink) {
		return nil, fmt.Errorf("%w: no ISink under %s", ErrInvalid, SinkToken)
	}
	initial, err := gioc.Resolve[*Config](ConfigToken, values)
	if err != nil || initial == nil {
		return nil, fmt.Errorf("%w: no *Config under %s", ErrInvalid, ConfigToken)
	}
	if err = initial.Validate(); err != nil {
		return nil, fmt.Errorf("outbox: initial config: %w", err)
	}
	services, err := gioc.Resolve[*runtime.ConfigurationService](runtime.ConfigurationServiceToken, values)
	if err != nil || services == nil {
		return nil, fmt.Errorf("%w: no runtime service under %s", ErrInvalid, runtime.ConfigurationServiceToken)
	}
	logger, err := gioc.Resolve[react.ILogger](react.LoggerToken, values)
	if err != nil || react.IsNil(logger) {
		return nil, fmt.Errorf("%w: no logger under %s", ErrInvalid, react.LoggerToken)
	}
	service := &Service[Tx]{
		store:  store,
		sink:   sink,
		logger: logger,
		appCtx: application.ResolveContext(values),
	}
	snapshot := *initial
	service.config.Store(&snapshot)
	if err = services.Register(ServiceToken, service, &snapshot, slices.Clone(sink.Dependencies())...); err != nil {
		return nil, fmt.Errorf("outbox: register service: %w", err)
	}
	if err = services.Start(ServiceToken, service.appCtx); err != nil {
		service.logError("outbox did not start: %s", err)
	}
	return service, nil
}

// scoped returns a single-use logger that carries the component field, or the
// plain logger when it cannot bind fields.
func (service *Service[Tx]) scoped() react.ILogger {
	if bound, ok := service.logger.(author.IAttributeLogger); ok {
		if scoped, ok := bound.With("component", "outbox").(react.ILogger); ok {
			return scoped
		}
	}
	return service.logger
}

func (service *Service[Tx]) logWarning(message string, args ...any) {
	service.scoped().Warning(message, args...)
}

func (service *Service[Tx]) logError(message string, args ...any) {
	service.scoped().Error(message, args...)
}

// Append validates the records, rejects the reserved keys a producer must not
// set, writes the digest attribute when Config.Digest is true, and calls
// IStore.Append in tx. It works in every status. The records are not
// changed.
func (service *Service[Tx]) Append(ctx context.Context, tx Tx, records ...NewRecord) ([]AppendResult, error) {
	if len(records) == 0 {
		return []AppendResult{}, nil
	}
	settings := service.config.Load()
	prepared := make([]NewRecord, len(records))
	for index, record := range records {
		if err := record.validate(); err != nil {
			return nil, err
		}
		prepared[index] = record
		if settings.Digest {
			digest, err := Digest(record.Destination, record.Attributes)
			if err != nil {
				return nil, err
			}
			encoded, err := marshalString(digest)
			if err != nil {
				return nil, err
			}
			prepared[index].Attributes = record.Attributes.with(AttributeDigest, encoded)
		}
	}
	results, err := service.store.Append(ctx, tx, prepared...)
	if err != nil {
		return nil, err
	}
	if len(results) != len(prepared) {
		return nil, fmt.Errorf("%w: the store reported %d results for %d records", ErrInvalid, len(results), len(prepared))
	}
	return results, nil
}

// Replay re-sends a settled record deliberately (IStore.Replay). The
// receiver's inbox still deduplicates it while its receipt exists.
func (service *Service[Tx]) Replay(ctx context.Context, messageId MessageId) error {
	if err := messageId.Validate(); err != nil {
		return fmt.Errorf("%w: %w", ErrInvalid, err)
	}
	return service.store.Replay(ctx, messageId)
}

// Update replaces the configuration while the service is stopped. It rejects
// a value that is not a valid *Config, and a running service, and never
// calls the ConfigurationService.
func (service *Service[Tx]) Update(_ context.Context, value config.IConfig) (bool, error) {
	updated, ok := value.(*Config)
	if !ok || updated == nil {
		return false, fmt.Errorf("%w: expected *Config, got %T", ErrInvalid, value)
	}
	if err := updated.Validate(); err != nil {
		return false, err
	}
	service.mu.Lock()
	defer service.mu.Unlock()
	if service.run != nil {
		return false, errors.New("outbox: update while running")
	}
	snapshot := *updated
	service.config.Store(&snapshot)
	return true, nil
}
