package inbox

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/0x626f/author"
	"github.com/0x626f/gioc"
	"github.com/0x626f/react"
	"github.com/0x626f/react/application/config"
	"github.com/0x626f/react/application/runtime"
	"github.com/0x626f/react/internal/nilvalue"
)

// Service makes a consumer's handling of a message happen at most once
// per (Owner, MessageId). It is a runtime.IDynamicService: the
// ConfigurationService starts, stops and updates it. Accept works in every
// status and reads one snapshot of the current config per call.
type Service[Tx any] struct {
	store  IStore[Tx]
	logger react.ILogger
	appCtx context.Context
	config atomic.Pointer[Config]

	// mu serializes Start and Stop and guards run and draining.
	mu  sync.Mutex
	run *inboxRun
	// draining is a stopped run whose Stop returned at its context before the
	// purge loop ended: Start and Stop wait for it first.
	draining *inboxRun
}

var _ runtime.IDynamicService = (*Service[struct{}])(nil)

// inboxRun is one Start..Stop of the service: its purge loop.
type inboxRun struct {
	stop context.CancelFunc
	loop sync.WaitGroup
}

// newInboxService resolves and validates the ports, registers the service
// with the runtime and starts it. A failed start is logged: the key stays
// Failed and management repairs it.
func newInboxService[Tx any](values gioc.Injections) (*Service[Tx], error) {
	values.Require(ServiceInjections...)
	store, err := gioc.Resolve[IStore[Tx]](StoreToken, values)
	if err != nil || nilvalue.Is(store) {
		return nil, fmt.Errorf("%w: no IStore under %s", ErrInvalid, StoreToken)
	}
	initial, err := gioc.Resolve[*Config](ConfigToken, values)
	if err != nil || initial == nil {
		return nil, fmt.Errorf("%w: no *Config under %s", ErrInvalid, ConfigToken)
	}
	if err = initial.Validate(); err != nil {
		return nil, fmt.Errorf("inbox: initial config: %w", err)
	}
	services, err := gioc.Resolve[*runtime.ConfigurationService](runtime.ConfigurationServiceToken, values)
	if err != nil || services == nil {
		return nil, fmt.Errorf("%w: no runtime service under %s", ErrInvalid, runtime.ConfigurationServiceToken)
	}
	logger, err := gioc.Resolve[react.ILogger](react.LoggerToken, values)
	if err != nil || nilvalue.Is(logger) {
		return nil, fmt.Errorf("%w: no logger under %s", ErrInvalid, react.LoggerToken)
	}
	service := &Service[Tx]{
		store:  store,
		logger: logger,
		appCtx: gioc.MustResolve[context.Context](react.ApplicationContextToken, values),
	}
	snapshot := *initial
	service.config.Store(&snapshot)
	if err = services.Register(ServiceToken, service, &snapshot); err != nil {
		return nil, fmt.Errorf("inbox: register service: %w", err)
	}
	if err = services.Start(ServiceToken, service.appCtx); err != nil {
		service.logError("inbox did not start: %s", err)
	}
	return service, nil
}

// scoped returns a single-use logger that carries the component field, or the
// plain logger when it cannot bind fields.
func (service *Service[Tx]) scoped() react.ILogger {
	if bound, ok := service.logger.(author.IAttributeLogger); ok {
		if scoped, ok := bound.With("component", "inbox").(react.ILogger); ok {
			return scoped
		}
	}
	return service.logger
}

func (service *Service[Tx]) logError(message string, args ...any) {
	service.scoped().Error(message, args...)
}

// Accept applies a message at most once: it checks the receipt, then calls the
// store, which records the receipt and runs apply in one unit of work. A
// committed receipt returns Duplicate with Existing and does not call apply.
// It fails with ErrInvalid when Owner is empty, when MessageId is not a valid
// outbox.MessageId (see MessageId.Validate), when apply is nil, or when ProducedAt is unset while Window is greater than zero, and with
// ErrExpired for a message older than the purge watermark plus Margin. It
// works in every status.
func (service *Service[Tx]) Accept(ctx context.Context, receipt Receipt, apply func(context.Context, Tx) error) (Acceptance, error) {
	settings := service.config.Load()
	switch {
	case receipt.Owner == "":
		return Acceptance{}, fmt.Errorf("%w: the receipt has no owner", ErrInvalid)
	case apply == nil:
		return Acceptance{}, fmt.Errorf("%w: apply is required", ErrInvalid)
	case settings.Window > 0 && receipt.ProducedAt.IsZero():
		return Acceptance{}, fmt.Errorf("%w: ProducedAt is required while the window is set", ErrInvalid)
	}
	if err := receipt.MessageId.Validate(); err != nil {
		return Acceptance{}, fmt.Errorf("%w: %w", ErrInvalid, err)
	}
	return service.store.Accept(ctx, receipt, settings.Margin.Value(), apply)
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
		return false, errors.New("inbox: update while running")
	}
	snapshot := *updated
	service.config.Store(&snapshot)
	return true, nil
}

// Start runs the purge loop when Window is greater than zero. The loop runs on
// a context the service owns, not on the application's: ctx bounds the call
// only. Starting a running service does nothing. When an earlier Stop returned
// at its context, Start first waits for that run's purge loop, so two purge
// loops never overlap; it returns the context's error if ctx ends first.
func (service *Service[Tx]) Start(ctx context.Context) error {
	service.mu.Lock()
	defer service.mu.Unlock()
	if service.run != nil {
		return nil
	}
	if err := service.awaitDraining(ctx); err != nil {
		return fmt.Errorf("inbox: the previous purge loop is still running: %w", err)
	}
	settings := *service.config.Load()
	loopCtx, stop := context.WithCancel(context.WithoutCancel(service.appCtx))
	run := &inboxRun{stop: stop}
	if settings.Window > 0 {
		run.loop.Go(func() { service.purgeLoop(loopCtx, settings) })
	}
	service.run = run
	return nil
}

// Stop ends the purge loop and waits for it, bounded by ctx. When ctx ends
// first it returns its error and keeps the run as draining: a later Stop waits
// for it again and a later Start waits for it to end. Stopping a service that
// never started does nothing.
func (service *Service[Tx]) Stop(ctx context.Context) error {
	service.mu.Lock()
	defer service.mu.Unlock()
	run := service.run
	if run == nil {
		return service.awaitDraining(ctx)
	}
	service.run = nil
	run.stop()
	service.draining = run
	return service.awaitDraining(ctx)
}

// awaitDraining waits, bounded by ctx, for the purge loop of the run an
// earlier Stop left draining, and forgets the run once the loop ended. The
// caller holds mu.
func (service *Service[Tx]) awaitDraining(ctx context.Context) error {
	run := service.draining
	if run == nil {
		return nil
	}
	done := make(chan struct{})
	go func() {
		run.loop.Wait()
		close(done)
	}()
	select {
	case <-done:
		service.draining = nil
		return nil
	case <-ctx.Done():
		return context.Cause(ctx)
	}
}

// purgeLoop deletes receipts older than Window. A full batch continues at
// once; a partial batch or an error waits PurgeInterval.
func (service *Service[Tx]) purgeLoop(ctx context.Context, settings Config) {
	for ctx.Err() == nil {
		purged, err := service.store.Purge(ctx, settings.Window.Value(), settings.PurgeBatch)
		switch {
		case err != nil && ctx.Err() == nil:
			service.logError("purge failed: %s", err)
		case err == nil && purged >= settings.PurgeBatch:
			continue
		}
		timer := time.NewTimer(settings.PurgeInterval.Value())
		select {
		case <-timer.C:
		case <-ctx.Done():
		}
		timer.Stop()
	}
}
