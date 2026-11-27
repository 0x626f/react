package runtime

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"sync"
	"time"

	"github.com/0x626f/gioc"
	"github.com/0x626f/react"
)

// ServicesToken resolves the application's Services: every service the
// domain's modules register while they are constructed.
var ServicesToken = gioc.NewToken("RuntimeServices")

var servicesInjections = gioc.Inject(react.ApplicationContextToken, ConfigurationServiceToken, SettingsServiceToken)

// newServices builds the application's services and has them follow the
// managed settings.
func newServices(options Options, values gioc.Injections) (*Services, error) {
	gioc.Require(values, servicesInjections...)
	services := NewServices(gioc.MustResolve[context.Context](react.ApplicationContextToken, values), options.Name)
	if options.ErrorCodes != nil {
		services.UseErrorCodes(options.ErrorCodes)
	}
	return services, services.Follow(gioc.MustResolve[*RuntimeConfigurationService](ConfigurationServiceToken, values), gioc.MustResolve[*SettingsService](SettingsServiceToken, values))
}

// Service is one managed part of the domain whose configuration is a C.
// Start prepares and launches it from the current settings; the context
// passed to Start only bounds the preparation. Stop ends what Start launched
// and returns once its accepted work has drained. A service may be started
// again after it stopped. Update(config) is Stop, then writing config, then
// Start: a running service drains, takes config and starts again under it; a
// stopped service is left stopped. A service whose configuration comes from
// the managed settings reads them again at its next Start, so the settings
// stay the authority; Update never saves them.
type Service[C any] interface {
	Start(context.Context) error
	Stop(context.Context) error
	Update(config *C) error
}

// member is one registered service: its value, for Lookup, and its lifecycle.
type member struct {
	value any
	start func(context.Context) error
	stop  func(context.Context) error
}

// Observer follows the services: Started after they start, with or without an
// update; Halted after management stops them.
type Observer interface {
	Started(context.Context)
	Halted(context.Context)
}

// failureStop bounds the stop of failed services: nothing waits for that
// stop, so a service that cannot drain must not hold the application.
const failureStop = 30 * time.Second

// Services is the ordered lifecycle of the domain: its services start in
// registration order and stop in reverse order, so a service registered after
// its dependencies (as construction order guarantees) starts after them and
// stops before them. Management starts and stops them; a settings update
// stops them, saves the settings and starts them again. A service whose work
// fails fails them all until they start again.
type Services struct {
	base      context.Context
	mu        sync.Mutex
	members   []member
	started   int
	running   bool
	run       context.Context
	cancel    context.CancelFunc
	runs      uint64
	state     State
	failure   string
	phase     string
	observers []Observer
	status    sync.Mutex
	view      Status
	name      string
	codes     func(error) string
}

// FailureCode is the ErrorCode of a failure when no error codes are set.
const FailureCode = "failed"

// NewServices builds the domain's services; ctx is the application's
// lifetime, under which Go and Every run their work. Status reports them
// under name.
func NewServices(ctx context.Context, name string) *Services {
	services := &Services{base: ctx, state: Stopped, phase: "idle", name: name}
	services.publishLocked()
	return services
}

// UseErrorCodes sets how a failure becomes the ErrorCode of the status, for
// example a public error code; call it while the application is constructed.
// Without it every failure is FailureCode.
func (services *Services) UseErrorCodes(codes func(error) string) {
	services.mu.Lock()
	defer services.mu.Unlock()
	services.codes = codes
}

func (services *Services) code(err error) string {
	if services.codes == nil {
		return FailureCode
	}
	return services.codes(err)
}

// Add registers a service with services. Services are registered while the
// application is constructed; a service added while they run is refused.
// Add is a function, not a method, because the service's configuration type
// is its own.
func Add[C any](services *Services, service Service[C]) error {
	return services.add(member{value: service, start: service.Start, stop: service.Stop})
}

func (services *Services) add(registered member) error {
	services.mu.Lock()
	defer services.mu.Unlock()
	if services.running {
		return ErrState
	}
	services.members = append(services.members, registered)
	return nil
}

// Go registers work that runs from Start until Stop. Work that returns an
// error while the services run fails them.
func (services *Services) Go(run func(context.Context) error) error {
	work := &worker{services: services, run: run}
	return services.add(member{value: work, start: work.Start, stop: work.Stop})
}

// Every registers work that runs once at Start and then at every interval
// until Stop. Its failures are its own to report; they never fail the services.
func (services *Services) Every(interval time.Duration, run func(context.Context)) error {
	return services.Go(func(ctx context.Context) error {
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			run(ctx)
			select {
			case <-ctx.Done():
				return nil
			case <-ticker.C:
			}
		}
	})
}

// OnStart registers preparation that runs when the services start, in
// registration order with the other services; its failure fails the start.
func (services *Services) OnStart(start func(context.Context) error) error {
	return services.Hook(start, nil)
}

// Hook registers start and stop as one service; either may be nil.
func (services *Services) Hook(start, stop func(context.Context) error) error {
	registered := &hook{start: start, stop: stop}
	return services.add(member{value: registered, start: registered.Start, stop: registered.Stop})
}

// Observe adds an observer; call it while the application is constructed.
func (services *Services) Observe(observer Observer) {
	services.mu.Lock()
	defer services.mu.Unlock()
	services.observers = append(services.observers, observer)
}

// Start starts every service in registration order. A failure stops the
// services already started, in reverse order, and fails them.
func (services *Services) Start(ctx context.Context) error {
	services.mu.Lock()
	defer services.mu.Unlock()
	return services.startLocked(ctx)
}

// Stop stops the services in reverse registration order; management halts the
// domain, so the resources its services hold are released.
func (services *Services) Stop(ctx context.Context) error {
	services.mu.Lock()
	defer services.mu.Unlock()
	err := services.stopLocked(ctx)
	if err == nil {
		services.state, services.failure = Stopped, ""
		for _, observer := range services.observers {
			observer.Halted(ctx)
		}
	}
	services.publishLocked()
	return err
}

func (services *Services) startLocked(ctx context.Context) error {
	if services.running {
		return nil
	}
	services.phase = "starting"
	services.running = true
	services.runs++
	services.run, services.cancel = context.WithCancel(services.base)
	for services.started < len(services.members) {
		if err := services.members[services.started].start(ctx); err != nil {
			err = errors.Join(err, services.stopLocked(ctx))
			services.state, services.failure, services.phase = Failed, services.code(err), "idle"
			services.publishLocked()
			return err
		}
		services.started++
	}
	services.state, services.failure, services.phase = Running, "", "idle"
	for _, observer := range services.observers {
		observer.Started(ctx)
	}
	services.publishLocked()
	return nil
}

func (services *Services) stopLocked(ctx context.Context) error {
	if !services.running {
		return nil
	}
	services.phase = "draining"
	services.publishLocked()
	services.cancel()
	var failures []error
	for services.started > 0 {
		services.started--
		failures = append(failures, services.members[services.started].stop(ctx))
	}
	services.running, services.phase = false, "idle"
	return errors.Join(failures...)
}

// fail ends the run that failed with err: its services stop and the domain is
// failed until it starts again.
func (services *Services) fail(run uint64, err error) {
	go func() {
		services.mu.Lock()
		defer services.mu.Unlock()
		if services.runs != run || !services.running {
			return
		}
		ctx, cancel := context.WithTimeout(context.Background(), failureStop)
		defer cancel()
		_ = services.stopLocked(ctx)
		services.state, services.failure = Failed, services.code(err)
		services.publishLocked()
	}()
}

// Status reports the services without waiting behind a start, stop or update.
func (services *Services) Status() Status {
	services.status.Lock()
	defer services.status.Unlock()
	return services.view
}

// Running reports whether the services run.
func (services *Services) Running() bool { return services.Status().State == Running }

func (services *Services) publishLocked() {
	services.status.Lock()
	services.view = Status{Service: services.name, State: services.state, Phase: services.phase, ErrorCode: services.failure}
	services.status.Unlock()
}

// Follow registers the services with the managed configuration, after the
// settings: an update that changes the settings they select stops them,
// saves the settings and starts them again if they were running or failed.
func (services *Services) Follow(config *RuntimeConfigurationService, settings *SettingsService) error {
	return config.Register(ManagedSettingsToken, &follower{services: services, settings: settings})
}

// Lookup returns the first registered service of type T.
func Lookup[T any](services *Services) (T, bool) {
	var zero T
	if services == nil {
		return zero, false
	}
	services.mu.Lock()
	registered := slices.Clone(services.members)
	services.mu.Unlock()
	for _, service := range registered {
		if value, ok := service.value.(T); ok {
			return value, true
		}
	}
	return zero, false
}

// follower is the services' place in the managed configuration's update order.
type follower struct {
	services *Services
	settings *SettingsService
	resume   bool
}

var _ DynamicService = (*follower)(nil)
var _ Selector = (*follower)(nil)

func (follower *follower) Select(document json.RawMessage) (json.RawMessage, error) {
	return follower.settings.Select(document)
}

func (follower *follower) Stop(ctx context.Context) error {
	services := follower.services
	services.mu.Lock()
	defer services.mu.Unlock()
	follower.resume = services.running || services.state == Failed
	err := services.stopLocked(ctx)
	if err != nil {
		services.state, services.failure = Failed, services.code(err)
	}
	services.publishLocked()
	return err
}

// UpdateConfig has nothing to apply: the settings are current once saved, and
// every service reads them when it starts.
func (follower *follower) UpdateConfig(context.Context, json.RawMessage) error { return nil }

func (follower *follower) Start(ctx context.Context) error {
	if !follower.resume {
		return nil
	}
	return follower.services.Start(ctx)
}

// worker runs one function of Go under its own child of the run context.
type worker struct {
	services *Services
	run      func(context.Context) error
	cancel   context.CancelFunc
	done     chan struct{}
}

func (worker *worker) Start(context.Context) error {
	services := worker.services
	ctx, cancel := context.WithCancel(services.run)
	run := services.runs
	worker.cancel, worker.done = cancel, make(chan struct{})
	go func() {
		defer close(worker.done)
		if err := worker.run(ctx); err != nil && ctx.Err() == nil {
			services.fail(run, err)
		}
	}()
	return nil
}

func (worker *worker) Stop(ctx context.Context) error {
	if worker.cancel == nil {
		return nil
	}
	worker.cancel()
	select {
	case <-worker.done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

type hook struct{ start, stop func(context.Context) error }

func (hook *hook) Start(ctx context.Context) error {
	if hook.start == nil {
		return nil
	}
	return hook.start(ctx)
}

func (hook *hook) Stop(ctx context.Context) error {
	if hook.stop == nil {
		return nil
	}
	return hook.stop(ctx)
}
