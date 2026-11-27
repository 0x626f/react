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

// Config configures the lifecycle (react.RuntimeConfigToken); nil keeps the
// defaults.
type Config struct {
	// ErrorCodes maps a failure to the ErrorCode of the status, for example a
	// public error code. Without it every failure is FailureCode.
	ErrorCodes func(error) string
}

// ServiceInjections are the dependencies of Service: the application's
// lifetime context and name, the managed Settings its components follow, and
// its Config.
var ServiceInjections = gioc.Inject(react.ApplicationContextToken, react.ApplicationNameToken, react.RuntimeSettingsToken, react.RuntimeConfigToken)

// Component is one managed part of the domain whose configuration is a C.
// Start prepares and launches it from the current settings; the context
// passed to Start only bounds the preparation. Stop ends what Start launched
// and returns once its accepted work has drained. A component may be started
// again after it stopped. Update(config) is Stop, then writing config, then
// Start: a running component drains, takes config and starts again under it; a
// stopped component is left stopped. A component whose configuration comes from
// the managed settings reads them again at its next Start, so the settings
// stay the authority; Update never saves them.
type Component[C any] interface {
	Start(context.Context) error
	Stop(context.Context) error
	Update(config *C) error
}

// member is one registered component: its value, for Lookup, and its lifecycle.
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

// Service is the application's lifecycle. It holds the process services that
// Run starts (RegisterProcess, Begin) and the domain's components: they start
// in registration order and stop in reverse order, so a component registered
// after its dependencies (as construction order guarantees) starts after them
// and stops before them. Management starts and stops them; a settings update
// stops them, saves the settings and starts them again. A component whose work
// fails fails them all until they start again.
type Service struct {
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
	processes []ProcessService
	began     bool
}

// FailureCode is the ErrorCode of a failure when no error codes are set.
const FailureCode = "failed"

// NewService builds the application's lifecycle. The application's context
// is the lifetime under which Go and Every run their work; Status reports the
// domain's components under the application's name. The components follow
// the managed settings: an update that changes the part they select stops
// them, saves the settings and starts them again if they were running or
// failed.
func NewService(injections gioc.Injections) (*Service, error) {
	gioc.Require(injections, ServiceInjections...)
	services := &Service{
		base:  gioc.MustResolve[context.Context](react.ApplicationContextToken, injections),
		state: Stopped, phase: "idle",
		name: gioc.MustResolve[string](react.ApplicationNameToken, injections),
	}
	if config, _ := gioc.Resolve[*Config](react.RuntimeConfigToken, injections); config != nil {
		services.codes = config.ErrorCodes
	}
	services.publishLocked()
	settings := gioc.MustResolve[*Settings](react.RuntimeSettingsToken, injections)
	if settings == nil {
		return nil, ErrState
	}
	return services, settings.Register(react.ManagedSettingsToken, &follower{services: services, settings: settings})
}

// RegisterProcess adds a process service; Run starts every registered one.
func (services *Service) RegisterProcess(process ProcessService) error {
	services.mu.Lock()
	defer services.mu.Unlock()
	if process == nil || services.began {
		return ErrStarted
	}
	services.processes = append(services.processes, process)
	return nil
}

// Begin closes process registration and returns the process services to run.
func (services *Service) Begin() []ProcessService {
	services.mu.Lock()
	defer services.mu.Unlock()
	services.began = true
	return append([]ProcessService(nil), services.processes...)
}

func (services *Service) code(err error) string {
	if services.codes == nil {
		return FailureCode
	}
	return services.codes(err)
}

// Add registers a component with service. Components are registered while
// the application is constructed; a component added while they run is
// refused. Add is a function, not a method, because the component's
// configuration type is its own.
func Add[C any](service *Service, component Component[C]) error {
	return service.add(member{value: component, start: component.Start, stop: component.Stop})
}

func (services *Service) add(registered member) error {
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
func (services *Service) Go(run func(context.Context) error) error {
	work := &worker{services: services, run: run}
	return services.add(member{value: work, start: work.Start, stop: work.Stop})
}

// Every registers work that runs once at Start and then at every interval
// until Stop. Its failures are its own to report; they never fail the services.
func (services *Service) Every(interval time.Duration, run func(context.Context)) error {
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
func (services *Service) OnStart(start func(context.Context) error) error {
	return services.Hook(start, nil)
}

// Hook registers start and stop as one service; either may be nil.
func (services *Service) Hook(start, stop func(context.Context) error) error {
	registered := &hook{start: start, stop: stop}
	return services.add(member{value: registered, start: registered.Start, stop: registered.Stop})
}

// Observe adds an observer; call it while the application is constructed.
func (services *Service) Observe(observer Observer) {
	services.mu.Lock()
	defer services.mu.Unlock()
	services.observers = append(services.observers, observer)
}

// Start starts every service in registration order. A failure stops the
// services already started, in reverse order, and fails them.
func (services *Service) Start(ctx context.Context) error {
	services.mu.Lock()
	defer services.mu.Unlock()
	return services.startLocked(ctx)
}

// Stop stops the services in reverse registration order; management halts the
// domain, so the resources its services hold are released.
func (services *Service) Stop(ctx context.Context) error {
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

func (services *Service) startLocked(ctx context.Context) error {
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

func (services *Service) stopLocked(ctx context.Context) error {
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
func (services *Service) fail(run uint64, err error) {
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
func (services *Service) Status() Status {
	services.status.Lock()
	defer services.status.Unlock()
	return services.view
}

// Running reports whether the services run.
func (services *Service) Running() bool { return services.Status().State == Running }

func (services *Service) publishLocked() {
	services.status.Lock()
	services.view = Status{Service: services.name, State: services.state, Phase: services.phase, ErrorCode: services.failure}
	services.status.Unlock()
}

// Lookup returns the first registered component of type T.
func Lookup[T any](services *Service) (T, bool) {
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
	services *Service
	settings *Settings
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
	services *Service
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
