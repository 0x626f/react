package rmq

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/0x626f/gioc"
	"github.com/0x626f/gota/workers"
	"github.com/0x626f/react"
	"github.com/0x626f/react/application"
	"github.com/rabbitmq/amqp091-go"
)

// ServiceToken resolves the *Service; nil without a ModuleConfig.
const ServiceToken = react.RmqServiceToken

// ServiceInjections are the tokens NewService resolves. The application name
// names the connections when ModuleConfig.ConnectionName is empty.
var ServiceInjections = application.InjectFromBase(
	ModuleConfigToken,
	react.ApplicationNameToken,
)

// reconnectLogInterval is how many failed connection attempts pass between
// two warnings, after the warning about the first one.
const reconnectLogInterval = 10

// Connection roles, the suffixes of the connection names.
const (
	consumerRole  = "consumer"
	publisherRole = "publisher"
)

type Service struct {
	application.BaseConfigurableService[*ModuleConfig]

	// connection carries the topology and the subscriptions; publisher
	// carries the confirm channels of PublishConfirmed. A resource alarm
	// blocks a connection that publishes, so consumers on the other one
	// still acknowledge. Both recover together, as one pair.
	connection IConnection
	publisher  IConnection
	// generation counts the connection pairs: an interruption or a block of
	// an older pair is ignored. Guarded by mu.
	generation        uint64
	reconnectRequests chan struct{}
	// blocked is the reason the broker blocks the publisher connection for,
	// nil while it publishes freely.
	blocked atomic.Pointer[string]

	// ready is closed while a connection is open and the topology registry is
	// reapplied on it.
	mu    sync.RWMutex
	ready chan struct{}

	// declareMu serializes Declare and the reapplication of the registry. It is
	// held across broker calls so a declaration and a reapplication never
	// interleave on one connection.
	declareMu  sync.Mutex
	registryMu sync.RWMutex
	registry   map[string]snapshot
	// unapplied are the owners the broker rejected at the last reapplication,
	// true for a connection-level rejection; guarded by registryMu.
	unapplied map[string]bool
	// rejections are the last reported rejection of each unapplied owner, so
	// a repeated one is not reported again; guarded by registryMu.
	rejections map[string]string
	statuses   endpointRegistry
	// application is the application context: once it ends, waiting for a
	// broker that is down stops, so shutdown does not hang on it.
	application context.Context
	// confirms are the confirm-mode channels of PublishConfirmed.
	confirms confirmPool
	// name is the base of the connection names.
	name string
	// restored is when the last reconnection succeeded and restoredAttempt
	// the attempt that succeeded; only the reconnect worker uses them.
	restored        time.Time
	restoredAttempt int
	// dial opens a connection named name; tests replace it.
	dial func(ctx context.Context, config *ModuleConfig, name string) (IConnection, error)
	// open opens a channel without waiting for readiness; tests replace it.
	open func() (IChannel, error)
}

// NewService builds the RabbitMQ service from ServiceInjections and connects
// it: one connection for the topology and consumers, one for publishing. It
// retries an unreachable broker with the connection backoff for up to
// ModuleConfig.StartupTimeout. It returns nil without a ModuleConfig, and
// fails on an invalid configuration, rejected credentials or a broker still
// unreachable at the startup timeout.
func NewService(injections gioc.Injections) (service *Service, err error) {
	injections.Require(ServiceInjections...)

	service = &Service{}

	service.Bootstrap(ServiceToken, ModuleConfigToken, injections)
	if service.Config == nil {
		service.Stop()
		return nil, nil
	}
	if err = service.Config.Validate(); err != nil {
		service.Stop()
		service.Logger.Error("RabbitMQ configuration rejected: %s", err)
		return nil, err
	}
	applicationName, _ := gioc.Resolve[string](react.ApplicationNameToken, injections)
	service.name = cmp.Or(service.Config.ConnectionName, applicationName)
	// The service outlives the application context: at a signal that context
	// ends before any shutdown hook runs, and consumers still drain, settle and
	// publish during the pre-shutdown hooks. The service's own shutdown hook
	// ends it.
	applicationCtx := service.Ctx
	service.application = applicationCtx
	service.Ctx, service.Stop = context.WithCancel(context.WithoutCancel(applicationCtx))
	service.endWithApplication(applicationCtx)
	service.reconnectRequests = make(chan struct{}, 1)

	// The startup bound is a child of the service context; the connections
	// it opens outlive it.
	startup, cancel := context.WithTimeout(service.Ctx, service.Config.startupTimeout())
	err = service.establish(startup, 0, true)
	cancel()
	if err != nil {
		service.Stop()
		_ = service.closeConnection()
		service.Logger.Error("RabbitMQ connection failed: %s", err)
		return nil, err
	}
	service.markReady()
	go service.repair()

	workers.NewWorkerOnSignal(service.Ctx, func() error {
		service.reconnect()
		return nil
	}, service.reconnectRequests).Run()

	service.Lifecycle.AddHook(service.shutdown)

	return
}

// shutdown ends the service and closes its connections.
func (service *Service) shutdown() {
	service.Stop()
	if err := service.closeConnection(); err != nil && !errors.Is(err, amqp091.ErrClosed) {
		service.Logger.Error("RabbitMQ connection close failed: %s", err)
	}
}

// endWithApplication shuts the service down with the application context
// when the lifecycle runs no shutdown hooks: nothing else would end it. The
// pre-shutdown drain of the endpoints is a hook too, so it does not run then,
// and in-flight handlers lose their connection with the application context.
func (service *Service) endWithApplication(application context.Context) {
	if hooks, ok := service.Lifecycle.(interface{ ShutdownHooksEnabled() bool }); ok && !hooks.ShutdownHooksEnabled() {
		context.AfterFunc(application, service.shutdown)
	}
}

// config is the service's configuration, the defaults when it has none.
func (service *Service) config() *ModuleConfig {
	if service.Config == nil {
		return &ModuleConfig{}
	}
	return service.Config
}

// connect dials the connection pair within ctx and makes it current.
func (service *Service) connect(ctx context.Context) error {
	open := service.dial
	if open == nil {
		open = func(ctx context.Context, config *ModuleConfig, name string) (IConnection, error) {
			return dial(ctx, config, name)
		}
	}
	consumer, err := open(ctx, service.Config, service.connectionName(consumerRole))
	if err != nil {
		return err
	}
	publisher, err := open(ctx, service.Config, service.connectionName(publisherRole))
	if err != nil {
		_ = consumer.Close()
		return err
	}
	service.setConnections(consumer, publisher)
	return nil
}

// connectionName is the name of the connection of role, or empty when the
// service has no name.
func (service *Service) connectionName(role string) string {
	if service.name == "" {
		return ""
	}
	return service.name + "/" + role
}

// setConnections makes the pair current and closes the one it replaces. A
// reconnect can follow a client-side error on a connection that is still
// open; left open, it would keep its channels and their consumers.
func (service *Service) setConnections(consumer, publisher IConnection) {
	interruptions := []chan Error{make(chan Error), make(chan Error)}
	consumer.NotifyClose(interruptions[0])
	publisher.NotifyClose(interruptions[1])
	blocks := publisher.NotifyBlocked(make(chan amqp091.Blocking, 1))

	service.mu.Lock()
	previous := []IConnection{service.connection, service.publisher}
	service.connection, service.publisher = consumer, publisher
	service.generation++
	generation := service.generation
	if service.ready == nil {
		service.ready = make(chan struct{})
	}
	service.blocked.Store(nil)
	service.mu.Unlock()
	// The previous generation is no longer current, so these closes do not
	// request another reconnect.
	for _, connection := range previous {
		if connection != nil && connection != consumer && connection != publisher && !connection.IsClosed() {
			_ = connection.Close()
		}
	}

	for _, interruption := range interruptions {
		workers.NewWorkerOnEvent(service.Ctx, func(Error) error {
			if service.isCurrent(generation) {
				service.requestReconnect()
			}
			return nil
		}, interruption).
			OnFinish(func() {
				if service.isCurrent(generation) {
					service.requestReconnect()
				}
			}).
			Run()
	}
	go service.watchBlocks(generation, blocks)
}

// watchBlocks records the blocks of the publisher connection of generation,
// until the connection closes the channel or the service ends.
func (service *Service) watchBlocks(generation uint64, blocks <-chan amqp091.Blocking) {
	for {
		var block amqp091.Blocking
		var open bool
		select {
		case block, open = <-blocks:
		case <-service.done():
			return
		}
		if !open {
			return
		}
		service.mu.Lock()
		current := service.generation == generation
		if current {
			if block.Active {
				service.blocked.Store(&block.Reason)
			} else {
				service.blocked.Store(nil)
			}
		}
		service.mu.Unlock()
		switch {
		case !current:
		case block.Active:
			service.logWarning("RabbitMQ blocks publishing: %s", block.Reason)
		default:
			service.logInfo("RabbitMQ unblocked publishing")
		}
	}
}

// checkBlocked fails with ErrBlocked while the broker blocks the publisher
// connection.
func (service *Service) checkBlocked() error {
	if reason := service.blocked.Load(); reason != nil {
		return fmt.Errorf("%w: %s", ErrBlocked, *reason)
	}
	return nil
}

func (service *Service) isCurrent(generation uint64) bool {
	service.mu.RLock()
	defer service.mu.RUnlock()
	return service.generation == generation
}

func (service *Service) requestReconnect() {
	select {
	case <-service.Ctx.Done():
		return
	default:
	}

	if !service.markRestarting() {
		return
	}

	select {
	case service.reconnectRequests <- struct{}{}:
	default:
	}
}

// reconnect restores the connection pair and the registry, retrying with the
// connection backoff until it succeeds or the service ends. A pair lost
// within MaxRetryDelay of its restoration continues the backoff where the
// last reconnection left it, so a broker that drops every new connection is
// not dialled at full speed.
func (service *Service) reconnect() {
	if service.Ctx.Err() != nil {
		return
	}
	first := 0
	if !service.restored.IsZero() && time.Since(service.restored) < service.config().maxRetryDelay() {
		first = service.restoredAttempt + 1
		if !pause(service.Ctx, service.retryWait(first), nil, nil) {
			return
		}
	}
	if service.establish(service.Ctx, first, false) == nil {
		service.markReady()
	}
}

// establish connects and reapplies the registry within ctx, from attempt
// first of the backoff on. It warns about the first failure and then every
// reconnectLogInterval attempts, and reports a restoration that needed
// retries once. At startup it gives up on errors that a retry cannot fix:
// an invalid configuration or rejected credentials.
func (service *Service) establish(ctx context.Context, first int, startup bool) error {
	for attempt := first; ; attempt++ {
		err := service.connect(ctx)
		if err == nil {
			// The registry is restored before publishing is ready again.
			if err = service.reapplyTopology(ctx); err != nil {
				_ = service.retireConnection()
			}
		}
		if err == nil {
			if attempt > first {
				service.logInfo("RabbitMQ connection is restored after %d attempts", attempt-first+1)
			}
			service.restored, service.restoredAttempt = time.Now(), attempt
			return nil
		}
		if startup && permanent(err) {
			return err
		}
		if failed := attempt - first + 1; failed == 1 || failed%reconnectLogInterval == 0 {
			service.logWarning("RabbitMQ connection attempt %d failed; retrying: %s", failed, err)
		}
		if !pause(ctx, service.retryWait(attempt), nil, nil) {
			return fmt.Errorf("rmq: connect: %w", errors.Join(err, context.Cause(ctx)))
		}
	}
}

// permanent reports a connection error that a retry cannot fix.
func permanent(err error) bool {
	return errors.Is(err, ErrConfig) || errors.Is(err, amqp091.ErrCredentials) || errors.Is(err, amqp091.ErrSASL) || errors.Is(err, amqp091.ErrVhost)
}

// retryWait is the wait after the failed connection attempt: RetryDelay
// doubled attempt times, at most MaxRetryDelay, less a random jitter of up to
// half, so that many clients do not reconnect in step.
func (service *Service) retryWait(attempt int) time.Duration {
	step, ceiling := service.Config.retryDelay(), service.config().maxRetryDelay()
	for range min(attempt, 62) {
		if step >= ceiling/2 {
			step = ceiling
			break
		}
		step *= 2
	}
	step = min(step, ceiling)
	return step - rand.N(step/2+1) // #nosec G404 -- reconnect jitter, not a secret.
}

// Channel opens a channel on the consumer connection after waiting for
// connection readiness within ctx, so an operation cannot wait for a
// reconnect beyond its own context. The caller closes it.
func (service *Service) Channel(ctx context.Context) (IChannel, error) {
	return service.channel(ctx, service.openRaw)
}

// channel waits for readiness within ctx and opens a channel with open.
func (service *Service) channel(ctx context.Context, open func() (IChannel, error)) (IChannel, error) {
	if ctx == nil {
		return nil, fmt.Errorf("rabbit channel context is required")
	}
	if err := service.WaitReady(ctx); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	channel, err := open()
	if errors.Is(err, errConnectionLost) {
		service.requestReconnect()
		return nil, fmt.Errorf("rabbit connection is not ready")
	}
	return channel, err
}

var _ react.IHealthChecker = (*Service)(nil)

// Probe reports whether the connection is open within ctx: it waits for a
// reconnect in progress and opens and closes a channel.
func (service *Service) Probe(ctx context.Context) error {
	if service == nil {
		return errors.New("rmq: service is not open")
	}
	channel, err := service.Channel(ctx)
	if err != nil {
		return err
	}
	return channel.Close()
}

func (service *Service) Restarting() bool {
	service.mu.RLock()
	ready := service.ready
	service.mu.RUnlock()

	if ready == nil {
		return false
	}

	select {
	case <-ready:
		return false
	default:
		return true
	}
}

// WaitReady waits for a usable connection until the caller or the RMQ
// service is cancelled, or the application context ends while the connection
// is still down. A ready connection is returned at once, also at shutdown.
func (service *Service) WaitReady(ctx context.Context) error {
	if ctx == nil {
		return fmt.Errorf("rabbit readiness context is required")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	service.mu.RLock()
	ready := service.ready
	serviceCtx := service.Ctx
	service.mu.RUnlock()
	if serviceCtx == nil {
		serviceCtx = context.Background()
	}
	if err := serviceCtx.Err(); err != nil {
		return err
	}

	if ready == nil {
		return fmt.Errorf("rabbit connection is not initialized")
	}

	// A ready connection wins over every ending context: select would pick
	// at random, and a healthy shutdown must keep publishing.
	select {
	case <-ready:
		return nil
	default:
	}
	var shutdown <-chan struct{}
	if service.application != nil {
		shutdown = service.application.Done()
	}
	select {
	case <-ready:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-serviceCtx.Done():
		return serviceCtx.Err()
	case <-shutdown:
		// The service outlives the application context so that consumers
		// can drain, but a connection that is down is not waited for.
		return fmt.Errorf("rabbit connection is not ready at shutdown: %w", service.application.Err())
	}
}

func (service *Service) markRestarting() bool {
	service.mu.Lock()
	defer service.mu.Unlock()

	if service.ready == nil {
		service.ready = make(chan struct{})
		return true
	}

	select {
	case <-service.ready:
	default:
		return false
	}
	service.ready = make(chan struct{})
	return true
}

// markReady opens the gate to callers. The gate stays closed through the
// topology reapplication, so a connection that dropped meanwhile had its
// interruption ignored by requestReconnect; markReady therefore checks the
// connection once the gate is open and requests the reconnect it missed.
func (service *Service) markReady() {
	service.mu.Lock()
	select {
	case <-service.ready:
	default:
		close(service.ready)
	}
	connections := []IConnection{service.connection, service.publisher}
	service.mu.Unlock()
	if slices.ContainsFunc(connections, func(connection IConnection) bool { return connection != nil && connection.IsClosed() }) {
		service.requestReconnect()
	}
}

// retireConnection makes the current pair stale, then closes it. establish
// retires a pair whose topology failed: it dials the next pair itself, so the
// close must not leave a reconnect request that would replace that pair once
// it is ready.
func (service *Service) retireConnection() error {
	service.mu.Lock()
	service.generation++
	service.mu.Unlock()
	return service.closeConnection()
}

// closeConnection closes the current connection pair.
func (service *Service) closeConnection() error {
	service.mu.RLock()
	connections := []IConnection{service.connection, service.publisher}
	service.mu.RUnlock()

	var failures []error
	for _, connection := range connections {
		if connection != nil {
			failures = append(failures, connection.Close())
		}
	}
	return errors.Join(failures...)
}

// CreateQueues declares queues, their bindings and derived queues, each on a
// channel opened within ctx. Prefer an endpoint's Topology, which the
// service reapplies after a reconnect.
func (service *Service) CreateQueues(ctx context.Context, queues ...*Queue) (result []*Queue, err error) {
	for _, queue := range queues {
		var channel IChannel
		if channel, err = service.Channel(ctx); err != nil {
			return
		}
		_, err = channel.QueueDeclare(
			queue.Name,
			queue.Durable,
			queue.AutoDelete,
			queue.Exclusive,
			queue.NoWait,
			queue.Args,
		)
		_ = channel.Close()
		if err != nil {
			return
		}

		for _, binding := range queue.Bindings {
			if err = service.CreateExchange(ctx, binding.Exchange); err != nil {
				return
			}
			if err = service.CreateBinding(ctx, queue, binding); err != nil {
				return
			}
		}

		result = append(result, queue)

		if _, err = service.CreateQueues(ctx, queue.derived...); err != nil {
			return
		}
	}

	return
}

// CreateExchange declares exchange on a channel opened within ctx.
func (service *Service) CreateExchange(ctx context.Context, exchange *Exchange) (err error) {
	var channel IChannel
	if channel, err = service.Channel(ctx); err != nil {
		return
	}
	defer channel.Close()

	err = channel.ExchangeDeclare(
		exchange.Name,
		exchange.Kind,
		exchange.Durable,
		exchange.AutoDelete,
		exchange.Internal,
		exchange.NoWait,
		exchange.Args,
	)
	return
}

// CreateBinding binds queue to binding's exchange on a channel opened within
// ctx.
func (service *Service) CreateBinding(ctx context.Context, queue *Queue, binding *Binding) (err error) {
	var channel IChannel
	if channel, err = service.Channel(ctx); err != nil {
		return
	}
	defer channel.Close()

	err = channel.QueueBind(
		queue.Name,
		binding.Key,
		binding.Exchange.Name,
		binding.NoWait,
		binding.Args,
	)
	return
}

// ResolveService returns the *Service injected as ServiceToken; nil without a
// ModuleConfig. It panics when ServiceToken is not provided.
func ResolveService(injections gioc.Injections) *Service {
	return gioc.MustResolve[*Service](ServiceToken, injections)
}
