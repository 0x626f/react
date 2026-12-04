package rmq

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/0x626f/gioc"
	"github.com/0x626f/gota/workers"
	"github.com/0x626f/react"
	"github.com/0x626f/react/application"
	"github.com/rabbitmq/amqp091-go"
)

// ServiceToken resolves the *Service; nil without a ModuleConfig.
const ServiceToken = react.RmqServiceToken

var ServiceInjections = application.InjectFromBase(
	ModuleConfigToken,
)

type Service struct {
	application.BaseConfigurableService[*ModuleConfig]

	connection             IConnection
	connectionInterruption chan Error
	reconnectRequests      chan struct{}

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
	// confirms are the idle channels of PublishConfirmed.
	confirms confirmPool
	// dial opens a connection; tests replace it.
	dial func(context.Context, *ModuleConfig) (IConnection, error)
	// open opens a channel without waiting for readiness; tests replace it.
	open func() (IChannel, error)
}

// NewService builds the RabbitMQ service from ServiceInjections, connects it
// and applies the declared topology. It returns nil without a ModuleConfig, and
// fails on an invalid configuration, a failed connection or a failed topology.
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
	// The service outlives the application context: at a signal that context
	// ends before any shutdown hook runs, and consumers still drain, settle and
	// publish during the pre-shutdown hooks. The service's own shutdown hook
	// ends it.
	applicationCtx := service.Ctx
	service.application = applicationCtx
	service.Ctx, service.Stop = context.WithCancel(context.WithoutCancel(applicationCtx))
	service.endWithApplication(applicationCtx)
	service.reconnectRequests = make(chan struct{}, 1)

	if err = service.connect(); err != nil {
		service.Stop()
		service.Logger.Error("RabbitMQ connection failed: %s", err)
		return nil, err
	}

	if err = service.reapplyTopology(service.Ctx); err != nil {
		service.Stop()
		_ = service.closeConnection()
		service.Logger.Error("RabbitMQ topology failed: %s", err)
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

// shutdown ends the service and closes its connection.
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

func (service *Service) connect() (err error) {
	dial := service.dial
	if dial == nil {
		dial = func(ctx context.Context, config *ModuleConfig) (IConnection, error) { return Dial(ctx, config) }
	}
	connection, err := dial(service.Ctx, service.Config)
	if err != nil {
		return err
	}

	service.setConnection(connection)

	return nil
}

// setConnection makes connection current and closes the one it replaces. A
// reconnect can follow a client-side error on a connection that is still
// open; left open, it would keep its channels and their consumers.
func (service *Service) setConnection(connection IConnection) {
	interruption := make(chan Error)
	connection.NotifyClose(interruption)

	service.mu.Lock()
	previous := service.connection
	service.connection = connection
	service.connectionInterruption = interruption
	if service.ready == nil {
		service.ready = make(chan struct{})
	}
	service.mu.Unlock()
	// The previous interruption is no longer current, so this close does
	// not request another reconnect.
	if previous != nil && previous != connection && !previous.IsClosed() {
		_ = previous.Close()
	}

	workers.NewWorkerOnEvent(service.Ctx, func(Error) error {
		if service.isCurrentInterruption(interruption) {
			service.requestReconnect()
		}
		return nil
	}, interruption).
		OnFinish(func() {
			if service.isCurrentInterruption(interruption) {
				service.requestReconnect()
			}
		}).
		Run()
}

func (service *Service) isCurrentInterruption(interruption <-chan Error) bool {
	service.mu.RLock()
	defer service.mu.RUnlock()
	return service.connectionInterruption == interruption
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

func (service *Service) reconnect() {
	select {
	case <-service.Ctx.Done():
		return
	default:
	}

	for {
		attempt := 0
		err := workers.DoWithDelays(service.Ctx, func(time.Duration) error {
			service.Logger.Info("Retrying to connect #%d", attempt)
			attempt++

			if err := service.connect(); err != nil {
				return err
			}
			// The registry is restored before publishing is ready again.
			if err := service.reapplyTopology(service.Ctx); err != nil {
				service.Logger.Error("RabbitMQ topology reapplication failed: %s", err)
				_ = service.closeConnection()
				return err
			}

			service.markReady()
			return nil
		}, retryDelays(service.Config.RetryCount, service.Config.RetryDelay.Value())...)

		if err == nil {
			return
		}

		select {
		case <-service.Ctx.Done():
			return
		default:
		}

		if service.Config.RetryCount > 0 {
			service.Logger.Error("RabbitMQ reconnection failed after %d attempts: %s", service.Config.RetryCount, err)
		}
		workers.Sleep(service.Ctx, service.Config.RetryDelay.Value())
	}
}

func retryDelays(count int, delay time.Duration) []time.Duration {
	if count <= 0 {
		return nil
	}

	delays := make([]time.Duration, count)
	for i := range delays {
		delays[i] = delay
	}
	return delays
}

func (service *Service) Channel() (channel IChannel, err error) {
	return service.ChannelContext(service.Ctx)
}

// ChannelContext opens a channel after waiting for connection readiness while
// honoring the caller's deadline. Long-running infrastructure adapters should
// prefer it to Channel so an individual operation cannot wait for reconnect
// beyond its own context.
func (service *Service) ChannelContext(ctx context.Context) (channel IChannel, err error) {
	if ctx == nil {
		return nil, fmt.Errorf("rabbit channel context is required")
	}
	if err = service.WaitReadyContext(ctx); err != nil {
		return nil, err
	}
	if err = ctx.Err(); err != nil {
		return nil, err
	}

	channel, err = service.openRaw()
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
	channel, err := service.ChannelContext(ctx)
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

func (service *Service) WaitReady() error {
	return service.WaitReadyContext(service.Ctx)
}

// WaitReadyContext waits for a usable connection until the caller or the RMQ
// service is cancelled, or the application context ends while the connection
// is still down. A ready connection is returned at once, also at shutdown.
func (service *Service) WaitReadyContext(ctx context.Context) error {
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
	connection := service.connection
	service.mu.Unlock()
	if connection != nil && connection.IsClosed() {
		service.requestReconnect()
	}
}

func (service *Service) closeConnection() error {
	service.mu.RLock()
	connection := service.connection
	service.mu.RUnlock()

	if connection == nil {
		return nil
	}

	return connection.Close()
}

func (service *Service) CreateQueues(queues ...*Queue) (result []*Queue, err error) {
	if len(queues) == 0 {
		return
	}

	for _, queue := range queues {
		var channel IChannel

		if channel, err = service.Channel(); err != nil {
			return
		}

		if _, err = channel.QueueDeclare(
			queue.Name,
			queue.Durable,
			queue.AutoDelete,
			queue.Exclusive,
			queue.NoWait,
			queue.Args,
		); err != nil {
			_ = channel.Close()
			return
		}
		_ = channel.Close()

		if len(queue.Bindings) > 0 {
			for _, binding := range queue.Bindings {
				if err = service.CreateExchange(binding.Exchange); err != nil {
					return
				}

				if err = service.CreateBinding(queue, binding); err != nil {
					return
				}
			}
		}

		result = append(result, queue)

		if _, err = service.CreateQueues(queue.derived...); err != nil {
			return
		}
	}

	return
}

func (service *Service) CreateExchange(exchange *Exchange) (err error) {
	var channel IChannel
	if channel, err = service.Channel(); err != nil {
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

func (service *Service) CreateBinding(queue *Queue, binding *Binding) (err error) {
	var channel IChannel
	if channel, err = service.Channel(); err != nil {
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
