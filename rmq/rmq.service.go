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

	mu    sync.RWMutex
	ready chan struct{}
}

func NewRmqService(injections gioc.Injections) (service *Service, err error) {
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
	service.Ctx, service.Stop = context.WithCancel(service.Ctx)
	service.reconnectRequests = make(chan struct{}, 1)

	if err = service.connect(); err != nil {
		service.Stop()
		service.Logger.Error("RabbitMQ connection failed: %s", err)
		return nil, err
	}

	workers.NewWorkerOnSignal(service.Ctx, func() error {
		service.reconnect()
		return nil
	}, service.reconnectRequests).Run()

	service.Lifecycle.AddHook(func() {
		service.Stop()
		if err := service.closeConnection(); err != nil && !errors.Is(err, amqp091.ErrClosed) {
			service.Logger.Error("RabbitMQ connection close failed: %s", err)
		}
	})

	return
}

func (service *Service) connect() (err error) {
	connection, err := Dial(service.Ctx, service.Config)
	if err != nil {
		return err
	}

	service.setConnection(connection)

	return nil
}

func (service *Service) setConnection(connection IConnection) {
	interruption := make(chan Error)
	connection.NotifyClose(interruption)

	service.mu.Lock()
	service.connection = connection
	service.connectionInterruption = interruption
	if service.ready == nil {
		service.ready = make(chan struct{})
	}
	service.mu.Unlock()

	service.markReady()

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

	service.mu.RLock()
	connection := service.connection
	service.mu.RUnlock()

	if connection == nil || connection.IsClosed() {
		service.requestReconnect()
		return nil, fmt.Errorf("rabbit connection is not ready")
	}

	return connection.Channel()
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

// WaitReadyContext waits for a usable connection until either the caller or
// the RMQ service lifecycle is cancelled.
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

	select {
	case <-ready:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-serviceCtx.Done():
		return serviceCtx.Err()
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

func (service *Service) markReady() {
	service.mu.Lock()
	defer service.mu.Unlock()
	select {
	case <-service.ready:
	default:
		close(service.ready)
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
