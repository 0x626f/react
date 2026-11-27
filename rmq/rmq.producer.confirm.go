package rmq

import (
	"context"
	"errors"
	"fmt"

	"github.com/rabbitmq/amqp091-go"
)

var (
	// ErrUnroutable reports a confirmed publication the broker could not route
	// to any queue; it was returned, not delivered.
	ErrUnroutable = errors.New("rmq: publication was not routed to a queue")
	// ErrNacked reports a confirmed publication the broker refused.
	ErrNacked = errors.New("rmq: publication was not confirmed by the broker")
	// ErrConfirmUnsupported reports a channel without publisher confirms.
	ErrConfirmUnsupported = errors.New("rmq: channel does not support publisher confirms")
)

// confirmingChannel is the part of *amqp091.Channel confirmed publishing uses.
type confirmingChannel interface {
	IChannel
	Confirm(noWait bool) error
	NotifyReturn(chan amqp091.Return) chan amqp091.Return
	PublishWithDeferredConfirmWithContext(ctx context.Context, exchange, key string, mandatory, immediate bool, message amqp091.Publishing) (*amqp091.DeferredConfirmation, error)
}

// ProduceConfirmed publishes to the bound exchange and returns once the broker
// confirmed it, within ctx. It always publishes as mandatory: an unroutable
// publication is ErrUnroutable, a refused one ErrNacked. Each call uses its
// own channel, so a slow confirmation never blocks Produce.
func (producer *ProducerService) ProduceConfirmed(ctx context.Context, publication *Publication) error {
	if ctx == nil {
		return fmt.Errorf("rabbit publish context is required")
	}
	if err := producer.ensureExchange(); err != nil {
		return err
	}
	producer.mu.Lock()
	exchange := producer.exchange
	producer.mu.Unlock()
	if exchange == nil {
		return fmt.Errorf("rabbit producer has no bound exchange")
	}
	return PublishConfirmed(ctx, producer.rmq, exchange.Name, publication)
}

// PublishConfirmed publishes to exchange (the default exchange when empty) on
// a channel of its own, as mandatory, and returns once the broker confirmed
// it within ctx: ErrUnroutable when no queue took it, ErrNacked when the
// broker refused it.
func PublishConfirmed(ctx context.Context, service *Service, exchange string, publication *Publication) error {
	if ctx == nil {
		return fmt.Errorf("rabbit publish context is required")
	}
	if service == nil || publication == nil {
		return fmt.Errorf("rabbit service and publication are required")
	}
	opened, err := service.ChannelContext(ctx)
	if err != nil {
		return err
	}
	defer opened.Close()
	return publishConfirmed(ctx, opened, exchange, publication)
}

func publishConfirmed(ctx context.Context, opened IChannel, exchange string, publication *Publication) error {
	channel, ok := opened.(confirmingChannel)
	if !ok {
		return ErrConfirmUnsupported
	}
	if err := channel.Confirm(false); err != nil {
		return err
	}
	returned := channel.NotifyReturn(make(chan amqp091.Return, 1))
	confirmation, err := channel.PublishWithDeferredConfirmWithContext(ctx, exchange, publication.Destination, true, publication.Immediate, publication.Message)
	if err != nil {
		return err
	}
	acked, err := confirmation.WaitContext(ctx)
	if err != nil {
		return err
	}
	// The broker returns an unroutable mandatory publication before it
	// confirms it.
	select {
	case <-returned:
		return ErrUnroutable
	default:
	}
	if !acked {
		return ErrNacked
	}
	return nil
}
