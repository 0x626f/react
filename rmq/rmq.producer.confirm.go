package rmq

import (
	"context"
	"errors"
	"fmt"
	"sync"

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

// PublishConfirmed publishes to exchange (the default exchange when empty) and
// returns once the broker confirmed it within ctx: ErrUnroutable when a
// Mandatory publication reached no queue, ErrNacked when the broker refused
// it, ErrPublication when the publication has no Routing. A timeout or a lost
// connection after the send leaves acceptance uncertain, so the caller treats
// the error as retryable.
//
// The publication goes on an idle confirm-mode channel of the service, or on
// a new one; each channel carries one publication at a time, so a returned
// message is never attributed to another publication. Concurrent calls use
// separate channels and never wait for each other.
func PublishConfirmed(ctx context.Context, service *Service, exchange string, publication *Publication) error {
	if ctx == nil {
		return fmt.Errorf("rabbit publish context is required")
	}
	if service == nil {
		return fmt.Errorf("rabbit service is required")
	}
	if err := publication.validate(); err != nil {
		return err
	}
	if err := service.checkTopology(exchange, publication.Destination); err != nil {
		return err
	}
	channel, err := service.confirms.take(ctx, service)
	if err != nil {
		return err
	}
	err = channel.publish(ctx, exchange, publication)
	service.confirms.give(channel, err, service.idleConfirmChannels())
	return err
}

// idleConfirmChannels is the configured number of idle confirm-mode channels
// to keep.
func (service *Service) idleConfirmChannels() int {
	if service.Config == nil || service.Config.IdleConfirmChannels == 0 {
		return DefaultIdleConfirmChannels
	}
	return service.Config.IdleConfirmChannels
}

// confirmed is a channel in confirm mode with its return listener.
type confirmed struct {
	channel  confirmingChannel
	returned chan amqp091.Return
}

// confirmMode puts opened in confirm mode and listens for returns.
func confirmMode(opened IChannel) (*confirmed, error) {
	channel, ok := opened.(confirmingChannel)
	if !ok {
		return nil, ErrConfirmUnsupported
	}
	if err := channel.Confirm(false); err != nil {
		return nil, err
	}
	return &confirmed{channel: channel, returned: channel.NotifyReturn(make(chan amqp091.Return, 1))}, nil
}

// publish sends publication and waits for its confirmation.
func (channel *confirmed) publish(ctx context.Context, exchange string, publication *Publication) error {
	confirmation, err := channel.channel.PublishWithDeferredConfirmWithContext(ctx, exchange, publication.Destination, publication.Routing == Mandatory, false, publication.Message)
	if err != nil {
		return err
	}
	acked, err := confirmation.WaitContext(ctx)
	if err != nil {
		return err
	}
	if wasReturned(channel.returned) {
		return ErrUnroutable
	}
	if !acked {
		return ErrNacked
	}
	return nil
}

// wasReturned reports whether the broker returned the publication. It does
// so before it confirms an unroutable mandatory publication. A closed channel
// (the connection dropped after the ack) holds no return.
func wasReturned(returned <-chan amqp091.Return) bool {
	select {
	case _, open := <-returned:
		return open
	default:
		return false
	}
}

// confirmPool keeps the idle confirm-mode channels of one service. A channel
// of a lost connection is closed, and dropped when it is next taken.
type confirmPool struct {
	mu   sync.Mutex
	idle []*confirmed
}

// take returns an idle open channel, or opens one within ctx.
func (pool *confirmPool) take(ctx context.Context, service *Service) (*confirmed, error) {
	pool.mu.Lock()
	for len(pool.idle) > 0 {
		last := pool.idle[len(pool.idle)-1]
		pool.idle = pool.idle[:len(pool.idle)-1]
		if !last.channel.IsClosed() {
			pool.mu.Unlock()
			return last, nil
		}
	}
	pool.mu.Unlock()
	opened, err := service.ChannelContext(ctx)
	if err != nil {
		return nil, err
	}
	channel, err := confirmMode(opened)
	if err != nil {
		_ = opened.Close()
		return nil, err
	}
	return channel, nil
}

// give keeps channel for the next publication when the outcome err leaves
// no confirmation or return pending on it and fewer than limit channels are
// idle, and otherwise closes it.
func (pool *confirmPool) give(channel *confirmed, err error, limit int) {
	settled := err == nil || errors.Is(err, ErrUnroutable) || errors.Is(err, ErrNacked)
	pool.mu.Lock()
	if settled && len(pool.idle) < limit && !channel.channel.IsClosed() {
		pool.idle = append(pool.idle, channel)
		pool.mu.Unlock()
		return
	}
	pool.mu.Unlock()
	_ = channel.channel.Close()
}
