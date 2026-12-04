package rmq

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"github.com/rabbitmq/amqp091-go"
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
// it, ErrPublication when the publication has no Routing, and ErrBlocked,
// without sending, while a resource alarm blocks publishing. A timeout or a
// lost connection after the send leaves acceptance uncertain, so the caller
// treats the error as retryable.
//
// The publication goes on an idle confirm-mode channel of the service's
// publisher connection, or on a new one; each channel carries one
// publication at a time, so a returned message is never attributed to
// another publication. Concurrent calls use separate channels, up to
// ModuleConfig.MaxConfirmChannels; beyond it a call waits within ctx for a
// channel to come free.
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
	if err := service.checkBlocked(); err != nil {
		return err
	}
	channel, err := service.confirms.take(ctx, service)
	if err != nil {
		return err
	}
	err = channel.publish(ctx, exchange, publication)
	service.confirms.give(channel, err, service.config().idleConfirmChannels())
	return err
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

// confirmPool keeps the confirm-mode channels of one service: it counts the
// open ones, idle or busy, and keeps the idle ones for reuse. A channel of a
// lost connection is closed, and dropped when it is next taken.
type confirmPool struct {
	mu   sync.Mutex
	idle []*confirmed
	// open counts the channels taken or idle, and those being opened.
	open int
	// freed closes when a channel goes idle or is closed; nil until a caller
	// waits.
	freed chan struct{}
}

// take returns an idle open channel, or opens one on the publisher
// connection within ctx. When the service's MaxConfirmChannels are open and
// none is idle, it waits within ctx for one to be given back.
func (pool *confirmPool) take(ctx context.Context, service *Service) (*confirmed, error) {
	limit := service.config().maxConfirmChannels()
	for {
		pool.mu.Lock()
		for len(pool.idle) > 0 {
			last := pool.idle[len(pool.idle)-1]
			pool.idle = pool.idle[:len(pool.idle)-1]
			if !last.channel.IsClosed() {
				pool.mu.Unlock()
				return last, nil
			}
			pool.open--
		}
		if pool.open < limit {
			pool.open++
			pool.mu.Unlock()
			channel, err := pool.openConfirmed(ctx, service)
			if err != nil {
				pool.release()
			}
			return channel, err
		}
		if pool.freed == nil {
			pool.freed = make(chan struct{})
		}
		freed := pool.freed
		pool.mu.Unlock()
		select {
		case <-freed:
		case <-ctx.Done():
			return nil, fmt.Errorf("rmq: wait for one of %d confirm channels: %w", limit, ctx.Err())
		case <-service.done():
			return nil, fmt.Errorf("rmq: wait for a confirm channel: %w", service.Ctx.Err())
		}
	}
}

// openConfirmed opens a channel on the publisher connection within ctx and
// puts it in confirm mode.
func (pool *confirmPool) openConfirmed(ctx context.Context, service *Service) (*confirmed, error) {
	opened, err := service.channel(ctx, service.openPublisher)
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

// release forgets one open channel and wakes the waiting callers.
func (pool *confirmPool) release() {
	pool.mu.Lock()
	defer pool.mu.Unlock()
	pool.open--
	pool.wakeLocked()
}

// wakeLocked wakes the callers waiting for a channel; pool.mu is held.
func (pool *confirmPool) wakeLocked() {
	if pool.freed != nil {
		close(pool.freed)
		pool.freed = nil
	}
}

// give keeps channel for the next publication when the outcome err leaves
// no confirmation or return pending on it and fewer than limit channels are
// idle, and otherwise closes it.
func (pool *confirmPool) give(channel *confirmed, err error, limit int) {
	settled := err == nil || errors.Is(err, ErrUnroutable) || errors.Is(err, ErrNacked)
	pool.mu.Lock()
	if settled && len(pool.idle) < limit && !channel.channel.IsClosed() {
		pool.idle = append(pool.idle, channel)
		pool.wakeLocked()
		pool.mu.Unlock()
		return
	}
	pool.mu.Unlock()
	_ = channel.channel.Close()
	pool.release()
}
