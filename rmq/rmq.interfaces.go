package rmq

import (
	"context"

	"github.com/rabbitmq/amqp091-go"
)

type IConnection interface {
	NotifyClose(chan Error) chan Error
	// NotifyBlocked reports when a resource alarm blocks and unblocks the
	// connection's publishing.
	NotifyBlocked(chan amqp091.Blocking) chan amqp091.Blocking
	IsClosed() bool
	Channel() (*amqp091.Channel, error)
	Close() error
}

type IChannel interface {
	NotifyClose(chan Error) chan Error
	IsClosed() bool
	Close() error
	QueueDeclare(string, bool, bool, bool, bool, Args) (amqp091.Queue, error)
	ExchangeDeclare(string, string, bool, bool, bool, bool, Args) error
	QueueBind(string, string, string, bool, Args) error
	ConsumeWithContext(context.Context, string, string, bool, bool, bool, bool, Args) (<-chan amqp091.Delivery, error)
	// Qos limits the unacknowledged deliveries of the channel's consumers; a
	// subscription without it would receive the whole backlog.
	Qos(prefetchCount, prefetchSize int, global bool) error
	QueueDelete(string, bool, bool, bool) (int, error)
	QueueInspect(string) (amqp091.Queue, error)
	Get(string, bool) (amqp091.Delivery, bool, error)
}
