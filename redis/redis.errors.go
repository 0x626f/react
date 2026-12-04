package redis

import "errors"

var (
	// ErrConfig rejects an invalid Redis configuration; the error is a
	// *react.FieldError naming the field.
	ErrConfig = errors.New("redis: invalid configuration")
	// ErrStreamsClosed reports an operation attempted after the streams
	// service started shutting down.
	ErrStreamsClosed = errors.New("redis: streams service is closed")
	// ErrStreamsWorkerCapacity reports that Consume requested more
	// long-lived Redis group readers than the service-owned pool has available.
	ErrStreamsWorkerCapacity = errors.New("redis: streams worker capacity is exhausted")
	// ErrStreamsDeliveryLost reports that a message was reclaimed by another
	// consumer before this delivery could acknowledge it.
	ErrStreamsDeliveryLost = errors.New("redis: stream delivery ownership was lost")
	// ErrStreamsHashTag rejects a Consume in cluster mode of a stream whose name
	// has no hash tag ({…}): the stream and its dead-letter stream must share a
	// hash slot.
	ErrStreamsHashTag = errors.New("redis: in cluster mode a stream name needs a hash tag")
)
