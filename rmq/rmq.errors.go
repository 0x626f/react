package rmq

import "errors"

// ErrConfig rejects an invalid RabbitMQ configuration; the error is a
// *react.FieldError naming the field.
var ErrConfig = errors.New("rmq: invalid configuration")

var (
	// ErrUnroutable reports a confirmed publication the broker could not route
	// to any queue; it was returned, not delivered.
	ErrUnroutable = errors.New("rmq: publication was not routed to a queue")
	// ErrNacked reports a confirmed publication the broker refused.
	ErrNacked = errors.New("rmq: publication was not confirmed by the broker")
	// ErrConfirmUnsupported reports a channel without publisher confirms.
	ErrConfirmUnsupported = errors.New("rmq: channel does not support publisher confirms")
)

var (
	// ErrTopology rejects an invalid topology: an unnamed resource, a route to
	// a resource the topology does not declare, or a descriptor declared twice
	// with different properties.
	ErrTopology = errors.New("rmq: invalid topology")
	// ErrTopologyConflict reports a resource that two owners declared with
	// different properties. The error names both owners.
	ErrTopologyConflict = errors.New("rmq: topology conflict")
	// ErrTopologyNotReady reports a publication to a registered exchange while
	// the registry is not applied on the current connection. It is retryable.
	ErrTopologyNotReady = errors.New("rmq: topology is not ready")
	// ErrPolicy rejects an invalid ConsumerPolicy.
	ErrPolicy = errors.New("rmq: invalid consumer policy")
	// ErrEndpoint rejects an invalid endpoint registration or an endpoint that
	// cannot start, such as two consumers of one queue in a source.
	ErrEndpoint = errors.New("rmq: invalid endpoint")
	// ErrPublication rejects a publication without a Routing.
	ErrPublication = errors.New("rmq: invalid publication")
)
