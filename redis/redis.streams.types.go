package redis

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
)

// IStreamsService is the lightweight application contract for Redis
// Streams. Consume uses manual acknowledgements and at-least-once delivery.
type IStreamsService interface {
	Publish(ctx context.Context, stream string, key string, value any) error
	Consume(ctx context.Context, group string, stream string, configs ...StreamsConsumerConfig) (<-chan StreamsMessage, error)
	Ack(ctx context.Context, message StreamsMessage) error
}

var (
	// ErrStreamsClosed reports an operation attempted after the streams
	// service started shutting down.
	ErrStreamsClosed = errors.New("redis: streams service is closed")
	// ErrStreamsWorkerCapacity reports that Consume requested more
	// long-lived Redis group readers than the service-owned pool has available.
	ErrStreamsWorkerCapacity = errors.New("redis: streams worker capacity is exhausted")
	// ErrStreamsDeliveryLost reports that a message was reclaimed by another
	// consumer before this delivery could acknowledge it.
	ErrStreamsDeliveryLost = errors.New("redis: stream delivery ownership was lost")
)

// StreamsStart is the initial group position used only when Consume has to
// create the group. Existing groups keep their persisted position.
type StreamsStart string

const (
	StreamsStartBeginning StreamsStart = "0-0"
	StreamsStartLatest    StreamsStart = "$"
)

// StreamsConsumerConfig overrides per-subscription read concurrency and
// batch size. The output channel capacity always comes from StreamsConfig
// so memory use remains bounded at service level.
type StreamsConsumerConfig struct {
	ConsumerCount int
	BatchSize     int64
	StartFrom     StreamsStart
}

// StreamsMessage is one manual-acknowledgement group delivery. Payload is
// the JSON value supplied to Publish. Attempts starts at one and increases when
// an idle pending entry is reclaimed.
type StreamsMessage struct {
	ID       string
	Stream   string
	Group    string
	Key      string
	Attempts int64
	Payload  json.RawMessage

	receipt streamsReceipt
}

type streamsReceipt struct {
	consumer string
	service  *StreamsService
	stream   string
	group    string
	id       string
	attempts int64
}

// Decode unmarshals the message payload into target.
func (message StreamsMessage) Decode(target any) error {
	if target == nil {
		return errors.New("redis: stream decode target is required")
	}
	if err := json.Unmarshal(message.Payload, target); err != nil {
		return fmt.Errorf("redis: decode stream message %q: %w", message.ID, err)
	}
	return nil
}
