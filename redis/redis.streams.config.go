package redis

import (
	"errors"
	"fmt"
	"time"

	"github.com/0x626f/gioc"
)

const (
	maxStreamsWorkers      = 256
	maxStreamsBatchSize    = 1000
	maxStreamsMessageBytes = 64 << 20
)

// StreamsConfigToken is intentionally separate from ConfigToken. The
// application must provide it only when Options().WithStreams(true)
// is selected.
var StreamsConfigToken = "StreamsConfig"

// StreamsConfig controls the single inbound worker pool and every Consume
// subscription. Zero-valued fields receive the values returned by
// DefaultStreamsConfig, except where a field documents another meaning.
type StreamsConfig struct {
	// WorkerCount is the number of long-lived group readers of the service.
	WorkerCount int
	// DefaultConsumerCount is the readers a Consume call reserves without a
	// StreamsConsumerConfig.
	DefaultConsumerCount int
	// DefaultBatchSize is the most entries one read fetches. A reader holds
	// at most this many fetched entries until the receiver takes them, so a
	// subscription holds at most ConsumerCount × BatchSize.
	DefaultBatchSize int64
	// BlockTimeout is how long one read waits for new entries, and bounds the
	// consumer clean-up when a subscription ends.
	BlockTimeout time.Duration
	// ReclaimInterval is how often a subscription looks for entries idle for
	// ReclaimAfter.
	ReclaimInterval time.Duration
	// ReclaimAfter is how long an entry handed to the receiver may stay
	// unacknowledged before another consumer reclaims it: the longest
	// handling time. Entries fetched but not yet handed over are kept fresh
	// and never reclaimed from a live reader.
	ReclaimAfter time.Duration
	// RefreshInterval is how often a reader resets the idle time of the
	// entries it fetched but has not handed over yet. Zero means a third of
	// ReclaimAfter; it must stay below ReclaimAfter.
	RefreshInterval     time.Duration
	MaximumDeliveries   int64
	DeadLetterSuffix    string
	RetryMinimumDelay   time.Duration
	RetryMaximumDelay   time.Duration
	MaximumMessageBytes int
	// MaximumStreamLength caps every Publish with an approximate MAXLEN. It is
	// a capacity limit, not retention: it may drop entries no group has
	// acknowledged yet. Zero applies no cap.
	MaximumStreamLength int64
	// TrimInterval is how often a subscription deletes the entries of its
	// stream that every group of the stream has acknowledged: those below the
	// oldest pending entry, or the last delivered entry, of the slowest group.
	// It never deletes an unacknowledged or undelivered entry of an existing
	// group; a group created later from the beginning does not see what was
	// trimmed. Zero, the default, trims nothing.
	TrimInterval time.Duration
}

// DefaultStreamsConfig returns bounded defaults suitable for the common
// one-group, short-message case. MaximumStreamLength and TrimInterval are zero
// by design: stream retention is an application decision and is never enabled
// implicitly.
func DefaultStreamsConfig() StreamsConfig {
	return StreamsConfig{
		WorkerCount:          4,
		DefaultConsumerCount: 1,
		DefaultBatchSize:     16,
		BlockTimeout:         time.Second,
		ReclaimInterval:      5 * time.Second,
		ReclaimAfter:         30 * time.Second,
		MaximumDeliveries:    10,
		DeadLetterSuffix:     ":dead",
		RetryMinimumDelay:    100 * time.Millisecond,
		RetryMaximumDelay:    2 * time.Second,
		MaximumMessageBytes:  1 << 20,
	}
}

// ProvideStreamsConfig makes the application-owned configuration
// available through StreamsConfigToken.
func ProvideStreamsConfig(config *StreamsConfig) gioc.IProvider {
	return gioc.ValueProvider(StreamsConfigToken, config, true)
}

func (config StreamsConfig) normalized() (StreamsConfig, error) {
	defaults := DefaultStreamsConfig()
	if config.WorkerCount == 0 {
		config.WorkerCount = defaults.WorkerCount
	}
	if config.DefaultConsumerCount == 0 {
		config.DefaultConsumerCount = defaults.DefaultConsumerCount
	}
	if config.DefaultBatchSize == 0 {
		config.DefaultBatchSize = defaults.DefaultBatchSize
	}
	if config.BlockTimeout == 0 {
		config.BlockTimeout = defaults.BlockTimeout
	}
	if config.ReclaimInterval == 0 {
		config.ReclaimInterval = defaults.ReclaimInterval
	}
	if config.ReclaimAfter == 0 {
		config.ReclaimAfter = defaults.ReclaimAfter
	}
	if config.RefreshInterval == 0 {
		config.RefreshInterval = config.ReclaimAfter / 3
	}
	if config.MaximumDeliveries == 0 {
		config.MaximumDeliveries = defaults.MaximumDeliveries
	}
	if config.DeadLetterSuffix == "" {
		config.DeadLetterSuffix = defaults.DeadLetterSuffix
	}
	if config.RetryMinimumDelay == 0 {
		config.RetryMinimumDelay = defaults.RetryMinimumDelay
	}
	if config.RetryMaximumDelay == 0 {
		config.RetryMaximumDelay = defaults.RetryMaximumDelay
	}
	if config.MaximumMessageBytes == 0 {
		config.MaximumMessageBytes = defaults.MaximumMessageBytes
	}

	switch {
	case config.WorkerCount < 1 || config.WorkerCount > maxStreamsWorkers:
		return StreamsConfig{}, fmt.Errorf("redis: streams worker count must be between 1 and %d", maxStreamsWorkers)
	case config.DefaultConsumerCount < 1 || config.DefaultConsumerCount > config.WorkerCount:
		return StreamsConfig{}, errors.New("redis: streams default consumer count must be between 1 and worker count")
	case config.DefaultBatchSize < 1 || config.DefaultBatchSize > maxStreamsBatchSize:
		return StreamsConfig{}, fmt.Errorf("redis: streams default batch size must be between 1 and %d", maxStreamsBatchSize)
	case config.BlockTimeout < time.Millisecond:
		return StreamsConfig{}, errors.New("redis: streams block timeout must be at least one millisecond")
	case config.ReclaimInterval < time.Millisecond:
		return StreamsConfig{}, errors.New("redis: streams reclaim interval must be at least one millisecond")
	case config.ReclaimAfter < config.ReclaimInterval:
		return StreamsConfig{}, errors.New("redis: streams reclaim after must be at least reclaim interval")
	case config.RefreshInterval < time.Millisecond || config.RefreshInterval >= config.ReclaimAfter:
		return StreamsConfig{}, errors.New("redis: streams refresh interval must be at least one millisecond and below reclaim after")
	case config.MaximumDeliveries < 1:
		return StreamsConfig{}, errors.New("redis: streams maximum deliveries must be positive")
	case config.DeadLetterSuffix == "":
		return StreamsConfig{}, errors.New("redis: streams dead-letter suffix is required")
	case config.RetryMinimumDelay <= 0 || config.RetryMaximumDelay < config.RetryMinimumDelay:
		return StreamsConfig{}, errors.New("redis: streams retry delay range is invalid")
	case config.MaximumMessageBytes < 1 || config.MaximumMessageBytes > maxStreamsMessageBytes:
		return StreamsConfig{}, fmt.Errorf("redis: streams maximum message bytes must be between 1 and %d", maxStreamsMessageBytes)
	case config.MaximumStreamLength < 0:
		return StreamsConfig{}, errors.New("redis: streams maximum stream length cannot be negative")
	case config.TrimInterval < 0:
		return StreamsConfig{}, errors.New("redis: streams trim interval cannot be negative")
	}
	return config, nil
}

func (config StreamsConsumerConfig) normalized(service StreamsConfig) (StreamsConsumerConfig, error) {
	if config.ConsumerCount == 0 {
		config.ConsumerCount = service.DefaultConsumerCount
	}
	if config.BatchSize == 0 {
		config.BatchSize = service.DefaultBatchSize
	}
	if config.StartFrom == "" {
		config.StartFrom = StreamsStartBeginning
	}
	switch {
	case config.ConsumerCount < 1 || config.ConsumerCount > service.WorkerCount:
		return StreamsConsumerConfig{}, errors.New("redis: stream consumer count must be between 1 and worker count")
	case config.BatchSize < 1 || config.BatchSize > maxStreamsBatchSize:
		return StreamsConsumerConfig{}, fmt.Errorf("redis: stream batch size must be between 1 and %d", maxStreamsBatchSize)
	case config.StartFrom != StreamsStartBeginning && config.StartFrom != StreamsStartLatest:
		return StreamsConsumerConfig{}, fmt.Errorf("redis: stream start position must be %q or %q", StreamsStartBeginning, StreamsStartLatest)
	}
	return config, nil
}
