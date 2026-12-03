package rmq

import (
	"context"
	"fmt"
	"slices"
	"strconv"
	"sync"

	"github.com/0x626f/react/internal/nilvalue"
)

// producerEndpoint declares the topology of one producer, or of the producers
// of one source, at each start. Declarations persist on stop.
type producerEndpoint struct {
	fixedSettings
	owner     string
	broker    *Service
	stats     *endpointStats
	providers func(ctx context.Context) ([]IProducer, error)
	// source names each member's registry owner after its index.
	source bool

	mu sync.Mutex
}

func newProducerEndpoint(owner string, broker *Service, source bool, providers func(context.Context) ([]IProducer, error)) *producerEndpoint {
	return &producerEndpoint{owner: owner, broker: broker, stats: broker.endpoint(owner, ProducerEndpoint), providers: providers, source: source}
}

// Start declares the topology of every producer.
func (endpoint *producerEndpoint) Start(ctx context.Context) error {
	endpoint.mu.Lock()
	defer endpoint.mu.Unlock()
	if err := endpoint.startLocked(ctx); err != nil {
		endpoint.stats.running.Store(false)
		endpoint.stats.fail(CodeStartFailed)
		endpoint.broker.report(endpoint.owner, CodeStartFailed, "producer did not start: %s", err)
		return fmt.Errorf("rmq: start producer %q: %w", endpoint.owner, err)
	}
	endpoint.stats.running.Store(true)
	return nil
}

// startLocked starts the producers; endpoint.mu is held.
func (endpoint *producerEndpoint) startLocked(ctx context.Context) error {
	providers, err := endpoint.providers(ctx)
	if err != nil {
		return err
	}
	if slices.ContainsFunc(providers, func(producer IProducer) bool { return nilvalue.Is(producer) }) {
		return fmt.Errorf("%w: nil producer", ErrEndpoint)
	}
	owners := make([]string, len(providers))
	for index := range providers {
		owners[index] = ownerFor(endpoint.owner, endpoint.source, strconv.Itoa(index))
	}
	// Members a source no longer returns leave the registry first, so they
	// neither conflict with the new members nor return on reconnect.
	endpoint.broker.retainMembers(endpoint.owner, owners)
	for index, provider := range providers {
		if err = endpoint.broker.declare(ctx, owners[index], provider.Topology()); err != nil {
			return err
		}
	}
	return nil
}

// Stop marks the endpoint stopped; declarations persist.
func (endpoint *producerEndpoint) Stop(context.Context) error {
	endpoint.stats.running.Store(false)
	return nil
}
