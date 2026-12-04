package rmq

import (
	"cmp"
	"context"
	"maps"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/0x626f/react/observability"
)

// Safe error codes of EndpointStatus.LastError. They never carry message
// content, broker addresses or credentials.
const (
	// CodeStartFailed: the endpoint could not declare or subscribe.
	CodeStartFailed = "start_failed"
	// CodeHandlerError: a handler returned an error.
	CodeHandlerError = "handler_error"
	// CodeHandlerPanic: a handler panicked; the message was retried.
	CodeHandlerPanic = "handler_panic"
	// CodeSettleFailed: an ACK, reject or retry copy failed; the broker
	// redelivers the message.
	CodeSettleFailed = "settle_failed"
	// CodeTopologyFailed: the broker rejected the endpoint's topology when
	// the registry was reapplied; publishing to it fails with
	// ErrTopologyNotReady until a repair succeeds.
	CodeTopologyFailed = "topology_failed"
)

// EndpointKind tells consumers from producers in EndpointStatus.
type EndpointKind string

const (
	ConsumerEndpoint EndpointKind = "consumer"
	ProducerEndpoint EndpointKind = "producer"
)

// EndpointStatus is the observable state of one registered endpoint. Counts
// are cumulative since the process started; a source's members count under
// the source's token.
type EndpointStatus struct {
	// Owner is the registration token.
	Owner   string
	Kind    EndpointKind
	Running bool
	// Subscribed is true for a running consumer whose subscriptions are all
	// consuming. A running consumer that is not subscribed is restoring a
	// lost subscription, for example while its queue is missing; it receives
	// nothing meanwhile. It is always false for a producer.
	Subscribed bool
	// Accepted, Retried and Rejected count settled messages by outcome. A
	// retry whose budget was spent counts as Rejected.
	Accepted uint64
	Retried  uint64
	Rejected uint64
	// SettleFailures counts settlements that failed.
	SettleFailures uint64
	// LastError is the safe code of the last failure, or empty.
	LastError string
}

// endpointStats is the live counterpart of EndpointStatus.
type endpointStats struct {
	owner                                       string
	kind                                        EndpointKind
	running                                     atomic.Bool
	accepted, retried, rejected, settleFailures atomic.Uint64
	lastError                                   atomic.Pointer[string]
	// subscriptions are those of a consumer's running activation.
	subscriptions atomic.Pointer[[]*Subscription]
}

func (stats *endpointStats) fail(code string) { stats.lastError.Store(&code) }

func (stats *endpointStats) status() EndpointStatus {
	status := EndpointStatus{
		Owner:          stats.owner,
		Kind:           stats.kind,
		Running:        stats.running.Load(),
		Accepted:       stats.accepted.Load(),
		Retried:        stats.retried.Load(),
		Rejected:       stats.rejected.Load(),
		SettleFailures: stats.settleFailures.Load(),
	}
	if code := stats.lastError.Load(); code != nil {
		status.LastError = *code
	}
	if subscriptions := stats.subscriptions.Load(); subscriptions != nil && status.Running {
		status.Subscribed = !slices.ContainsFunc(*subscriptions, func(subscription *Subscription) bool { return !subscription.Consuming() })
	}
	return status
}

// endpointRegistry holds the stats of every endpoint of one Service.
type endpointRegistry struct {
	mu        sync.Mutex
	endpoints map[string]*endpointStats
}

// endpoint returns the stats of owner, created on first use.
func (service *Service) endpoint(owner string, kind EndpointKind) *endpointStats {
	service.statuses.mu.Lock()
	defer service.statuses.mu.Unlock()
	if stats := service.statuses.endpoints[owner]; stats != nil {
		return stats
	}
	if service.statuses.endpoints == nil {
		service.statuses.endpoints = map[string]*endpointStats{}
	}
	stats := &endpointStats{owner: owner, kind: kind}
	service.statuses.endpoints[owner] = stats
	return stats
}

// Endpoints reports every registered endpoint, sorted by owner.
func (service *Service) Endpoints() []EndpointStatus {
	service.statuses.mu.Lock()
	endpoints := slices.Collect(maps.Values(service.statuses.endpoints))
	service.statuses.mu.Unlock()
	statuses := make([]EndpointStatus, 0, len(endpoints))
	for _, stats := range endpoints {
		statuses = append(statuses, stats.status())
	}
	slices.SortFunc(statuses, func(left, right EndpointStatus) int { return cmp.Compare(left.Owner, right.Owner) })
	return statuses
}

// reportOwner records code on the endpoint that owns owner (a source member
// counts under its source's token) and reports the failure.
func (service *Service) reportOwner(owner, code, format string, args ...any) {
	token := ownerGroup(owner)
	service.statuses.mu.Lock()
	stats := service.statuses.endpoints[token]
	service.statuses.mu.Unlock()
	if stats != nil {
		stats.fail(code)
	}
	service.report(token, code, format, args...)
}

// report writes one structured record through the observability service,
// with the low-cardinality fields component, endpoint and code; a record with
// a code is an error. Without an observability service it falls back to the
// logger.
func (service *Service) report(endpoint, code, format string, args ...any) {
	if service.Observability == nil {
		// Without fields, the plain logger carries the endpoint in the text.
		if endpoint != "" {
			format, args = "RabbitMQ endpoint %s: "+format, append([]any{endpoint}, args...)
		}
		if code != "" {
			service.logError(format, args...)
		} else if service.Logger != nil {
			service.Logger.Info(format, args...)
		}
		return
	}
	ctx := observability.WithAttribute(context.Background(), "component", "rmq")
	if endpoint != "" {
		ctx = observability.WithAttribute(ctx, "endpoint", endpoint)
	}
	if code != "" {
		_ = service.Observability.Error(observability.WithAttribute(ctx, "code", code), format, args...)
		return
	}
	_ = service.Observability.Info(ctx, format, args...)
}

// warn writes one structured warning record, like report without a code.
func (service *Service) warn(endpoint, format string, args ...any) {
	if service.Observability == nil {
		service.logWarning("RabbitMQ endpoint %s: "+format, append([]any{endpoint}, args...)...)
		return
	}
	ctx := observability.WithAttribute(context.Background(), "component", "rmq")
	_ = service.Observability.Warning(observability.WithAttribute(ctx, "endpoint", endpoint), format, args...)
}
