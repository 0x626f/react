package rmq

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/rabbitmq/amqp091-go"
)

// errConnectionLost reports a connection that closed before the service
// noticed; the operation waits for the reconnect and tries again.
var errConnectionLost = errors.New("rmq: connection is not open")

// Declare merges owner's topology into the connection registry and declares it
// on the current connection. A previous declaration by the same owner is
// replaced. A resource that another owner declared with different properties
// fails with ErrTopologyConflict naming both owners. The service reapplies the
// whole registry after every reconnect. Resources that disappear from a later
// declaration stay on the broker: Declare never deletes.
//
// Declare waits for the connection within ctx. When the connection is lost
// during the declaration, it waits for the reconnect and declares again. When
// the broker rejects the declaration, the owner's previous declaration stays
// in the registry.
func (service *Service) Declare(ctx context.Context, owner string, topology Topology) error {
	if ctx == nil || owner == "" {
		return fmt.Errorf("%w: context and owner are required", ErrTopology)
	}
	if strings.ContainsAny(owner, "[]") {
		// Source members are registered as token[member] (see memberOwner).
		return fmt.Errorf("%w: owner %q contains a square bracket", ErrTopology, owner)
	}
	return service.declare(ctx, owner, topology)
}

// declare is Declare for an owner that may be a source member.
func (service *Service) declare(ctx context.Context, owner string, topology Topology) error {
	shot, err := newSnapshot(topology)
	if err != nil {
		return fmt.Errorf("rmq: owner %q: %w", owner, err)
	}
	for {
		// Readiness is awaited without the lock: the reconnect that makes the
		// service ready takes declareMu to reapply the registry.
		if err = service.WaitReady(ctx); err != nil {
			return fmt.Errorf("rmq: declare %q: %w", owner, err)
		}
		retry, err := service.declareOnce(ctx, owner, shot)
		if !retry {
			return err
		}
	}
}

// declareOnce declares shot on the current connection and, once the broker
// accepted it, records it for owner. It reports retry when the connection was
// lost, so that Declare waits for the reconnect and tries again. The topology
// timeout bounds the broker calls, derived from ctx.
func (service *Service) declareOnce(ctx context.Context, owner string, shot snapshot) (bool, error) {
	service.declareMu.Lock()
	defer service.declareMu.Unlock()
	if service.Restarting() {
		return true, nil
	}
	if err := service.checkConflicts(owner, shot); err != nil {
		return false, err
	}
	err := service.applyWithin(ctx, shot)
	switch {
	case err == nil:
		// declareMu keeps other declarations out since the conflict check.
		service.registryMu.Lock()
		if service.registry == nil {
			service.registry = map[string]snapshot{}
		}
		service.registry[owner] = shot
		delete(service.unapplied, owner)
		delete(service.rejections, owner)
		service.registryMu.Unlock()
		return false, nil
	case transportLost(err):
		service.requestReconnect()
		return true, nil
	}
	// A broker rejection fails this declaration, even a connection-level one
	// (an unknown exchange type): the reconnect that follows does not reapply
	// it, because it was never recorded.
	return false, fmt.Errorf("rmq: declare %q: %w", owner, err)
}

// checkConflicts fails when another owner declared one of shot's resources
// with different properties.
func (service *Service) checkConflicts(owner string, shot snapshot) error {
	service.registryMu.Lock()
	defer service.registryMu.Unlock()
	for _, other := range slices.Sorted(maps.Keys(service.registry)) {
		if other == owner {
			continue
		}
		if name, clash := conflict(shot, service.registry[other]); clash {
			return fmt.Errorf("%w: %s declared by %q and %q with different properties", ErrTopologyConflict, name, owner, other)
		}
	}
	return nil
}

// retainMembers removes from the registry the members of group (see
// memberOwner) that are not in keep. It changes nothing on the broker: a
// member that a source no longer returns stops being reapplied and stops
// conflicting with the source's new members.
func (service *Service) retainMembers(group string, keep []string) {
	gone := func(owner string) bool {
		return owner != group && ownerGroup(owner) == group && !slices.Contains(keep, owner)
	}
	service.registryMu.Lock()
	defer service.registryMu.Unlock()
	maps.DeleteFunc(service.registry, func(owner string, _ snapshot) bool { return gone(owner) })
	maps.DeleteFunc(service.unapplied, func(owner string, _ bool) bool { return gone(owner) })
	maps.DeleteFunc(service.rejections, func(owner string, _ string) bool { return gone(owner) })
}

// memberOwner is the registry owner of one member of a source registered
// under group.
func memberOwner(group, member string) string { return group + "[" + member + "]" }

// ownerFor is the registry owner of an endpoint's member: the token itself,
// or memberOwner when the endpoint is a source.
func ownerFor(group string, source bool, member string) string {
	if source {
		return memberOwner(group, member)
	}
	return group
}

// ownerGroup is the registration token of owner: its source for a member,
// otherwise owner itself.
func ownerGroup(owner string) string {
	group, _, _ := strings.Cut(owner, "[")
	return group
}

// conflict reports the first resource that both snapshots declare with
// different properties.
func conflict(left, right snapshot) (string, bool) {
	for _, exchange := range left.exchanges {
		if index := right.exchangeIndex(exchange.Name); index >= 0 && !right.exchanges[index].same(exchange) {
			return fmt.Sprintf("exchange %q", exchange.Name), true
		}
	}
	for _, queue := range left.queues {
		if index := right.queueIndex(queue.Name); index >= 0 && !right.queues[index].same(queue) {
			return fmt.Sprintf("queue %q", queue.Name), true
		}
	}
	return "", false
}

// reapplyTopology declares every owner's topology on the current connection,
// owner by owner. It does not wait for readiness: the reconnect that calls it
// is what makes the service ready. It fails only when the connection is lost,
// so that the reconnect tries again.
//
// An owner the broker rejects (for example a queue recreated with other
// arguments, or an exclusive queue still locked) does not block the others: it
// is recorded as unapplied and reported, publishing to its resources fails
// with ErrTopologyNotReady, and the repair loop reapplies it. An owner rejected
// at the connection level (an unknown exchange type) closed the connection: a
// reconnect skips it, so it cannot take each new connection down; only the
// repair loop, at its longest backoff, tries it again.
//
// A rejection is reported once per owner and reason, not on every attempt.
func (service *Service) reapplyTopology(ctx context.Context) error {
	return service.reapply(ctx, false, false)
}

// reapply is reapplyTopology; with pending, it declares only the owners that
// wait for the repair loop, and with retryHard, those rejected at the
// connection level too.
func (service *Service) reapply(ctx context.Context, pending, retryHard bool) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	service.declareMu.Lock()
	defer service.declareMu.Unlock()

	service.registryMu.Lock()
	unapplied := maps.Clone(service.unapplied)
	registry := maps.Clone(service.registry)
	service.registryMu.Unlock()
	if unapplied == nil {
		unapplied = map[string]bool{}
	}

	var lost error
	for _, owner := range slices.Sorted(maps.Keys(registry)) {
		hard, waiting := unapplied[owner]
		if hard && !retryHard || pending && !waiting {
			continue
		}
		err := service.applyWithin(ctx, registry[owner])
		if err == nil {
			delete(unapplied, owner)
			service.forgetRejection(owner)
			continue
		}
		if transportLost(err) {
			lost = err
			break
		}
		hard = !recoverable(err)
		unapplied[owner] = hard
		if service.newRejection(owner, err) {
			service.reportOwner(owner, CodeTopologyFailed, "RabbitMQ rejected the topology of %s: %s", owner, err)
		}
		if hard {
			lost = err
			break
		}
	}
	service.registryMu.Lock()
	// retainMembers may have removed an owner since the registry was cloned;
	// it must not come back as unapplied, or Topology would stay false.
	removed := func(owner string) bool {
		_, kept := service.registry[owner]
		return !kept
	}
	maps.DeleteFunc(unapplied, func(owner string, _ bool) bool { return removed(owner) })
	maps.DeleteFunc(service.rejections, func(owner string, _ string) bool { return removed(owner) })
	service.unapplied = unapplied
	service.registryMu.Unlock()
	if lost != nil {
		return fmt.Errorf("rmq: reapply topology: %w", lost)
	}
	return nil
}

// repair reapplies the owners that wait for it, until the service ends. It
// backs off from the resubscribe delay up to 32 times it while they keep
// failing; an owner rejected at the connection level is tried only at that
// longest backoff, because each attempt closes the connection. It skips a tick while the connection recovers: the reconnect
// reapplies on its own.
func (service *Service) repair() {
	attempt := 0
	for pause(service.Ctx, backoff(service.resubscribeDelay(), attempt), nil, nil) {
		if service.Restarting() || !service.pendingRepair() {
			attempt = 0
			continue
		}
		attempt++
		if err := service.reapply(service.Ctx, true, attempt > maxBackoffShift); err != nil {
			service.requestReconnect()
			continue
		}
		if !service.pendingRepair() {
			attempt = 0
			service.report("", "", "RabbitMQ topology is applied again")
		}
	}
}

// newRejection records err as owner's last rejection and reports whether it
// differs from the one before.
func (service *Service) newRejection(owner string, err error) bool {
	service.registryMu.Lock()
	defer service.registryMu.Unlock()
	if service.rejections == nil {
		service.rejections = map[string]string{}
	}
	reason := err.Error()
	if service.rejections[owner] == reason {
		return false
	}
	service.rejections[owner] = reason
	return true
}

// forgetRejection clears owner's last rejection once it is applied.
func (service *Service) forgetRejection(owner string) {
	service.registryMu.Lock()
	defer service.registryMu.Unlock()
	delete(service.rejections, owner)
}

// pendingRepair reports whether an owner was rejected and waits for the
// repair loop.
func (service *Service) pendingRepair() bool {
	service.registryMu.RLock()
	defer service.registryMu.RUnlock()
	return len(service.unapplied) > 0
}

// transportLost reports an error that means the connection is gone without
// the broker rejecting anything: a closed connection, a client-side error,
// or the broker forcing the connection closed (shutdown, management).
func transportLost(err error) bool {
	if errors.Is(err, errConnectionLost) || errors.Is(err, amqp091.ErrClosed) {
		return true
	}
	if amqpErr, ok := errors.AsType[*amqp091.Error](err); ok {
		return !amqpErr.Server || amqpErr.Code == amqp091.ConnectionForced
	}
	return false
}

// recoverable reports a channel-level broker rejection, after which the
// connection stays open.
func recoverable(err error) bool {
	amqpErr, ok := errors.AsType[*amqp091.Error](err)
	return !ok || amqpErr.Recover
}

// errTopologyTimeout is the cause of a topology application that exceeded the
// topology timeout.
var errTopologyTimeout = errors.New("rmq: topology timeout")

// applyWithin is apply bounded by the topology timeout, a child of ctx.
// amqp091 calls take no context, so when the timeout passes the connection is
// closed: the pending calls fail as a lost connection, and the reconnect
// retries. Only the timeout closes it: when ctx itself ends first, the calls
// run on to their end.
func (service *Service) applyWithin(ctx context.Context, shot snapshot) error {
	if shot.empty() {
		return nil
	}
	timeout := service.config().topologyTimeout()
	bounded, cancel := context.WithTimeoutCause(ctx, timeout, errTopologyTimeout)
	defer cancel()
	stop := context.AfterFunc(bounded, func() {
		if !errors.Is(context.Cause(bounded), errTopologyTimeout) {
			return
		}
		service.logWarning("RabbitMQ topology declaration exceeded %s; reconnecting", timeout)
		_ = service.closeConnection()
	})
	defer stop()
	err := service.apply(shot)
	if err != nil && errors.Is(context.Cause(bounded), errTopologyTimeout) {
		return fmt.Errorf("%w: %w", errTopologyTimeout, err)
	}
	return err
}

// apply declares shot on a channel of the current connection, in dependency
// order: dead-letter queues, exchanges, queues, then routes.
func (service *Service) apply(shot snapshot) error {
	if shot.empty() {
		return nil
	}
	channel, err := service.openRaw()
	if err != nil {
		return err
	}
	defer channel.Close()
	for _, queue := range shot.deadLetters() {
		if err = declareQueue(channel, queue); err != nil {
			return err
		}
	}
	for _, exchange := range shot.exchanges {
		if err = channel.ExchangeDeclare(exchange.Name, exchange.Kind, exchange.Durable, exchange.AutoDelete, exchange.Internal, false, exchange.Args); err != nil {
			return fmt.Errorf("exchange %q: %w", exchange.Name, err)
		}
	}
	for _, queue := range shot.others() {
		if err = declareQueue(channel, queue); err != nil {
			return err
		}
	}
	for _, route := range shot.routes {
		if err = channel.QueueBind(route.Queue, route.RoutingKey, route.Exchange, false, route.Args); err != nil {
			return fmt.Errorf("route %q to %q: %w", route.Exchange, route.Queue, err)
		}
	}
	return nil
}

func declareQueue(channel IChannel, queue Queue) error {
	if _, err := channel.QueueDeclare(queue.Name, queue.Durable, queue.AutoDelete, queue.Exclusive, false, queue.Args); err != nil {
		return fmt.Errorf("queue %q: %w", queue.Name, err)
	}
	return nil
}

// openRaw opens a channel on the current consumer connection without waiting
// for readiness.
func (service *Service) openRaw() (IChannel, error) {
	service.mu.RLock()
	connection := service.connection
	service.mu.RUnlock()
	return service.openOn(connection)
}

// openPublisher opens a channel on the current publisher connection without
// waiting for readiness.
func (service *Service) openPublisher() (IChannel, error) {
	service.mu.RLock()
	connection := service.publisher
	service.mu.RUnlock()
	return service.openOn(connection)
}

// openOn opens a channel on connection, or with service.open in tests.
func (service *Service) openOn(connection IConnection) (IChannel, error) {
	if service.open != nil {
		return service.open()
	}
	if connection == nil || connection.IsClosed() {
		return nil, errConnectionLost
	}
	channel, err := connection.Channel()
	if err != nil {
		return nil, err
	}
	return channel, nil
}

// Readiness reports the connection, the topology registry and the consumers
// separately.
type Readiness struct {
	// Connection is true while a connection is open and not recovering.
	Connection bool
	// Topology is true when the registry is applied on the current
	// connection; publishing to registered resources succeeds only then.
	Topology bool
	// Consumers is true when every running consumer endpoint is subscribed
	// (EndpointStatus.Subscribed). A consumer that cannot restore its
	// subscription, for example because its queue was deleted, makes it
	// false while the connection stays healthy.
	Consumers bool
}

// Readiness reports whether the connection is open, whether the topology
// registry is applied on it and whether the running consumers receive.
func (service *Service) Readiness() Readiness {
	service.mu.RLock()
	initialized := service.ready != nil
	service.mu.RUnlock()
	connection := initialized && !service.Restarting()
	service.registryMu.RLock()
	rejected := len(service.unapplied) > 0
	service.registryMu.RUnlock()
	consumers := !slices.ContainsFunc(service.Endpoints(), func(status EndpointStatus) bool {
		return status.Kind == ConsumerEndpoint && status.Running && !status.Subscribed
	})
	// A connection is ready only after the registry was reapplied on it.
	return Readiness{Connection: connection, Topology: connection && !rejected, Consumers: connection && consumers}
}

// checkTopology fails with ErrTopologyNotReady when a publication targets a
// resource of the registry while the connection is recovering, or a resource
// of an owner the broker rejected at the last reapplication.
func (service *Service) checkTopology(exchange, destination string) error {
	recovering := service.Restarting()
	service.registryMu.RLock()
	defer service.registryMu.RUnlock()
	if !recovering && len(service.unapplied) == 0 {
		return nil
	}
	for owner, shot := range service.registry {
		if _, rejected := service.unapplied[owner]; !recovering && !rejected {
			continue
		}
		if exchange != "" && shot.exchangeIndex(exchange) >= 0 || exchange == "" && shot.queueIndex(destination) >= 0 {
			return ErrTopologyNotReady
		}
	}
	return nil
}
