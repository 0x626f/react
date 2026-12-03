package rmq

import (
	"cmp"
	"fmt"
	"maps"
	"math"
	"reflect"
	"slices"
)

// Topology is the set of broker resources one endpoint needs. It is
// self-contained: a Route references only an exchange and a queue declared in
// the same Topology, because another endpoint may not have started yet.
// Repeating an equivalent descriptor across endpoints is legal; the registry
// merges it.
//
// Queue.Bindings must stay empty: Routes replace them. A queue's dead-letter
// queues (WithDeadLetterQueue) are declared with it, before it. Changes to
// settings never delete broker resources.
type Topology struct {
	Exchanges []*Exchange
	Queues    []*Queue
	Routes    []*Route
}

// Route binds Queue to Exchange with RoutingKey.
type Route struct {
	Exchange   string
	Queue      string
	RoutingKey string
	Args       Args
}

// Exchanges returns a copy of exchanges for use in a Topology literal.
func Exchanges(exchanges ...*Exchange) []*Exchange { return slices.Clone(exchanges) }

// Queues returns a copy of queues for use in a Topology literal.
func Queues(queues ...*Queue) []*Queue { return slices.Clone(queues) }

// Routes returns a copy of routes for use in a Topology literal.
func Routes(routes ...*Route) []*Route { return slices.Clone(routes) }

// snapshot is a validated, self-owned copy of a Topology in declaration order:
// dead-letter queues, exchanges, the other queues, then routes. Names sort, so
// the order is deterministic. A snapshot never changes once built.
type snapshot struct {
	exchanges []Exchange
	// queues holds the dead-letter queues first, then the others.
	queues []Queue
	dead   int
	routes []Route
}

// deadLetters are the queues that other queues of the snapshot dead-letter to.
func (shot snapshot) deadLetters() []Queue { return shot.queues[:shot.dead] }

// others are the queues that are not dead-letter targets.
func (shot snapshot) others() []Queue { return shot.queues[shot.dead:] }

func (shot snapshot) exchangeIndex(name string) int {
	return slices.IndexFunc(shot.exchanges, func(exchange Exchange) bool { return exchange.Name == name })
}

func (shot snapshot) queueIndex(name string) int {
	return slices.IndexFunc(shot.queues, func(queue Queue) bool { return queue.Name == name })
}

func (shot snapshot) empty() bool {
	return len(shot.exchanges)+len(shot.queues)+len(shot.routes) == 0
}

// newSnapshot validates topology and copies its descriptors, so a later
// mutation of the caller's pointers has no effect. Dead-letter queues come
// before the queues that reference them, and equivalent repeats are merged.
func newSnapshot(topology Topology) (snapshot, error) {
	var shot snapshot
	for _, exchange := range topology.Exchanges {
		if err := shot.addExchange(exchange); err != nil {
			return snapshot{}, err
		}
	}
	for _, queue := range topology.Queues {
		if err := shot.addQueue(queue); err != nil {
			return snapshot{}, err
		}
	}
	for _, route := range topology.Routes {
		if route == nil || route.Queue == "" || route.Exchange == "" {
			return snapshot{}, fmt.Errorf("%w: a route needs an exchange and a queue", ErrTopology)
		}
		if shot.exchangeIndex(route.Exchange) < 0 {
			return snapshot{}, fmt.Errorf("%w: route exchange %q is not declared in the same topology", ErrTopology, route.Exchange)
		}
		if shot.queueIndex(route.Queue) < 0 {
			return snapshot{}, fmt.Errorf("%w: route queue %q is not declared in the same topology", ErrTopology, route.Queue)
		}
		if err := validArgs("route to queue", route.Queue, route.Args); err != nil {
			return snapshot{}, err
		}
		copied := Route{Exchange: route.Exchange, Queue: route.Queue, RoutingKey: route.RoutingKey, Args: maps.Clone(route.Args)}
		if !slices.ContainsFunc(shot.routes, copied.same) {
			shot.routes = append(shot.routes, copied)
		}
	}
	shot.order()
	return shot, nil
}

func (shot *snapshot) addExchange(exchange *Exchange) error {
	if exchange == nil || exchange.Name == "" || exchange.Kind == "" {
		return fmt.Errorf("%w: an exchange needs a name and a kind", ErrTopology)
	}
	if err := validArgs("exchange", exchange.Name, exchange.Args); err != nil {
		return err
	}
	copied := *exchange
	copied.Args = maps.Clone(exchange.Args)
	copied.NoWait = false
	if index := shot.exchangeIndex(copied.Name); index >= 0 {
		if !shot.exchanges[index].same(copied) {
			return fmt.Errorf("%w: exchange %q is declared twice with different properties", ErrTopology, copied.Name)
		}
		return nil
	}
	shot.exchanges = append(shot.exchanges, copied)
	return nil
}

func (shot *snapshot) addQueue(queue *Queue) error {
	if queue == nil || queue.Name == "" {
		return fmt.Errorf("%w: a queue needs a name", ErrTopology)
	}
	if len(queue.Bindings) > 0 {
		return fmt.Errorf("%w: queue %q has Bindings; use Routes", ErrTopology, queue.Name)
	}
	if err := validArgs("queue", queue.Name, queue.Args); err != nil {
		return err
	}
	for _, dead := range queue.derived {
		if err := shot.addQueue(dead); err != nil {
			return err
		}
	}
	copied := *queue
	copied.Args = maps.Clone(queue.Args)
	copied.Bindings, copied.derived, copied.NoWait = nil, nil, false
	if index := shot.queueIndex(copied.Name); index >= 0 {
		if !shot.queues[index].same(copied) {
			return fmt.Errorf("%w: queue %q is declared twice with different properties", ErrTopology, copied.Name)
		}
		return nil
	}
	shot.queues = append(shot.queues, copied)
	return nil
}

// validArgs fails when args hold a value AMQP cannot encode, so a bad
// argument fails the topology, before any broker call.
func validArgs(kind, name string, args Args) error {
	if err := args.Validate(); err != nil {
		return fmt.Errorf("%w: %s %q: %v", ErrTopology, kind, name, err)
	}
	return nil
}

// order sorts shot into declaration order.
func (shot *snapshot) order() {
	targets := map[string]bool{}
	for _, queue := range shot.queues {
		if target, ok := queue.Args["x-dead-letter-routing-key"].(string); ok && queue.Args["x-dead-letter-exchange"] == "" {
			targets[target] = true
		}
	}
	slices.SortFunc(shot.queues, func(left, right Queue) int {
		if targets[left.Name] != targets[right.Name] {
			// Dead-letter targets first.
			if targets[left.Name] {
				return -1
			}
			return 1
		}
		return cmp.Compare(left.Name, right.Name)
	})
	// A target outside the snapshot is not one of its queues.
	for _, queue := range shot.queues {
		if targets[queue.Name] {
			shot.dead++
		}
	}
	slices.SortFunc(shot.exchanges, func(left, right Exchange) int { return cmp.Compare(left.Name, right.Name) })
	slices.SortFunc(shot.routes, func(left, right Route) int {
		return cmp.Or(cmp.Compare(left.Exchange, right.Exchange), cmp.Compare(left.Queue, right.Queue), cmp.Compare(left.RoutingKey, right.RoutingKey))
	})
}

func (exchange Exchange) same(other Exchange) bool {
	return exchange.Name == other.Name && exchange.Kind == other.Kind && exchange.Durable == other.Durable &&
		exchange.AutoDelete == other.AutoDelete && exchange.Internal == other.Internal && sameArgs(exchange.Args, other.Args)
}

func (queue Queue) same(other Queue) bool {
	return queue.Name == other.Name && queue.Durable == other.Durable && queue.AutoDelete == other.AutoDelete &&
		queue.Exclusive == other.Exclusive && sameArgs(queue.Args, other.Args)
}

func (route Route) same(other Route) bool {
	return route.Exchange == other.Exchange && route.Queue == other.Queue && route.RoutingKey == other.RoutingKey && sameArgs(route.Args, other.Args)
}

// sameArgs reports whether two argument tables hold the same values. An
// integer compares by value whatever its Go type: SetMessageTTL stores an
// int32, a hand-written table often an int, and the broker sees one number.
func sameArgs(left, right Args) bool { return maps.EqualFunc(left, right, sameArg) }

func sameArg(left, right any) bool {
	if number, ok := integer(left); ok {
		other, ok := integer(right)
		return ok && number == other
	}
	switch value := left.(type) {
	case Args:
		other, ok := right.(Args)
		return ok && sameArgs(value, other)
	case []any:
		other, ok := right.([]any)
		return ok && slices.EqualFunc(value, other, sameArg)
	}
	return reflect.DeepEqual(left, right)
}

// integer is value as an int64 when it is an integer that fits one.
func integer(value any) (int64, bool) {
	reflected := reflect.ValueOf(value)
	switch reflected.Kind() {
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		return reflected.Int(), true
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr:
		if unsigned := reflected.Uint(); unsigned <= math.MaxInt64 {
			return int64(unsigned), true
		}
	}
	return 0, false
}
