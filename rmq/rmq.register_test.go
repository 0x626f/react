package rmq

import (
	"context"
	"errors"
	"maps"
	"slices"
	"sync"
	"testing"

	"github.com/0x626f/gioc"
	"github.com/0x626f/react"
	"github.com/0x626f/react/application"
	"github.com/0x626f/react/application/config"
	"github.com/0x626f/react/application/runtime"
	"github.com/rabbitmq/amqp091-go"
)

const (
	reportProducerToken gioc.Token = "ReportsProducer"
	indexConsumerToken  gioc.Token = "DocumentsConsumer"
)

// memoryStore is an empty runtime.IConfigurationStore.
type memoryStore struct{ mu sync.Mutex }

func (store *memoryStore) Load(context.Context, gioc.Token) (config.IConfig, error) { return nil, nil }
func (store *memoryStore) Save(context.Context, gioc.Token, config.IConfig) error   { return nil }

// offline is Register without the connection module, so that the global
// fake broker of compose provides rmq.ServiceToken.
func offline(options *RegisterOptions) *gioc.Module { return register(options, nil) }

// compose builds a graph with broker (nil for none) and the given modules.
func compose(t *testing.T, broker *Service, modules ...*gioc.Module) (*gioc.Container, *gioc.Module, error) {
	t.Helper()
	return composeWith(t, &recordingLifecycle{}, broker, modules...)
}

func composeWith(t *testing.T, lifecycle react.ILifecycle, broker *Service, modules ...*gioc.Module) (*gioc.Container, *gioc.Module, error) {
	t.Helper()
	globals := gioc.NewModule("Globals").Global().Provide(
		gioc.ValueProvider[context.Context](react.ApplicationContextToken, t.Context(), true),
		gioc.ValueProvider(react.ApplicationLifecycleToken, lifecycle, true),
		gioc.ValueProvider(ServiceToken, broker, true),
		runtime.ProvideConfigurationStore(&memoryStore{}),
		runtime.ProvideConfig(runtime.Config()),
	)
	root := gioc.NewModule("Root").Import(slices.Concat([]*gioc.Module{globals, runtime.Register(nil)}, modules)...)
	container := gioc.NewContainer()
	if err := container.AddModules(root); err != nil {
		return nil, nil, err
	}
	return container, root, container.Run()
}

// newReportProducer is a producer with a fixed topology.
func newReportProducer(gioc.Injections) (IProducer, error) {
	return &staticProvider{topology: Topology{
		Exchanges: Exchanges(NewExchange("reports").SetKind("topic").SetDurable(true)),
		Queues:    Queues(NewQueue("reports.process").SetDurable(true)),
		Routes:    Routes(&Route{Exchange: "reports", Queue: "reports.process", RoutingKey: "report.requested"}),
	}}, nil
}

// documentConsumer publishes through the report producer.
type documentConsumer struct {
	scriptedConsumer
	reports IProducer
}

func newDocumentConsumer(values gioc.Injections) (IConsumer, error) {
	values.Require(reportProducerToken)
	consumer := &documentConsumer{reports: gioc.MustResolve[IProducer](reportProducerToken, values)}
	consumer.queue = "documents.index"
	consumer.policy = ConsumerPolicy{Concurrency: 1, Retry: testRetry, DiscardRejected: true}
	consumer.topology = Topology{Queues: Queues(NewQueue("documents.index").SetDurable(true))}
	consumer.handle = func(ctx context.Context, _ Message) (Disposition, error) {
		return Accepted, consumer.reports.Publish(ctx, NewPublication("report.requested", Mandatory, OutcomeMessage{}))
	}
	return consumer, nil
}

func TestRegisterStartsProducersBeforeTheConsumersThatInjectThem(t *testing.T) {
	channel := &fakeChannel{incoming: make(chan amqp091.Delivery)}
	// The consumer is listed first on purpose: the order comes from injection.
	module := offline(Options().WithConsumers(Consumer(indexConsumerToken, gioc.Inject(reportProducerToken), newDocumentConsumer)).WithProducers(Producer(reportProducerToken, nil, newReportProducer)))
	if _, _, err := compose(t, fakeBroker(t, channel), module); err != nil {
		t.Fatal(err)
	}
	want := []string{
		"exchange reports",
		"queue reports.process",
		"route reports>reports.process:report.requested",
		"queue documents.index",
		"consume documents.index",
	}
	if got := channel.declarations(); !slices.Equal(got, want) {
		t.Fatalf("started in the order %v, want %v", got, want)
	}
}

func TestRegisterProducerOnly(t *testing.T) {
	channel := &fakeChannel{}
	module := offline(Options().WithProducers(Producer(reportProducerToken, nil, newReportProducer)))
	container, root, err := compose(t, fakeBroker(t, channel), module)
	if err != nil {
		t.Fatal(err)
	}
	if len(channel.declarations()) != 3 {
		t.Fatalf("declared %v", channel.declarations())
	}
	if _, err = gioc.Get[IProducer](container, reportProducerToken, root); err != nil {
		t.Fatalf("a direct importer cannot inject the producer: %v", err)
	}
}

func TestRegisterConsumerOnlyKeepsTheConsumerPrivate(t *testing.T) {
	channel := &fakeChannel{incoming: make(chan amqp091.Delivery)}
	consumer := func(values gioc.Injections) (IConsumer, error) {
		return jobsConsumer(ConsumerPolicy{Concurrency: 2, Retry: testRetry, DiscardRejected: true}, nil), nil
	}
	module := offline(Options().WithConsumers(Consumer(indexConsumerToken, nil, consumer)))
	container, root, err := compose(t, fakeBroker(t, channel), module)
	if err != nil {
		t.Fatal(err)
	}
	if channel.qos != 2 {
		t.Fatalf("prefetch = %d, want 2", channel.qos)
	}
	if _, err = gioc.Get[IConsumer](container, indexConsumerToken, root); !errors.Is(err, gioc.ErrProviderNotFound) {
		t.Fatalf("resolving the consumer from outside its module = %v, want gioc.ErrProviderNotFound", err)
	}
}

func TestRegisterHoldsProducersAndConsumersOnOneBroker(t *testing.T) {
	channel := &fakeChannel{incoming: make(chan amqp091.Delivery)}
	jobs := func(gioc.Injections) (IConsumer, error) {
		return jobsConsumer(ConsumerPolicy{Concurrency: 1, Retry: testRetry, DiscardRejected: true}, nil), nil
	}
	module := offline(Options().WithProducers(Producer(reportProducerToken, nil, newReportProducer)).WithConsumers(Consumer("JobsConsumer", nil, jobs)))
	broker := fakeBroker(t, channel)
	container, root, err := compose(t, broker, module)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = gioc.Get[IProducer](container, reportProducerToken, root); err != nil {
		t.Fatalf("the registration's producer: %v", err)
	}
	if owners := slices.Sorted(maps.Keys(broker.registry)); !slices.Equal(owners, []string{"JobsConsumer", string(reportProducerToken)}) {
		t.Fatalf("registry owners = %v", owners)
	}
	if !slices.Contains(channel.declarations(), "consume jobs") {
		t.Fatalf("the consumer did not subscribe: %v", channel.declarations())
	}
	statuses := broker.Endpoints()
	if len(statuses) != 2 || statuses[0].Kind != ConsumerEndpoint || statuses[1].Kind != ProducerEndpoint || !statuses[0].Running || !statuses[1].Running {
		t.Fatalf("endpoint statuses = %+v", statuses)
	}
}

// queueSettings is a managed configuration service the source depends on.
type queueSettings struct {
	mu     sync.Mutex
	queues []string
}

type queueList struct{ Queues []string }

func (list *queueList) Validate() error { return nil }

func (settings *queueSettings) Start(context.Context) error { return nil }
func (settings *queueSettings) Stop(context.Context) error  { return nil }
func (settings *queueSettings) Update(_ context.Context, value config.IConfig) (bool, error) {
	list, ok := value.(*queueList)
	if ok {
		settings.mu.Lock()
		settings.queues = slices.Clone(list.Queues)
		settings.mu.Unlock()
	}
	return ok, nil
}

func (settings *queueSettings) current() []string {
	settings.mu.Lock()
	defer settings.mu.Unlock()
	return slices.Clone(settings.queues)
}

func TestRegisterSourceFollowsAManagedUpdateWithoutRebuildingTheGraph(t *testing.T) {
	const settingsToken gioc.Token = "QueueSettings"
	channel := &fakeChannel{incoming: make(chan amqp091.Delivery)}
	settingsProvider := gioc.FactoryProvider(settingsToken, gioc.NewFactory(gioc.Inject(runtime.ConfigurationServiceToken, react.ApplicationContextToken), gioc.Singleton, func(values gioc.Injections) (*queueSettings, error) {
		services := runtime.ResolveConfigurationService(values)
		settings := &queueSettings{queues: []string{"alpha"}}
		if err := services.Register(settingsToken, settings, &queueList{Queues: settings.queues}); err != nil {
			return nil, err
		}
		return settings, services.Start(settingsToken, application.ResolveContext(values))
	}), true)
	source := func(values gioc.Injections) (IConsumerSource, error) {
		settings := gioc.MustResolve[*queueSettings](settingsToken, values)
		return consumerSourceFunc(func(context.Context) ([]IConsumer, error) {
			queues := settings.current()
			consumers := make([]IConsumer, 0, len(queues))
			for _, queue := range queues {
				consumers = append(consumers, &scriptedConsumer{queue: queue, policy: ConsumerPolicy{Concurrency: 1, Retry: testRetry, DiscardRejected: true}, topology: Topology{Queues: Queues(NewQueue(queue))}})
			}
			return consumers, nil
		}), nil
	}
	shared := gioc.NewModule("QueueSettingsModule").Provide(settingsProvider)
	broker := fakeBroker(t, channel)
	module := offline(Options().WithConsumers(ConsumerSource("Sources", gioc.Inject(settingsToken), source))).Import(shared)
	container, root, err := compose(t, broker, shared, module)
	if err != nil {
		t.Fatal(err)
	}
	services, err := gioc.Get[*runtime.ConfigurationService](container, runtime.ConfigurationServiceToken, root)
	if err != nil {
		t.Fatal(err)
	}
	// The user updates the settings; the runtime restarts the dependent
	// source, which enumerates its consumers again.
	if updated, err := services.Update(settingsToken, &queueList{Queues: []string{"beta", "gamma"}}); !updated || err != nil {
		t.Fatalf("Update() = %v, %v", updated, err)
	}
	calls := channel.declarations()
	for _, want := range []string{"consume alpha", "consume beta", "consume gamma"} {
		if !slices.Contains(calls, want) {
			t.Fatalf("%q is missing from %v", want, calls)
		}
	}
	if owners := slices.Sorted(maps.Keys(broker.registry)); !slices.Equal(owners, []string{"Sources[beta]", "Sources[gamma]"}) {
		t.Fatalf("registry owners after the update = %v", owners)
	}
	if status := services.Status("Sources"); status != runtime.Running {
		t.Fatalf("status = %v", status)
	}
}

func TestRegisterSourcesEnumerateEndpointsAtStart(t *testing.T) {
	channel := &fakeChannel{incoming: make(chan amqp091.Delivery)}
	var queues []string
	source := func(gioc.Injections) (IConsumerSource, error) {
		return consumerSourceFunc(func(context.Context) ([]IConsumer, error) {
			consumers := make([]IConsumer, 0, len(queues))
			for _, queue := range queues {
				consumers = append(consumers, &scriptedConsumer{queue: queue, policy: ConsumerPolicy{Concurrency: 1, Retry: testRetry, DiscardRejected: true}, topology: Topology{Queues: Queues(NewQueue(queue))}})
			}
			return consumers, nil
		}), nil
	}
	producers := func(gioc.Injections) (IProducerSource, error) {
		return producerSourceFunc(func(context.Context) ([]IProducer, error) {
			report, err := newReportProducer(nil)
			return []IProducer{report}, err
		}), nil
	}
	queues = []string{"alpha", "beta"}
	module := offline(Options().WithConsumers(ConsumerSource("Sources", nil, source)).WithProducers(ProducerSource("Producers", nil, producers)))
	if _, _, err := compose(t, fakeBroker(t, channel), module); err != nil {
		t.Fatal(err)
	}
	calls := channel.declarations()
	for _, want := range []string{"consume alpha", "consume beta", "exchange reports"} {
		if !slices.Contains(calls, want) {
			t.Fatalf("%q is missing from %v", want, calls)
		}
	}
}

func TestRegisterDrainsConsumersAtShutdownBeforeTheConnectionCloses(t *testing.T) {
	channel := &fakeChannel{incoming: make(chan amqp091.Delivery, 1)}
	acknowledger := newAcknowledger()
	entered, release := make(chan struct{}), make(chan struct{})
	consumer := func(gioc.Injections) (IConsumer, error) {
		return jobsConsumer(ConsumerPolicy{Concurrency: 1, Retry: testRetry, DiscardRejected: true}, func(context.Context, Message) (Disposition, error) {
			close(entered)
			<-release
			return Accepted, nil
		}), nil
	}
	lifecycle := &recordingLifecycle{}
	broker := fakeBroker(t, channel)
	module := offline(Options().WithConsumers(Consumer(indexConsumerToken, nil, consumer)))
	if _, _, err := composeWith(t, lifecycle, broker, module); err != nil {
		t.Fatal(err)
	}
	channel.incoming <- deliveryOf(acknowledger, "busy", 0)
	<-entered
	// The broker's own hook comes after the pre-shutdown hooks; it records
	// what had settled when the connection would close.
	settledBeforeClose := make(chan []string, 1)
	lifecycle.AddHook(func() {
		acknowledger.mu.Lock()
		defer acknowledger.mu.Unlock()
		settledBeforeClose <- slices.Clone(acknowledger.settled)
	})
	shutdown := make(chan struct{})
	go func() {
		_ = lifecycle.Shutdown()
		close(shutdown)
	}()
	close(release)
	<-shutdown
	if got := <-acknowledger.settling; got != "ack" {
		t.Fatalf("the in-flight message settled as %q, want ack", got)
	}
	if last := channel.lastCall(); last != "close" {
		t.Fatalf("the subscription channel was not closed at shutdown: %q", last)
	}
	if status := broker.Endpoints(); len(status) != 1 || status[0].Running || status[0].Accepted != 1 {
		t.Fatalf("endpoint status after shutdown = %+v", status)
	}
	if settled := <-settledBeforeClose; !slices.Equal(settled, []string{"ack"}) {
		t.Fatalf("settled before the connection closed: %v, want [ack]", settled)
	}
}

func TestRegisterSourceMembersThatDisappearLeaveTheRegistry(t *testing.T) {
	channel := &fakeChannel{}
	broker := fakeBroker(t, channel)
	topologies := []Topology{
		{Queues: Queues(NewQueue("alpha").SetDurable(true))},
		{Queues: Queues(NewQueue("beta").SetDurable(true))},
	}
	endpoint := newProducerEndpoint("Producers", broker, true, func(context.Context) ([]IProducer, error) {
		providers := make([]IProducer, 0, len(topologies))
		for _, topology := range topologies {
			providers = append(providers, &staticProvider{topology: topology})
		}
		return providers, nil
	})
	if err := endpoint.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	// After a settings change the source returns one member: beta, now
	// transient. The former member that declared beta durable is gone.
	topologies = []Topology{{Queues: Queues(NewQueue("beta"))}}
	if err := endpoint.Stop(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := endpoint.Start(t.Context()); err != nil {
		t.Fatalf("a restart conflicted with a former member: %v", err)
	}
	if owners := slices.Sorted(maps.Keys(broker.registry)); !slices.Equal(owners, []string{"Producers[0]"}) {
		t.Fatalf("registry owners = %v, want [Producers[0]]", owners)
	}
}

type consumerSourceFunc func(context.Context) ([]IConsumer, error)

func (source consumerSourceFunc) Consumers(ctx context.Context) ([]IConsumer, error) {
	return source(ctx)
}

type producerSourceFunc func(context.Context) ([]IProducer, error)

func (source producerSourceFunc) Producers(ctx context.Context) ([]IProducer, error) {
	return source(ctx)
}

func TestRegisterFailsCompositionForInvalidRegistrations(t *testing.T) {
	nilResult := func(gioc.Injections) (IProducer, error) { return nil, nil }
	failing := func(gioc.Injections) (IProducer, error) { return nil, errors.New("constructor failed") }
	tests := map[string]*RegisterOptions{
		"empty token":     Options().WithProducers(Producer("", nil, newReportProducer)),
		"nil constructor": Options().WithProducers(Producer(reportProducerToken, nil, nil)),
		"nil result":      Options().WithProducers(Producer(reportProducerToken, nil, nilResult)),
		"constructor":     Options().WithProducers(Producer(reportProducerToken, nil, failing)),
		"duplicate token": Options().WithProducers(Producer(reportProducerToken, nil, newReportProducer), Producer(reportProducerToken, nil, newReportProducer)),
		"nil provider":    Options().WithProducers(nil),
		"bracketed token": Options().WithProducers(Producer("reports[eu]", nil, newReportProducer)),
	}
	for name, options := range tests {
		t.Run(name, func(t *testing.T) {
			if _, _, err := compose(t, fakeBroker(t, &fakeChannel{}), offline(options)); err == nil {
				t.Fatal("composition succeeded")
			}
		})
	}
}

func TestRegisterFailsCompositionWithoutABroker(t *testing.T) {
	module := offline(Options().WithProducers(Producer(reportProducerToken, nil, newReportProducer)))
	if _, _, err := compose(t, nil, module); !errors.Is(err, ErrEndpoint) {
		t.Fatalf("composition = %v, want ErrEndpoint", err)
	}
}

func TestRegisterFailsCompositionWhenAnEndpointCannotStart(t *testing.T) {
	refusal := errors.New("precondition failed")
	channel := &fakeChannel{rejected: map[string]error{"exchange reports": refusal}}
	module := offline(Options().WithProducers(Producer(reportProducerToken, nil, newReportProducer)))
	if _, _, err := compose(t, fakeBroker(t, channel), module); !errors.Is(err, refusal) {
		t.Fatalf("composition = %v, want the broker's error", err)
	}
}

func TestRegisterAcceptsOnlyOneRegistrationPerContainer(t *testing.T) {
	first := offline(Options().WithProducers(Producer("A", nil, newReportProducer)))
	second := offline(Options().WithProducers(Producer("B", nil, newReportProducer)))
	if _, _, err := compose(t, fakeBroker(t, &fakeChannel{}), first, second); !errors.Is(err, gioc.ErrDuplicateModule) {
		t.Fatalf("two registrations composed: %v", err)
	}
}

func TestRegisterWithDeferredStartRegistersButDoesNotStart(t *testing.T) {
	channel := &fakeChannel{incoming: make(chan amqp091.Delivery)}
	module := offline(Options().WithDeferredStart().
		WithConsumers(Consumer(indexConsumerToken, gioc.Inject(reportProducerToken), newDocumentConsumer)).
		WithProducers(Producer(reportProducerToken, nil, newReportProducer)))
	container, root, err := compose(t, fakeBroker(t, channel), module)
	if err != nil {
		t.Fatal(err)
	}
	if got := channel.declarations(); len(got) != 0 {
		t.Fatalf("a deferred endpoint declared %v at composition", got)
	}
	services, err := gioc.Get[*runtime.ConfigurationService](container, runtime.ConfigurationServiceToken, root)
	if err != nil {
		t.Fatal(err)
	}
	for _, token := range []gioc.Token{reportProducerToken, indexConsumerToken} {
		if status := services.Status(token); status != runtime.Stopped {
			t.Fatalf("%s is %v after composition, want Stopped", token, status)
		}
	}
	// The application starts the consumer: the producer it injects starts first.
	if err = services.Start(indexConsumerToken, t.Context()); err != nil {
		t.Fatal(err)
	}
	want := []string{
		"exchange reports",
		"queue reports.process",
		"route reports>reports.process:report.requested",
		"queue documents.index",
		"consume documents.index",
	}
	if got := channel.declarations(); !slices.Equal(got, want) {
		t.Fatalf("started in the order %v, want %v", got, want)
	}
	if status := services.Status(reportProducerToken); status != runtime.Running {
		t.Fatalf("the producer is %v, want Running", status)
	}
}

func TestRegisterWithoutDeferredStartStartsEndpoints(t *testing.T) {
	channel := &fakeChannel{}
	module := offline(Options().WithProducers(Producer(reportProducerToken, nil, newReportProducer)))
	container, root, err := compose(t, fakeBroker(t, channel), module)
	if err != nil {
		t.Fatal(err)
	}
	services, err := gioc.Get[*runtime.ConfigurationService](container, runtime.ConfigurationServiceToken, root)
	if err != nil {
		t.Fatal(err)
	}
	if status := services.Status(reportProducerToken); status != runtime.Running {
		t.Fatalf("the producer is %v, want Running", status)
	}
}
