package rmq

import (
	"context"
	"errors"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/0x626f/author"
	"github.com/0x626f/gioc"
	"github.com/0x626f/react"
	"github.com/0x626f/react/application"
	"github.com/0x626f/react/observability"
	"github.com/0x626f/react/outbox"
	reactrmq "github.com/0x626f/react/rmq"
	"github.com/rabbitmq/amqp091-go"
)

func TestConfigValidate(t *testing.T) {
	if err := (&Config{Routes: map[string]Route{"orders": {}}}).Validate(); err != nil {
		t.Fatal(err)
	}
	for _, config := range []*Config{nil, {}, {Routes: map[string]Route{"": {}}}} {
		if err := config.Validate(); !errors.Is(err, ErrConfig) {
			t.Fatalf("%+v: %v", config, err)
		}
	}
}

func TestPublicationCarriesTheRecord(t *testing.T) {
	record := outbox.Record{ID: "id-1", MessageType: "ORDER_PLACED", Headers: map[string]string{"content-type": "text/plain", "trace": "t-1"}, Payload: []byte("body")}
	built := publication(Route{}, record)
	message := built.Message
	if built.Destination != "ORDER_PLACED" || message.MessageId != "id-1" || message.Type != "ORDER_PLACED" || message.ContentType != "text/plain" || message.DeliveryMode != amqp091.Persistent || message.Headers["trace"] != "t-1" || string(message.Body) != "body" {
		t.Fatalf("publication %+v", built)
	}
	if publication(Route{RoutingKey: "orders.placed"}, outbox.Record{}).Destination != "orders.placed" || publication(Route{}, outbox.Record{}).Message.ContentType != "application/json" {
		t.Fatal("route key or default content type ignored")
	}
}

func TestUnroutedDestinationIsTerminal(t *testing.T) {
	sink := &Sink{routes: map[string]Route{"orders": {}}}
	err := sink.Deliver(context.Background(), outbox.Record{Destination: "payments"})
	if outbox.DefaultErrorClassifier().Classify(err) != outbox.OutcomeTerminal {
		t.Fatalf("unrouted destination: %v", err)
	}
	if got := (&Sink{routes: map[string]Route{"b": {}, "a": {}}}).Destinations(); len(got) != 2 || got[0] != "a" {
		t.Fatalf("destinations %v", got)
	}
}

func container(t *testing.T, config *reactrmq.ModuleConfig, routes Config) *gioc.Container {
	t.Helper()
	values := gioc.NewModule("OutboxRmqTestValues").Global().Provide(
		gioc.ValueProvider(reactrmq.ModuleConfigToken, config, true),
		gioc.ValueProvider(react.LoggerConfigToken, &observability.LoggerConfig{Level: author.NONE}, true),
	)
	built := gioc.NewContainer()
	if err := built.AddModules(values, application.ContextModule(application.ContextConfig{EnableShutDownHooks: true}), observability.Module(observability.Config{}), gioc.NewModule("TestIdentity").Global().Provide(gioc.ValueProvider(react.ApplicationNameToken, "test", true), gioc.ValueProvider(react.ApplicationIdToken, (*string)(nil), true)), reactrmq.Module(), Module(routes)); err != nil {
		t.Fatal(err)
	}
	if err := built.Run(); err != nil {
		t.Fatal(err)
	}
	lifecycle, _ := gioc.Get[react.ILifecycle](built, react.ApplicationLifecycleToken)
	t.Cleanup(lifecycle.Shutdown)
	return built
}

func TestWithoutRabbitMQThereIsNoSink(t *testing.T) {
	sink, err := gioc.Get[*Sink](container(t, nil, Config{Routes: map[string]Route{"orders": {}}}), SinkToken)
	if err != nil || sink != nil {
		t.Fatalf("sink %v: %v", sink, err)
	}
}

func TestIntegrationSinkDeliversConfirmed(t *testing.T) {
	rawURL := os.Getenv("RMQ_TEST_URL")
	if rawURL == "" {
		if os.Getenv("REACT_REQUIRE_INTEGRATION") == "1" {
			t.Fatal("RMQ_TEST_URL not set while integration tests are required")
		}
		t.Skip("RMQ_TEST_URL not set; skipping RabbitMQ integration test")
	}
	queue := fmt.Sprintf("outbox-rmq-test-%d", time.Now().UnixNano())
	built := container(t, &reactrmq.ModuleConfig{URL: rawURL}, Config{Routes: map[string]Route{
		"orders":   {RoutingKey: queue},
		"audit":    {RoutingKey: queue + ".absent", Optional: true},
		"payments": {RoutingKey: queue + ".absent"},
	}})
	service, _ := gioc.Get[*reactrmq.Service](built, reactrmq.ServiceToken)
	if _, err := service.CreateQueues(reactrmq.NewQueue(queue).SetDurable(true)); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if channel, err := service.ChannelContext(context.Background()); err == nil {
			_, _ = channel.QueueDelete(queue, false, false, false)
			_ = channel.Close()
		}
	})
	sink, err := gioc.Get[*Sink](built, SinkToken)
	if err != nil || sink == nil {
		t.Fatalf("sink %v: %v", sink, err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	if err := sink.Deliver(ctx, outbox.Record{ID: "id-1", Destination: "orders", MessageType: "ORDER_PLACED", Payload: []byte(`{}`)}); err != nil {
		t.Fatalf("deliver: %v", err)
	}
	if err := sink.Deliver(ctx, outbox.Record{ID: "id-2", Destination: "audit", MessageType: "AUDIT"}); err != nil {
		t.Fatalf("optional unroutable: %v", err)
	}
	err = sink.Deliver(ctx, outbox.Record{ID: "id-3", Destination: "payments", MessageType: "PAYMENT"})
	if !errors.Is(err, reactrmq.ErrUnroutable) || outbox.DefaultErrorClassifier().Classify(err) != outbox.OutcomeRetryable {
		t.Fatalf("unroutable: %v", err)
	}
	channel, err := service.ChannelContext(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer channel.Close()
	delivery, ok, err := channel.Get(queue, true)
	if err != nil || !ok || delivery.MessageId != "id-1" || delivery.Type != "ORDER_PLACED" {
		t.Fatalf("delivered %+v %v %v", delivery, ok, err)
	}
}
