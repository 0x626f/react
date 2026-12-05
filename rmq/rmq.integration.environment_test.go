package rmq

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/0x626f/gioc"
	"github.com/0x626f/react"
	"github.com/0x626f/react/application"
	"github.com/0x626f/react/observability"
)

func requireRmqIntegrationURL(t testing.TB) string {
	t.Helper()
	const variable = "RMQ_TEST_URL"
	if value := os.Getenv(variable); value != "" {
		return value
	}
	if os.Getenv("REACT_REQUIRE_INTEGRATION") == "1" {
		t.Fatalf("%s not set while integration tests are required", variable)
	}
	t.Skipf("%s not set; skipping RabbitMQ integration test", variable)
	return ""
}

// integrationBroker builds a *Service against RMQ_TEST_URL. configure adjusts
// the application options, for example WithContext(parent) so that
// cancelling parent acts as a signal.
func integrationBroker(t *testing.T, configure ...func(*application.RegisterOptions) *application.RegisterOptions) *Service {
	t.Helper()
	config := moduleConfigFromURL(t, requireRmqIntegrationURL(t))
	options := application.Options()
	for _, apply := range configure {
		options = apply(options)
	}
	values := gioc.NewModule("RmqTestValues").Global().Provide(
		gioc.ValueProvider(ModuleConfigToken, config, true),
		gioc.ValueProvider(react.LoggerToken, react.ILogger(&recordingLogger{}), true),
		application.ProvideConfig(application.Config().WithName("test")),
		observability.ProvideConfig(observability.Config()),
	)
	container := gioc.NewContainer()
	identity := gioc.NewModule("TestIdentity").Global().Provide(gioc.ValueProvider(react.ApplicationIdToken, (*string)(nil), true))
	if err := container.AddModules(values, application.Register(options), observability.Register(), identity, Register(Options())); err != nil {
		t.Fatal(err)
	}
	if err := container.Run(); err != nil {
		t.Fatal(err)
	}
	lifecycle, err := gioc.Get[react.ILifecycle](container, react.ApplicationLifecycleToken)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = lifecycle.Shutdown() })
	service, err := gioc.Get[*Service](container, ServiceToken)
	if err != nil {
		t.Fatal(err)
	}
	return service
}

func uniqueName(prefix string) string { return fmt.Sprintf("%s-%d", prefix, time.Now().UnixNano()) }

// deleteLater removes queues and exchanges the test declared.
func deleteLater(t *testing.T, service *Service, queues []string, exchanges []string) {
	t.Helper()
	t.Cleanup(func() {
		channel, err := service.Channel(context.Background())
		if err != nil {
			return
		}
		defer channel.Close()
		for _, queue := range queues {
			_, _ = channel.QueueDelete(queue, false, false, false)
		}
		if deleter, ok := channel.(interface {
			ExchangeDelete(string, bool, bool) error
		}); ok {
			for _, exchange := range exchanges {
				_ = deleter.ExchangeDelete(exchange, false, false)
			}
		}
	})
}

// waitFor checks condition on every tick until it holds or 15 seconds pass:
// the broker settles asynchronously and offers no event to wait on.
func waitFor(t *testing.T, what string, condition func() bool) {
	t.Helper()
	deadline := time.NewTimer(15 * time.Second)
	defer deadline.Stop()
	ticker := time.NewTicker(20 * time.Millisecond)
	defer ticker.Stop()
	for !condition() {
		select {
		case <-deadline.C:
			t.Fatalf("timed out waiting for %s", what)
		case <-ticker.C:
		}
	}
}
