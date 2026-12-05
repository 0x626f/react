package rmq

import (
	"context"
	"errors"
	"fmt"
	"net"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/0x626f/gioc"
	"github.com/0x626f/react"
	"github.com/0x626f/react/application"
	"github.com/0x626f/react/observability"
	"github.com/rabbitmq/amqp091-go"
)

// recordingLogger is a react.ILogger that keeps error and warning records.
type recordingLogger struct {
	mu       sync.Mutex
	errors   []string
	warnings []string
}

func (logger *recordingLogger) record(msg string, args ...any) {
	logger.mu.Lock()
	defer logger.mu.Unlock()
	logger.errors = append(logger.errors, fmt.Sprintf(msg, args...))
}
func (logger *recordingLogger) Log(string, ...any)   {}
func (logger *recordingLogger) Trace(string, ...any) {}
func (logger *recordingLogger) Debug(string, ...any) {}
func (logger *recordingLogger) Info(string, ...any)  {}
func (logger *recordingLogger) Warning(msg string, args ...any) {
	logger.mu.Lock()
	defer logger.mu.Unlock()
	logger.warnings = append(logger.warnings, fmt.Sprintf(msg, args...))
}
func (logger *recordingLogger) Error(msg string, args ...any) { logger.record(msg, args...) }
func (logger *recordingLogger) Fatal(msg string, args ...any) { logger.record(msg, args...) }
func (logger *recordingLogger) Panic(msg string, args ...any) { logger.record(msg, args...) }
func (logger *recordingLogger) logged() []string {
	logger.mu.Lock()
	defer logger.mu.Unlock()
	return slices.Clone(logger.errors)
}
func (logger *recordingLogger) warned() []string {
	logger.mu.Lock()
	defer logger.mu.Unlock()
	return slices.Clone(logger.warnings)
}

func TestModuleConfigValidate(t *testing.T) {
	valid := ModuleConfig{Host: "broker", Port: 5671, User: "app", Password: "secret", VirtualHost: "operator", TLS: true, RetryDelay: react.Duration(time.Second)}
	if err := valid.Validate(); err != nil {
		t.Fatal(err)
	}
	if err := (&ModuleConfig{URL: "amqps://app:secret@broker:5671/operator"}).Validate(); err != nil {
		t.Fatal(err)
	}
	for field, change := range map[string]func(*ModuleConfig){
		"url":                  func(config *ModuleConfig) { config.URL = "amqp://broker" },
		"host":                 func(config *ModuleConfig) { config.Host = "" },
		"port":                 func(config *ModuleConfig) { config.Port = 0 },
		"password":             func(config *ModuleConfig) { config.Password = "" },
		"dialTimeout":          func(config *ModuleConfig) { config.DialTimeout = -1 },
		"retryDelay":           func(config *ModuleConfig) { config.RetryDelay = -1 },
		"maxRetryDelay":        func(config *ModuleConfig) { config.MaxRetryDelay = react.Duration(time.Millisecond) },
		"startupTimeout":       func(config *ModuleConfig) { config.StartupTimeout = -1 },
		"topologyTimeout":      func(config *ModuleConfig) { config.TopologyTimeout = -1 },
		"idleConfirmChannels":  func(config *ModuleConfig) { config.IdleConfirmChannels = -1 },
		"maxConfirmChannels":   func(config *ModuleConfig) { config.MaxConfirmChannels, config.IdleConfirmChannels = 2, 3 },
		"slowHandlerThreshold": func(config *ModuleConfig) { config.SlowHandlerThreshold = -1 },
		"keyFile":              func(config *ModuleConfig) { config.CertFile = "client.pem" },
		"externalAuth":         func(config *ModuleConfig) { config.ExternalAuth = true },
		"tls":                  func(config *ModuleConfig) { config.TLS, config.CAFile = false, "ca.pem" },
	} {
		config := valid
		change(&config)
		err := config.Validate()
		var invalid *react.FieldError
		if !errors.Is(err, ErrConfig) || !errors.As(err, &invalid) || invalid.Field != field {
			t.Errorf("%s: %v", field, err)
		}
	}
	uri, err := valid.URI()
	if err != nil || uri != "amqps://app:secret@broker:5671/operator" {
		t.Fatalf("uri %q: %v", uri, err)
	}
}

func TestDialIsBoundedByTheTimeout(t *testing.T) {
	// A listener that accepts and never answers the AMQP handshake.
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	go func() {
		for {
			connection, err := listener.Accept()
			if err != nil {
				return
			}
			defer connection.Close()
		}
	}()
	port := listener.Addr().(*net.TCPAddr).Port
	started := time.Now()
	config := &ModuleConfig{Host: "127.0.0.1", Port: port, DialTimeout: react.Duration(200 * time.Millisecond)}
	if _, err = Dial(context.Background(), config); err == nil {
		t.Fatal("a silent broker was accepted")
	}
	if elapsed := time.Since(started); elapsed > 3*time.Second {
		t.Fatalf("dial took %v", elapsed)
	}
	if err = Probe(context.Background(), config); err == nil {
		t.Fatal("a silent broker was healthy")
	}
}

func build(t *testing.T, config *ModuleConfig, logger react.ILogger) (*gioc.Container, error) {
	t.Helper()
	values := gioc.NewModule("RmqTestValues").Global().Provide(
		gioc.ValueProvider(ModuleConfigToken, config, true),
		gioc.ValueProvider(react.LoggerToken, logger, true),
		application.ProvideConfig(application.Config().WithName("test")),
		observability.ProvideConfig(observability.Config()),
	)
	container := gioc.NewContainer()
	if err := container.AddModules(values, application.Register(nil), observability.Register(), gioc.NewModule("TestIdentity").Global().Provide(gioc.ValueProvider(react.ApplicationIdToken, (*string)(nil), true)), Register(Options())); err != nil {
		t.Fatal(err)
	}
	return container, container.Run()
}

func TestWithoutConfigTheApplicationRunsWithoutRabbitMQ(t *testing.T) {
	container, err := build(t, nil, &recordingLogger{})
	if err != nil {
		t.Fatal(err)
	}
	if service, err := gioc.Get[*Service](container, ServiceToken); err != nil || service != nil {
		t.Fatalf("service %v: %v", service, err)
	}
}

func TestAFailedConnectionIsLoggedWithoutCredentials(t *testing.T) {
	logger := &recordingLogger{}
	config := &ModuleConfig{Host: "127.0.0.1", Port: 1, User: "app", Password: "top-secret", DialTimeout: react.Duration(time.Second), StartupTimeout: react.Duration(100 * time.Millisecond)}
	if _, err := build(t, config, logger); err == nil {
		t.Fatal("an unreachable broker was accepted")
	}
	logged := logger.logged()
	if len(logged) != 1 || !strings.Contains(logged[0], "RabbitMQ connection failed") || strings.Contains(logged[0], "top-secret") {
		t.Fatalf("logged %v", logged)
	}
}

func TestWithDeadLetterQueue(t *testing.T) {
	queue := NewQueue("orders").SetDurable(true).WithDeadLetterQueue()
	dead := queue.DeadLetterQueues()
	if len(dead) != 1 || dead[0].Name != "orders.dlq" || !dead[0].Durable || queue.Args["x-dead-letter-exchange"] != "" || queue.Args["x-dead-letter-routing-key"] != "orders.dlq" {
		t.Fatalf("queue %+v dead letters %+v", queue, dead)
	}
	if NewQueue("orders").WithDeadLetterQueue(".failed").DeadLetterQueues()[0].Name != "orders.failed" {
		t.Fatal("suffix ignored")
	}
}

// confirmChannel fakes publisher confirms on top of plainChannel.
type confirmChannel struct {
	plainChannel
	confirmErr error
	returned   bool
	mandatory  bool
}

func (channel *confirmChannel) Confirm(bool) error { return channel.confirmErr }
func (channel *confirmChannel) NotifyReturn(returns chan amqp091.Return) chan amqp091.Return {
	if channel.returned {
		returns <- amqp091.Return{ReplyCode: 312}
	}
	return returns
}
func (channel *confirmChannel) PublishWithDeferredConfirmWithContext(_ context.Context, _, _ string, mandatory, _ bool, _ amqp091.Publishing) (*amqp091.DeferredConfirmation, error) {
	channel.mandatory = mandatory
	return &amqp091.DeferredConfirmation{}, nil
}

func TestPublishConfirmedReportsUnroutableAndUnsupported(t *testing.T) {
	if _, err := confirmMode(&plainChannel{}); !errors.Is(err, ErrConfirmUnsupported) {
		t.Fatalf("plain channel: %v", err)
	}
	failure := errors.New("confirm refused")
	if _, err := confirmMode(&confirmChannel{confirmErr: failure}); !errors.Is(err, failure) {
		t.Fatalf("confirm error: %v", err)
	}
}

func TestPublishConfirmedHonorsTheRouting(t *testing.T) {
	for routing, mandatory := range map[Routing]bool{Mandatory: true, Discardable: false} {
		t.Run(strconv.Itoa(int(routing)), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				// The fake never confirms, so the publish ends at the
				// deadline, after the flag reached the channel.
				channel := &confirmChannel{}
				ctx, cancel := context.WithTimeout(t.Context(), time.Second)
				defer cancel()
				confirming, err := confirmMode(channel)
				if err != nil {
					t.Fatal(err)
				}
				if err = confirming.publish(ctx, "x", NewPublication("x", routing, OutcomeMessage{})); !errors.Is(err, context.DeadlineExceeded) {
					t.Fatalf("publish() = %v", err)
				}
				if channel.mandatory != mandatory {
					t.Fatalf("published mandatory = %v, want %v", channel.mandatory, mandatory)
				}
			})
		})
	}
}

func TestAPublicationWithoutRoutingIsRefused(t *testing.T) {
	service := fakeBroker(t, &fakeChannel{})
	for name, publication := range map[string]*Publication{
		"nil":             nil,
		"no routing":      {Destination: "x"},
		"unknown routing": NewPublication("x", Discardable+1, OutcomeMessage{}),
	} {
		t.Run(name, func(t *testing.T) {
			if err := PublishConfirmed(t.Context(), service, "", publication); !errors.Is(err, ErrPublication) {
				t.Fatalf("PublishConfirmed() = %v, want ErrPublication", err)
			}
		})
	}
}

func TestConfirmPoolReusesSettledOpenChannelsOnly(t *testing.T) {
	service := fakeBroker(t, nil)
	opened := 0
	service.open = func() (IChannel, error) {
		opened++
		return &confirmChannel{}, nil
	}
	take := func() *confirmed {
		t.Helper()
		channel, err := service.confirms.take(t.Context(), service)
		if err != nil {
			t.Fatal(err)
		}
		return channel
	}
	first := take()
	service.confirms.give(first, ErrUnroutable, DefaultIdleConfirmChannels)
	if again := take(); again != first || opened != 1 {
		t.Fatalf("a settled channel was not reused: opened %d", opened)
	}
	service.confirms.give(first, context.DeadlineExceeded, DefaultIdleConfirmChannels)
	if !first.channel.IsClosed() {
		t.Fatal("a channel with a pending confirmation was kept")
	}
	if take(); opened != 2 {
		t.Fatalf("opened %d channels, want a new one after a timeout", opened)
	}
	lost := take()
	service.confirms.give(lost, nil, DefaultIdleConfirmChannels)
	_ = lost.channel.Close()
	if take(); opened != 4 {
		t.Fatalf("opened %d channels, want a new one for a closed idle one", opened)
	}
	service.Config = &ModuleConfig{IdleConfirmChannels: 3}
	busy := make([]*confirmed, 0, 7)
	for range cap(busy) {
		busy = append(busy, take())
	}
	for _, channel := range busy {
		service.confirms.give(channel, nil, service.config().idleConfirmChannels())
	}
	if idle := len(service.confirms.idle); idle != 3 {
		t.Fatalf("kept %d idle channels, want the configured 3", idle)
	}
}

func TestWasReturnedIgnoresAClosedListener(t *testing.T) {
	returned := make(chan amqp091.Return, 1)
	if wasReturned(returned) {
		t.Fatal("an empty listener reported a return")
	}
	returned <- amqp091.Return{ReplyCode: 312}
	if !wasReturned(returned) {
		t.Fatal("a return was missed")
	}
	// amqp091 closes the listener when the connection drops after the ack.
	close(returned)
	if wasReturned(returned) {
		t.Fatal("a closed listener reported a return")
	}
}

func TestWaitReadyGivesUpWhenTheApplicationEndsWhileTheBrokerIsDown(t *testing.T) {
	application, end := context.WithCancel(t.Context())
	service := &Service{ready: make(chan struct{}), application: application}
	service.Ctx = t.Context()
	end()
	if err := service.WaitReady(t.Context()); !errors.Is(err, context.Canceled) {
		t.Fatalf("WaitReady() = %v, want context.Canceled", err)
	}
	ready := make(chan struct{})
	close(ready)
	service.ready = ready
	if err := service.WaitReady(t.Context()); err != nil {
		t.Fatalf("a ready connection was refused at shutdown: %v", err)
	}
}
