package rmq

import (
	"context"
	"errors"
	"fmt"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/0x626f/gioc"
	"github.com/0x626f/react"
	"github.com/0x626f/react/application"
	"github.com/0x626f/react/observability"
	"github.com/rabbitmq/amqp091-go"
)

// recordingLogger is a react.ILogger that keeps error records.
type recordingLogger struct {
	mu     sync.Mutex
	errors []string
}

func (logger *recordingLogger) record(msg string, args ...any) {
	logger.mu.Lock()
	defer logger.mu.Unlock()
	logger.errors = append(logger.errors, fmt.Sprintf(msg, args...))
}
func (logger *recordingLogger) Log(string, ...any)            {}
func (logger *recordingLogger) Trace(string, ...any)          {}
func (logger *recordingLogger) Debug(string, ...any)          {}
func (logger *recordingLogger) Info(string, ...any)           {}
func (logger *recordingLogger) Warning(string, ...any)        {}
func (logger *recordingLogger) Error(msg string, args ...any) { logger.record(msg, args...) }
func (logger *recordingLogger) Fatal(msg string, args ...any) { logger.record(msg, args...) }
func (logger *recordingLogger) Panic(msg string, args ...any) { logger.record(msg, args...) }
func (logger *recordingLogger) logged() []string {
	logger.mu.Lock()
	defer logger.mu.Unlock()
	return append([]string(nil), logger.errors...)
}

func TestModuleConfigValidate(t *testing.T) {
	valid := ModuleConfig{Host: "broker", Port: 5671, User: "app", Password: "secret", VirtualHost: "operator", TLS: true, RetryCount: 3}
	if err := valid.Validate(); err != nil {
		t.Fatal(err)
	}
	if err := (&ModuleConfig{URL: "amqps://app:secret@broker:5671/operator"}).Validate(); err != nil {
		t.Fatal(err)
	}
	for field, change := range map[string]func(*ModuleConfig){
		"url":         func(config *ModuleConfig) { config.URL = "amqp://broker" },
		"host":        func(config *ModuleConfig) { config.Host = "" },
		"port":        func(config *ModuleConfig) { config.Port = 0 },
		"password":    func(config *ModuleConfig) { config.Password = "" },
		"dialTimeout": func(config *ModuleConfig) { config.DialTimeout = -1 },
		"retryCount":  func(config *ModuleConfig) { config.RetryCount = -1 },
		"retryDelay":  func(config *ModuleConfig) { config.RetryDelay = -1 },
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
	)
	container := gioc.NewContainer()
	if err := container.AddModules(values, application.ContextModule(application.ContextConfig{EnableShutDownHooks: true}), observability.ServiceModule(observability.Config{}), gioc.NewModule("TestIdentity").Global().Provide(gioc.ValueProvider(react.ApplicationNameToken, "test", true), gioc.ValueProvider(react.ApplicationIdToken, (*string)(nil), true)), Module()); err != nil {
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
	if consumer, err := gioc.Get[*ConsumerService](container, ConsumerServiceToken); err != nil || consumer != nil {
		t.Fatalf("consumer %v: %v", consumer, err)
	}
	if producer, err := gioc.Get[*ProducerService](container, ProducerServiceToken); err != nil || producer != nil {
		t.Fatalf("producer %v: %v", producer, err)
	}
	if Module() == Module() {
		t.Fatal("Module returned a shared module")
	}
}

func TestAFailedConnectionIsLoggedWithoutCredentials(t *testing.T) {
	logger := &recordingLogger{}
	config := &ModuleConfig{Host: "127.0.0.1", Port: 1, User: "app", Password: "top-secret", DialTimeout: react.Duration(time.Second)}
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

// confirmChannel fakes publisher confirms on top of blockingPublishChannel.
type confirmChannel struct {
	blockingPublishChannel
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
	return nil, nil
}

func TestPublishConfirmedReportsUnroutableAndUnsupported(t *testing.T) {
	if err := publishConfirmed(context.Background(), &blockingPublishChannel{}, "x", &Publication{}); !errors.Is(err, ErrConfirmUnsupported) {
		t.Fatalf("plain channel: %v", err)
	}
	failure := errors.New("confirm refused")
	if err := publishConfirmed(context.Background(), &confirmChannel{confirmErr: failure}, "x", &Publication{}); !errors.Is(err, failure) {
		t.Fatalf("confirm error: %v", err)
	}
}
