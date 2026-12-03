package rmq

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/0x626f/react/application"
	"github.com/rabbitmq/amqp091-go"
)

func TestConsumerRetriesWithDelayThenDeadLetters(t *testing.T) {
	service := integrationBroker(t)
	queue := uniqueName("react-retry")
	deleteLater(t, service, []string{queue, queue + ".dlq", queue + ".retry"}, nil)

	var calls atomic.Int32
	consumer := &scriptedConsumer{
		queue:    queue,
		policy:   ConsumerPolicy{Concurrency: 1, Retry: RetryPolicy{Budget: 2, Delay: 50 * time.Millisecond, MaxDelay: 200 * time.Millisecond}},
		topology: Topology{Queues: Queues(NewQueue(queue).SetDurable(true).WithDeadLetterQueue())},
		handle: func(context.Context, Message) (Disposition, error) {
			calls.Add(1)
			return Retrying, errors.New("not yet")
		},
	}
	endpoint := newConsumerEndpoint("retry", service, t.Context(), false, func(context.Context) ([]IConsumer, error) { return []IConsumer{consumer}, nil })
	if err := endpoint.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	defer endpoint.Stop(context.Background())

	err := PublishConfirmed(t.Context(), service, "", NewPublication(queue, Mandatory, amqp091.Publishing{MessageId: "m1", DeliveryMode: amqp091.Persistent, Body: []byte("x")}))
	if err != nil {
		t.Fatal(err)
	}
	waitFor(t, "the message in the dead-letter queue", func() bool {
		channel, err := service.ChannelContext(t.Context())
		if err != nil {
			return false
		}
		defer channel.Close()
		inspected, err := channel.QueueInspect(queue + ".dlq")
		return err == nil && inspected.Messages == 1
	})
	if got := calls.Load(); got != 3 {
		t.Fatalf("handler ran %d times, want 1 delivery and 2 retries", got)
	}
	channel, err := service.ChannelContext(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer channel.Close()
	dead, ok, err := channel.Get(queue+".dlq", true)
	if err != nil || !ok || dead.MessageId != "m1" || readPositiveInt(dead.Headers[RetryCountHeader]) != 2 {
		t.Fatalf("dead letter: ok %v err %v id %q headers %v", ok, err, dead.MessageId, dead.Headers)
	}
}

func TestConsumerRetriesAtOnceThroughACountedCopy(t *testing.T) {
	service := integrationBroker(t)
	queue := uniqueName("react-requeue")
	deleteLater(t, service, []string{queue, queue + ".dlq"}, nil)

	seen := make(chan int, 8)
	consumer := &scriptedConsumer{
		queue:    queue,
		policy:   ConsumerPolicy{Concurrency: 1, Retry: RetryPolicy{Budget: 2}},
		topology: Topology{Queues: Queues(NewQueue(queue).SetDurable(true).WithDeadLetterQueue())},
		handle: func(_ context.Context, message Message) (Disposition, error) {
			seen <- message.RetryCount
			return Retrying, nil
		},
	}
	endpoint := newConsumerEndpoint("requeue", service, t.Context(), false, func(context.Context) ([]IConsumer, error) { return []IConsumer{consumer}, nil })
	if err := endpoint.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	defer endpoint.Stop(context.Background())
	if err := PublishConfirmed(t.Context(), service, "", NewPublication(queue, Mandatory, amqp091.Publishing{MessageId: "m1", Body: []byte("x")})); err != nil {
		t.Fatal(err)
	}
	for want := range 3 {
		select {
		case got := <-seen:
			if got != want {
				t.Fatalf("attempt %d saw retry count %d", want, got)
			}
		case <-time.After(15 * time.Second):
			t.Fatalf("attempt %d never arrived", want)
		}
	}
	waitFor(t, "the endpoint to count the dead letter", func() bool {
		status := service.Endpoints()
		return len(status) == 1 && status[0].Rejected == 1 && status[0].Retried == 2
	})
}

func TestConsumerDrainsAndPublishesAfterTheApplicationContextEnds(t *testing.T) {
	signal, raise := context.WithCancel(context.Background())
	defer raise()
	service := integrationBroker(t, func(options *application.RegisterOptions) *application.RegisterOptions {
		return options.WithContext(signal)
	})
	queue, reports := uniqueName("react-drain"), uniqueName("react-drain-reports")
	deleteLater(t, service, []string{queue, reports}, nil)
	if err := service.Declare(t.Context(), "reports", Topology{Queues: Queues(NewQueue(reports).SetDurable(true))}); err != nil {
		t.Fatal(err)
	}
	entered, release := make(chan struct{}), make(chan struct{})
	published := make(chan error, 1)
	consumer := &scriptedConsumer{
		queue:    queue,
		policy:   ConsumerPolicy{Concurrency: 1, DrainTimeout: 10 * time.Second, Retry: testRetry, DiscardRejected: true},
		topology: Topology{Queues: Queues(NewQueue(queue).SetDurable(true))},
		handle: func(ctx context.Context, _ Message) (Disposition, error) {
			close(entered)
			<-release
			err := PublishConfirmed(ctx, service, "", NewPublication(reports, Mandatory, amqp091.Publishing{Body: []byte("report")}))
			published <- err
			return Accepted, err
		},
	}
	appCtx, cancelApp := context.WithCancel(signal)
	defer cancelApp()
	endpoint := newConsumerEndpoint("drain", service, appCtx, false, func(context.Context) ([]IConsumer, error) { return []IConsumer{consumer}, nil })
	if err := endpoint.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := PublishConfirmed(t.Context(), service, "", NewPublication(queue, Mandatory, amqp091.Publishing{Body: []byte("job")})); err != nil {
		t.Fatal(err)
	}
	<-entered
	// A signal ends the application context before any shutdown hook runs;
	// the pre-shutdown hook then stops the endpoint.
	raise()
	stopped := make(chan error, 1)
	go func() { stopped <- endpoint.Stop(context.Background()) }()
	close(release)
	if err := <-published; err != nil {
		t.Fatalf("a draining handler could not publish: %v", err)
	}
	if err := <-stopped; err != nil {
		t.Fatal(err)
	}
}

func TestServiceEndsWithTheApplicationWhenShutdownHooksAreDisabled(t *testing.T) {
	signal, raise := context.WithCancel(context.Background())
	defer raise()
	service := integrationBroker(t, func(options *application.RegisterOptions) *application.RegisterOptions {
		return options.WithContext(signal).WithShutdownHooks(false)
	})
	if err := service.Ctx.Err(); err != nil {
		t.Fatalf("the service ended early: %v", err)
	}
	raise()
	select {
	case <-service.Ctx.Done():
	case <-time.After(5 * time.Second):
		t.Fatal("the service outlived the application without shutdown hooks")
	}
}
