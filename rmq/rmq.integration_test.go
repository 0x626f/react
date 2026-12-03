package rmq

import (
	"context"
	"errors"
	"net"
	neturl "net/url"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/0x626f/react"
	"github.com/rabbitmq/amqp091-go"
)

func moduleConfigFromURL(t *testing.T, rawURL string) *ModuleConfig {
	t.Helper()

	parsed, err := neturl.Parse(rawURL)
	if err != nil {
		t.Fatalf("parse RMQ_TEST_URL: %v", err)
	}
	if parsed.Scheme != "amqp" {
		t.Fatalf("RMQ_TEST_URL scheme = %q, want amqp", parsed.Scheme)
	}

	host := parsed.Hostname()
	port := 5672
	if parsed.Port() != "" {
		port, err = strconv.Atoi(parsed.Port())
		if err != nil {
			t.Fatalf("parse RMQ_TEST_URL port: %v", err)
		}
	}

	if ip := net.ParseIP(host); ip != nil {
		host = ip.String()
	}

	config := &ModuleConfig{
		Host:       host,
		Port:       port,
		RetryCount: 3,
		RetryDelay: react.Duration(50 * time.Millisecond),
	}
	if parsed.User != nil {
		config.User = parsed.User.Username()
		config.Password, _ = parsed.User.Password()
	}
	if parsed.Path != "" {
		config.VirtualHost = strings.TrimPrefix(parsed.Path, "/")
	}

	return config
}

func TestModuleConfigFromURLVirtualHost(t *testing.T) {
	tests := []struct {
		name            string
		rawURL          string
		wantVirtualHost string
	}{
		{
			name:            "absent path",
			rawURL:          "amqp://guest:guest@localhost:5672",
			wantVirtualHost: "",
		},
		{
			name:            "named virtual host",
			rawURL:          "amqp://guest:guest@localhost:5672/operator",
			wantVirtualHost: "operator",
		},
		{
			name:            "encoded root virtual host",
			rawURL:          "amqp://guest:guest@localhost:5672/%2F",
			wantVirtualHost: "/",
		},
		{
			name:            "encoded slash in virtual host",
			rawURL:          "amqp://guest:guest@localhost:5672/team%2Fblue",
			wantVirtualHost: "team/blue",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			config := moduleConfigFromURL(t, test.rawURL)
			if config.VirtualHost != test.wantVirtualHost {
				t.Fatalf("moduleConfigFromURL(%q).VirtualHost = %q, want %q", test.rawURL, config.VirtualHost, test.wantVirtualHost)
			}
		})
	}
}

func TestRmqIntegrationConfirmedPublishDeadLettersAndProbe(t *testing.T) {
	rawURL := requireRmqIntegrationURL(t)
	config := moduleConfigFromURL(t, rawURL)
	rmqService := integrationBroker(t)
	if err := rmqService.Probe(t.Context()); err != nil {
		t.Fatalf("service not healthy: %v", err)
	}
	if err := Probe(t.Context(), config); err != nil {
		t.Fatalf("probe: %v", err)
	}
	// RabbitMQ 4 refuses transient non-exclusive queues: declare durable ones
	// and delete them afterwards.
	queue := NewQueue(uniqueName("operator-rmq-confirm")).SetDurable(true).WithDeadLetterQueue()
	if _, err := rmqService.CreateQueues(queue); err != nil {
		t.Fatalf("create queues: %v", err)
	}
	deleteLater(t, rmqService, []string{queue.Name, queue.Name + ".dlq"}, nil)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	if err := PublishConfirmed(ctx, rmqService, "", NewPublication(queue.Name, Mandatory, amqp091.Publishing{Body: []byte("confirmed")})); err != nil {
		t.Fatalf("confirmed publish: %v", err)
	}
	if err := PublishConfirmed(ctx, rmqService, "", NewPublication(queue.Name+".absent", Mandatory, amqp091.Publishing{Body: []byte("lost")})); !errors.Is(err, ErrUnroutable) {
		t.Fatalf("unroutable publish: %v", err)
	}
	channel, err := rmqService.ChannelContext(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer channel.Close()
	delivery, ok, err := channel.Get(queue.Name, false)
	if err != nil || !ok {
		t.Fatalf("get: %v %v", ok, err)
	}
	if err := delivery.Reject(false); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		inspected, err := channel.QueueInspect(queue.Name + ".dlq")
		if err == nil && inspected.Messages == 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("rejected message did not reach the dead-letter queue: %+v %v", inspected, err)
		}
		time.Sleep(50 * time.Millisecond)
	}
}
