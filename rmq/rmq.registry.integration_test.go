package rmq

import (
	"testing"

	"github.com/rabbitmq/amqp091-go"
)

func TestTopologyIsRestoredBeforeThePublishingResumes(t *testing.T) {
	service := integrationBroker(t)
	queue := uniqueName("react-restore")
	deleteLater(t, service, []string{queue}, nil)
	if err := service.Declare(t.Context(), "restore", Topology{Queues: Queues(NewQueue(queue).SetDurable(true))}); err != nil {
		t.Fatal(err)
	}
	// Lose the queue and the connection: reconnecting must declare it again.
	channel, err := service.ChannelContext(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if _, err = channel.QueueDelete(queue, false, false, false); err != nil {
		t.Fatal(err)
	}
	_ = channel.Close()
	lost := currentConnection(service)
	if err = service.closeConnection(); err != nil {
		t.Fatal(err)
	}
	// The service is ready only once the registry is reapplied.
	waitFor(t, "a new connection", func() bool { return currentConnection(service) != lost && !service.Restarting() })
	if err = PublishConfirmed(t.Context(), service, "", NewPublication(queue, Mandatory, amqp091.Publishing{Body: []byte("x")})); err != nil {
		t.Fatalf("publishing to the restored queue: %v", err)
	}
}

func currentConnection(service *Service) IConnection {
	service.mu.RLock()
	defer service.mu.RUnlock()
	return service.connection
}
