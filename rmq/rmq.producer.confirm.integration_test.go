package rmq

import (
	"errors"
	"testing"

	"github.com/rabbitmq/amqp091-go"
)

func TestPublishConfirmedToAnUnboundExchange(t *testing.T) {
	service := integrationBroker(t)
	exchange := uniqueName("react-unbound")
	deleteLater(t, service, nil, []string{exchange})
	if err := service.Declare(t.Context(), "unbound", Topology{Exchanges: Exchanges(NewExchange(exchange).SetKind("topic").SetDurable(true))}); err != nil {
		t.Fatal(err)
	}
	message := amqp091.Publishing{Body: []byte("x")}
	if err := PublishConfirmed(t.Context(), service, exchange, NewPublication("nobody.listens", Discardable, message)); err != nil {
		t.Fatalf("discardable publication: %v", err)
	}
	if err := PublishConfirmed(t.Context(), service, exchange, NewPublication("nobody.listens", Mandatory, message)); !errors.Is(err, ErrUnroutable) {
		t.Fatalf("mandatory publication = %v, want ErrUnroutable", err)
	}
}
