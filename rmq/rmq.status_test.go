package rmq

import (
	"slices"
	"testing"
)

func TestEndpointsAreSortedWithTheirCounts(t *testing.T) {
	service := fakeBroker(t, &fakeChannel{})
	producer := service.endpoint("Reports", ProducerEndpoint)
	consumer := service.endpoint("Documents", ConsumerEndpoint)
	if service.endpoint("Documents", ConsumerEndpoint) != consumer {
		t.Fatal("an owner got two stats")
	}
	producer.running.Store(true)
	consumer.accepted.Add(3)
	consumer.retried.Add(2)
	consumer.rejected.Add(1)
	consumer.settleFailures.Add(1)
	consumer.fail(CodeSettleFailed)
	got := service.Endpoints()
	want := []EndpointStatus{
		{Owner: "Documents", Kind: ConsumerEndpoint, Accepted: 3, Retried: 2, Rejected: 1, SettleFailures: 1, LastError: CodeSettleFailed},
		{Owner: "Reports", Kind: ProducerEndpoint, Running: true},
	}
	if len(got) != len(want) || got[0] != want[0] || got[1] != want[1] {
		t.Fatalf("Endpoints() = %+v, want %+v", got, want)
	}
}

func TestReportOwnerRecordsASourceMemberUnderItsToken(t *testing.T) {
	service := fakeBroker(t, &fakeChannel{})
	source := service.endpoint("Sources", ConsumerEndpoint)
	service.reportOwner("Sources[alpha]", CodeTopologyFailed, "rejected")
	if status := source.status(); status.LastError != CodeTopologyFailed {
		t.Fatalf("last error = %q, want %q", status.LastError, CodeTopologyFailed)
	}
	service.reportOwner("Unknown", CodeTopologyFailed, "rejected") // no endpoint: nothing to record
	if len(service.Endpoints()) != 1 {
		t.Fatalf("reporting created an endpoint: %+v", service.Endpoints())
	}
}

func TestReportKeepsAnEndpointTokenOutOfTheFormat(t *testing.T) {
	logger := &recordingLogger{}
	service := fakeBroker(t, &fakeChannel{})
	service.Logger = logger
	service.report("orders%d", CodeStartFailed, "consumer did not start: %s", "boom")
	if got, want := logger.logged(), []string{"RabbitMQ endpoint orders%d: consumer did not start: boom"}; !slices.Equal(got, want) {
		t.Fatalf("logged %q, want %q", got, want)
	}
}
