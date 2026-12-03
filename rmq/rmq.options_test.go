package rmq

import (
	"slices"
	"testing"

	"github.com/0x626f/gioc"
)

func TestOptionsBuildersAppendAndStayChainable(t *testing.T) {
	options := Options()
	chained := options.WithProducers(Producer("A", nil, newReportProducer)).WithConsumers(Consumer("B", nil, nil)).WithProducers(Producer("C", nil, newReportProducer))
	if chained != options {
		t.Fatal("a With method returned other options than its receiver")
	}
	consumers, producers := options.consumers, options.producers
	tokens := func(providers ...*registration) []gioc.Token {
		var result []gioc.Token
		for _, provider := range providers {
			result = append(result, provider.token)
		}
		return result
	}
	if got := tokens(producers[0].entry(), producers[1].entry()); len(producers) != 2 || !slices.Equal(got, []gioc.Token{"A", "C"}) {
		t.Fatalf("producers = %v, want A then C appended", got)
	}
	if len(consumers) != 1 || consumers[0].entry().token != "B" {
		t.Fatalf("consumers = %v", consumers)
	}
}

func TestRegisterTakesNilOptionsAsTheDefaults(t *testing.T) {
	module := offline(nil)
	container, root, err := compose(t, fakeBroker(t, &fakeChannel{}), module)
	if err != nil {
		t.Fatalf("nil options did not compose: %v", err)
	}
	if _, err = gioc.Get[*Service](container, ServiceToken, root); err != nil {
		t.Fatal(err)
	}
}

func TestRegisterDoesNotAliasTheOptions(t *testing.T) {
	options := Options().WithProducers(Producer(reportProducerToken, nil, newReportProducer))
	module := offline(options)
	// Changing the options after Register must not change the module.
	options.WithProducers(Producer("Late", nil, newReportProducer))
	broker := fakeBroker(t, &fakeChannel{})
	if _, _, err := compose(t, broker, module); err != nil {
		t.Fatal(err)
	}
	if got := broker.Endpoints(); len(got) != 1 || got[0].Owner != string(reportProducerToken) {
		t.Fatalf("endpoints = %+v, want only the producer registered before Register", got)
	}
}

func TestOptionsStartEmpty(t *testing.T) {
	if options := Options(); len(options.consumers) != 0 || len(options.producers) != 0 {
		t.Fatalf("Options() registers %d consumers and %d producers, want none", len(options.consumers), len(options.producers))
	}
}
