package rmq

import (
	"errors"
	"testing"
)

func TestSnapshotDeclaresDeadLetterQueuesFirstAndCopiesDescriptors(t *testing.T) {
	topology := documents()
	shot, err := newSnapshot(topology)
	if err != nil {
		t.Fatal(err)
	}
	topology.Queues[0].Durable = false
	topology.Exchanges[0].Name = "changed"
	dead, exchanges, queues, routes := shot.deadLetters(), shot.exchanges, shot.others(), shot.routes
	if len(dead) != 1 || dead[0].Name != "documents.index.dlq" || len(queues) != 1 || !queues[0].Durable || exchanges[0].Name != "documents" || len(routes) != 1 {
		t.Fatalf("dead %v exchanges %v queues %v routes %v", dead, exchanges, queues, routes)
	}
}

func TestSnapshotRejectsInvalidTopologies(t *testing.T) {
	tests := map[string]Topology{
		"unnamed exchange":      {Exchanges: Exchanges(NewExchange(""))},
		"exchange kind":         {Exchanges: Exchanges(NewExchange("documents"))},
		"nil queue":             {Queues: Queues(nil)},
		"queue bindings":        {Queues: Queues(NewQueue("jobs").SetBindings(&Binding{Exchange: NewExchange("x")}))},
		"route to unknown":      {Routes: Routes(&Route{Exchange: "documents", Queue: "jobs"})},
		"route to default":      {Queues: Queues(NewQueue("jobs")), Routes: Routes(&Route{Queue: "jobs"})},
		"conflicting queues":    {Queues: Queues(NewQueue("jobs"), NewQueue("jobs").SetDurable(true))},
		"unencodable queue arg": {Queues: Queues(NewQueue("jobs").SetArgs(Args{"x-custom": struct{}{}}))},
		"unencodable route arg": {
			Exchanges: Exchanges(NewExchange("documents").SetKind("topic")),
			Queues:    Queues(NewQueue("jobs")),
			Routes:    Routes(&Route{Exchange: "documents", Queue: "jobs", Args: Args{"x-custom": struct{}{}}}),
		},
		"conflicting exchange": {Exchanges: Exchanges(NewExchange("x").SetKind("topic"), NewExchange("x").SetKind("direct"))},
	}
	for name, topology := range tests {
		t.Run(name, func(t *testing.T) {
			if _, err := newSnapshot(topology); !errors.Is(err, ErrTopology) {
				t.Fatalf("newSnapshot() = %v, want ErrTopology", err)
			}
		})
	}
}

func TestSnapshotMergesEquivalentRepeats(t *testing.T) {
	topology := documents()
	topology.Exchanges = Exchanges(topology.Exchanges[0], NewExchange("documents").SetKind("topic").SetDurable(true))
	topology.Routes = Routes(topology.Routes[0], &Route{Exchange: "documents", Queue: "documents.index", RoutingKey: "document.created"})
	shot, err := newSnapshot(topology)
	if err != nil {
		t.Fatal(err)
	}
	if len(shot.exchanges) != 1 || len(shot.routes) != 1 {
		t.Fatalf("exchanges %d routes %d", len(shot.exchanges), len(shot.routes))
	}
}

func TestSameArgsComparesIntegersByValue(t *testing.T) {
	tests := []struct {
		name        string
		left, right Args
		same        bool
	}{
		{"int and int32", Args{"x-message-ttl": 60000}, Args{"x-message-ttl": int32(60000)}, true},
		{"uint8 and int64", Args{"x-max-priority": uint8(10)}, Args{"x-max-priority": int64(10)}, true},
		{"nested table", Args{"policy": Args{"limit": 5}}, Args{"policy": Args{"limit": int16(5)}}, true},
		{"array", Args{"list": []any{1, "a"}}, Args{"list": []any{int64(1), "a"}}, true},
		{"different values", Args{"x-message-ttl": 60000}, Args{"x-message-ttl": int64(60001)}, false},
		{"integer and string", Args{"x-message-ttl": 60000}, Args{"x-message-ttl": "60000"}, false},
		{"missing key", Args{"a": 1}, Args{"b": 1}, false},
		{"empty and nil", Args{}, nil, true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if got := sameArgs(test.left, test.right); got != test.same {
				t.Fatalf("sameArgs(%v, %v) = %v, want %v", test.left, test.right, got, test.same)
			}
		})
	}
}
