package rmq

import (
	"errors"
	"testing"
	"time"
)

func TestConsumerPolicyValidation(t *testing.T) {
	valid := ConsumerPolicy{Concurrency: 2, Retry: RetryPolicy{Budget: 3, Delay: time.Second, MaxDelay: time.Minute}}
	if err := valid.validate(); err != nil {
		t.Fatal(err)
	}
	tests := map[string]func(*ConsumerPolicy){
		"zero concurrency":   func(policy *ConsumerPolicy) { policy.Concurrency = 0 },
		"negative prefetch":  func(policy *ConsumerPolicy) { policy.Prefetch = -1 },
		"negative handler":   func(policy *ConsumerPolicy) { policy.HandlerTimeout = -1 },
		"negative drain":     func(policy *ConsumerPolicy) { policy.DrainTimeout = -1 },
		"negative subscribe": func(policy *ConsumerPolicy) { policy.SubscribeTimeout = -1 },
		"negative budget":    func(policy *ConsumerPolicy) { policy.Retry.Budget = -1 },
		"negative delay":     func(policy *ConsumerPolicy) { policy.Retry.Delay = -1 },
		"sub millisecond":    func(policy *ConsumerPolicy) { policy.Retry.Delay = time.Microsecond },
		"max below delay":    func(policy *ConsumerPolicy) { policy.Retry.MaxDelay = time.Millisecond },
		"negative max delay": func(policy *ConsumerPolicy) { policy.Retry.MaxDelay = -1 },
		"unbounded undelayed retry": func(policy *ConsumerPolicy) {
			policy.Retry = RetryPolicy{}
		},
	}
	for name, change := range tests {
		t.Run(name, func(t *testing.T) {
			policy := valid
			change(&policy)
			if err := policy.validate(); !errors.Is(err, ErrPolicy) {
				t.Fatalf("validate() = %v, want ErrPolicy", err)
			}
		})
	}
}

func TestConsumerPolicyPrefetchDefaultsToConcurrency(t *testing.T) {
	if got := (ConsumerPolicy{Concurrency: 4}).prefetch(); got != 4 {
		t.Fatalf("prefetch() = %d, want 4", got)
	}
	if got := (ConsumerPolicy{Concurrency: 4, Prefetch: 9}).prefetch(); got != 9 {
		t.Fatalf("prefetch() = %d, want 9", got)
	}
}

func TestRetryDelayGrowsToTheCap(t *testing.T) {
	tests := []struct {
		name   string
		policy RetryPolicy
		count  int
		want   time.Duration
	}{
		{"none", RetryPolicy{}, 3, 0},
		{"constant", RetryPolicy{Delay: time.Second}, 5, time.Second},
		{"first", RetryPolicy{Delay: time.Second, MaxDelay: time.Minute}, 0, time.Second},
		{"doubles", RetryPolicy{Delay: time.Second, MaxDelay: time.Minute}, 3, 8 * time.Second},
		{"capped", RetryPolicy{Delay: time.Second, MaxDelay: time.Minute}, 40, time.Minute},
		{"huge count", RetryPolicy{Delay: time.Second, MaxDelay: time.Minute}, 1 << 20, time.Minute},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if got := test.policy.delay(test.count); got != test.want {
				t.Fatalf("delay(%d) = %v, want %v", test.count, got, test.want)
			}
		})
	}
}

func TestWithRetryQueueDeadLettersBackToTheQueue(t *testing.T) {
	original := Topology{Queues: Queues(NewQueue("jobs").SetDurable(true))}
	if got := withRetryQueue(original, "jobs", RetryPolicy{}); len(got.Queues) != 1 {
		t.Fatalf("a policy without delay added queues: %d", len(got.Queues))
	}
	got := withRetryQueue(original, "jobs", RetryPolicy{Delay: time.Second})
	if len(got.Queues) != 2 || len(original.Queues) != 1 {
		t.Fatalf("queues = %d, original = %d", len(got.Queues), len(original.Queues))
	}
	retry := got.Queues[1]
	if retry.Name != "jobs.retry" || !retry.Durable || retry.Args["x-dead-letter-exchange"] != "" || retry.Args["x-dead-letter-routing-key"] != "jobs" {
		t.Fatalf("retry queue = %+v", retry)
	}
}

func TestWithRetryQueueFollowsTheQueuesLifetime(t *testing.T) {
	original := Topology{Queues: Queues(NewQueue("instance").SetAutoDelete(true).SetExclusive(true))}
	retry := withRetryQueue(original, "instance", RetryPolicy{Delay: time.Second}).Queues[1]
	if retry.Durable || !retry.AutoDelete || !retry.Exclusive {
		t.Fatalf("retry queue of a private queue = %+v, want auto-delete and exclusive", retry)
	}
}
