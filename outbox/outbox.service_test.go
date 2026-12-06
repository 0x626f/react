package outbox

import (
	"context"
	"errors"
	"os"
	"os/signal"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/0x626f/gioc"
	"github.com/0x626f/react"
	"github.com/0x626f/react/application/config"
	"github.com/0x626f/react/application/runtime"
)

// TestOutboxService checks the Service against test doubles: an
// in-memory store, a programmable sink, a real runtime.ConfigurationService
// and a fake configuration store. It covers OUT-11, OUT-14 and the service
// rules of delivery, settlement, shutdown and composition. Cases run in
// testing/synctest bubbles, so time passes without sleeping; run it with
// -race.
func TestOutboxService(t *testing.T) {
	t.Helper()
	// The signal package starts its goroutine at the first Notify of the
	// process; it must not start inside a synctest bubble.
	idle := make(chan os.Signal, 1)
	signal.Notify(idle, syscall.SIGUSR2)
	t.Cleanup(func() { signal.Stop(idle) })
	cases := []struct {
		name string
		run  func(t *testing.T)
	}{
		{"a delivered record completes and unlisted destinations wait", testDelivery},
		{"a terminal error fails the record with its message", testTerminalFailure},
		{"RetryAfter counts the attempt and waits the longer of the backoff and its delay", testRetryAfter},
		{"Defer releases without counting an attempt, whatever the budget", testDefer},
		{"Defer without a positive delay is a failed attempt", testDeferNeedsADelay},
		{"retries back off exponentially up to the cap", testBackoff},
		{"the budget fails a record at its last attempt", testBudget},
		{"a delivery timeout counts as a failed attempt", testDeliveryTimeout},
		{"a lost lease cancels the delivery and settles nothing", testLeaseLost},
		{"renewal errors cancel the delivery at the local deadline", testRenewalErrors},
		{"settlement errors are retried and then abandoned", testSettlementErrors},
		{"a claim is sized by the idle workers", testClaimSizing},
		{"a takeover counts as an attempt, waits the backoff and a poison message fails", testTakeover},
		{"records a claim returns past its limit are released", testClaimOverLimit},
		{"reserved attributes are rejected and the digest is written on request", testAttributes},
		{"attempts are tracked only when the policy needs them", testUntrackedAttempts},
		{"stop lets deliveries finish, then releases the rest unchanged", testStop},
		{"stop returns at its context when the sink ignores cancellation, and start waits for that run", testStopStuckSink},
		{"stop tolerates a service whose start failed, and start repairs it", testFailedStart},
		{"application shutdown drains the outbox before the infrastructure closes", testShutdownDrains},
		{"a takeover is counted and delayed even with a constant delay and no budget", testTakeoverUntracked},
		{"a claim that outlasts the local lease is handed back uncounted", testLateClaim},
		{"settled records are purged by default and kept with a negative retention", testRetentionDefault},
		{"append and replay run during stop and update", testConcurrentUse},
		{"update applies a new config, saves it and restarts", testUpdate},
		{"the sink's dependencies start before the outbox and stop after it", testDependencyOrder},
		{"composition fails for missing or invalid ports", testCompositionFailures},
		{"owners are unique across restarts and services", testOwners},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			synctest.Test(t, testCase.run)
		})
	}
}

func record(id, destination string) NewRecord {
	return NewRecord{MessageId: MessageId(id), Destination: destination}
}

func testDelivery(t *testing.T) {
	built := newFixture(t, newFixtureParts("orders"))
	defer built.close()
	built.mustAppend(record("a", "orders"), record("b", "elsewhere"))
	built.pass(time.Second)
	if got := built.state("a"); got != stateCompleted {
		t.Fatalf("listed destination: state %q, want completed", got)
	}
	if got := built.state("b"); got != statePending {
		t.Fatalf("unlisted destination: state %q, want pending", got)
	}
	if results, err := built.append(record("a", "orders")); err != nil || !results[0].Duplicate {
		t.Fatalf("append of a settled record = %v, %v; want a duplicate", results, err)
	}
	if err := built.service.Replay(t.Context(), "a"); err != nil {
		t.Fatalf("replay: %v", err)
	}
	built.pass(time.Second)
	if built.sink.deliveries() != 2 {
		t.Fatalf("%d deliveries, want 2: the original and the replay", built.sink.deliveries())
	}
	if err := built.service.Replay(t.Context(), "missing"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("replay of a missing record = %v, want ErrNotFound", err)
	}
}

func testTerminalFailure(t *testing.T) {
	parts := newFixtureParts("d")
	parts.sink.set(func(context.Context, Record) error {
		return &TerminalError{Err: errors.New("rejected by the target")}
	})
	built := newFixture(t, parts)
	defer built.close()
	built.mustAppend(record("a", "d"))
	built.pass(time.Second)
	stored := built.store.snapshot("a")
	if stored.state != stateFailed || stored.failure != "rejected by the target" {
		t.Fatalf("stored %q %q, want failed with the terminal message", stored.state, stored.failure)
	}
}

func testBackoff(t *testing.T) {
	parts := newFixtureParts("d")
	parts.settings.Retry = Retry{Delay: react.Duration(10 * time.Second), MaxDelay: react.Duration(25 * time.Second)}
	parts.sink.set(func(context.Context, Record) error { return errTarget })
	built := newFixture(t, parts)
	defer built.close()
	built.mustAppend(record("a", "d"))
	built.pass(time.Second)
	for range 3 {
		built.pass(30 * time.Second)
	}
	times := built.sink.times()
	if len(times) < 4 {
		t.Fatalf("%d deliveries, want at least 4", len(times))
	}
	poll := time.Second
	for index, want := range []time.Duration{10 * time.Second, 20 * time.Second, 25 * time.Second} {
		gap := times[index+1].Sub(times[index])
		if gap < want || gap > want+poll {
			t.Fatalf("gap %d = %s, want %s (up to one poll later)", index+1, gap, want)
		}
	}
	if got := built.state("a"); got != statePending {
		t.Fatalf("state %q, want pending: no budget", got)
	}
}

func testBudget(t *testing.T) {
	parts := newFixtureParts("d")
	parts.settings.Retry.Budget = 2
	parts.sink.set(func(context.Context, Record) error { return errTarget })
	built := newFixture(t, parts)
	defer built.close()
	built.mustAppend(record("a", "d"))
	built.pass(time.Minute)
	stored := built.store.snapshot("a")
	if stored.state != stateFailed || built.sink.deliveries() != 2 {
		t.Fatalf("state %q after %d deliveries, want failed after 2", stored.state, built.sink.deliveries())
	}
}

func testDeliveryTimeout(t *testing.T) {
	parts := newFixtureParts("d")
	parts.settings.DeliveryTimeout = react.Duration(5 * time.Second)
	parts.settings.Retry.Budget = 0
	parts.settings.Retry.MaxDelay = react.Duration(time.Hour)
	parts.sink.set(blockUntilCancelled)
	built := newFixture(t, parts)
	defer built.close()
	built.mustAppend(record("a", "d"))
	built.pass(7 * time.Second)
	stored := built.store.snapshot("a")
	if stored.state != statePending || stored.owner != "" || stored.Attributes.Attempts() != 1 {
		t.Fatalf("stored %q owner %q attempts %d, want a released record with attempts 1", stored.state, stored.owner, stored.Attributes.Attempts())
	}
}

func testLeaseLost(t *testing.T) {
	parts := newFixtureParts("d")
	cancelled := make(chan error, 16)
	parts.sink.set(func(ctx context.Context, _ Record) error {
		<-ctx.Done()
		cancelled <- ctx.Err()
		return ctx.Err()
	})
	built := newFixture(t, parts)
	defer built.close()
	built.mustAppend(record("a", "d"))
	built.pass(time.Second)
	built.failOn("renew", -1, ErrLeaseLost)
	built.pass(11 * time.Second)
	select {
	case <-cancelled:
	default:
		t.Fatal("the delivery was not cancelled when the lease was lost")
	}
	for _, operation := range []string{"complete", "release", "fail"} {
		if built.store.operations(operation) != 0 {
			t.Fatalf("the worker ran %s after losing the lease", operation)
		}
	}
}

func testRenewalErrors(t *testing.T) {
	parts := newFixtureParts("d")
	parts.settings.Retry = Retry{Delay: react.Duration(10 * time.Second)}
	cancelled := make(chan struct{}, 16)
	parts.sink.set(func(ctx context.Context, _ Record) error {
		<-ctx.Done()
		cancelled <- struct{}{}
		return ctx.Err()
	})
	built := newFixture(t, parts)
	defer built.close()
	built.mustAppend(record("a", "d"))
	built.pass(time.Second)
	built.failOn("renew", -1, errTarget)
	built.pass(30 * time.Second)
	if len(cancelled) != 0 {
		t.Fatal("a transient renewal error cancelled the delivery before the local deadline")
	}
	built.pass(30 * time.Second)
	if len(cancelled) != 1 {
		t.Fatal("the delivery was not cancelled at the local lease deadline")
	}
	if built.store.settledBy(built.store.claimOwner(0)) {
		t.Fatal("the worker settled past its local lease deadline")
	}
	built.store.mu.Lock()
	built.store.fault = nil
	built.store.mu.Unlock()
	built.pass(2 * time.Minute)
	if built.sink.deliveries() < 2 {
		t.Fatal("the expired record was not claimed again")
	}
}

func testSettlementErrors(t *testing.T) {
	built := newFixture(t, newFixtureParts("d"))
	defer built.close()
	built.failOn("complete", 2, errTarget)
	built.mustAppend(record("retried", "d"))
	built.pass(time.Minute)
	if got := built.state("retried"); got != stateCompleted {
		t.Fatalf("state %q, want completed after the settlement was retried", got)
	}
	built.failOn("complete", -1, errTarget)
	built.mustAppend(record("abandoned", "d"))
	built.pass(30 * time.Second)
	if built.store.operations("complete") < 4 {
		t.Fatalf("%d complete calls, want retries until the deadline", built.store.operations("complete"))
	}
	built.pass(2 * time.Minute)
	if built.sink.deliveries() < 3 {
		t.Fatal("an abandoned settlement did not lead to a new delivery")
	}
}

func testClaimSizing(t *testing.T) {
	parts := newFixtureParts("d")
	parts.settings.Workers = 1
	release := make(chan struct{})
	parts.sink.set(func(ctx context.Context, _ Record) error {
		select {
		case <-release:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	})
	built := newFixture(t, parts)
	defer built.close()
	built.mustAppend(record("a", "d"), record("b", "d"), record("c", "d"))
	built.pass(5 * time.Second)
	claimed := 0
	for _, id := range []MessageId{"a", "b", "c"} {
		if built.store.snapshot(id).owner != "" {
			claimed++
		}
	}
	if claimed != 1 {
		t.Fatalf("%d records are claimed with one busy worker, want 1", claimed)
	}
	close(release)
	built.pass(5 * time.Second)
	for _, id := range []MessageId{"a", "b", "c"} {
		if got := built.state(id); got != stateCompleted {
			t.Fatalf("record %s is %q, want completed", id, got)
		}
	}
}

func testTakeover(t *testing.T) {
	built := newFixture(t, newFixtureParts("other"))
	defer built.close()
	built.mustAppend(record("lost", "d"), record("poison", "d"))
	built.store.mu.Lock()
	built.store.records["poison"].Attributes = Attributes{AttributeAttempts: []byte("2")}
	built.store.mu.Unlock()
	if _, err := built.store.Claim(t.Context(), Claim{Owner: "crashed", Destinations: []string{"d"}, Limit: 10, LeaseDuration: time.Minute}); err != nil {
		t.Fatalf("claim: %v", err)
	}
	built.sink.mu.Lock()
	built.sink.destinations = []string{"d"}
	built.sink.mu.Unlock()
	if err := built.services.Stop(ServiceToken, t.Context()); err != nil {
		t.Fatalf("stop: %v", err)
	}
	built.pass(2 * time.Minute)
	if err := built.services.Start(ServiceToken, t.Context()); err != nil {
		t.Fatalf("start: %v", err)
	}
	built.pass(5 * time.Second)
	if got := built.state("lost"); got != statePending || built.store.snapshot("lost").Attributes.Attempts() != 1 {
		t.Fatalf("a taken over record is %q, want pending with one attempt for the backoff delay", got)
	}
	built.pass(10 * time.Second)
	if got := built.state("lost"); got != stateCompleted {
		t.Fatalf("a taken over record is %q after its backoff delay, want completed", got)
	}
	stored := built.store.snapshot("poison")
	if stored.state != stateFailed || stored.failure != "lease expired" {
		t.Fatalf("poison record %q %q, want failed with lease expired", stored.state, stored.failure)
	}
	for _, delivered := range built.sink.delivered {
		if delivered.MessageId == "poison" {
			t.Fatal("the poison record was delivered")
		}
	}
}

// overClaimingStore is a memoryStore that ignores the claim limit.
type overClaimingStore struct{ *memoryStore }

func (store overClaimingStore) Claim(ctx context.Context, request Claim) ([]Record, error) {
	request.Limit = 100
	return store.memoryStore.Claim(ctx, request)
}

func testClaimOverLimit(t *testing.T) {
	parts := newFixtureParts("d")
	parts.settings.Workers = 1
	parts.settings.ClaimBatch = 1
	parts.wrap = func(store *memoryStore) IStore[*memoryTx] { return overClaimingStore{store} }
	built := newFixture(t, parts)
	defer built.close()
	built.mustAppend(record("a", "d"), record("b", "d"), record("c", "d"))
	built.pass(5 * time.Second)
	for _, id := range []MessageId{"a", "b", "c"} {
		if got := built.state(id); got != stateCompleted {
			t.Fatalf("record %s is %q, want completed well before a lease expires", id, got)
		}
	}
}

func testAttributes(t *testing.T) {
	parts := newFixtureParts("other")
	parts.settings.Digest = true
	built := newFixture(t, parts)
	defer built.close()
	for _, key := range []string{AttributeDigest, AttributeAttempts} {
		reserved := NewRecord{MessageId: "r", Destination: "d", Attributes: Attributes{key: []byte("1")}}
		if _, err := built.append(reserved); !errors.Is(err, ErrInvalid) {
			t.Fatalf("append with the reserved key %q = %v, want ErrInvalid", key, err)
		}
	}
	if _, err := built.append(NewRecord{MessageId: "bad", Destination: "d", Attributes: Attributes{"x": []byte("{")}}); !errors.Is(err, ErrInvalid) {
		t.Fatalf("append of invalid JSON = %v, want ErrInvalid", err)
	}
	payload, err := Attributes{}.WithPayload(map[string]int{"n": 1})
	if err != nil {
		t.Fatalf("payload: %v", err)
	}
	built.mustAppend(NewRecord{MessageId: "digested", Destination: "d", Attributes: payload})
	stored := built.store.snapshot("digested")
	want, err := Digest("d", payload)
	if err != nil {
		t.Fatalf("digest: %v", err)
	}
	if got, ok := stored.Attributes.Digest(); !ok || got != want {
		t.Fatalf("stored digest %q, want %q", got, want)
	}
	if _, ok := payload.Digest(); ok {
		t.Fatal("append wrote the digest into the caller's attributes")
	}
	other, err := Attributes{}.WithPayload(map[string]int{"n": 2})
	if err != nil {
		t.Fatalf("payload: %v", err)
	}
	if _, err = built.append(NewRecord{MessageId: "digested", Destination: "d", Attributes: other}); !errors.Is(err, ErrConflict) {
		t.Fatalf("append of other content under one MessageId = %v, want ErrConflict", err)
	}
	if results, err := built.append(NewRecord{MessageId: "digested", Destination: "d", Attributes: payload}); err != nil || !results[0].Duplicate {
		t.Fatalf("append of the same content = %v, %v; want a duplicate", results, err)
	}
	plain := newFixtureParts("other")
	second := newFixture(t, plain)
	defer second.close()
	second.mustAppend(NewRecord{MessageId: "plain", Destination: "d", Attributes: payload})
	if _, ok := second.store.snapshot("plain").Attributes.Digest(); ok {
		t.Fatal("a digest was written with Digest off")
	}
}

func testUntrackedAttempts(t *testing.T) {
	parts := newFixtureParts("d")
	parts.settings.Retry = Retry{Delay: react.Duration(10 * time.Second), Budget: -1}
	parts.sink.set(func(context.Context, Record) error { return errTarget })
	built := newFixture(t, parts)
	defer built.close()
	built.mustAppend(record("a", "d"))
	built.pass(5 * time.Second)
	if _, tracked := built.store.snapshot("a").Attributes[AttributeAttempts]; tracked {
		t.Fatal("attempts were written although neither a budget nor a growing delay needs them")
	}
}

func testStop(t *testing.T) {
	parts := newFixtureParts("d")
	finishing := make(chan struct{})
	parts.sink.set(func(ctx context.Context, delivered Record) error {
		if delivered.MessageId == "quick" {
			<-finishing
			return nil
		}
		<-ctx.Done()
		return context.Cause(ctx)
	})
	built := newFixture(t, parts)
	defer built.close()
	built.mustAppend(record("quick", "d"), record("slow", "d"))
	built.pass(time.Second)
	stopped := make(chan error, 1)
	go func() { stopped <- built.services.Stop(ServiceToken, context.Background()) }()
	synctest.Wait()
	close(finishing)
	synctest.Wait()
	if err := <-stopped; err != nil {
		t.Fatalf("stop: %v", err)
	}
	if got := built.state("quick"); got != stateCompleted {
		t.Fatalf("a delivery that finished during the shutdown window is %q, want completed", got)
	}
	slow := built.store.snapshot("slow")
	if slow.state != statePending || slow.owner != "" || len(slow.Attributes) != 0 {
		t.Fatalf("a cancelled delivery is %+v, want a free record with unchanged attributes", slow)
	}
	if built.services.Status(ServiceToken) != runtime.Stopped {
		t.Fatalf("status %s, want stopped", built.services.Status(ServiceToken))
	}
}

func testStopStuckSink(t *testing.T) {
	parts := newFixtureParts("d")
	release := make(chan struct{})
	parts.sink.set(func(context.Context, Record) error {
		<-release
		return nil
	})
	built := newFixture(t, parts)
	built.mustAppend(record("stuck", "d"))
	built.pass(time.Second)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	started := time.Now()
	err := built.services.Stop(ServiceToken, ctx)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("stop = %v, want the context's deadline", err)
	}
	if elapsed := time.Since(started); elapsed > 11*time.Second {
		t.Fatalf("stop took %s, want it bounded by its context", elapsed)
	}
	early, cancelEarly := context.WithTimeout(context.Background(), time.Second)
	defer cancelEarly()
	if err = built.services.Start(ServiceToken, early); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("start while the stuck delivery runs = %v, want the context's deadline", err)
	}
	close(release)
	synctest.Wait()
	if err = built.services.Start(ServiceToken, t.Context()); err != nil {
		t.Fatalf("start once the stuck delivery ended: %v", err)
	}
	if err = built.services.Stop(ServiceToken, t.Context()); err != nil {
		t.Fatalf("stop: %v", err)
	}
	if err = built.process.Shutdown(); err != nil {
		t.Fatalf("shutdown: %v", err)
	}
}

func testFailedStart(t *testing.T) {
	parts := newFixtureParts("d")
	parts.sink.listErr = errTarget
	built := newFixture(t, parts)
	defer built.close()
	if got := built.services.Status(ServiceToken); got != runtime.Failed {
		t.Fatalf("status %s after a failed start, want failed", got)
	}
	built.mustAppend(record("a", "d"))
	if err := built.services.Stop(ServiceToken, t.Context()); err != nil {
		t.Fatalf("stop after a failed start: %v", err)
	}
	built.sink.mu.Lock()
	built.sink.listErr = nil
	built.sink.mu.Unlock()
	if err := built.services.Start(ServiceToken, t.Context()); err != nil {
		t.Fatalf("start: %v", err)
	}
	built.pass(time.Second)
	if got := built.state("a"); got != stateCompleted {
		t.Fatalf("state %q after the repair, want completed", got)
	}
}

func testShutdownDrains(t *testing.T) {
	parts := newFixtureParts("d")
	finishing := make(chan struct{})
	parts.sink.set(func(ctx context.Context, delivered Record) error {
		if delivered.MessageId == "quick" {
			<-finishing
			return nil
		}
		<-ctx.Done()
		return context.Cause(ctx)
	})
	built := newFixture(t, parts)
	defer built.close()
	built.mustAppend(record("quick", "d"), record("slow", "d"))
	built.pass(time.Second)
	// No pre-shutdown hook of the consumer: the runtime stops the outbox.
	shutdown := make(chan error, 1)
	go func() { shutdown <- built.process.Shutdown() }()
	synctest.Wait()
	built.mustAppend(record("later", "d"))
	close(finishing)
	synctest.Wait()
	if err := <-shutdown; err != nil {
		t.Fatalf("shutdown: %v", err)
	}
	if got := built.state("quick"); got != stateCompleted {
		t.Fatalf("a delivery that finished within ShutdownTimeout is %q, want completed", got)
	}
	slow := built.store.snapshot("slow")
	if slow.state != statePending || slow.owner != "" || len(slow.Attributes) != 0 {
		t.Fatalf("a delivery past ShutdownTimeout is %+v, want a free record with unchanged attributes", slow)
	}
	if got := built.store.snapshot("later").owner; got != "" {
		t.Fatalf("a record was claimed during shutdown: owner %q", got)
	}
	if built.services.Status(ServiceToken) != runtime.Stopped {
		t.Fatalf("status %s after shutdown, want stopped", built.services.Status(ServiceToken))
	}
}

func testTakeoverUntracked(t *testing.T) {
	parts := newFixtureParts("other")
	parts.settings.Retry = Retry{Delay: react.Duration(10 * time.Second), Budget: -1}
	built := newFixture(t, parts)
	defer built.close()
	built.mustAppend(record("lost", "d"))
	if _, err := built.store.Claim(t.Context(), Claim{Owner: "crashed", Destinations: []string{"d"}, Limit: 1, LeaseDuration: time.Minute}); err != nil {
		t.Fatalf("claim: %v", err)
	}
	built.sink.mu.Lock()
	built.sink.destinations = []string{"d"}
	built.sink.mu.Unlock()
	if err := built.services.Stop(ServiceToken, t.Context()); err != nil {
		t.Fatalf("stop: %v", err)
	}
	built.pass(2 * time.Minute)
	if err := built.services.Start(ServiceToken, t.Context()); err != nil {
		t.Fatalf("start: %v", err)
	}
	built.pass(5 * time.Second)
	if stored := built.store.snapshot("lost"); stored.state != statePending || stored.Attributes.Attempts() != 1 || built.sink.deliveries() != 0 {
		t.Fatalf("a taken over record is %q with %d attempts after %d deliveries, want pending with one attempt and not delivered before Retry.Delay",
			stored.state, stored.Attributes.Attempts(), built.sink.deliveries())
	}
	built.pass(10 * time.Second)
	if got := built.state("lost"); got != stateCompleted {
		t.Fatalf("a taken over record is %q after its backoff delay, want completed", got)
	}
}

// slowClaimStore is a memoryStore whose first claim returns only after the
// local lease has run out.
type slowClaimStore struct {
	*memoryStore
	slow *atomic.Bool
}

func (store slowClaimStore) Claim(ctx context.Context, request Claim) ([]Record, error) {
	if store.slow.CompareAndSwap(true, false) {
		time.Sleep(request.LeaseDuration)
	}
	return store.memoryStore.Claim(ctx, request)
}

func testLateClaim(t *testing.T) {
	parts := newFixtureParts("d")
	slow := &atomic.Bool{}
	parts.wrap = func(store *memoryStore) IStore[*memoryTx] { return slowClaimStore{memoryStore: store, slow: slow} }
	built := newFixture(t, parts)
	defer built.close()
	slow.Store(true)
	built.mustAppend(record("a", "d"))
	built.pass(2 * time.Minute)
	stored := built.store.snapshot("a")
	if stored.state != stateCompleted || stored.Attributes.Attempts() != 0 || built.sink.deliveries() != 1 {
		t.Fatalf("record %q with %d attempts after %d deliveries, want completed once with no attempt counted",
			stored.state, stored.Attributes.Attempts(), built.sink.deliveries())
	}
	if built.store.operations("release") == 0 {
		t.Fatal("the late claim was left to expire instead of being handed back")
	}
}

func testRetentionDefault(t *testing.T) {
	built := newFixture(t, newFixtureParts("d"))
	defer built.close()
	built.pass(time.Second)
	if built.store.operations("purge") == 0 {
		t.Fatal("no purge ran with the default retention")
	}
	parts := newFixtureParts("d")
	parts.settings.Retention = -1
	forever := newFixture(t, parts)
	defer forever.close()
	forever.pass(5 * time.Minute)
	if got := forever.store.operations("purge"); got != 0 {
		t.Fatalf("%d purges ran with a negative retention, want none", got)
	}
}

func testConcurrentUse(t *testing.T) {
	built := newFixture(t, newFixtureParts("d"))
	defer built.close()
	updated := serviceConfig()
	updated.Workers = 3
	var group sync.WaitGroup
	group.Go(func() {
		for range 5 {
			if ok, err := built.services.Update(ServiceToken, &updated); !ok || err != nil {
				t.Errorf("update = %v, %v", ok, err)
			}
			if err := built.services.Stop(ServiceToken, context.Background()); err != nil {
				t.Errorf("stop: %v", err)
			}
			if err := built.services.Start(ServiceToken, context.Background()); err != nil {
				t.Errorf("start: %v", err)
			}
		}
	})
	for index := range 4 {
		group.Go(func() {
			for round := range 5 {
				id := MessageId(string(rune('a'+index)) + string(rune('0'+round)))
				if _, err := built.append(NewRecord{MessageId: id, Destination: "d"}); err != nil {
					t.Errorf("append: %v", err)
				}
				if err := built.service.Replay(context.Background(), id); err != nil {
					t.Errorf("replay: %v", err)
				}
				time.Sleep(time.Second)
			}
		})
	}
	group.Wait()
	built.pass(10 * time.Second)
}

func testUpdate(t *testing.T) {
	built := newFixture(t, newFixtureParts("d"))
	defer built.close()
	updated := serviceConfig()
	updated.Digest = true
	if ok, err := built.services.Update(ServiceToken, &updated); !ok || err != nil {
		t.Fatalf("update = %v, %v", ok, err)
	}
	if got := built.services.Status(ServiceToken); got != runtime.Running {
		t.Fatalf("status %s after the update, want running", got)
	}
	stored, _ := built.configs.Load(t.Context(), ServiceToken)
	if stored == nil {
		t.Fatal("the configuration was not saved")
	}
	built.mustAppend(record("a", "d"))
	if _, ok := built.store.snapshot("a").Attributes.Digest(); !ok {
		t.Fatal("the updated Digest setting did not apply to the next append")
	}
	invalid := serviceConfig()
	invalid.Workers = 0
	if ok, err := built.services.Update(ServiceToken, &invalid); ok || !errors.Is(err, runtime.ErrInvalid) {
		t.Fatalf("update with an invalid config = %v, %v; want rejected with ErrInvalid", ok, err)
	}
	if ok, err := built.service.Update(t.Context(), &invalid); ok || !errors.Is(err, ErrInvalid) {
		t.Fatalf("direct update with an invalid config = %v, %v; want ErrInvalid", ok, err)
	}
	if ok, err := built.service.Update(t.Context(), &fixtureOtherConfig{}); ok || err == nil {
		t.Fatalf("update with a foreign config = %v, %v; want an error", ok, err)
	}
}

// fixtureOtherConfig is a config of another service.
type fixtureOtherConfig struct{}

func (*fixtureOtherConfig) Validate() error { return nil }

var _ config.IConfig = (*fixtureOtherConfig)(nil)

// dependencyService records its lifecycle together with the outbox status.
type dependencyService struct {
	services *runtime.ConfigurationService
	mu       sync.Mutex
	events   []string
}

func (dependency *dependencyService) note(event string) {
	dependency.mu.Lock()
	defer dependency.mu.Unlock()
	dependency.events = append(dependency.events, event+":"+string(dependency.services.Status(ServiceToken)))
}

func (dependency *dependencyService) Start(context.Context) error {
	dependency.note("start")
	return nil
}
func (dependency *dependencyService) Stop(context.Context) error { dependency.note("stop"); return nil }
func (dependency *dependencyService) Update(context.Context, config.IConfig) (bool, error) {
	return true, nil
}

func testDependencyOrder(t *testing.T) {
	const dependencyToken gioc.Token = "OutboxTestDependency"
	dependency := &dependencyService{}
	parts := newFixtureParts("d")
	parts.sink.dependencies = []gioc.Token{dependencyToken}
	// The sink injects its dependency, so the graph builds the dependency, and
	// registers it, before the sink and the outbox.
	parts.skipSink = true
	sink := parts.sink
	parts.extra = []gioc.IProvider{gioc.FactoryProvider(SinkToken, gioc.NewFactory(gioc.Inject(dependencyToken), gioc.Singleton, func(values gioc.Injections) (ISink, error) {
		values.Require(dependencyToken)
		return sink, nil
	}), true), gioc.FactoryProvider(dependencyToken, gioc.NewFactory(gioc.Inject(runtime.ConfigurationServiceToken, react.ApplicationContextToken), gioc.Singleton, func(values gioc.Injections) (*dependencyService, error) {
		values.Require(runtime.ConfigurationServiceToken, react.ApplicationContextToken)
		dependency.services = runtime.ResolveConfigurationService(values)
		if err := dependency.services.Register(dependencyToken, dependency, &fixtureOtherConfig{}); err != nil {
			return nil, err
		}
		return dependency, dependency.services.Start(dependencyToken, gioc.MustResolve[context.Context](react.ApplicationContextToken, values))
	}), false)}
	built := newFixture(t, parts)
	defer built.close()
	if got := built.services.Status(ServiceToken); got != runtime.Running {
		t.Fatalf("outbox status %s, want running after its dependency", got)
	}
	if err := built.services.Stop(dependencyToken, t.Context()); err != nil {
		t.Fatalf("stop dependency: %v", err)
	}
	if err := built.services.Start(dependencyToken, t.Context()); err != nil {
		t.Fatalf("start dependency: %v", err)
	}
	dependency.mu.Lock()
	defer dependency.mu.Unlock()
	// The outbox is already stopped when the dependency stops, and is not yet
	// running when it starts again.
	want := []string{"start:" + string(runtime.Stopped), "stop:" + string(runtime.Stopped), "start:" + string(runtime.Stopped)}
	if !slices.Equal(dependency.events, want) {
		t.Fatalf("dependency events %v, want %v", dependency.events, want)
	}
}

func testCompositionFailures(t *testing.T) {
	missingStore := newFixtureParts("d")
	missingStore.skipStore = true
	missingSink := newFixtureParts("d")
	missingSink.skipSink = true
	invalidConfig := newFixtureParts("d")
	invalidConfig.settings.Workers = 0
	nilStore := newFixtureParts("d")
	var typed *memoryStore
	nilStore.store = typed
	twice := newFixtureParts("d")
	twice.registrations = 2
	for name, parts := range map[string]fixtureParts{
		"second register": twice,
		"missing store":   missingStore,
		"missing sink":    missingSink,
		"invalid config":  invalidConfig,
		"nil store":       nilStore,
	} {
		if built, err := compose(parts); err == nil {
			_ = built.process.Shutdown()
			t.Errorf("%s: composition succeeded, want an error", name)
		}
	}
	good := newFixtureParts("d")
	good.extra = []gioc.IProvider{}
	built := newFixture(t, good)
	defer built.close()
	if built.service == nil {
		t.Fatal("the service was not provided")
	}
}

func testOwners(t *testing.T) {
	first := newFixture(t, newFixtureParts("d"))
	defer first.close()
	second := newFixture(t, newFixtureParts("d"))
	defer second.close()
	for round := range 3 {
		first.pass(time.Second)
		second.pass(time.Second)
		if err := first.services.Stop(ServiceToken, t.Context()); err != nil {
			t.Fatalf("stop: %v", err)
		}
		if err := first.services.Start(ServiceToken, t.Context()); err != nil {
			t.Fatalf("start round %d: %v", round, err)
		}
	}
	var owners []string
	for _, built := range []*fixture{first, second} {
		built.store.mu.Lock()
		owners = append(owners, built.store.owners...)
		built.store.mu.Unlock()
	}
	unique := slices.Compact(slices.Sorted(slices.Values(owners)))
	if len(owners) < 6 || len(unique) != len(owners) {
		t.Fatalf("%d owners with %d distinct values, want every claim to have its own", len(owners), len(unique))
	}
}

func testRetryAfter(t *testing.T) {
	parts := newFixtureParts("d")
	parts.settings.Retry = Retry{Delay: react.Duration(2 * time.Second), Budget: 2}
	delays := []time.Duration{20 * time.Second, time.Second}
	var calls atomic.Int32
	parts.sink.set(func(context.Context, Record) error {
		call := int(calls.Add(1))
		return RetryAfter(errTarget, delays[min(call-1, len(delays)-1)])
	})
	built := newFixture(t, parts)
	defer built.close()
	built.mustAppend(record("a", "d"))
	built.pass(time.Second)
	stored := built.store.snapshot("a")
	if stored.state != statePending || stored.Attributes.Attempts() != 1 {
		t.Fatalf("stored %q attempts %d, want pending with 1 counted attempt", stored.state, stored.Attributes.Attempts())
	}
	built.pass(10 * time.Second)
	if built.sink.deliveries() != 1 {
		t.Fatalf("%d deliveries before the Retry-After passed, want 1", built.sink.deliveries())
	}
	built.pass(15 * time.Second)
	// The second attempt asks for 1s, below the 2s backoff, and spends the budget of 2.
	if stored = built.store.snapshot("a"); stored.state != stateFailed || built.sink.deliveries() != 2 {
		t.Fatalf("state %q after %d deliveries, want failed after 2", stored.state, built.sink.deliveries())
	}
	times := built.sink.times()
	if gap := times[1].Sub(times[0]); gap < 20*time.Second || gap > 21*time.Second {
		t.Fatalf("retry gap %s, want the 20s Retry-After", gap)
	}
}

func testDefer(t *testing.T) {
	parts := newFixtureParts("d")
	parts.settings.Retry.Budget = 1
	var open atomic.Bool
	parts.sink.set(func(context.Context, Record) error {
		if !open.Load() {
			return Defer(5 * time.Second)
		}
		return nil
	})
	built := newFixture(t, parts)
	defer built.close()
	built.mustAppend(record("a", "d"))
	built.pass(time.Minute)
	stored := built.store.snapshot("a")
	if stored.state != statePending || stored.Attributes.Attempts() != 0 {
		t.Fatalf("stored %q attempts %d, want pending with no attempt counted", stored.state, stored.Attributes.Attempts())
	}
	if built.sink.deliveries() < 5 || built.sink.deliveries() > 13 {
		t.Fatalf("%d deliveries in a minute at a 5s deferral", built.sink.deliveries())
	}
	open.Store(true)
	built.pass(10 * time.Second)
	if got := built.state("a"); got != stateCompleted {
		t.Fatalf("state %q after the transport opened, want completed", got)
	}
}

func testDeferNeedsADelay(t *testing.T) {
	for _, delay := range []time.Duration{0, -time.Second} {
		parts := newFixtureParts("d")
		parts.settings.Retry = Retry{Delay: react.Duration(time.Second), Budget: 2}
		parts.sink.set(func(context.Context, Record) error { return Defer(delay) })
		built := newFixture(t, parts)
		built.mustAppend(record("a", "d"))
		built.pass(time.Minute)
		stored := built.store.snapshot("a")
		if stored.state != stateFailed || built.sink.deliveries() != 2 || !strings.Contains(stored.failure, ErrInvalid.Error()) {
			t.Fatalf("delay %s: state %q after %d deliveries (%q), want failed after the budget of 2 with ErrInvalid", delay, stored.state, built.sink.deliveries(), stored.failure)
		}
		built.close()
	}
}
