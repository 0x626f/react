package inbox

import (
	"context"
	"errors"
	"os"
	"os/signal"
	"slices"
	"sync"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/0x626f/react"
	"github.com/0x626f/react/application/runtime"
)

// TestInboxService checks the Service against a test double of its store,
// a real runtime.ConfigurationService and a fake configuration store: Accept
// validation, purge scheduling, window changes at runtime, Accept during an
// update, lifecycle and composition. Cases run in testing/synctest bubbles, so
// time passes without sleeping; run it with -race.
func TestInboxService(t *testing.T) {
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
		{"accept validates the receipt", testAcceptValidation},
		{"accept applies once, in every status", testAcceptOnce},
		{"purges run on the window, the batch and the interval", testPurgeScheduling},
		{"a negative window means no purge and no age check", testNoWindow},
		{"a zero window purges on the default window and requires ProducedAt", testDefaultWindow},
		{"a raised or lowered window never revives a purged message", testWindowChanges},
		{"accept runs during updates", testAcceptDuringUpdate},
		{"stop and start are idempotent and a failed config update is rejected", testLifecycle},
		{"start after a stop that timed out waits for the old purge loop", testStartWaitsForDraining},
		{"composition fails for missing or invalid ports and a second register", testCompositionFailures},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			synctest.Test(t, testCase.run)
		})
	}
}

func testAcceptValidation(t *testing.T) {
	built := newFixture(t, newFixtureParts())
	defer built.close()
	apply := func(context.Context, *memoryTx) error { return nil }
	now := time.Now()
	tests := map[string]struct {
		receipt Receipt
		apply   func(context.Context, *memoryTx) error
	}{
		"no owner":             {Receipt{MessageId: "m", ProducedAt: now}, apply},
		"no message id":        {Receipt{Owner: "o", ProducedAt: now}, apply},
		"an empty segment":     {Receipt{Owner: "o", MessageId: "doc::1", ProducedAt: now}, apply},
		"a trailing separator": {Receipt{Owner: "o", MessageId: "doc:", ProducedAt: now}, apply},
		"no produced at":       {Receipt{Owner: "o", MessageId: "m"}, apply},
		"no apply":             {Receipt{Owner: "o", MessageId: "m", ProducedAt: now}, nil},
		"everything is absent": {Receipt{}, nil},
	}
	for name, test := range tests {
		if _, err := built.service.Accept(t.Context(), test.receipt, test.apply); !errors.Is(err, ErrInvalid) {
			t.Errorf("%s: Accept = %v, want ErrInvalid", name, err)
		}
	}
	if len(built.store.writes()) != 0 || built.store.receiptCount() != 0 {
		t.Fatal("an invalid receipt reached the store")
	}
}

func testAcceptOnce(t *testing.T) {
	built := newFixture(t, newFixtureParts())
	defer built.close()
	if err := built.services.Stop(ServiceToken, t.Context()); err != nil {
		t.Fatalf("stop: %v", err)
	}
	for _, status := range []runtime.DynamicServiceStatus{runtime.Stopped, runtime.Running} {
		if got := built.services.Status(ServiceToken); got != status {
			t.Fatalf("status %s, want %s", got, status)
		}
		id := "m-" + string(status)
		if acceptance, err := built.accept("o", id, time.Now()); err != nil || acceptance.Duplicate {
			t.Fatalf("accept while %s = %+v, %v; want a fresh accept", status, acceptance, err)
		}
		if acceptance, err := built.accept("o", id, time.Now()); err != nil || !acceptance.Duplicate || acceptance.Existing == nil {
			t.Fatalf("second accept while %s = %+v, %v; want a duplicate", status, acceptance, err)
		}
		if status == runtime.Stopped {
			if err := built.services.Start(ServiceToken, t.Context()); err != nil {
				t.Fatalf("start: %v", err)
			}
		}
	}
}

func testPurgeScheduling(t *testing.T) {
	parts := newFixtureParts()
	built := newFixture(t, parts)
	defer built.close()
	built.store.mu.Lock()
	built.store.onPurge = func(olderThan time.Duration, limit int) {
		if olderThan != time.Hour || limit != 2 {
			t.Errorf("purge(%s, %d), want the window and the batch", olderThan, limit)
		}
	}
	built.store.mu.Unlock()
	synctest.Wait()
	baseline := built.store.purgeCount()
	built.pass(3*time.Minute + time.Second)
	if got := built.store.purgeCount() - baseline; got != 3 {
		t.Fatalf("%d purges in 3 minutes, want one per minute", got)
	}
	// Receipts older than the window go, two per call; a full batch continues
	// at once, without waiting for the interval.
	for index := range 5 {
		if _, err := built.accept("o", string(rune('a'+index)), time.Now()); err != nil {
			t.Fatalf("accept: %v", err)
		}
	}
	time.Sleep(2 * time.Hour)
	synctest.Wait()
	if got := built.store.receiptCount(); got != 0 {
		t.Fatalf("%d receipts left, want every expired receipt purged", got)
	}
}

func testNoWindow(t *testing.T) {
	parts := newFixtureParts()
	parts.settings = Config{Window: -1}
	built := newFixture(t, parts)
	defer built.close()
	built.pass(24 * time.Hour)
	if got := built.store.purgeCount(); got != 0 {
		t.Fatalf("%d purges without a window, want none", got)
	}
	if acceptance, err := built.accept("o", "m", time.Time{}); err != nil || acceptance.Duplicate {
		t.Fatalf("accept without ProducedAt = %+v, %v; want it accepted", acceptance, err)
	}
}

func testDefaultWindow(t *testing.T) {
	parts := newFixtureParts()
	parts.settings = Config{}
	built := newFixture(t, parts)
	defer built.close()
	if _, err := built.accept("o", "m", time.Time{}); !errors.Is(err, ErrInvalid) {
		t.Fatalf("accept without ProducedAt under the default window = %v, want ErrInvalid", err)
	}
	if _, err := built.accept("o", "old", time.Now()); err != nil {
		t.Fatalf("accept: %v", err)
	}
	built.pass(DefaultWindow - time.Hour)
	if got := built.store.receiptCount(); got != 1 {
		t.Fatalf("%d receipts before the default window ended, want 1", got)
	}
	built.pass(2 * time.Hour)
	if got := built.store.receiptCount(); got != 0 {
		t.Fatalf("%d receipts after the default window, want the receipt purged", got)
	}
}

func testWindowChanges(t *testing.T) {
	built := newFixture(t, newFixtureParts())
	defer built.close()
	produced := time.Now()
	if _, err := built.accept("o", "m", produced); err != nil {
		t.Fatalf("accept: %v", err)
	}
	built.pass(3 * time.Hour)
	if _, err := built.accept("o", "m", produced); !errors.Is(err, ErrExpired) {
		t.Fatalf("redelivery after the purge = %v, want ErrExpired", err)
	}
	for _, window := range []time.Duration{24 * time.Hour, time.Minute, 5 * time.Hour} {
		updated := Config{Window: react.Duration(window), Margin: react.Duration(time.Minute), PurgeInterval: react.Duration(time.Minute), PurgeBatch: 2}
		if ok, err := built.services.Update(ServiceToken, &updated); !ok || err != nil {
			t.Fatalf("update to %s = %v, %v", window, ok, err)
		}
		built.pass(10 * time.Minute)
		if _, err := built.accept("o", "m", produced); !errors.Is(err, ErrExpired) {
			t.Fatalf("redelivery with the window at %s = %v, want ErrExpired", window, err)
		}
	}
	if got := len(built.store.writes()); got != 1 {
		t.Fatalf("%d writes, want the message applied once", got)
	}
}

func testAcceptDuringUpdate(t *testing.T) {
	built := newFixture(t, newFixtureParts())
	defer built.close()
	updated := Config{Window: react.Duration(2 * time.Hour), Margin: react.Duration(time.Minute), PurgeInterval: react.Duration(time.Minute), PurgeBatch: 2}
	var group sync.WaitGroup
	group.Go(func() {
		for range 5 {
			if ok, err := built.services.Update(ServiceToken, &updated); !ok || err != nil {
				t.Errorf("update = %v, %v", ok, err)
			}
			time.Sleep(time.Second)
		}
	})
	for caller := range 4 {
		group.Go(func() {
			for round := range 5 {
				id := string(rune('a'+caller)) + string(rune('0'+round))
				if _, err := built.accept("o", id, time.Now()); err != nil {
					t.Errorf("accept %s: %v", id, err)
				}
				time.Sleep(time.Second)
			}
		})
	}
	group.Wait()
	if got := len(built.store.writes()); got != 20 {
		t.Fatalf("%d writes, want 20", got)
	}
}

func testLifecycle(t *testing.T) {
	built := newFixture(t, newFixtureParts())
	defer built.close()
	if err := built.service.Start(t.Context()); err != nil {
		t.Fatalf("second start: %v", err)
	}
	for range 2 {
		if err := built.service.Stop(t.Context()); err != nil {
			t.Fatalf("stop: %v", err)
		}
	}
	valid := newFixtureParts().settings
	if ok, err := built.service.Update(t.Context(), &valid); !ok || err != nil {
		t.Fatalf("update while stopped = %v, %v", ok, err)
	}
	if err := built.service.Start(t.Context()); err != nil {
		t.Fatalf("start: %v", err)
	}
	if ok, err := built.service.Update(t.Context(), &valid); ok || err == nil {
		t.Fatalf("update while running = %v, %v; want it rejected", ok, err)
	}
	invalid := Config{PurgeBatch: -1}
	if err := built.service.Stop(t.Context()); err != nil {
		t.Fatalf("stop: %v", err)
	}
	if ok, err := built.service.Update(t.Context(), &invalid); ok || !errors.Is(err, ErrInvalid) {
		t.Fatalf("update with an invalid config = %v, %v; want ErrInvalid", ok, err)
	}
	if ok, err := built.service.Update(t.Context(), &foreignConfig{}); ok || err == nil {
		t.Fatalf("update with a foreign config = %v, %v; want an error", ok, err)
	}
	if err := built.service.Start(t.Context()); err != nil {
		t.Fatalf("start: %v", err)
	}
}

func testStartWaitsForDraining(t *testing.T) {
	built := newFixture(t, newFixtureParts())
	defer built.close()
	release := make(chan struct{})
	purging := make(chan struct{}, 1)
	built.store.mu.Lock()
	built.store.onPurge = func(time.Duration, int) {
		select {
		case purging <- struct{}{}:
			<-release
		default:
		}
	}
	built.store.mu.Unlock()
	<-purging
	stopCtx, cancelStop := context.WithTimeout(context.Background(), time.Second)
	defer cancelStop()
	if err := built.service.Stop(stopCtx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("stop during a stuck purge = %v, want the context's deadline", err)
	}
	startCtx, cancelStart := context.WithTimeout(context.Background(), time.Second)
	defer cancelStart()
	if err := built.service.Start(startCtx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("start during the old purge = %v, want the context's deadline", err)
	}
	close(release)
	synctest.Wait()
	purges := built.store.purgeCount()
	if err := built.service.Start(t.Context()); err != nil {
		t.Fatalf("start once the old purge ended: %v", err)
	}
	built.pass(0)
	if got := built.store.purgeCount(); got != purges+1 {
		t.Fatalf("%d purges after the restart, want one more than %d", got, purges)
	}
}

// foreignConfig is a config of another service.
type foreignConfig struct{}

func (*foreignConfig) Validate() error { return nil }

func testCompositionFailures(t *testing.T) {
	missingStore := newFixtureParts()
	missingStore.skipStore = true
	missingConfig := newFixtureParts()
	missingConfig.skipConfig = true
	invalidConfig := newFixtureParts()
	invalidConfig.settings = Config{Margin: -1}
	nilStore := newFixtureParts()
	var typed *memoryStore
	nilStore.store = typed
	twice := newFixtureParts()
	twice.registrations = 2
	for name, parts := range map[string]fixtureParts{
		"missing store":   missingStore,
		"missing config":  missingConfig,
		"invalid config":  invalidConfig,
		"nil store":       nilStore,
		"second register": twice,
	} {
		if built, err := compose(parts); err == nil {
			_ = built.process.Shutdown()
			t.Errorf("%s: composition succeeded, want an error", name)
		}
	}
	built := newFixture(t, newFixtureParts())
	defer built.close()
	if built.service == nil || !slices.Contains([]runtime.DynamicServiceStatus{runtime.Running}, built.services.Status(ServiceToken)) {
		t.Fatal("the service was not provided and running")
	}
}
