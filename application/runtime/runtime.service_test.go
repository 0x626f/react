package runtime

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/0x626f/gioc"
	"github.com/0x626f/react/application/config"
)

type testConfig struct{ Value int }

func (value *testConfig) Validate() error {
	if value.Value < 0 {
		return errors.New("value must not be negative")
	}
	return nil
}

var _ config.IConfig = (*testConfig)(nil)

// journal records the calls of every test service in order.
type journal struct {
	mu     sync.Mutex
	events []string
}

func (log *journal) add(event string) {
	log.mu.Lock()
	defer log.mu.Unlock()
	log.events = append(log.events, event)
}

func (log *journal) take() []string {
	log.mu.Lock()
	defer log.mu.Unlock()
	events := log.events
	log.events = nil
	return events
}

type testService struct {
	name        string
	log         *journal
	startError  error
	stopError   error
	updateError error
	declined    bool
	onStop      func()
	deadline    bool
	value       int
	// stopEnded and stopDeadline record the context of the last Stop.
	stopEnded    error
	stopDeadline bool
}

func (service *testService) Start(ctx context.Context) error {
	_, service.deadline = ctx.Deadline()
	service.log.add("start " + service.name)
	return service.startError
}

func (service *testService) Stop(ctx context.Context) error {
	service.stopEnded = ctx.Err()
	_, service.stopDeadline = ctx.Deadline()
	if service.onStop != nil {
		service.onStop()
	}
	service.log.add("stop " + service.name)
	return service.stopError
}

func (service *testService) Update(_ context.Context, value config.IConfig) (bool, error) {
	if service.updateError != nil || service.declined {
		return false, service.updateError
	}
	service.value = value.(*testConfig).Value
	service.log.add("update " + service.name)
	return true, nil
}

// mapStore keeps configurations in a map.
type mapStore struct {
	mu     sync.Mutex
	values map[gioc.Token]config.IConfig
}

func (store *mapStore) Load(_ context.Context, key gioc.Token) (config.IConfig, error) {
	store.mu.Lock()
	defer store.mu.Unlock()
	return store.values[key], nil
}

func (store *mapStore) Save(_ context.Context, key gioc.Token, value config.IConfig) error {
	store.mu.Lock()
	defer store.mu.Unlock()
	if store.values == nil {
		store.values = map[gioc.Token]config.IConfig{}
	}
	store.values[key] = value
	return nil
}

// testStore is an IConfigurationStore whose failures and contents a test controls.
type testStore struct {
	mapStore
	log       *journal
	saveError error
}

func (store *testStore) Save(ctx context.Context, key gioc.Token, value config.IConfig) error {
	store.log.add("save " + string(key))
	if store.saveError != nil {
		return store.saveError
	}
	return store.mapStore.Save(ctx, key, value)
}

type fixture struct {
	t        *testing.T
	log      *journal
	store    *testStore
	runtime  *ConfigurationService
	services map[gioc.Token]*testService
}

func newFixture(t *testing.T) *fixture {
	t.Helper()
	log := &journal{}
	store := &testStore{log: log}
	return &fixture{
		t: t, log: log, store: store,
		runtime:  &ConfigurationService{parent: t.Context(), store: store, entries: map[gioc.Token]*entry{}},
		services: map[gioc.Token]*testService{},
	}
}

func (f *fixture) register(key gioc.Token, dependencies ...gioc.Token) *testService {
	f.t.Helper()
	service := &testService{name: string(key), log: f.log}
	f.services[key] = service
	if err := f.runtime.Register(key, service, &testConfig{Value: 1}, dependencies...); err != nil {
		f.t.Fatal(err)
	}
	return service
}

// graph registers A, which depends on B and C, and starts them all.
func (f *fixture) graph() {
	f.t.Helper()
	f.register("B")
	f.register("C")
	f.register("A", "B", "C")
	if err := f.runtime.Start("A", f.t.Context()); err != nil {
		f.t.Fatal(err)
	}
	f.log.take()
}

func (f *fixture) expect(want ...string) {
	f.t.Helper()
	if got := f.log.take(); !slices.Equal(got, want) {
		f.t.Fatalf("events = %v, want %v", got, want)
	}
}

func (f *fixture) status(want map[gioc.Token]DynamicServiceStatus) {
	f.t.Helper()
	for key, status := range want {
		if got := f.runtime.Status(key); got != status {
			f.t.Fatalf("status of %s = %s, want %s", key, got, status)
		}
	}
}

func TestRegisterRejectsInvalidArguments(t *testing.T) {
	f := newFixture(t)
	service := &testService{log: f.log}
	for name, err := range map[string]error{
		"empty key":         f.runtime.Register("", service, &testConfig{}),
		"nil service":       f.runtime.Register("A", nil, &testConfig{}),
		"nil typed service": f.runtime.Register("A", (*testService)(nil), &testConfig{}),
		"nil configuration": f.runtime.Register("A", service, nil),
		"empty dependency":  f.runtime.Register("A", service, &testConfig{}, ""),
		"depends on itself": f.runtime.Register("A", service, &testConfig{}, "A"),
	} {
		if !errors.Is(err, ErrInvalid) && !errors.Is(err, ErrCycle) {
			t.Errorf("%s: error = %v", name, err)
		}
	}
	f.register("B")
	if err := f.runtime.Register("B", service, &testConfig{}); !errors.Is(err, ErrInvalid) {
		t.Fatalf("duplicate = %v", err)
	}
}

func TestRegisterResolvesCyclesAtRegistration(t *testing.T) {
	f := newFixture(t)
	f.register("A", "B") // B is not registered yet
	f.register("B", "C")
	service := &testService{log: f.log}
	if err := f.runtime.Register("C", service, &testConfig{}, "A"); !errors.Is(err, ErrCycle) {
		t.Fatalf("indirect cycle = %v", err)
	}
	if f.runtime.entries["C"] != nil {
		t.Fatal("a cyclic service stayed registered")
	}
	if err := f.runtime.Register("C", service, &testConfig{}); err != nil {
		t.Fatalf("C without the cycle = %v", err)
	}
}

func TestRegisterAppliesTheStoredConfiguration(t *testing.T) {
	f := newFixture(t)
	if err := f.store.mapStore.Save(t.Context(), "A", &testConfig{Value: 7}); err != nil {
		t.Fatal(err)
	}
	service := f.register("A")
	if service.value != 7 {
		t.Fatalf("service value = %d, want the stored 7", service.value)
	}
	f.status(map[gioc.Token]DynamicServiceStatus{"A": Stopped})
}

func TestRegisterFailsWhenTheStoredConfigurationIsRefused(t *testing.T) {
	f := newFixture(t)
	_ = f.store.mapStore.Save(t.Context(), "A", &testConfig{Value: 7})
	service := &testService{name: "A", log: f.log, declined: true}
	if err := f.runtime.Register("A", service, &testConfig{}); !errors.Is(err, ErrRejected) {
		t.Fatalf("register = %v", err)
	}
	_ = f.store.mapStore.Save(t.Context(), "B", &testConfig{Value: -1})
	if err := f.runtime.Register("B", &testService{log: f.log}, &testConfig{}); err == nil {
		t.Fatal("an invalid stored configuration was applied")
	}
}

func TestStartStartsDependenciesFirst(t *testing.T) {
	f := newFixture(t)
	f.register("B")
	f.register("C")
	f.register("A", "B", "C")
	if err := f.runtime.Start("A", t.Context()); err != nil {
		t.Fatal(err)
	}
	f.expect("start C", "start B", "start A")
	f.status(map[gioc.Token]DynamicServiceStatus{"A": Running, "B": Running, "C": Running})
	if err := f.runtime.Start("A", t.Context()); err != nil {
		t.Fatal(err)
	}
	f.expect()
}

func TestStartFailureLeavesIndependentServicesRunning(t *testing.T) {
	f := newFixture(t)
	f.register("B")
	f.register("C").startError = errors.New("refused")
	f.register("A", "B", "C")
	err := f.runtime.Start("A", t.Context())
	if err == nil {
		t.Fatal("start succeeded")
	}
	f.expect("start C", "start B")
	f.status(map[gioc.Token]DynamicServiceStatus{"A": Stopped, "B": Running, "C": Failed})
	f.services["C"].startError = nil
	if err := f.runtime.Start("A", t.Context()); err != nil {
		t.Fatal(err)
	}
	f.expect("start C", "start A")
}

func TestStopStopsDependentsFirst(t *testing.T) {
	f := newFixture(t)
	f.graph()
	if err := f.runtime.Stop("B", t.Context()); err != nil {
		t.Fatal(err)
	}
	f.expect("stop A", "stop B")
	f.status(map[gioc.Token]DynamicServiceStatus{"A": Stopped, "B": Stopped, "C": Running})
	if err := f.runtime.Stop("A", t.Context()); err != nil {
		t.Fatal(err)
	}
	f.expect()
}

func TestStopFailureKeepsTheRestRunning(t *testing.T) {
	f := newFixture(t)
	f.graph()
	f.services["A"].stopError = errors.New("stuck")
	if err := f.runtime.Stop("B", t.Context()); err == nil {
		t.Fatal("stop succeeded")
	}
	f.expect("stop A")
	f.status(map[gioc.Token]DynamicServiceStatus{"A": Failed, "B": Running, "C": Running})
}

func TestShutdownStopsEveryServiceDependentsFirstAndGoesOnAfterAFailure(t *testing.T) {
	f := newFixture(t)
	f.graph()
	f.register("D")
	f.services["A"].stopError = errors.New("stuck")
	if err := f.runtime.shutdown(t.Context()); err == nil || !strings.Contains(err.Error(), "stuck") {
		t.Fatalf("shutdown = %v, want the failure of A", err)
	}
	f.expect("stop A", "stop B", "stop C")
	f.status(map[gioc.Token]DynamicServiceStatus{"A": Failed, "B": Stopped, "C": Stopped, "D": Stopped})
}

func TestUnknownKeysAreReported(t *testing.T) {
	f := newFixture(t)
	if err := f.runtime.Start("A", t.Context()); !errors.Is(err, ErrUnknown) {
		t.Fatalf("start = %v", err)
	}
	if err := f.runtime.Stop("A", t.Context()); !errors.Is(err, ErrUnknown) {
		t.Fatalf("stop = %v", err)
	}
	if updated, err := f.runtime.Update("A", &testConfig{}); updated || !errors.Is(err, ErrUnknown) {
		t.Fatalf("update = %v, %v", updated, err)
	}
	if status := f.runtime.Status("A"); status != Stopped {
		t.Fatalf("status = %s", status)
	}
}

func TestUpdateStopsDependentsThenUpdatesThenStartsBack(t *testing.T) {
	f := newFixture(t)
	f.graph()
	updated, err := f.runtime.Update("B", &testConfig{Value: 5})
	if !updated || err != nil {
		t.Fatalf("update = %v, %v", updated, err)
	}
	f.expect("stop A", "stop B", "update B", "save B", "start B", "start A")
	f.status(map[gioc.Token]DynamicServiceStatus{"A": Running, "B": Running, "C": Running})
	saved, _ := f.store.mapStore.Load(t.Context(), "B")
	if saved.(*testConfig).Value != 5 || f.services["B"].value != 5 {
		t.Fatalf("saved %v, service %d", saved, f.services["B"].value)
	}
}

func TestUpdateLeavesIndependentServicesAlone(t *testing.T) {
	f := newFixture(t)
	f.graph()
	if updated, err := f.runtime.Update("A", &testConfig{Value: 2}); !updated || err != nil {
		t.Fatalf("update = %v, %v", updated, err)
	}
	f.expect("stop A", "update A", "save A", "start A")
}

func TestUpdateKeepsAStoppedServiceStopped(t *testing.T) {
	f := newFixture(t)
	f.register("B")
	f.register("A", "B")
	if updated, err := f.runtime.Update("B", &testConfig{Value: 2}); !updated || err != nil {
		t.Fatalf("update = %v, %v", updated, err)
	}
	f.expect("update B", "save B")
	f.status(map[gioc.Token]DynamicServiceStatus{"A": Stopped, "B": Stopped})
}

func TestUpdateStartsAFailedTargetAgain(t *testing.T) {
	f := newFixture(t)
	f.register("A").startError = errors.New("refused")
	if err := f.runtime.Start("A", t.Context()); err == nil {
		t.Fatal("start succeeded")
	}
	f.log.take()
	f.services["A"].startError = nil
	if updated, err := f.runtime.Update("A", &testConfig{Value: 2}); !updated || err != nil {
		t.Fatalf("update = %v, %v", updated, err)
	}
	f.expect("stop A", "update A", "save A", "start A")
	f.status(map[gioc.Token]DynamicServiceStatus{"A": Running})
}

func TestUpdateRejectsAnInvalidConfigurationBeforeStopping(t *testing.T) {
	f := newFixture(t)
	f.graph()
	if updated, err := f.runtime.Update("B", &testConfig{Value: -1}); updated || err == nil {
		t.Fatalf("update = %v, %v", updated, err)
	}
	if updated, err := f.runtime.Update("B", nil); updated || !errors.Is(err, ErrInvalid) {
		t.Fatalf("nil update = %v, %v", updated, err)
	}
	f.expect()
}

func TestUpdateFailureRestoresTheStoppedServices(t *testing.T) {
	failure := errors.New("cannot apply")
	for name, setup := range map[string]func(*testService){
		"error":    func(service *testService) { service.updateError = failure },
		"declined": func(service *testService) { service.declined = true },
	} {
		t.Run(name, func(t *testing.T) {
			f := newFixture(t)
			f.graph()
			setup(f.services["B"])
			updated, err := f.runtime.Update("B", &testConfig{Value: 5})
			if updated || err == nil || (name == "error" && !errors.Is(err, failure)) || (name == "declined" && !errors.Is(err, ErrRejected)) {
				t.Fatalf("update = %v, %v", updated, err)
			}
			f.expect("stop A", "stop B", "start B", "start A")
			f.status(map[gioc.Token]DynamicServiceStatus{"A": Running, "B": Running})
			if saved, _ := f.store.mapStore.Load(t.Context(), "B"); saved != nil {
				t.Fatalf("a refused configuration was saved: %v", saved)
			}
		})
	}
}

func TestUpdateReportsAFailedSaveAsUpdated(t *testing.T) {
	f := newFixture(t)
	f.graph()
	failure := errors.New("disk full")
	f.store.saveError = failure
	updated, err := f.runtime.Update("B", &testConfig{Value: 5})
	if !updated || !errors.Is(err, failure) {
		t.Fatalf("update = %v, %v", updated, err)
	}
	f.expect("stop A", "stop B", "update B", "save B", "start B", "start A")
	f.status(map[gioc.Token]DynamicServiceStatus{"A": Running, "B": Running})
}

func TestUpdateStopFailureLeavesTheDependentsOfTheFailedServiceStopped(t *testing.T) {
	f := newFixture(t)
	f.graph()
	f.services["B"].stopError = errors.New("stuck")
	updated, err := f.runtime.Update("B", &testConfig{Value: 5})
	if updated || err == nil {
		t.Fatalf("update = %v, %v", updated, err)
	}
	f.expect("stop A", "stop B")
	f.status(map[gioc.Token]DynamicServiceStatus{"A": Stopped, "B": Failed, "C": Running})
}

func TestUpdateStartFailureSkipsTheDependents(t *testing.T) {
	f := newFixture(t)
	f.graph()
	failure := errors.New("refused")
	f.services["B"].startError = failure
	updated, err := f.runtime.Update("B", &testConfig{Value: 5})
	if !updated || !errors.Is(err, failure) {
		t.Fatalf("update = %v, %v", updated, err)
	}
	f.expect("stop A", "stop B", "update B", "save B", "start B")
	f.status(map[gioc.Token]DynamicServiceStatus{"A": Stopped, "B": Failed, "C": Running})
}

func TestStatusReportsUpdatingAndUpdatesRunOneAtATime(t *testing.T) {
	f := newFixture(t)
	f.graph()
	entered, release := make(chan struct{}), make(chan struct{})
	f.services["B"].onStop = func() {
		entered <- struct{}{}
		<-release
	}
	first := make(chan struct{})
	go func() {
		defer close(first)
		_, _ = f.runtime.Update("B", &testConfig{Value: 2})
	}()
	<-entered
	f.status(map[gioc.Token]DynamicServiceStatus{"A": Updating, "B": Updating, "C": Running})
	second := make(chan struct{})
	go func() {
		defer close(second)
		_, _ = f.runtime.Update("C", &testConfig{Value: 3})
	}()
	select {
	case <-second:
		t.Fatal("a second update ran during the first")
	case <-time.After(50 * time.Millisecond):
	}
	f.services["B"].onStop = nil
	close(release)
	<-first
	<-second
	f.expect("stop A", "stop B", "update B", "save B", "start B", "start A", "stop A", "stop C", "update C", "save C", "start C", "start A")
}

func TestDurationsBoundEachCallOnlyWhenSet(t *testing.T) {
	f := newFixture(t)
	f.register("A")
	if err := f.runtime.Start("A", t.Context()); err != nil || f.services["A"].deadline {
		t.Fatalf("start with zero duration: deadline %v, %v", f.services["A"].deadline, err)
	}
	f.runtime.startDuration = time.Minute
	_ = f.runtime.Stop("A", t.Context())
	if err := f.runtime.Start("A", t.Context()); err != nil || !f.services["A"].deadline {
		t.Fatalf("start with a duration: deadline %v, %v", f.services["A"].deadline, err)
	}
}

func TestStopRetriesAFailedService(t *testing.T) {
	f := newFixture(t)
	f.graph()
	f.services["B"].stopError = errors.New("stuck")
	if err := f.runtime.Stop("B", t.Context()); err == nil {
		t.Fatal("stop succeeded")
	}
	f.expect("stop A", "stop B")
	f.status(map[gioc.Token]DynamicServiceStatus{"A": Stopped, "B": Failed})
	f.services["B"].stopError = nil
	if err := f.runtime.Stop("B", t.Context()); err != nil {
		t.Fatal(err)
	}
	f.expect("stop B")
	f.status(map[gioc.Token]DynamicServiceStatus{"B": Stopped})
}

func TestStopAlsoStopsAServiceWhoseStartFailed(t *testing.T) {
	f := newFixture(t)
	f.register("A").startError = errors.New("refused")
	_ = f.runtime.Start("A", t.Context())
	f.log.take()
	if err := f.runtime.Stop("A", t.Context()); err != nil {
		t.Fatal(err)
	}
	f.expect("stop A")
	f.status(map[gioc.Token]DynamicServiceStatus{"A": Stopped})
}

func TestNilContextsAreRejected(t *testing.T) {
	f := newFixture(t)
	f.register("A")
	//nolint:staticcheck // the nil context is the case under test
	if err := f.runtime.Start("A", nil); !errors.Is(err, ErrInvalid) {
		t.Fatalf("start = %v", err)
	}
	//nolint:staticcheck // the nil context is the case under test
	if err := f.runtime.Stop("A", nil); !errors.Is(err, ErrInvalid) {
		t.Fatalf("stop = %v", err)
	}
}

// panickingService panics in the call named by its fields.
type panickingService struct {
	testService
	panicOnUpdate, panicOnStart, panicOnStop bool
}

func (service *panickingService) Stop(ctx context.Context) error {
	if service.panicOnStop {
		panic("stop exploded")
	}
	return service.testService.Stop(ctx)
}

func (service *panickingService) Update(ctx context.Context, value config.IConfig) (bool, error) {
	if service.panicOnUpdate {
		panic("update exploded")
	}
	return service.testService.Update(ctx, value)
}

func (service *panickingService) Start(ctx context.Context) error {
	if service.panicOnStart {
		panic("start exploded")
	}
	return service.testService.Start(ctx)
}

func TestAPanickingServiceIsMarkedFailedAndNeverBlocksLaterCalls(t *testing.T) {
	f := newFixture(t)
	panicking := &panickingService{testService: testService{name: "P", log: f.log}, panicOnUpdate: true}
	if err := f.runtime.Register("P", panicking, &testConfig{Value: 1}); err != nil {
		t.Fatal(err)
	}
	f.register("D", "P")
	if err := f.runtime.Start("D", t.Context()); err != nil {
		t.Fatal(err)
	}
	func() {
		defer func() {
			if recover() == nil {
				t.Fatal("the panic was swallowed")
			}
		}()
		_, _ = f.runtime.Update("P", &testConfig{Value: 2})
	}()
	f.status(map[gioc.Token]DynamicServiceStatus{"P": Failed, "D": Stopped})
	panicking.panicOnUpdate, panicking.panicOnStart = false, true
	func() {
		defer func() { _ = recover() }()
		_ = f.runtime.Start("P", t.Context())
	}()
	f.status(map[gioc.Token]DynamicServiceStatus{"P": Failed})
	panicking.panicOnStart = false
	if err := f.runtime.Start("D", t.Context()); err != nil {
		t.Fatalf("a later call after the panic = %v", err)
	}
	f.status(map[gioc.Token]DynamicServiceStatus{"P": Running, "D": Running})
}

func TestRegisterRejectsAnInvalidInitialConfiguration(t *testing.T) {
	f := newFixture(t)
	err := f.runtime.Register("A", &testService{log: f.log}, &testConfig{Value: -1})
	if !errors.Is(err, ErrInvalid) {
		t.Fatalf("register = %v", err)
	}
	if f.runtime.entries["A"] != nil {
		t.Fatal("a service with an invalid configuration was registered")
	}
}

func TestAFailedStopKeepsTheStatusOfServicesItNeverReached(t *testing.T) {
	f := newFixture(t)
	f.register("A")
	f.register("B", "A").stopError = errors.New("stuck")
	f.register("C", "A").startError = errors.New("refused")
	_ = f.runtime.Start("B", t.Context())
	_ = f.runtime.Start("C", t.Context())
	f.log.take()
	f.status(map[gioc.Token]DynamicServiceStatus{"B": Running, "C": Failed})
	if err := f.runtime.Stop("A", t.Context()); err == nil {
		t.Fatal("stop succeeded")
	}
	f.expect("stop B")
	got := map[gioc.Token]DynamicServiceStatus{"A": f.runtime.Status("A"), "B": f.runtime.Status("B"), "C": f.runtime.Status("C")}
	if got["B"] != Failed || got["A"] != Running {
		t.Fatalf("statuses = %v", got)
	}
	if got["C"] != Failed {
		t.Fatalf("a Failed service that was never stopped reports Running: %v", got)
	}
}

func TestUpdateReportsAnInvalidConfigurationAsErrInvalid(t *testing.T) {
	f := newFixture(t)
	f.register("A")
	if updated, err := f.runtime.Update("A", &testConfig{Value: -1}); updated || !errors.Is(err, ErrInvalid) {
		t.Fatalf("update = %v, %v", updated, err)
	}
}

func TestAPanicWhileStoppingForAnUpdateKeepsWhatAlreadyStoppedStopped(t *testing.T) {
	f := newFixture(t)
	panicking := &panickingService{testService: testService{name: "P", log: f.log}}
	if err := f.runtime.Register("P", panicking, &testConfig{Value: 1}); err != nil {
		t.Fatal(err)
	}
	f.register("D", "P")
	if err := f.runtime.Start("D", t.Context()); err != nil {
		t.Fatal(err)
	}
	panicking.panicOnStop = true
	func() {
		defer func() {
			if recover() == nil {
				t.Fatal("the panic was swallowed")
			}
		}()
		_, _ = f.runtime.Update("P", &testConfig{Value: 2})
	}()
	f.status(map[gioc.Token]DynamicServiceStatus{"P": Failed, "D": Stopped})
}
