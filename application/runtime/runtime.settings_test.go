package runtime

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/0x626f/gioc"
	"github.com/0x626f/react"
)

// newEngine is a Settings with an empty domain configuration, for tests of
// further managed documents.
func newEngine(t *testing.T) *Settings {
	t.Helper()
	return newSettings(t, &testSettings{}, &MemoryStore{})
}

type memoryStore struct {
	saved json.RawMessage
	fail  error
}

func (store *memoryStore) Load(context.Context) (json.RawMessage, error) { return store.saved, nil }
func (store *memoryStore) Save(_ context.Context, document json.RawMessage) error {
	if store.fail != nil {
		return store.fail
	}
	store.saved = document
	return nil
}

type recorder struct {
	reject  error
	applied []string
	// savedAtApply is what storage held when the change reached the service.
	savedAtApply string
	store        *memoryStore
}

func (listener *recorder) Prepare(_ context.Context, document json.RawMessage) (Prepared, error) {
	if listener.reject != nil {
		return Prepared{}, listener.reject
	}
	return Prepared{Apply: func(context.Context) error {
		listener.applied = append(listener.applied, string(document))
		listener.savedAtApply = string(listener.store.saved)
		return nil
	}}, nil
}

func TestUpdateSavesThenPropagatesToEveryListener(t *testing.T) {
	store := &memoryStore{}
	service := newEngine(t)
	if err := service.Manage("managed", store, json.RawMessage(`{"a":1,"keep":{"x":true}}`)); err != nil {
		t.Fatal(err)
	}
	first, second := &recorder{store: store}, &recorder{store: store}
	for _, listener := range []*recorder{first, second} {
		if err := service.Listen("managed", listener); err != nil {
			t.Fatal(err)
		}
	}
	if err := service.UpdateDocument(t.Context(), "managed", json.RawMessage(`{"a":2,"keep":{"y":1}}`)); err != nil {
		t.Fatal(err)
	}
	want := `{"a":2,"keep":{"x":true,"y":1}}`
	document, _ := service.Document("managed")
	if !Same(document, json.RawMessage(want)) || !Same(store.saved, json.RawMessage(want)) {
		t.Fatalf("saved %s, held %s", store.saved, document)
	}
	for _, listener := range []*recorder{first, second} {
		if len(listener.applied) != 1 || !Same(json.RawMessage(listener.applied[0]), json.RawMessage(want)) || !Same(json.RawMessage(listener.savedAtApply), json.RawMessage(want)) {
			t.Fatalf("a listener did not receive the saved change: %+v", listener)
		}
	}
}

func TestRejectedOrUnsavedChangeReachesNoService(t *testing.T) {
	rejected := errors.New("rejected")
	for _, test := range []struct {
		name          string
		reject, write error
	}{{"listener rejects", rejected, nil}, {"storage fails", nil, rejected}} {
		t.Run(test.name, func(t *testing.T) {
			store := &memoryStore{fail: test.write}
			service := newEngine(t)
			_ = service.Manage("managed", store, json.RawMessage(`{"a":1}`))
			accepting, other := &recorder{store: store}, &recorder{store: store, reject: test.reject}
			_ = service.Listen("managed", accepting)
			_ = service.Listen("managed", other)
			if err := service.UpdateDocument(t.Context(), "managed", json.RawMessage(`{"a":2}`)); !errors.Is(err, rejected) {
				t.Fatalf("the failure was not returned: %v", err)
			}
			document, _ := service.Document("managed")
			if !Same(document, json.RawMessage(`{"a":1}`)) || store.saved != nil || len(accepting.applied)+len(other.applied) != 0 {
				t.Fatal("a rejected change was saved or propagated")
			}
		})
	}
	service := newEngine(t)
	if err := service.UpdateDocument(t.Context(), "absent", json.RawMessage(`{}`)); !errors.Is(err, ErrUnknown) {
		t.Fatalf("an unmanaged configuration was updated: %v", err)
	}
}

func TestSpecifiedKeepsOnlyWhatTheFileNames(t *testing.T) {
	type limits struct {
		Workers uint64 `json:"workers"`
		Page    uint64 `json:"page"`
	}
	type platform struct {
		ChainID uint64 `json:"chainId"`
		Stopped bool   `json:"stopped"`
	}
	type file struct {
		Retention string              `json:"retention,omitempty"`
		Limits    limits              `json:"limits"`
		Platforms map[string]platform `json:"platforms"`
	}
	patch, err := Specified(file{Limits: limits{Workers: 4}, Platforms: map[string]platform{"ethereum": {ChainID: 1}}})
	if err != nil {
		t.Fatal(err)
	}
	// A map entry is one platform's whole configuration; its zero fields stay.
	if !Same(patch, json.RawMessage(`{"limits":{"workers":4},"platforms":{"ethereum":{"chainId":1,"stopped":false}}}`)) {
		t.Fatalf("unexpected patch %s", patch)
	}
	saved := json.RawMessage(`{"retention":"24h","limits":{"workers":2,"page":50},"platforms":{"base":{"chainId":8453,"stopped":true}}}`)
	merged, err := Merge(saved, patch)
	if err != nil {
		t.Fatal(err)
	}
	if !Same(merged, json.RawMessage(`{"retention":"24h","limits":{"workers":4,"page":50},"platforms":{"base":{"chainId":8453,"stopped":true},"ethereum":{"chainId":1,"stopped":false}}}`)) {
		t.Fatalf("the file did not overlay the saved settings: %s", merged)
	}
	if patch, err = Specified(file{}); err != nil || patch != nil {
		t.Fatalf("a file that names no setting must not change saved settings: %s %v", patch, err)
	}
}

// syncStore is a memoryStore safe for concurrent updates.
type syncStore struct {
	mu    sync.Mutex
	saved json.RawMessage
	fail  error
}

func (store *syncStore) Load(context.Context) (json.RawMessage, error) {
	store.mu.Lock()
	defer store.mu.Unlock()
	return store.saved, nil
}
func (store *syncStore) Save(_ context.Context, document json.RawMessage) error {
	store.mu.Lock()
	defer store.mu.Unlock()
	if store.fail != nil {
		return store.fail
	}
	store.saved = document
	return nil
}

// events records lifecycle calls in order across services.
type events struct {
	mu   sync.Mutex
	list []string
}

func (log *events) add(event string) {
	log.mu.Lock()
	defer log.mu.Unlock()
	log.list = append(log.list, event)
}
func (log *events) get() []string {
	log.mu.Lock()
	defer log.mu.Unlock()
	return slices.Clone(log.list)
}

// selected follows one top-level field of the document; keyed when key is set.
type selected struct {
	name, field, key string
	log              *events
	// block, when set, holds Stop until it is closed.
	block chan struct{}
	// value is the typed candidate this service prepares.
	value string
	mu    sync.Mutex
	seen  []any
}

func (service *selected) Select(document json.RawMessage) (json.RawMessage, error) {
	var root map[string]json.RawMessage
	if err := json.Unmarshal(document, &root); err != nil {
		return nil, err
	}
	return root[service.field], nil
}
func (service *selected) Prepare(ctx context.Context, document json.RawMessage) (Prepared, error) {
	service.log.add("prepare:" + service.name)
	service.mu.Lock()
	service.seen = append(service.seen, PreparedValue(ctx))
	service.mu.Unlock()
	return Prepared{Value: service.value, Apply: func(context.Context) error { service.log.add("apply:" + service.name); return nil }}, nil
}
func (service *selected) Stop(context.Context) error {
	service.log.add("stop:" + service.name)
	if service.block != nil {
		<-service.block
	}
	return nil
}
func (service *selected) Start(context.Context) error {
	service.log.add("start:" + service.name)
	return nil
}
func (service *selected) UpdateConfig(context.Context, json.RawMessage) error { return nil }

type keyedSelected struct{ *selected }

func (service keyedSelected) Key() string { return service.key }

func keyedSetup(t *testing.T) (*Settings, *syncStore, *events, *selected, keyedSelected, keyedSelected) {
	t.Helper()
	store := &syncStore{}
	service := newEngine(t)
	if err := service.Manage("managed", store, json.RawMessage(`{"global":1,"a":1,"b":1}`)); err != nil {
		t.Fatal(err)
	}
	log := &events{}
	global := &selected{name: "global", field: "global", log: log, value: "candidate"}
	a := keyedSelected{&selected{name: "a", field: "a", key: "a", log: log}}
	b := keyedSelected{&selected{name: "b", field: "b", key: "b", log: log}}
	for _, dynamic := range []DynamicService{global, a, b} {
		if err := service.Register("managed", dynamic); err != nil {
			t.Fatal(err)
		}
	}
	return service, store, log, global, a, b
}

func TestKeyedChangeRestartsOnlyItsBatch(t *testing.T) {
	service, store, log, global, a, _ := keyedSetup(t)
	if err := service.UpdateDocument(t.Context(), "managed", json.RawMessage(`{"a":2}`)); err != nil {
		t.Fatal(err)
	}
	// The unkeyed service validates every change but is not restarted by one
	// outside its selection; the other platform is not touched at all.
	want := []string{"prepare:global", "prepare:a", "stop:a", "apply:global", "apply:a", "start:a"}
	if got := log.get(); !slices.Equal(got, want) {
		t.Fatalf("events = %v, want %v", got, want)
	}
	if !Same(store.saved, json.RawMessage(`{"global":1,"a":2,"b":1}`)) {
		t.Fatalf("saved %s", store.saved)
	}
	if len(a.seen) != 1 || a.seen[0] != global.value {
		t.Fatalf("keyed service did not see the prepared candidate: %v", a.seen)
	}
}

func TestUnkeyedChangeStopsDependentsInReverseOrder(t *testing.T) {
	service, _, log, _, _, _ := keyedSetup(t)
	if err := service.UpdateDocument(t.Context(), "managed", json.RawMessage(`{"global":2}`)); err != nil {
		t.Fatal(err)
	}
	want := []string{"prepare:global", "prepare:a", "prepare:b", "stop:b", "stop:a", "stop:global", "apply:global", "apply:a", "apply:b", "start:global", "start:a", "start:b"}
	if got := log.get(); !slices.Equal(got, want) {
		t.Fatalf("events = %v, want %v", got, want)
	}
}

func TestKeyedBatchesDoNotWaitForEachOther(t *testing.T) {
	service, store, log, _, a, _ := keyedSetup(t)
	a.block = make(chan struct{})
	first := make(chan error, 1)
	go func() { first <- service.UpdateDocument(context.Background(), "managed", json.RawMessage(`{"a":2}`)) }()
	waitFor(t, func() bool { return slices.Contains(log.get(), "stop:a") })
	// Platform a is still draining; platform b updates without waiting.
	second := make(chan error, 1)
	go func() { second <- service.UpdateDocument(context.Background(), "managed", json.RawMessage(`{"b":2}`)) }()
	select {
	case err := <-second:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("an update of another platform waited for a draining platform")
	}
	if !Same(store.saved, json.RawMessage(`{"global":1,"a":1,"b":2}`)) {
		t.Fatalf("saved %s", store.saved)
	}
	close(a.block)
	if err := <-first; err != nil {
		t.Fatal(err)
	}
	// The later save merges onto the document the other batch saved.
	if !Same(store.saved, json.RawMessage(`{"global":1,"a":2,"b":2}`)) {
		t.Fatalf("saved %s", store.saved)
	}
	document, _ := service.Document("managed")
	if !Same(document, store.saved) {
		t.Fatalf("document %s differs from storage %s", document, store.saved)
	}
}

func TestSameKeyUpdatesAreSerialized(t *testing.T) {
	service, store, log, _, a, _ := keyedSetup(t)
	release := make(chan struct{})
	a.block = release
	first := make(chan error, 1)
	go func() { first <- service.UpdateDocument(context.Background(), "managed", json.RawMessage(`{"a":2}`)) }()
	waitFor(t, func() bool { return slices.Contains(log.get(), "stop:a") })
	second := make(chan error, 1)
	go func() { second <- service.UpdateDocument(context.Background(), "managed", json.RawMessage(`{"a":3}`)) }()
	select {
	case <-second:
		t.Fatal("a second update of the same platform ran while it drained")
	case <-time.After(100 * time.Millisecond):
	}
	close(release)
	if err := <-first; err != nil {
		t.Fatal(err)
	}
	if err := <-second; err != nil {
		t.Fatal(err)
	}
	if !Same(store.saved, json.RawMessage(`{"global":1,"a":3,"b":1}`)) {
		t.Fatalf("saved %s", store.saved)
	}
}

func TestFailedKeyedSaveRestartsOnlyItsBatch(t *testing.T) {
	service, store, log, _, _, _ := keyedSetup(t)
	store.fail = errors.New("write failed")
	if err := service.UpdateDocument(t.Context(), "managed", json.RawMessage(`{"b":2}`)); !errors.Is(err, store.fail) {
		t.Fatal(err)
	}
	want := []string{"prepare:global", "prepare:b", "stop:b", "start:b"}
	if got := log.get(); !slices.Equal(got, want) {
		t.Fatalf("events = %v, want %v", got, want)
	}
	document, _ := service.Document("managed")
	if !Same(document, json.RawMessage(`{"global":1,"a":1,"b":1}`)) {
		t.Fatalf("a failed save changed the document: %s", document)
	}
}

func TestUnregisteredServiceLeavesUpdates(t *testing.T) {
	service, _, log, _, a, _ := keyedSetup(t)
	service.Unregister("managed", a)
	if err := service.UpdateDocument(t.Context(), "managed", json.RawMessage(`{"a":2}`)); err != nil {
		t.Fatal(err)
	}
	if got := log.get(); slices.Contains(got, "stop:a") || !slices.Contains(got, "prepare:global") {
		t.Fatalf("events = %v", got)
	}
}

func TestProcessRegistrationClosesAtBegin(t *testing.T) {
	service := newService(t, "test", nil, nil)
	if err := service.RegisterProcess(nil); !errors.Is(err, ErrStarted) {
		t.Fatal(err)
	}
	if services := service.Begin(); len(services) != 0 {
		t.Fatal(services)
	}
	if err := service.RegisterProcess(processFunc(func(context.Context) error { return nil })); !errors.Is(err, ErrStarted) {
		t.Fatal(err)
	}
}

type processFunc func(context.Context) error

func (run processFunc) Run(ctx context.Context) error { return run(ctx) }

func waitFor(t *testing.T, condition func() bool) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for !condition() {
		if time.Now().After(deadline) {
			t.Fatal("condition not reached")
		}
		time.Sleep(time.Millisecond)
	}
}

type lifecycleRecorder struct {
	name                                     string
	events                                   *[]string
	prepareErr, stopErr, updateErr, startErr error
}

func (service *lifecycleRecorder) record(action string) {
	*service.events = append(*service.events, action+":"+service.name)
}
func (service *lifecycleRecorder) Prepare(_ context.Context, document json.RawMessage) (Prepared, error) {
	service.record("prepare")
	if service.prepareErr != nil {
		return Prepared{}, service.prepareErr
	}
	return Prepared{Apply: func(ctx context.Context) error { return service.UpdateConfig(ctx, document) }}, nil
}
func (service *lifecycleRecorder) Stop(context.Context) error {
	service.record("stop")
	return service.stopErr
}
func (service *lifecycleRecorder) Start(ctx context.Context) error {
	service.record("start")
	if err := ctx.Err(); err != nil {
		return err
	}
	return service.startErr
}
func (service *lifecycleRecorder) UpdateConfig(context.Context, json.RawMessage) error {
	service.record("update")
	return service.updateErr
}

type lifecycleStore struct {
	events *[]string
	fail   error
	cancel context.CancelFunc
}

func (store *lifecycleStore) Load(context.Context) (json.RawMessage, error) {
	return json.RawMessage(`{"value":1}`), nil
}
func (store *lifecycleStore) Save(context.Context, json.RawMessage) error {
	*store.events = append(*store.events, "save")
	if store.cancel != nil {
		store.cancel()
	}
	return store.fail
}

func TestDynamicServicesStopInReverseThenUpdateAndStartInOrder(t *testing.T) {
	var events []string
	service := newEngine(t)
	store := &lifecycleStore{events: &events}
	if err := service.Manage("domain", store, json.RawMessage(`{"value":1}`)); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"database", "consumer", "api"} {
		if err := service.Register("domain", &lifecycleRecorder{name: name, events: &events}); err != nil {
			t.Fatal(err)
		}
	}
	if err := service.UpdateDocument(t.Context(), "domain", json.RawMessage(`{"value":2}`)); err != nil {
		t.Fatal(err)
	}
	want := []string{"prepare:database", "prepare:consumer", "prepare:api", "stop:api", "stop:consumer", "stop:database", "save", "update:database", "update:consumer", "update:api", "start:database", "start:consumer", "start:api"}
	if !reflect.DeepEqual(events, want) {
		t.Fatalf("update ordering: %v", events)
	}
}

func TestDynamicUpdateFailuresPreserveDependencyOrder(t *testing.T) {
	failure := errors.New("fixture failure")
	for _, kind := range []string{"validation", "stop", "save", "update", "start"} {
		t.Run(kind, func(t *testing.T) {
			var events []string
			service := newEngine(t)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			store := &lifecycleStore{events: &events}
			_ = service.Manage("domain", store, json.RawMessage(`{"value":1}`))
			dependency := &lifecycleRecorder{name: "dependency", events: &events}
			dependent := &lifecycleRecorder{name: "dependent", events: &events}
			switch kind {
			case "validation":
				dependency.prepareErr = failure
			case "stop":
				dependency.stopErr = failure
			case "save":
				store.fail, store.cancel = failure, cancel
			case "update":
				dependency.updateErr = failure
			case "start":
				dependency.startErr = failure
			}
			_ = service.Register("domain", dependency)
			_ = service.Register("domain", dependent)
			if err := service.UpdateDocument(ctx, "domain", json.RawMessage(`{"value":2}`)); !errors.Is(err, failure) {
				t.Fatal(err)
			}
			document, _ := service.Document("domain")
			want := map[string][]string{
				"validation": {"prepare:dependency"},
				"stop":       {"prepare:dependency", "prepare:dependent", "stop:dependent", "stop:dependency", "start:dependent"},
				"save":       {"prepare:dependency", "prepare:dependent", "stop:dependent", "stop:dependency", "save", "start:dependency", "start:dependent"},
				"update":     {"prepare:dependency", "prepare:dependent", "stop:dependent", "stop:dependency", "save", "update:dependency", "update:dependent"},
				"start":      {"prepare:dependency", "prepare:dependent", "stop:dependent", "stop:dependency", "save", "update:dependency", "update:dependent", "start:dependency"},
			}[kind]
			if !reflect.DeepEqual(events, want) {
				t.Fatalf("events: %v; want %v", events, want)
			}
			value := `{"value":1}`
			if kind == "update" || kind == "start" {
				value = `{"value":2}`
			}
			if !Same(document, json.RawMessage(value)) {
				t.Fatalf("saved state: %s", document)
			}
		})
	}
}

// inject builds the injections a container would pass to a constructor.
func inject(values map[gioc.Token]any) gioc.Injections {
	injections := gioc.Injections{}
	for token, value := range values {
		injections = append(injections, &gioc.Injection{Token: token, Instance: value})
	}
	return injections
}

// newSettings restores seed from store, as the container would.
func newSettings(t *testing.T, seed Configuration, store Store) *Settings {
	t.Helper()
	settings, err := NewSettings(inject(map[gioc.Token]any{
		react.ApplicationContextToken: context.Background(),
		react.ConfigurationToken:      seed,
		react.RuntimeStoreToken:       store,
	}))
	if err != nil {
		t.Fatal(err)
	}
	return settings
}

// newService builds a lifecycle named name that follows settings, or fresh
// in-memory settings when nil.
func newService(t *testing.T, name string, settings *Settings, config *Config) *Service {
	t.Helper()
	if settings == nil {
		settings = newSettings(t, &testSettings{}, &MemoryStore{})
	}
	service, err := NewService(inject(map[gioc.Token]any{
		react.ApplicationContextToken: context.Background(),
		react.ApplicationNameToken:    name,
		react.RuntimeSettingsToken:    settings,
		react.RuntimeConfigToken:      config,
	}))
	if err != nil {
		t.Fatal(err)
	}
	return service
}

func TestNewSettingsKeepsAnUnconfiguredStoreInMemory(t *testing.T) {
	settings := newSettings(t, &testSettings{Value: 4}, (*MemoryStore)(nil))
	if err := settings.Update(context.Background(), []byte(`{"Value":5}`)); err != nil {
		t.Fatal(err)
	}
	if CurrentOf[*testSettings](settings).Value != 5 {
		t.Fatalf("current %+v", settings.Current())
	}
	if _, err := NewSettings(inject(map[gioc.Token]any{
		react.ApplicationContextToken: context.Background(),
		react.ConfigurationToken:      (*testSettings)(nil),
		react.RuntimeStoreToken:       nil,
	})); err == nil {
		t.Fatal("a nil configuration was accepted")
	}
}
