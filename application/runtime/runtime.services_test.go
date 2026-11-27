package runtime

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"testing"
	"time"
)

type recordedService struct {
	name    string
	events  *[]string
	failure error
}

func (service *recordedService) Start(context.Context) error {
	*service.events = append(*service.events, "start "+service.name)
	return service.failure
}

func (service *recordedService) Update(*struct{}) error { return nil }

func (service *recordedService) Stop(context.Context) error {
	*service.events = append(*service.events, "stop "+service.name)
	return nil
}

func TestServicesStartInOrderStopInReverseAndRestart(t *testing.T) {
	events := []string{}
	services := NewServices(context.Background(), "test")
	for _, name := range []string{"a", "b", "c"} {
		if err := Add[struct{}](services, &recordedService{name: name, events: &events}); err != nil {
			t.Fatal(err)
		}
	}
	if err := services.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := Add[struct{}](services, &recordedService{name: "late", events: &events}); !errors.Is(err, ErrState) {
		t.Fatalf("add while running = %v", err)
	}
	if err := services.Stop(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := services.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	want := []string{"start a", "start b", "start c", "stop c", "stop b", "stop a", "start a", "start b", "start c"}
	if !slices.Equal(events, want) {
		t.Fatalf("events = %v, want %v", events, want)
	}
	if !services.Running() {
		t.Fatal("restarted services do not report running")
	}
}

func TestServicesStartFailureStopsStartedServices(t *testing.T) {
	events := []string{}
	failure := errors.New("refused")
	services := NewServices(context.Background(), "test")
	_ = Add[struct{}](services, &recordedService{name: "a", events: &events})
	_ = Add[struct{}](services, &recordedService{name: "b", events: &events, failure: failure})
	_ = Add[struct{}](services, &recordedService{name: "c", events: &events})
	if err := services.Start(context.Background()); !errors.Is(err, failure) {
		t.Fatalf("start = %v", err)
	}
	want := []string{"start a", "start b", "stop a"}
	if !slices.Equal(events, want) {
		t.Fatalf("events = %v, want %v", events, want)
	}
	if services.Status().State != Failed {
		t.Fatalf("state = %v", services.Status().State)
	}
}

func TestServicesWorkerFailureFailsAndStopsTheOthers(t *testing.T) {
	failure := errors.New("rejected")
	services := NewServices(context.Background(), "test")
	stopped := make(chan struct{})
	_ = services.Go(func(ctx context.Context) error {
		<-ctx.Done()
		close(stopped)
		return nil
	})
	_ = services.Go(func(context.Context) error { return failure })
	if err := services.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	select {
	case <-stopped:
	case <-time.After(time.Second):
		t.Fatal("a failed run did not stop its other workers")
	}
	deadline := time.Now().Add(time.Second)
	for services.Status().State != Failed && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if services.Status().State != Failed {
		t.Fatalf("state = %v", services.Status().State)
	}
}

func TestServicesEveryRunsAtStartAndStops(t *testing.T) {
	ran := make(chan struct{}, 1)
	services := NewServices(context.Background(), "test")
	_ = services.Every(time.Hour, func(context.Context) {
		select {
		case ran <- struct{}{}:
		default:
		}
	})
	if err := services.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	select {
	case <-ran:
	case <-time.After(time.Second):
		t.Fatal("periodic work did not run at start")
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := services.Stop(ctx); err != nil {
		t.Fatal(err)
	}
	if _, ok := Lookup[*worker](services); !ok {
		t.Fatal("lookup did not find the registered worker")
	}
}

type testSettings struct{ Value int }

func (settings *testSettings) ServiceConfiguration() any { return settings }
func (settings *testSettings) ApplyServiceConfiguration(raw json.RawMessage) error {
	return json.Unmarshal(raw, settings)
}
func (settings *testSettings) ValidateUpdate() error {
	if settings.Value < 0 {
		return errors.New("negative")
	}
	return nil
}
func (settings *testSettings) With(raw json.RawMessage) (Settings, error) {
	candidate := *settings
	return &candidate, candidate.ApplyServiceConfiguration(raw)
}

type startedValue struct {
	settings *SettingsService
	values   *[]int
}

func (service *startedValue) Update(*struct{}) error { return nil }

func (service *startedValue) Start(context.Context) error {
	*service.values = append(*service.values, CurrentOf[*testSettings](service.settings).Value)
	return nil
}
func (service *startedValue) Stop(context.Context) error { return nil }

func TestUpdateRestartsRunningServicesWithTheSavedSettings(t *testing.T) {
	config := NewConfigurationService()
	store := &MemoryStore{}
	settings, err := NewSettingsService(context.Background(), &testSettings{Value: 1}, store, config)
	if err != nil {
		t.Fatal(err)
	}
	services := NewServices(context.Background(), "test")
	values := []int{}
	_ = Add[struct{}](services, &startedValue{settings: settings, values: &values})
	if err = services.Follow(config, settings); err != nil {
		t.Fatal(err)
	}
	// A stopped service takes the saved settings without starting.
	if err = settings.Update(context.Background(), json.RawMessage(`{"Value":2}`)); err != nil {
		t.Fatal(err)
	}
	if len(values) != 0 || services.Running() {
		t.Fatalf("an update started stopped services: %v", values)
	}
	if err = services.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err = settings.Update(context.Background(), json.RawMessage(`{"Value":3}`)); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(values, []int{2, 3}) || !services.Running() {
		t.Fatalf("started with %v", values)
	}
	// A rejected change is never saved and never stops the services.
	if err = settings.Update(context.Background(), json.RawMessage(`{"Value":-1}`)); err == nil {
		t.Fatal("invalid settings accepted")
	}
	saved, _ := store.Load(context.Background())
	if !Same(saved, json.RawMessage(`{"Value":3}`)) || !services.Running() || len(values) != 2 {
		t.Fatalf("rejected change saved %s or restarted %v", saved, values)
	}
}

// The status names the service as given and reports failures by their code.
func TestServicesStatusNamesServiceAndFailureCode(t *testing.T) {
	services := NewServices(t.Context(), "dex-ramp")
	if got := services.Status().Service; got != "dex-ramp" {
		t.Fatalf("status service = %q, want dex-ramp", got)
	}
	failing := func(context.Context) error { return errors.New("boom") }
	if err := services.OnStart(failing); err != nil {
		t.Fatal(err)
	}
	if err := services.Start(t.Context()); err == nil || services.Status().ErrorCode != FailureCode {
		t.Fatalf("start %v, status %+v", err, services.Status())
	}
	services.UseErrorCodes(func(error) string { return "rejected" })
	if err := services.Start(t.Context()); err == nil || services.Status().ErrorCode != "rejected" || services.Status().State != Failed {
		t.Fatalf("start %v, status %+v", err, services.Status())
	}
}

// Lookup finds a service registered with Add by its own type.
func TestLookupFindsServicesRegisteredWithAdd(t *testing.T) {
	services := NewServices(context.Background(), "test")
	var events []string
	recorded := &recordedService{name: "a", events: &events}
	if err := Add[struct{}](services, recorded); err != nil {
		t.Fatal(err)
	}
	if found, ok := Lookup[*recordedService](services); !ok || found != recorded {
		t.Fatalf("lookup = %v, %v", found, ok)
	}
	if _, ok := Lookup[*startedValue](services); ok {
		t.Fatal("lookup found an unregistered type")
	}
}
