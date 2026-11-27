package runtime

import (
	"context"
	"encoding/json"
	"slices"
	"sync"
	"testing"
	"time"
)

type recordingTracer struct {
	mu    sync.Mutex
	steps []string
}

type traceKey struct{}

func (tracer *recordingTracer) Begin(ctx context.Context) context.Context {
	return context.WithValue(ctx, traceKey{}, "update")
}

func (tracer *recordingTracer) Step(ctx context.Context, step string, _ time.Duration, err error, _ map[string]string) {
	tracer.mu.Lock()
	defer tracer.mu.Unlock()
	outcome := "ok"
	if err != nil {
		outcome = "failed"
	}
	if ctx.Value(traceKey{}) != "update" {
		outcome += " untagged"
	}
	tracer.steps = append(tracer.steps, step+" "+outcome)
}

func TestSettingsUpdatesAreTraced(t *testing.T) {
	config := NewConfigurationService()
	settings, err := NewSettingsService(context.Background(), &testSettings{Value: 1}, &MemoryStore{}, config)
	if err != nil {
		t.Fatal(err)
	}
	tracer := &recordingTracer{}
	settings.UseTracer(tracer)
	if err = settings.Update(context.Background(), json.RawMessage(`{"Value":2}`)); err != nil {
		t.Fatal(err)
	}
	if err = settings.Update(context.Background(), json.RawMessage(`{"Value":-1}`)); err == nil {
		t.Fatal("invalid settings accepted")
	}
	want := []string{"bind ok", "validate ok", "bind ok", "validate failed"}
	if !slices.Equal(tracer.steps, want) {
		t.Fatalf("steps %v, want %v", tracer.steps, want)
	}
}

func TestLogTracerIsSilentWithoutDebugLogger(t *testing.T) {
	var tracer *LogTracer
	ctx := tracer.Begin(context.Background())
	tracer.Step(ctx, "bind", time.Millisecond, nil, nil)
	if UpdateID(ctx) != "" {
		t.Fatal("disabled tracer tagged the update")
	}
}
