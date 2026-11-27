package observability_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/0x626f/author"
	"github.com/0x626f/gioc"
	"github.com/0x626f/react"
	"github.com/0x626f/react/application"
	"github.com/0x626f/react/observability"
)

func TestReactIntegrationApplicationConfigAndLogger(t *testing.T) {
	configModule := gioc.NewModule("ReactIntegrationConfig").Global().Provide(
		gioc.ValueProvider(react.LoggerConfigToken, &observability.LoggerConfig{Level: author.NONE}, true),
	)
	container := gioc.NewContainer()
	if err := container.AddModules(
		configModule,
		application.ContextModule(application.ContextConfig{Parent: context.Background(), EnableShutDownHooks: true}),
		observability.Module(),
	); err != nil {
		t.Fatalf("add modules: %v", err)
	}
	if err := container.Run(); err != nil {
		t.Fatalf("run container: %v", err)
	}
	lifecycle, err := gioc.Get[react.ILifecycle](container, react.ApplicationLifecycleToken)
	if err != nil {
		t.Fatalf("resolve application lifecycle: %v", err)
	}
	logger, err := gioc.Get[react.ILogger](container, react.LoggerToken)
	if err != nil || logger == nil {
		t.Fatalf("resolve logger: %v", err)
	}
	first, _ := gioc.Get[*observability.Service](container, react.ObservabilityServiceToken)
	second, _ := gioc.Get[*observability.Service](container, react.ObservabilityServiceToken)
	if first == nil || first == second {
		t.Fatal("each consumer must get its own service")
	}
	derived, cancel := lifecycle.DeriveContext()
	defer cancel()
	lifecycle.Shutdown()
	if derived.Err() == nil {
		t.Fatal("application shutdown did not cancel a derived service context")
	}
}

func TestTheLoggerIsSetOnceAndRequired(t *testing.T) {
	service, err := observability.NewService(nil)
	if err != nil {
		t.Fatal(err)
	}
	if err = service.Info(context.Background(), "no logger"); !errors.Is(err, observability.ErrNoLogger) {
		t.Fatalf("without a logger: %v", err)
	}
	if err = service.SetLogger(nil); !errors.Is(err, observability.ErrNoLogger) {
		t.Fatalf("nil logger: %v", err)
	}
	if err = service.SetLogger(&recordingLogger{}); err != nil {
		t.Fatal(err)
	}
	if err = service.SetLogger(&recordingLogger{}); !errors.Is(err, observability.ErrLoggerSet) {
		t.Fatalf("second logger: %v", err)
	}
	var missing *observability.Service
	if err = missing.Error(context.Background(), "nil service"); !errors.Is(err, observability.ErrNoLogger) {
		t.Fatalf("nil service: %v", err)
	}
}

func telemetryContext() context.Context {
	ctx := observability.WithTraceId(context.Background(), "4bf92f3577b34da6a3ce929d0e0e4736")
	ctx = observability.WithSpanId(ctx, "00f067aa0ba902b7")
	ctx = observability.WithParentSpanId(ctx, "53995c3f42cd8ad8")
	ctx = observability.WithTraceFlags(ctx, "01")
	ctx = observability.WithTraceState(ctx, "vendor=1")
	ctx = observability.WithCorrelationId(ctx, "order-42")
	return observability.WithRequestId(ctx, "request-7")
}

var wantFields = map[string]string{
	"traceId": "4bf92f3577b34da6a3ce929d0e0e4736", "spanId": "00f067aa0ba902b7", "parentSpanId": "53995c3f42cd8ad8",
	"traceFlags": "01", "traceState": "vendor=1", "correlationId": "order-42", "requestId": "request-7",
}

func TestRecordsThroughAPlainLoggerAreJSONWithTheContext(t *testing.T) {
	logger := &recordingLogger{}
	service, _ := observability.NewService(nil)
	if err := service.SetLogger(logger); err != nil {
		t.Fatal(err)
	}
	if err := service.Warning(telemetryContext(), "quote %s failed after %d attempts", "BTC", 3); err != nil {
		t.Fatal(err)
	}
	if err := service.Info(observability.WithRequestId(context.Background(), "r-1"), "plain"); err != nil {
		t.Fatal(err)
	}
	if len(logger.records) != 2 || logger.records[0].level != "warning" || logger.records[1].level != "info" {
		t.Fatalf("records %+v", logger.records)
	}
	var first map[string]string
	if err := json.Unmarshal([]byte(logger.records[0].message), &first); err != nil {
		t.Fatalf("not JSON: %q", logger.records[0].message)
	}
	if first["message"] != "quote BTC failed after 3 attempts" {
		t.Fatalf("message %q", first["message"])
	}
	for name, value := range wantFields {
		if first[name] != value {
			t.Errorf("%s = %q, want %q", name, first[name], value)
		}
	}
	var second map[string]string
	_ = json.Unmarshal([]byte(logger.records[1].message), &second)
	if len(second) != 2 || second["requestId"] != "r-1" || second["message"] != "plain" {
		t.Fatalf("absent keys must be left out: %v", second)
	}
}

func TestRecordsThroughAnAuthorLoggerAreItsJSONRecords(t *testing.T) {
	var out bytes.Buffer
	logger := author.New(author.Config{Level: author.DEBUG, Format: author.JSON, Out: &out, Err: &out})
	service, _ := observability.NewService(nil)
	if err := service.SetLogger(logger); err != nil {
		t.Fatal(err)
	}
	if err := service.Debug(telemetryContext(), "settled %d orders", 2); err != nil {
		t.Fatal(err)
	}
	if err := service.Trace(telemetryContext(), "below the level"); err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSpace(out.String()), "\n")
	if len(lines) != 1 {
		t.Fatalf("lines %q", lines)
	}
	var record map[string]any
	if err := json.Unmarshal([]byte(lines[0]), &record); err != nil {
		t.Fatalf("not JSON: %q", lines[0])
	}
	if !strings.Contains(lines[0], "settled 2 orders") {
		t.Fatalf("message missing: %s", lines[0])
	}
	for name, value := range wantFields {
		if record[name] != value {
			t.Errorf("%s = %v, want %q", name, record[name], value)
		}
	}
}

func TestContextValuesAndFields(t *testing.T) {
	ctx := observability.WithCorrelationId(nil, "c-1")                                                                                       //nolint:staticcheck // a nil ctx is accepted
	if observability.Value(ctx, observability.CorrelationIdCtxKey) != "c-1" || observability.Value(nil, observability.TraceIdCtxKey) != "" { //nolint:staticcheck
		t.Fatal("values")
	}
	if fields := observability.Fields(ctx); len(fields) != 1 || fields["correlationId"] != "c-1" {
		t.Fatalf("fields %v", fields)
	}
	if len(observability.ContextKeys) != len(wantFields) {
		t.Fatalf("keys %v", observability.ContextKeys)
	}
	if observability.Millis(1500000) != "1.500" {
		t.Fatalf("millis %s", observability.Millis(1500000))
	}
}

type record struct{ level, message string }

// recordingLogger is a react.ILogger that is not an *author.Logger.
type recordingLogger struct{ records []record }

func (logger *recordingLogger) add(level, msg string, args ...any) {
	logger.records = append(logger.records, record{level: level, message: fmt.Sprintf(msg, args...)})
}
func (logger *recordingLogger) Log(msg string, args ...any)     { logger.add("log", msg, args...) }
func (logger *recordingLogger) Trace(msg string, args ...any)   { logger.add("trace", msg, args...) }
func (logger *recordingLogger) Debug(msg string, args ...any)   { logger.add("debug", msg, args...) }
func (logger *recordingLogger) Info(msg string, args ...any)    { logger.add("info", msg, args...) }
func (logger *recordingLogger) Warning(msg string, args ...any) { logger.add("warning", msg, args...) }
func (logger *recordingLogger) Error(msg string, args ...any)   { logger.add("error", msg, args...) }
func (logger *recordingLogger) Fatal(msg string, args ...any)   { logger.add("fatal", msg, args...) }
func (logger *recordingLogger) Panic(msg string, args ...any)   { logger.add("panic", msg, args...) }
