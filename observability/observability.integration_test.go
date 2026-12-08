package observability_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"slices"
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
		observability.ProvideConfig(observability.Config().WithLevel(author.NONE)),
		application.ProvideConfig(application.Config().WithName("pricing")),
	)
	container := gioc.NewContainer()
	if err := container.AddModules(
		configModule,
		application.Register(nil),
		observability.Register(),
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
	if err := lifecycle.Shutdown(); err != nil {
		t.Fatalf("application shutdown failed: %v", err)
	}
	if derived.Err() == nil {
		t.Fatal("application shutdown did not cancel a derived service context")
	}
}

// newService builds a service as the container does, for name and id.
func newService(t *testing.T, name string, id *string) *observability.Service {
	t.Helper()
	return newTaggedService(t, name, id, nil)
}

// newTaggedService builds a service as the container does, for name, id and tag.
func newTaggedService(t *testing.T, name string, id, tag *string) *observability.Service {
	t.Helper()
	service, err := observability.NewService(gioc.Injections{
		{Token: react.ApplicationNameToken, Instance: name},
		{Token: react.ApplicationIdToken, Instance: id},
		{Token: react.ApplicationTagToken, Instance: tag},
	})
	if err != nil {
		t.Fatal(err)
	}
	return service
}

func bufferLogger(out *bytes.Buffer, level author.LogLevel) *author.Logger {
	return author.New(author.Config{Level: level, Format: author.JSON, Out: out, Err: out})
}

func TestTheLoggerIsSetOnceAndRequired(t *testing.T) {
	service := newService(t, "", nil)
	var err error
	if err = service.Info(context.Background(), "no logger"); !errors.Is(err, observability.ErrNoLogger) {
		t.Fatalf("without a logger: %v", err)
	}
	if _, err = service.Record(context.Background()); !errors.Is(err, observability.ErrNoLogger) {
		t.Fatalf("record without a logger: %v", err)
	}
	if err = service.SetLogger(nil); !errors.Is(err, observability.ErrNoLogger) {
		t.Fatalf("nil logger: %v", err)
	}
	if err = service.SetLogger(&plainLogger{}); !errors.Is(err, observability.ErrUnsupportedLogger) {
		t.Fatalf("plain logger: %v", err)
	}
	var out bytes.Buffer
	if err = service.SetLogger(bufferLogger(&out, author.INFO)); err != nil {
		t.Fatal(err)
	}
	if err = service.SetLogger(bufferLogger(&out, author.INFO)); !errors.Is(err, observability.ErrLoggerSet) {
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

func decode(t *testing.T, line string) map[string]any {
	t.Helper()
	var record map[string]any
	if err := json.Unmarshal([]byte(line), &record); err != nil {
		t.Fatalf("not JSON: %q", line)
	}
	return record
}

func TestEveryLevelWritesAJSONRecordWithTheContext(t *testing.T) {
	var out bytes.Buffer
	service := newService(t, "", nil)
	_ = service.SetLogger(bufferLogger(&out, author.TRACE))
	for level, write := range map[string]func(context.Context, string, ...any) error{
		"TRACE": service.Trace, "DEBUG": service.Debug, "INFO": service.Info, "WARNING": service.Warning, "ERROR": service.Error,
	} {
		out.Reset()
		if err := write(observability.WithRequestId(context.Background(), "r-1"), "at %s", level); err != nil {
			t.Fatal(err)
		}
		record := decode(t, strings.TrimSpace(out.String()))
		if record["level"] != level || record["message"] != "at "+level || record["requestId"] != "r-1" || len(record) != 3 {
			t.Errorf("%s: %v", level, record)
		}
	}
}

func TestRecordAddsFieldsToTheContextRecord(t *testing.T) {
	var out bytes.Buffer
	service := newService(t, "", nil)
	_ = service.SetLogger(bufferLogger(&out, author.INFO))
	record, err := service.Record(telemetryContext())
	if err != nil {
		t.Fatal(err)
	}
	var built observability.JsonLogRecord = record
	built.String("pair", "BTC").Info("quote computed")
	decoded := decode(t, strings.TrimSpace(out.String()))
	if decoded["pair"] != "BTC" || decoded["message"] != "quote computed" || decoded["correlationId"] != "order-42" {
		t.Fatalf("record %v", decoded)
	}
}

func TestRecordsBelowTheLevelAreSkippedAndCarryTheContext(t *testing.T) {
	var out bytes.Buffer
	service := newService(t, "", nil)
	if err := service.SetLogger(bufferLogger(&out, author.DEBUG)); err != nil {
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

// plainLogger is a react.ILogger that is not an *author.Logger.
type plainLogger struct{}

func (*plainLogger) Log(string, ...any)     {}
func (*plainLogger) Trace(string, ...any)   {}
func (*plainLogger) Debug(string, ...any)   {}
func (*plainLogger) Info(string, ...any)    {}
func (*plainLogger) Warning(string, ...any) {}
func (*plainLogger) Error(string, ...any)   {}
func (*plainLogger) Fatal(string, ...any)   {}
func (*plainLogger) Panic(string, ...any)   {}

func TestRecordsCarryTheApplicationNameInstanceIdAndTag(t *testing.T) {
	var out bytes.Buffer
	id, tag := "pricing-1", "prod"
	service := newTaggedService(t, "pricing", &id, &tag)
	_ = service.SetLogger(bufferLogger(&out, author.INFO))
	if err := service.Info(observability.WithTraceId(context.Background(), "4bf9"), "ready"); err != nil {
		t.Fatal(err)
	}
	line := strings.TrimSpace(out.String())
	if !strings.HasPrefix(line, `{"service":{"name":"pricing","instance":{"id":"pricing-1"},"tag":"prod"},"traceId":"4bf9"`) {
		t.Fatalf("record %s", line)
	}
	out.Reset()
	anonymous := newService(t, "", nil)
	_ = anonymous.SetLogger(bufferLogger(&out, author.INFO))
	_ = anonymous.Info(context.Background(), "ready")
	record := decode(t, strings.TrimSpace(out.String()))
	if _, named := record[observability.ServiceField]; named || len(record) != 2 {
		t.Fatalf("empty identity must be left out: %v", record)
	}
	out.Reset()
	named := newService(t, "pricing", nil)
	_ = named.SetLogger(bufferLogger(&out, author.INFO))
	_ = named.Info(context.Background(), "ready")
	if line := strings.TrimSpace(out.String()); !strings.HasPrefix(line, `{"service":{"name":"pricing"},"level"`) {
		t.Fatalf("record %s", line)
	}
}

func TestWithAttributeAppendsWithoutChangingTheParent(t *testing.T) {
	parent := observability.WithAttribute(context.Background(), "pair", "BTC")
	child := observability.WithAttribute(parent, "attempt", 3)
	child = observability.WithAttribute(child, "pair", "ETH")
	if got := observability.ContextAttributes(parent); len(got) != 1 || got["pair"] != "BTC" {
		t.Fatalf("parent attributes changed: %v", got)
	}
	if got := observability.ContextAttributes(child); len(got) != 2 || got["pair"] != "ETH" || got["attempt"] != 3 {
		t.Fatalf("child attributes %v", got)
	}
	var out bytes.Buffer
	service := newService(t, "", nil)
	_ = service.SetLogger(bufferLogger(&out, author.INFO))
	ctx := observability.WithAttribute(child, "error", errors.New("timeout"))
	ctx = observability.WithAttribute(ctx, "nested", observability.Attributes{"depth": 2.5, "ok": true})
	if err := service.Info(observability.WithRequestId(ctx, "r-1"), "quote"); err != nil {
		t.Fatal(err)
	}
	line := strings.TrimSpace(out.String())
	want := `{"requestId":"r-1","attributes":{"attempt":3,"error":"timeout","nested":{"depth":2.5,"ok":true},"pair":"ETH"},"level":"INFO","message":"quote"}`
	if line != want {
		t.Fatalf("record\n got %s\nwant %s", line, want)
	}
	if observability.ContextAttributes(nil) != nil { //nolint:staticcheck // a nil ctx is accepted
		t.Fatal("nil context attributes")
	}
}

func TestRecordsCarryTheGeneratedApplicationIdentity(t *testing.T) {
	container := gioc.NewContainer()
	identity := gioc.NewModule("ReactIntegrationConfig").Global().Provide(
		application.ProvideConfig(application.Config().WithName("pricing")),
		observability.ProvideConfig(observability.Config()),
	)
	if err := container.AddModules(identity, application.Register(nil), observability.Register()); err != nil {
		t.Fatal(err)
	}
	if err := container.Run(); err != nil {
		t.Fatal(err)
	}
	service, err := gioc.Get[*observability.Service](container, react.ObservabilityServiceToken)
	if err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	_ = service.SetLogger(bufferLogger(&out, author.INFO))
	_ = service.Info(context.Background(), "ready")
	line := strings.TrimSpace(out.String())
	if !strings.HasPrefix(line, `{"service":{"name":"pricing","instance":{"id":"application-id-`) || !strings.Contains(line, `"tag":"application-tag-`) {
		t.Fatalf("record %s", line)
	}
}

func TestServiceAttributesAreWrittenInEveryRecordUnderTheContextAttributes(t *testing.T) {
	var out bytes.Buffer
	service := newService(t, "", nil)
	_ = service.SetLogger(bufferLogger(&out, author.INFO))
	if chained := service.WithAttribute("region", "eu").WithAttribute("pair", "BTC"); chained != service {
		t.Fatal("WithAttribute must return its service")
	}
	if err := service.Info(context.Background(), "ready"); err != nil {
		t.Fatal(err)
	}
	ctx := observability.WithAttribute(context.Background(), "pair", "ETH")
	if err := service.Warning(observability.WithAttribute(ctx, "attempt", 2), "retry"); err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSpace(out.String()), "\n")
	want := []string{
		`{"attributes":{"pair":"BTC","region":"eu"},"level":"INFO","message":"ready"}`,
		`{"attributes":{"attempt":2,"pair":"ETH","region":"eu"},"level":"WARNING","message":"retry"}`,
	}
	if !slices.Equal(lines, want) {
		t.Fatalf("records\n got %q\nwant %q", lines, want)
	}
	if got := observability.ContextAttributes(ctx); len(got) != 1 || got["pair"] != "ETH" {
		t.Fatalf("context attributes changed: %v", got)
	}
	var missing *observability.Service
	if missing.WithAttribute("region", "eu") != nil {
		t.Fatal("nil service")
	}
}

func TestStrictReturnsTheRecordAndPanicsWithTheRecordError(t *testing.T) {
	service := newService(t, "", nil)
	func() {
		defer func() {
			if err, _ := recover().(error); !errors.Is(err, observability.ErrNoLogger) {
				t.Fatalf("recovered %v, want %v", err, observability.ErrNoLogger)
			}
		}()
		service.Strict(context.Background())
		t.Fatal("Strict without a logger must panic")
	}()
	var out bytes.Buffer
	_ = service.SetLogger(bufferLogger(&out, author.INFO))
	service.WithAttribute("region", "eu").Strict(observability.WithRequestId(context.Background(), "r-1")).String("pair", "BTC").Info("quote")
	want := `{"requestId":"r-1","attributes":{"region":"eu"},"pair":"BTC","level":"INFO","message":"quote"}`
	if line := strings.TrimSpace(out.String()); line != want {
		t.Fatalf("record\n got %s\nwant %s", line, want)
	}
}
