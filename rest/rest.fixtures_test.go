package rest

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/0x626f/gioc"
	"github.com/0x626f/react"
)

// recordingLogger keeps every message, prefixed with its level.
type recordingLogger struct {
	mu      sync.Mutex
	entries []string
}

func (logger *recordingLogger) Log(message string, args ...any)   { logger.add("LOG", message, args) }
func (logger *recordingLogger) Trace(message string, args ...any) { logger.add("TRACE", message, args) }
func (logger *recordingLogger) Debug(message string, args ...any) { logger.add("DEBUG", message, args) }
func (logger *recordingLogger) Info(message string, args ...any)  { logger.add("INFO", message, args) }
func (logger *recordingLogger) Warning(message string, args ...any) {
	logger.add("WARNING", message, args)
}
func (logger *recordingLogger) Error(message string, args ...any) { logger.add("ERROR", message, args) }
func (logger *recordingLogger) Fatal(message string, args ...any) { logger.add("FATAL", message, args) }
func (logger *recordingLogger) Panic(message string, args ...any) { logger.add("PANIC", message, args) }

func (logger *recordingLogger) add(level, message string, args []any) {
	logger.mu.Lock()
	defer logger.mu.Unlock()
	logger.entries = append(logger.entries, level+" "+fmt.Sprintf(message, args...))
}

// at are the messages logged at level, without the prefix.
func (logger *recordingLogger) at(level string) []string {
	logger.mu.Lock()
	defer logger.mu.Unlock()
	var messages []string
	for _, entry := range logger.entries {
		if message, ok := strings.CutPrefix(entry, level+" "); ok {
			messages = append(messages, message)
		}
	}
	return messages
}

// all are the messages of every level, each prefixed with its level.
func (logger *recordingLogger) all() []string {
	logger.mu.Lock()
	defer logger.mu.Unlock()
	return slices.Clone(logger.entries)
}

// logged are the messages logged at error level.
func (logger *recordingLogger) logged() []string { return logger.at("ERROR") }

// recordingLifecycle runs its pre-shutdown hooks, then its shutdown hooks,
// on Shutdown, as application.Lifecycle does.
type recordingLifecycle struct {
	mu    sync.Mutex
	pre   []func()
	hooks []func()
}

func (lifecycle *recordingLifecycle) Await() {}
func (lifecycle *recordingLifecycle) AddHook(hook func()) {
	lifecycle.mu.Lock()
	defer lifecycle.mu.Unlock()
	lifecycle.hooks = append(lifecycle.hooks, hook)
}
func (lifecycle *recordingLifecycle) AddPreShutdownHook(hook func()) {
	lifecycle.mu.Lock()
	defer lifecycle.mu.Unlock()
	lifecycle.pre = append(lifecycle.pre, hook)
}
func (lifecycle *recordingLifecycle) DeriveContext() (context.Context, context.CancelFunc) {
	return context.WithCancel(context.Background())
}
func (lifecycle *recordingLifecycle) Shutdown() {
	lifecycle.mu.Lock()
	hooks := slices.Concat(lifecycle.pre, lifecycle.hooks)
	lifecycle.pre, lifecycle.hooks = nil, nil
	lifecycle.mu.Unlock()
	for _, hook := range hooks {
		hook()
	}
}

// harness is a composed REST module listening on a local port.
type harness struct {
	server    *Server
	hook      ShutdownHook
	logger    *recordingLogger
	lifecycle *recordingLifecycle
}

// localConfig listens on a port of the loopback interface the system chooses.
func localConfig() *Config { return &Config{Host: "127.0.0.1"} }

// compose builds module with the globals the server injects, config among
// them, and returns the container's error.
func compose(t *testing.T, config *Config, module *gioc.Module, imports ...*gioc.Module) (*harness, error) {
	t.Helper()
	harness := &harness{logger: &recordingLogger{}, lifecycle: &recordingLifecycle{}}
	globals := gioc.NewModule("GlobalsModule").Global().Provide(
		gioc.ValueProvider[context.Context](react.ApplicationContextToken, t.Context(), true),
		gioc.ValueProvider[react.ILifecycle](react.ApplicationLifecycleToken, harness.lifecycle, true),
		gioc.ValueProvider[react.ILogger](react.LoggerToken, harness.logger, true),
		ProvideConfig(config),
	)
	root := gioc.NewModule("RootModule").Import(globals, module.Import(imports...))
	container := gioc.NewContainer()
	if err := container.AddModules(root); err != nil {
		return nil, err
	}
	if err := container.Run(); err != nil {
		return nil, err
	}
	server, err := gioc.Get[*Server](container, ServerToken, root)
	if err != nil {
		return nil, err
	}
	harness.server = server
	if harness.hook, err = gioc.Get[ShutdownHook](container, ShutdownHookToken, root); err != nil {
		return nil, err
	}
	t.Cleanup(harness.lifecycle.Shutdown)
	return harness, nil
}

// mustCompose is compose that fails the test on an error.
func mustCompose(t *testing.T, options *RegisterOptions, imports ...*gioc.Module) *harness {
	t.Helper()
	harness, err := compose(t, localConfig(), Register(options), imports...)
	if err != nil {
		t.Fatalf("compose: %v", err)
	}
	return harness
}

// reply is a response read in full.
type reply struct {
	status int
	header http.Header
	body   string
	// closed reports a "Connection: close" answer.
	closed bool
}

// call sends method to path with body (none when empty) and reads the reply.
func (harness *harness) call(t *testing.T, method, path, body string, headers ...string) reply {
	t.Helper()
	var reader io.Reader
	if body != "" {
		reader = strings.NewReader(body)
	}
	request, err := http.NewRequestWithContext(t.Context(), method, "http://"+harness.server.Address().String()+path, reader)
	if err != nil {
		t.Fatalf("new request: %v", err)
	}
	for index := 0; index+1 < len(headers); index += 2 {
		request.Header.Set(headers[index], headers[index+1])
	}
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatalf("%s %s: %v", method, path, err)
	}
	defer response.Body.Close()
	content, err := io.ReadAll(response.Body)
	if err != nil {
		t.Fatalf("read %s %s: %v", method, path, err)
	}
	return reply{status: response.StatusCode, header: response.Header, body: string(content), closed: response.Close}
}

// expect fails the test unless reply has status and body.
func (reply reply) expect(t *testing.T, status int, body string) {
	t.Helper()
	if reply.status != status || reply.body != body {
		t.Fatalf("reply = %d %q, want %d %q", reply.status, reply.body, status, body)
	}
}

// controller is an IController of resources.
type controller struct {
	resources []*Resource
}

func (controller *controller) Resources() []*Resource { return controller.resources }

// static registers a controller under token whose resource, when not nil,
// serves method with handle.
func static(token gioc.Token, method string, resource *Resource, handle HandlerFunc) *Provider[IController] {
	if resource != nil {
		resource.WithEndpoint(Endpoint(method, handle))
	}
	return Controller(token, nil, func(gioc.Injections) (IController, error) {
		return &controller{resources: []*Resource{resource}}, nil
	})
}

// value is a Provider constructor that returns value.
func value[T any](result T) gioc.Constructor[T] {
	return func(gioc.Injections) (T, error) { return result, nil }
}

// eventually fails the test unless condition holds within a second; it
// checks every millisecond.
func eventually(t *testing.T, condition func() bool) {
	t.Helper()
	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()
	deadline := time.After(time.Second)
	for !condition() {
		select {
		case <-ticker.C:
		case <-deadline:
			t.Fatal("the condition did not hold within a second")
		}
	}
}

// trace records the stages a request passes, in order.
type trace struct {
	mu     sync.Mutex
	stages []string
}

func (trace *trace) add(stage string) {
	trace.mu.Lock()
	defer trace.mu.Unlock()
	trace.stages = append(trace.stages, stage)
}

func (trace *trace) all() []string {
	trace.mu.Lock()
	defer trace.mu.Unlock()
	return slices.Clone(trace.stages)
}
