package redis

import (
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/0x626f/gioc"
	"github.com/0x626f/react"
	"github.com/alicebob/miniredis/v2"
)

// recordingLogger is a react.ILogger that keeps error records.
type recordingLogger struct {
	mu     sync.Mutex
	errors []string
}

func (logger *recordingLogger) record(msg string, args ...any) {
	logger.mu.Lock()
	defer logger.mu.Unlock()
	logger.errors = append(logger.errors, fmt.Sprintf(msg, args...))
}
func (logger *recordingLogger) Log(string, ...any)            {}
func (logger *recordingLogger) Trace(string, ...any)          {}
func (logger *recordingLogger) Debug(string, ...any)          {}
func (logger *recordingLogger) Info(string, ...any)           {}
func (logger *recordingLogger) Warning(string, ...any)        {}
func (logger *recordingLogger) Error(msg string, args ...any) { logger.record(msg, args...) }
func (logger *recordingLogger) Fatal(msg string, args ...any) { logger.record(msg, args...) }
func (logger *recordingLogger) Panic(msg string, args ...any) { logger.record(msg, args...) }
func (logger *recordingLogger) logged() []string {
	logger.mu.Lock()
	defer logger.mu.Unlock()
	return slices.Clone(logger.errors)
}

// newMiniredisContainer runs a container whose Service talks to a fresh
// miniredis and, when streams is not nil, whose StreamsService uses streams.
// The application shuts down when the test ends.
func newMiniredisContainer(t *testing.T, streams *StreamsConfig) (*miniredis.Miniredis, *gioc.Container) {
	t.Helper()
	server := miniredis.RunT(t)
	host, port, _ := strings.Cut(server.Addr(), ":")
	number, err := strconv.Atoi(port)
	if err != nil {
		t.Fatal(err)
	}
	modules := []*gioc.Module{Register(nil)}
	if streams != nil {
		modules = []*gioc.Module{
			gioc.NewModule("RedisStreamsTestConfigModule").Global().Provide(ProvideStreamsConfig(streams)),
			Register(Options().WithStreams(true)),
		}
	}
	container, err := build(t, &Config{Host: host, Port: uint16(number)}, &recordingLogger{}, modules...)
	if err != nil {
		t.Fatal(err)
	}
	lifecycle, err := gioc.Get[react.ILifecycle](container, react.ApplicationLifecycleToken)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := lifecycle.Shutdown(); err != nil {
			t.Errorf("shutdown: %v", err)
		}
	})
	return server, container
}

// eventually polls condition every few milliseconds until it holds, and fails
// the test with message after five seconds.
func eventually(t *testing.T, message string, condition func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !condition() {
		if time.Now().After(deadline) {
			t.Fatal(message)
		}
		time.Sleep(10 * time.Millisecond)
	}
}
