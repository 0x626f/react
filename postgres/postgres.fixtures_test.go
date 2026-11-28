package postgres

import (
	"fmt"
	"slices"
	"sync"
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
