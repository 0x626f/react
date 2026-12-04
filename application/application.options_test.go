package application

import (
	"os"
	"syscall"
	"testing"
	"time"
)

func TestOptionsBuildersReplaceSignalsAndLeaveTheReceiverChainable(t *testing.T) {
	options := Options().WithInterruptionSignals(os.Interrupt, syscall.SIGTERM).WithInterruptionSignals(syscall.SIGUSR1)
	if len(options.signals) != 1 || options.signals[0] != syscall.SIGUSR1 {
		t.Fatalf("signals = %v, want only SIGUSR1", options.signals)
	}
}

func TestWithShutdownTimeoutReplacesTheTimeoutAndDefaultsToZero(t *testing.T) {
	options := Options()
	if options.shutdownTimeout != 0 {
		t.Fatalf("default timeout = %v, want 0 (DefaultShutdownTimeout)", options.shutdownTimeout)
	}
	if chained := options.WithShutdownTimeout(time.Second).WithShutdownTimeout(time.Minute); chained != options || options.shutdownTimeout != time.Minute {
		t.Fatalf("timeout = %v, want 1m on the same options", options.shutdownTimeout)
	}
}

func TestWithCloseTimeoutReplacesTheTimeoutAndDefaultsToZero(t *testing.T) {
	options := Options()
	if options.closeTimeout != 0 {
		t.Fatalf("default close timeout = %v, want 0 (a fifth of the shutdown timeout)", options.closeTimeout)
	}
	if chained := options.WithCloseTimeout(time.Second).WithCloseTimeout(2 * time.Second); chained != options || options.closeTimeout != 2*time.Second {
		t.Fatalf("close timeout = %v, want 2s on the same options", options.closeTimeout)
	}
}
