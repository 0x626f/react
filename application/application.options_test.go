package application

import (
	"os"
	"syscall"
	"testing"
)

func TestOptionsBuildersReplaceSignalsAndLeaveTheReceiverChainable(t *testing.T) {
	options := NewOptions().WithInterruptionSignals(os.Interrupt, syscall.SIGTERM).WithInterruptionSignals(syscall.SIGUSR1)
	if len(options.signals) != 1 || options.signals[0] != syscall.SIGUSR1 {
		t.Fatalf("signals = %v, want only SIGUSR1", options.signals)
	}
}
