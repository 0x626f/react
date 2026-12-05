package application

import (
	"os"
	"syscall"
	"testing"

	"github.com/0x626f/gioc"
	"github.com/0x626f/react"
)

func TestOptionsBuildersReplaceSignalsAndLeaveTheReceiverChainable(t *testing.T) {
	options := Options().WithInterruptionSignals(os.Interrupt, syscall.SIGTERM).WithInterruptionSignals(syscall.SIGUSR1)
	if len(options.signals) != 1 || options.signals[0] != syscall.SIGUSR1 {
		t.Fatalf("signals = %v, want only SIGUSR1", options.signals)
	}
}

func TestRegisterReadsTheOptionsWhenCalled(t *testing.T) {
	options := Options().WithShutdownHooks(true)
	module := Register(options)
	options.WithShutdownHooks(false)
	app := gioc.NewModule("FixtureApplicationModule").Global().Import(module).Provide(ProvideConfig(Config().WithName("orders")))
	lifecycle, err := resolve[*Lifecycle](t, react.ApplicationLifecycleToken, app)
	if err != nil || !lifecycle.ShutdownHooksEnabled() {
		t.Fatalf("lifecycle = %v, %v, want hooks enabled as the options were at Register", lifecycle, err)
	}
}
