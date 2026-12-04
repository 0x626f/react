package application

import (
	"context"
	"errors"
	"fmt"

	"github.com/0x626f/gioc"
	"github.com/0x626f/react"
)

// Setup builds root and everything it imports in one container, once. root
// imports Register and the domain modules; Setup fails with ErrBootstrap, naming
// react.ApplicationContextToken, when it provides no lifetime context. Every
// failure wraps ErrBootstrap, and a failed construction still runs the shutdown
// hooks.
func Setup(root *gioc.Module) (*Process, error) {
	if root == nil {
		return nil, fmt.Errorf("%w: the root module is required", ErrBootstrap)
	}
	capture, shutdown := captureLifecycle()
	module := gioc.NewModule("ApplicationProcessModule").Import(capture, root)
	container := gioc.NewContainer()
	fail := func(err error) (*Process, error) {
		return nil, errors.Join(err, shutdown())
	}
	if err := container.AddModules(module); err != nil {
		return fail(fmt.Errorf("%w: %w", ErrBootstrap, err))
	}
	if err := container.Run(); err != nil {
		return fail(fmt.Errorf("%w: %w", ErrBootstrap, err))
	}
	ctx, err := gioc.Get[context.Context](container, react.ApplicationContextToken, module)
	if err != nil {
		return fail(fmt.Errorf("%w: the root module must import Register, which provides %s: %w", ErrBootstrap, react.ApplicationContextToken, err))
	}
	return &Process{ctx: ctx, shutdown: shutdown}, nil
}

// Run blocks until the application context ends, by an interruption signal or
// a Lifecycle shutdown, then runs the shutdown hooks that release
// infrastructure. Services start themselves, for example by registering with
// the runtime.ConfigurationService and calling its Start while the domain is
// constructed; Run starts nothing. A second call fails with ErrRan. It returns
// the result of Lifecycle.Shutdown: the hooks' panics, and the hooks that had
// not finished when the shutdown timeout passed (ErrShutdownTimeout), after
// which Run returns without waiting for them.
func (process *Process) Run() error {
	if !process.ran.CompareAndSwap(false, true) {
		return ErrRan
	}
	<-process.ctx.Done()
	return process.shutdown()
}

// Shutdown runs the shutdown hooks and ends the application's context, for a
// process that is never Run. After Run it does nothing more. It returns the
// result of Lifecycle.Shutdown, the same on every call.
func (process *Process) Shutdown() error {
	return process.shutdown()
}

// captureLifecycle ensures partial construction still closes resources. The
// returned shutdown reports the result of Lifecycle.Shutdown.
func captureLifecycle() (*gioc.Module, func() error) {
	var lifecycle *Lifecycle
	module := gioc.NewModule("ApplicationLifecycleCaptureModule").Global().Provide(
		gioc.FactoryProvider("ApplicationLifecycleCapture", gioc.NewFactory(gioc.Inject(react.ApplicationLifecycleToken), gioc.Singleton, func(values gioc.Injections) (*Lifecycle, error) {
			values.Require(react.ApplicationLifecycleToken)
			lifecycle = ResolveLifecycle(values)
			return lifecycle, nil
		}), false),
	)
	return module, func() error {
		if lifecycle == nil {
			return nil
		}
		return lifecycle.shutdown()
	}
}
