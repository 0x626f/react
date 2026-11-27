package application

import (
	"context"
	"os"
	"os/signal"

	"github.com/0x626f/gioc"
	"github.com/0x626f/react"
)

// ShutDownHook runs when the application shuts down.
type ShutDownHook = func()

// ContextConfig configures the application's lifetime context.
type ContextConfig struct {
	// Parent is the context the application's context derives from;
	// context.Background() when nil.
	Parent context.Context
	// Interruptions are signals that end the application's context.
	Interruptions []os.Signal
	// EnableShutDownHooks runs the registered hooks on Shutdown.
	EnableShutDownHooks bool
}

// ContextModule provides the application's lifetime context (react.ApplicationContextToken) and
// its Lifecycle (react.ApplicationLifecycleToken) to the whole application.
func ContextModule(config ContextConfig) *gioc.Module {
	module := gioc.NewModule("ApplicationContext").Global()

	if config.Parent == nil {
		config.Parent = context.Background()
	}

	var ctx context.Context
	var cancel context.CancelFunc

	if len(config.Interruptions) > 0 {
		ctx, cancel = signal.NotifyContext(config.Parent, config.Interruptions...)
	} else {
		ctx, cancel = context.WithCancel(config.Parent)
	}

	lifecycle := &Lifecycle{
		ctx:                  ctx,
		cancel:               cancel,
		shutdownHooksEnabled: config.EnableShutDownHooks,
	}

	return module.
		Provide(
			gioc.ValueProvider(react.ApplicationLifecycleToken, lifecycle, true),
			gioc.ValueProvider(react.ApplicationContextToken, ctx, true),
		)
}

// ContextProvider provides ctx as the application's lifetime context.
func ContextProvider(ctx context.Context) gioc.IProvider {
	return gioc.ValueProvider(react.ApplicationContextToken, ctx, true)
}

// Lifecycle owns the application's lifetime context and its shutdown hooks.
// It is the react.ILifecycle that react.ApplicationLifecycleToken resolves.
type Lifecycle struct {
	ctx    context.Context
	cancel context.CancelFunc

	shutdownHooksEnabled bool
	preShutdownHooks     []ShutDownHook
	shutdownHooks        []ShutDownHook
}

var _ react.ILifecycle = (*Lifecycle)(nil)

// Await blocks until the application's context ends.
func (lifecycle *Lifecycle) Await() {
	<-lifecycle.ctx.Done()
}

// Shutdown runs the pre-shutdown hooks, then the shutdown hooks (when
// enabled), and ends the application's context.
func (lifecycle *Lifecycle) Shutdown() {
	if lifecycle.shutdownHooksEnabled {
		for _, hook := range lifecycle.preShutdownHooks {
			hook()
		}
		for _, hook := range lifecycle.shutdownHooks {
			hook()
		}
	}
	lifecycle.cancel()
}

// AddHook registers resource close work that runs on Shutdown.
func (lifecycle *Lifecycle) AddHook(hook ShutDownHook) {
	lifecycle.shutdownHooks = append(lifecycle.shutdownHooks, hook)
}

// AddPreShutdownHook registers work that must finish before ordinary resource
// close hooks. Hooks within each tier retain registration order.
func (lifecycle *Lifecycle) AddPreShutdownHook(hook ShutDownHook) {
	lifecycle.preShutdownHooks = append(lifecycle.preShutdownHooks, hook)
}

// DeriveContext returns a context that ends with the application's context.
func (lifecycle *Lifecycle) DeriveContext() (context.Context, context.CancelFunc) {
	return context.WithCancel(lifecycle.ctx)
}
