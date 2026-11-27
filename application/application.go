package application

import (
	"context"
	"errors"
	"sync"

	"github.com/0x626f/gioc"
	"github.com/0x626f/react"
	"github.com/0x626f/react/application/runtime"
)

// Application is the composed process: the shell and the domain in one
// container. Run owns serving and resource shutdown.
type Application struct {
	ctx      context.Context
	runtime  *runtime.RuntimeConfigurationService
	shutdown func()
	mu       sync.Mutex
	ran      bool
}

// Create builds the shell and the domain modules in one container, once. The
// shell is Module or a module that imports it. No process service starts
// until Run is called; a failed construction still runs the shutdown hooks.
func Create(shell *gioc.Module, domain ...*gioc.Module) (*Application, error) {
	if shell == nil || len(domain) == 0 {
		return nil, errors.New("application: shell and domain modules are required")
	}
	for _, module := range domain {
		if module == nil {
			return nil, errors.New("application: domain module is nil")
		}
	}
	capture, shutdown := captureLifecycle()
	module := gioc.NewModule("ApplicationProcess").Import(append([]*gioc.Module{capture, shell}, domain...)...)
	container := gioc.NewContainer()
	if err := container.AddModules(module); err != nil {
		shutdown()
		return nil, err
	}
	if err := container.Run(); err != nil {
		shutdown()
		return nil, err
	}
	ctx, err := gioc.Get[context.Context](container, ContextToken, module)
	if err != nil {
		shutdown()
		return nil, err
	}
	service, err := gioc.Get[*runtime.RuntimeConfigurationService](container, ConfigurationServiceToken, module)
	if err != nil {
		shutdown()
		return nil, err
	}
	return &Application{ctx: ctx, runtime: service, shutdown: shutdown}, nil
}

// Run starts every registered process service and returns when the
// application context ends or a service exits. A service exit cancels its
// peers; Run waits for all of them before running the shutdown hooks that
// release infrastructure.
func (application *Application) Run() error {
	application.mu.Lock()
	if application.ran {
		application.mu.Unlock()
		return errors.New("application: already ran")
	}
	application.ran = true
	application.mu.Unlock()
	services := application.runtime.Begin()
	defer application.shutdown()
	ctx, cancel := context.WithCancel(application.ctx)
	defer cancel()
	results := make(chan error, len(services))
	for _, service := range services {
		go func() { results <- service.Run(ctx) }()
	}
	remaining := len(services)
	var failures []error
	select {
	case <-ctx.Done():
	case err := <-results:
		remaining--
		failures = append(failures, err)
	}
	cancel()
	for range remaining {
		failures = append(failures, <-results)
	}
	return errors.Join(failures...)
}

// captureLifecycle ensures partial construction still closes resources.
func captureLifecycle() (*gioc.Module, func()) {
	var lifecycle *react.ApplicationService
	var once sync.Once
	module := gioc.NewModule("ApplicationLifecycleCapture").Global().Provide(
		gioc.FactoryProvider(gioc.NewToken("ApplicationLifecycleCapture"), gioc.NewFactory(gioc.Inject(react.ApplicationContextServiceToken), gioc.Singleton, func(values gioc.Injections) (*react.ApplicationService, error) {
			gioc.Require(values, react.ApplicationContextServiceToken)
			lifecycle = gioc.MustResolve[*react.ApplicationService](react.ApplicationContextServiceToken, values)
			return lifecycle, nil
		}), false),
	)
	return module, func() {
		if lifecycle != nil {
			once.Do(lifecycle.Shutdown)
		}
	}
}
