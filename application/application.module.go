// Package application composes a process from gioc modules: an application
// shell (the lifetime context and Lifecycle, the runtime Settings and the
// runtime Service) and the domain modules that register with it. The graph is
// built once; Run starts the registered process services.
//
// Infrastructure stays behind interfaces: the settings store is any
// runtime.Store resolved by Options.StoreToken (memory without one), and
// leases use a lease.Store.
package application

import (
	"context"
	"errors"
	"os"
	"reflect"
	"syscall"

	"github.com/0x626f/gioc"
	"github.com/0x626f/react"
	"github.com/0x626f/react/application/runtime"
)

var (
	// ErrBootstrap rejects an invalid application configuration.
	ErrBootstrap = errors.New("application: invalid configuration")
)

// Options configure the application shell.
type Options struct {
	// Name names the application and the service its status reports
	// (ApplicationNameToken).
	Name string
	// ID identifies this instance (ApplicationIdToken); Tag names its
	// deployment (ApplicationTagToken). Either is nil when empty.
	ID, Tag string
	// InterruptionSignals end the application; os.Interrupt and SIGTERM when
	// empty.
	InterruptionSignals []os.Signal
	// StoreToken, when set, resolves the runtime.Store that persists the
	// managed settings, for example a database repository. A nil store, or no
	// token, keeps the settings in memory.
	StoreToken gioc.Token
	// ErrorCodes maps a service failure to the status ErrorCode.
	ErrorCodes func(error) string
	// Imports are imported by the shell, for example logging and
	// infrastructure modules that every domain module resolves by token.
	Imports []*gioc.Module
}

// Module builds the global application shell: the lifetime context and
// Lifecycle with shutdown hooks (ContextModule), the runtime Settings
// (react.RuntimeSettingsToken) restored from the domain's
// react.ConfigurationToken, and the runtime Service (react.RuntimeServiceToken)
// that follows them. The domain module is Global, provides
// react.ConfigurationToken and registers its components and processes.
func Module(options Options) *gioc.Module {
	signals := options.InterruptionSignals
	if len(signals) == 0 {
		signals = []os.Signal{os.Interrupt, syscall.SIGTERM}
	}
	imports := append([]*gioc.Module{
		ContextModule(ContextConfig{Interruptions: signals, EnableShutDownHooks: true}),
	}, options.Imports...)
	injections := gioc.Inject(react.ConfigurationToken, react.ApplicationContextToken)
	if options.StoreToken != "" {
		injections = append(injections, options.StoreToken)
	}
	return gioc.NewModule(gioc.NewToken("Application["+options.Name+"]")).Global().
		Import(imports...).
		Provide(
			gioc.ValueProvider(react.ApplicationNameToken, options.Name, true),
			gioc.ValueProvider(react.ApplicationIdToken, optional(options.ID), true),
			gioc.ValueProvider(react.ApplicationTagToken, optional(options.Tag), true),
			gioc.FactoryProvider(react.RuntimeSettingsToken, gioc.NewFactory(injections, gioc.Singleton, func(values gioc.Injections) (*runtime.Settings, error) {
				return newSettings(options, values)
			}), true),
			gioc.FactoryProvider(react.RuntimeServiceToken, gioc.NewFactory(gioc.Inject(react.ApplicationContextToken, react.RuntimeSettingsToken), gioc.Singleton, func(values gioc.Injections) (*runtime.Service, error) {
				return newService(options, values)
			}), true),
		)
}

// newSettings restores the domain's settings from the configured store.
func newSettings(options Options, values gioc.Injections) (*runtime.Settings, error) {
	var store runtime.Store = &runtime.MemoryStore{}
	if options.StoreToken != "" {
		if configured := gioc.MustResolve[runtime.Store](options.StoreToken, values); !isNil(configured) {
			store = configured
		}
	}
	return runtime.NewSettings(gioc.MustResolve[context.Context](react.ApplicationContextToken, values), gioc.MustResolve[runtime.Configuration](react.ConfigurationToken, values), store)
}

// optional is value's pointer, or nil when it is empty.
func optional(value string) *string {
	if value == "" {
		return nil
	}
	return &value
}

// isNil reports a nil interface or one holding a nil pointer, as a provider
// of an optional dependency returns when it is not configured.
func isNil(value any) bool {
	if value == nil {
		return true
	}
	reflected := reflect.ValueOf(value)
	return reflected.Kind() == reflect.Pointer && reflected.IsNil()
}

// newService builds the application's lifecycle and has the domain's
// components follow the managed settings.
func newService(options Options, values gioc.Injections) (*runtime.Service, error) {
	service := runtime.NewService(gioc.MustResolve[context.Context](react.ApplicationContextToken, values), options.Name)
	if options.ErrorCodes != nil {
		service.UseErrorCodes(options.ErrorCodes)
	}
	return service, service.Follow(gioc.MustResolve[*runtime.Settings](react.RuntimeSettingsToken, values))
}

// Satisfy runs validation units in order and returns the first error unchanged.
func Satisfy(units ...func() error) error {
	for _, unit := range units {
		if err := unit(); err != nil {
			return err
		}
	}
	return nil
}
