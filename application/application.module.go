// Package application composes a process from gioc modules: an application
// shell (lifecycle context, the runtime configuration service, the domain's
// managed settings and services) and the domain modules that register with
// it. The graph is built once; Run starts the registered process services.
//
// Infrastructure stays behind interfaces: the settings store is any
// runtime.Store resolved by Options.StoreToken (memory without one), leases
// use a lease.Store, and update traces a runtime.Tracer.
package application

import (
	"context"
	"errors"
	"os"
	"reflect"
	"syscall"

	"github.com/0x626f/gioc"
	"github.com/0x626f/react/application/runtime"
)

var (
	// ErrBootstrap rejects an invalid application configuration.
	ErrBootstrap = errors.New("application: invalid configuration")
	// NameToken resolves the application's name.
	NameToken = gioc.NewToken("ApplicationName")
	// ConfigurationServiceToken resolves the runtime configuration service.
	ConfigurationServiceToken = runtime.ConfigurationServiceToken
	// ServicesToken resolves the domain's Services.
	ServicesToken = runtime.ServicesToken
	// SettingsToken is provided by the domain: its initial runtime.Settings.
	// The shell resolves it, so the domain module that provides it is Global.
	SettingsToken = runtime.SettingsToken
	// SettingsServiceToken resolves the application's settings service.
	SettingsServiceToken = runtime.SettingsServiceToken
)

// Options configure the application shell.
type Options struct {
	// Name names the application and the service its status reports.
	Name string
	// InterruptionSignals end the application; os.Interrupt and SIGTERM when
	// empty.
	InterruptionSignals []os.Signal
	// StoreToken, when set, resolves the runtime.Store that persists the
	// managed settings, for example a database repository. A nil store, or no
	// token, keeps the settings in memory.
	StoreToken gioc.Token
	// TracerToken, when set, resolves the runtime.Tracer of settings updates;
	// nil disables tracing.
	TracerToken gioc.Token
	// ErrorCodes maps a service failure to the status ErrorCode.
	ErrorCodes func(error) string
	// Imports are imported by the shell, for example logging and
	// infrastructure modules that every domain module resolves by token.
	Imports []*gioc.Module
}

// Module builds the global application shell: the lifetime context and
// Lifecycle with shutdown hooks (ContextModule), the runtime configuration
// service, the domain's services
// and the settings service over the domain's SettingsToken. The domain module
// is Global, provides SettingsToken and registers its services.
func Module(options Options) *gioc.Module {
	signals := options.InterruptionSignals
	if len(signals) == 0 {
		signals = []os.Signal{os.Interrupt, syscall.SIGTERM}
	}
	imports := append([]*gioc.Module{
		ContextModule(ContextConfig{Interruptions: signals, EnableShutDownHooks: true}),
	}, options.Imports...)
	injections := gioc.Inject(SettingsToken, ConfigurationServiceToken, ContextToken)
	if options.StoreToken != "" {
		injections = append(injections, options.StoreToken)
	}
	if options.TracerToken != "" {
		injections = append(injections, options.TracerToken)
	}
	return gioc.NewModule(gioc.NewToken("Application["+options.Name+"]")).Global().
		Import(imports...).
		Provide(
			gioc.ValueProvider(NameToken, options.Name, true),
			gioc.ValueProvider(ConfigurationServiceToken, runtime.NewConfigurationService(), true),
			gioc.FactoryProvider(ServicesToken, gioc.NewFactory(gioc.Inject(ContextToken, ConfigurationServiceToken, SettingsServiceToken), gioc.Singleton, func(values gioc.Injections) (*runtime.Services, error) {
				return newServices(options, values)
			}), true),
			gioc.FactoryProvider(SettingsServiceToken, gioc.NewFactory(injections, gioc.Singleton, func(values gioc.Injections) (*runtime.SettingsService, error) {
				return newSettings(options, values)
			}), true),
		)
}

// newSettings restores the domain's settings from the configured store.
func newSettings(options Options, values gioc.Injections) (*runtime.SettingsService, error) {
	var store runtime.Store = &runtime.MemoryStore{}
	if options.StoreToken != "" {
		if configured := gioc.MustResolve[runtime.Store](options.StoreToken, values); !isNil(configured) {
			store = configured
		}
	}
	settings, err := runtime.NewSettingsService(gioc.MustResolve[context.Context](ContextToken, values), gioc.MustResolve[runtime.Settings](SettingsToken, values), store, gioc.MustResolve[*runtime.RuntimeConfigurationService](ConfigurationServiceToken, values))
	if err != nil {
		return nil, err
	}
	if options.TracerToken != "" {
		if tracer := gioc.MustResolve[runtime.Tracer](options.TracerToken, values); !isNil(tracer) {
			settings.UseTracer(tracer)
		}
	}
	return settings, nil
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

// newServices builds the domain's services and has them follow the managed
// settings.
func newServices(options Options, values gioc.Injections) (*runtime.Services, error) {
	services := runtime.NewServices(gioc.MustResolve[context.Context](ContextToken, values), options.Name)
	if options.ErrorCodes != nil {
		services.UseErrorCodes(options.ErrorCodes)
	}
	return services, services.Follow(gioc.MustResolve[*runtime.RuntimeConfigurationService](ConfigurationServiceToken, values), gioc.MustResolve[*runtime.SettingsService](SettingsServiceToken, values))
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
