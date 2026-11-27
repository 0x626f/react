package react

import "github.com/0x626f/gioc"

// Application identity and lifetime, provided by the application shell
// (react/application).
const (
	// ApplicationNameToken resolves the application's name (string).
	ApplicationNameToken gioc.Token = "ApplicationName"
	// ApplicationIdToken resolves the application instance ID (*string, nil
	// when not configured).
	ApplicationIdToken gioc.Token = "ApplicationId"
	// ApplicationTagToken resolves the application's deployment tag (*string,
	// nil when not configured).
	ApplicationTagToken gioc.Token = "ApplicationTag"
	// ApplicationContextToken resolves the application's lifetime
	// context.Context.
	ApplicationContextToken gioc.Token = "ApplicationContext"
	// ApplicationLifecycleToken resolves the application's lifecycle
	// (ILifecycle; *application.Lifecycle).
	ApplicationLifecycleToken gioc.Token = "ApplicationLifecycle"
)

// Logging and observability, provided by react/observability.
const (
	// LoggerToken resolves the application's ILogger (*author.Logger).
	LoggerToken gioc.Token = "Logger"
	// LoggerConfigToken resolves the logger's *observability.LoggerConfig.
	LoggerConfigToken gioc.Token = "LoggerConfig"
	// ObservabilityServiceToken resolves a new *observability.Service for
	// each consumer.
	ObservabilityServiceToken gioc.Token = "ObservabilityService"
)

// Runtime configuration and managed settings, provided by the application
// shell (react/application and react/application/runtime).
const (
	// ConfigurationServiceToken resolves the
	// *runtime.RuntimeConfigurationService.
	ConfigurationServiceToken gioc.Token = "RuntimeConfigurationService"
	// ServicesToken resolves the domain's *runtime.Services.
	ServicesToken gioc.Token = "RuntimeServices"
	// SettingsToken is provided by the domain: its initial runtime.Settings.
	SettingsToken gioc.Token = "DomainSettings"
	// SettingsServiceToken resolves the application's *runtime.SettingsService.
	SettingsServiceToken gioc.Token = "RuntimeSettings"
	// ManagedSettingsToken names the managed settings document in the runtime
	// configuration service.
	ManagedSettingsToken gioc.Token = "ApplicationManagedSettings"
)
