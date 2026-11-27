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

// Runtime lifecycle and managed settings, provided by the application shell
// (react/application and react/application/runtime).
const (
	// RuntimeServiceToken resolves the application's lifecycle,
	// *runtime.Service: process services and the domain's components.
	RuntimeServiceToken gioc.Token = "RuntimeService"
	// RuntimeSettingsToken resolves the application's managed settings,
	// *runtime.Settings.
	RuntimeSettingsToken gioc.Token = "RuntimeSettings"
	// ConfigurationToken is provided by the domain: its initial
	// runtime.Configuration, which RuntimeSettings restores.
	ConfigurationToken gioc.Token = "DomainConfiguration"
	// ManagedSettingsToken names the domain configuration's document in
	// runtime.Settings, for services that register with it.
	ManagedSettingsToken gioc.Token = "ApplicationManagedSettings"
)
