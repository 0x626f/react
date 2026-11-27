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
	// ApplicationConfigToken resolves the application's loaded configuration
	// (*T of application.Register[T]) unless Register names another token.
	ApplicationConfigToken gioc.Token = "ApplicationConfig"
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
	// ObservabilityConfigToken resolves the *observability.Config.
	ObservabilityConfigToken gioc.Token = "ObservabilityConfig"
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
	// RuntimeStoreToken resolves the runtime.Store that persists the managed
	// settings; a nil store keeps them in memory.
	RuntimeStoreToken gioc.Token = "RuntimeStore"
	// RuntimeConfigToken resolves the *runtime.Config of the lifecycle.
	RuntimeConfigToken gioc.Token = "RuntimeConfig"
)

// Resource leases, provided by react/application/lease; react/redis provides a
// Redis-backed store.
const (
	// LeaseStoreToken resolves the lease.Store the registry keeps leases in.
	LeaseStoreToken gioc.Token = "LeaseStore"
	// LeaseConfigToken resolves the registry's *lease.Config[S].
	LeaseConfigToken gioc.Token = "LeaseConfig"
	// LeaseRegistryToken resolves the *lease.Registry[S]; nil without an
	// application instance ID, which guards nothing.
	LeaseRegistryToken gioc.Token = "LeaseRegistry"
)

// Infrastructure, provided by react/postgres, react/redis and react/rmq. Each
// resolves nil when its configuration is nil: the application runs without
// that infrastructure.
const (
	// PostgresDataSourceToken resolves the *pgxext.DataSource.
	PostgresDataSourceToken gioc.Token = "PostgresDataSource"
	// PostgresPoolToken resolves the *pgxpool.Pool of the data source.
	PostgresPoolToken gioc.Token = "PostgresPool"
	// RedisServiceToken resolves the *redis.Service.
	RedisServiceToken gioc.Token = "RedisService"
	// RmqServiceToken resolves the *rmq.Service.
	RmqServiceToken gioc.Token = "RmqService"
)
