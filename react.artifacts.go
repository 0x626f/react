package react

import "github.com/0x626f/gioc"

// Application identity and lifetime, provided by the application shell
// (react/application).
const (
	// ApplicationNameToken resolves the application's name (string).
	ApplicationNameToken gioc.Token = "ApplicationName"
	// ApplicationIdToken resolves the application instance ID (*string). It is
	// provided only when application.Options.WithId sets it, or a
	// configuration projection provides it.
	ApplicationIdToken gioc.Token = "ApplicationId"
	// ApplicationTagToken resolves the application's deployment tag (*string).
	// It is provided only when application.Options.WithTag sets it, or a
	// configuration projection provides it.
	ApplicationTagToken gioc.Token = "ApplicationTag"
	// ApplicationContextToken resolves the application's lifetime
	// context.Context.
	ApplicationContextToken gioc.Token = "ApplicationContext"
	// ApplicationConfigToken resolves the application's loaded configuration
	// (the T of application/config.Register[T]) unless WithToken names another token.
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
	// ObservabilityServiceToken resolves a new *observability.Service, without
	// a logger, for each consumer.
	ObservabilityServiceToken gioc.Token = "ObservabilityService"
)

// Resource leases, provided by react/application/lease; the application supplies
// the shared store.
const (
	// LeaseStoreToken resolves the lease.ILeaseStore the registry keeps leases in.
	LeaseStoreToken gioc.Token = "LeaseStore"
	// LeaseConfigToken resolves the registry's *lease.Options[S].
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
