// Package postgres provides the application's PostgreSQL pool as a
// *pgxext.DataSource (react.PostgresDataSourceToken) and its *pgxpool.Pool
// (react.PostgresPoolToken), and the repositories built over it. Without a
// configuration both resolve nil and the application runs without PostgreSQL.
package postgres

import (
	"context"

	"github.com/0x626f/gioc"
	"github.com/0x626f/pgxext"
	"github.com/0x626f/react"
	"github.com/jackc/pgx/v5/pgxpool"
)

var (
	// DataSourceToken resolves the *pgxext.DataSource.
	DataSourceToken = react.PostgresDataSourceToken
	// PoolToken resolves the data source's *pgxpool.Pool.
	PoolToken = react.PostgresPoolToken
)

// DataSourceInjections are the dependencies of the data source: the
// application's context and lifecycle, its logger and the Config.
var DataSourceInjections = gioc.Inject(react.ApplicationContextToken, react.ApplicationLifecycleToken, react.LoggerToken, ConfigToken)

// NewDataSource opens the pool and pings the server within the configured
// connect timeout; the application's shutdown closes it. A nil Config gives a
// nil data source. A failure is logged and returned.
func NewDataSource(injections gioc.Injections) (*pgxext.DataSource, error) {
	gioc.Require(injections, DataSourceInjections...)
	config, _ := gioc.Resolve[*Config](ConfigToken, injections)
	if config == nil {
		return nil, nil
	}
	logger := gioc.MustResolve[react.ILogger](react.LoggerToken, injections)
	poolConfig, err := config.PoolConfig()
	if err != nil {
		logger.Error("PostgreSQL configuration rejected: %s", err)
		return nil, err
	}
	ctx, cancel := context.WithTimeout(gioc.MustResolve[context.Context](react.ApplicationContextToken, injections), config.Connect())
	defer cancel()
	dataSource, err := pgxext.NewDataSource(ctx, poolConfig)
	if err == nil {
		if err = dataSource.Probe(ctx); err != nil {
			dataSource.Close()
		}
	}
	if err != nil {
		logger.Error("PostgreSQL connection failed: %s", err)
		return nil, err
	}
	gioc.MustResolve[react.ILifecycle](react.ApplicationLifecycleToken, injections).AddHook(dataSource.Close)
	return dataSource, nil
}

// Module provides the data source and its pool. Each call builds a new module.
func Module() *gioc.Module {
	return ForRepositories()
}

// ForRepositories provides the data source, its pool and the repositories.
func ForRepositories(repositories ...RepositoryConstructor) *gioc.Module {
	providers := []gioc.IProvider{
		gioc.FactoryProvider(DataSourceToken, gioc.NewFactory(DataSourceInjections, gioc.Singleton, NewDataSource), true),
		gioc.FactoryProvider(PoolToken, gioc.NewFactory(gioc.Inject(DataSourceToken), gioc.Singleton, func(injections gioc.Injections) (*pgxpool.Pool, error) {
			if dataSource, _ := gioc.Resolve[*pgxext.DataSource](DataSourceToken, injections); dataSource != nil {
				return dataSource.Pool, nil
			}
			return nil, nil
		}), true),
	}
	for _, repository := range repositories {
		providers = append(providers, repository.provider)
	}
	return gioc.NewModule("PostgresModule").Global().Provide(providers...)
}

// RepositoryConstructor declares a repository provided with the module.
type RepositoryConstructor struct {
	Token    gioc.Token
	provider gioc.IProvider
}

// WithRepository declares a repository built once (singleton) by factory from
// the given injections, for example DataSourceToken and the logger.
func WithRepository[T any](token gioc.Token, factory func(gioc.Injections) (T, error), injections ...gioc.Token) RepositoryConstructor {
	return RepositoryConstructor{Token: token, provider: gioc.FactoryProvider(token, gioc.NewFactory(injections, gioc.Singleton, factory), true)}
}

// Repository declares a repository built over the data source. Without
// PostgreSQL it resolves nil.
func Repository[T any](token gioc.Token, constructor func(*pgxext.DataSource) *T) RepositoryConstructor {
	return WithRepository(token, func(injections gioc.Injections) (*T, error) {
		dataSource, _ := gioc.Resolve[*pgxext.DataSource](DataSourceToken, injections)
		if dataSource == nil {
			return nil, nil
		}
		return constructor(dataSource), nil
	}, DataSourceToken)
}
