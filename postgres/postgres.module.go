// Package postgres provides the application's PostgreSQL pool as a
// *pgxext.DataSource (react.PostgresDataSourceToken) and its *pgxpool.Pool
// (react.PostgresPoolToken), and the repositories built over it. Without a
// configuration both resolve nil and the application runs without PostgreSQL.
package postgres

import (
	"context"
	"errors"
	"fmt"

	"github.com/0x626f/gioc"
	"github.com/0x626f/pgxext"
	"github.com/0x626f/react"
	"github.com/0x626f/react/application"
	"github.com/0x626f/react/observability"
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
	injections.Require(DataSourceInjections...)
	config, _ := gioc.Resolve[*Config](ConfigToken, injections)
	if config == nil {
		return nil, nil
	}
	logger := observability.ResolveLogger(injections)
	poolConfig, err := config.PoolConfig()
	if err != nil {
		logger.Error("PostgreSQL configuration rejected: %s", err)
		return nil, err
	}
	ctx, cancel := context.WithTimeout(application.ResolveContext(injections), config.Connect())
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

// Register builds a global module that provides the data source
// (DataSourceToken), its pool (PoolToken) and the repositories of the options.
// Each call builds a new module. Composition fails with ErrInvalid for a
// repository built without a token or constructor and for a token registered
// twice. Nil options are the defaults of Options().
func Register(options *RegisterOptions) *gioc.Module {
	if options == nil {
		options = Options()
	}
	var failure error
	tokens := map[gioc.Token]struct{}{}
	providers := []gioc.IProvider{
		gioc.FactoryProvider(DataSourceToken, gioc.NewFactory(DataSourceInjections, gioc.Singleton, NewDataSource), true),
		gioc.FactoryProvider(PoolToken, gioc.NewFactory(gioc.Inject(DataSourceToken), gioc.Singleton, func(injections gioc.Injections) (*pgxpool.Pool, error) {
			if dataSource, _ := gioc.Resolve[*pgxext.DataSource](DataSourceToken, injections); dataSource != nil {
				return dataSource.Pool, nil
			}
			return nil, nil
		}), true),
	}
	for _, repository := range options.repositories {
		if repository.provider == nil {
			failure = errors.Join(failure, fmt.Errorf("%w: a repository needs a token and a constructor", ErrInvalid))
			continue
		}
		if _, seen := tokens[repository.token]; seen {
			failure = errors.Join(failure, fmt.Errorf("%w: repository token %q is registered twice", ErrInvalid, repository.token))
			continue
		}
		tokens[repository.token] = struct{}{}
		providers = append(providers, repository.provider)
	}
	module := gioc.NewModule("PostgresModule").Global()
	if failure != nil {
		return module.Provide(gioc.FactoryProvider(gioc.Token("PostgresRegistration"), gioc.NewFactory(nil, gioc.Singleton, func(gioc.Injections) (any, error) {
			return nil, failure
		}), false))
	}
	return module.Provide(providers...)
}

// RepositoryConstructor declares a repository provided with the module. Create
// it with Repository or WithRepository.
type RepositoryConstructor struct {
	token    gioc.Token
	provider gioc.IProvider
}

// WithRepository declares a repository built once (singleton) by factory from
// the given injections, for example DataSourceToken and the logger. A missing
// token or factory fails Register.
func WithRepository[T any](token gioc.Token, factory func(gioc.Injections) (T, error), injections ...gioc.Token) RepositoryConstructor {
	if token == "" || factory == nil {
		return RepositoryConstructor{token: token}
	}
	return RepositoryConstructor{token: token, provider: gioc.FactoryProvider(token, gioc.NewFactory(injections, gioc.Singleton, factory), true)}
}

// Repository declares a repository built over the data source. Without
// PostgreSQL it resolves nil. A missing token or constructor fails Register.
func Repository[T any](token gioc.Token, constructor func(*pgxext.DataSource) *T) RepositoryConstructor {
	if constructor == nil {
		return RepositoryConstructor{token: token}
	}
	return WithRepository(token, func(injections gioc.Injections) (*T, error) {
		dataSource, _ := gioc.Resolve[*pgxext.DataSource](DataSourceToken, injections)
		if dataSource == nil {
			return nil, nil
		}
		return constructor(dataSource), nil
	}, DataSourceToken)
}

// ResolveDataSource returns the *pgxext.DataSource provided as
// DataSourceToken; nil without a Config. It panics when the token is not
// provided.
func ResolveDataSource(injections gioc.Injections) *pgxext.DataSource {
	return gioc.MustResolve[*pgxext.DataSource](DataSourceToken, injections)
}

// ResolvePool returns the *pgxpool.Pool provided as PoolToken; nil without a
// Config. It panics when the token is not provided.
func ResolvePool(injections gioc.Injections) *pgxpool.Pool {
	return gioc.MustResolve[*pgxpool.Pool](PoolToken, injections)
}
