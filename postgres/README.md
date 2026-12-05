# postgres

A PostgreSQL connection pool and repositories over it, on pgx and
`github.com/0x626f/pgxext`.

`reactpostgres.Register(options)` builds a global module that provides,
exported, the `*pgxext.DataSource` under `reactpostgres.DataSourceToken`
(`react.PostgresDataSourceToken`), its `*pgxpool.Pool` under
`reactpostgres.PoolToken` (`react.PostgresPoolToken`) and every repository the
options declare. It needs the application shell (`application.Register`) and
the logger (`observability.Register`).

```go
import reactpostgres "github.com/0x626f/react/postgres"

const UsersRepositoryToken = gioc.Token("UsersRepository")

type UsersRepository struct{ dataSource *pgxext.DataSource }

func NewUsersRepository(dataSource *pgxext.DataSource) *UsersRepository {
	return &UsersRepository{dataSource: dataSource}
}

module := reactpostgres.Register(reactpostgres.Options().WithRepositories(
	reactpostgres.Repository(UsersRepositoryToken, NewUsersRepository),
	// any injections: a factory and its tokens
	reactpostgres.WithRepository(OrdersRepositoryToken, NewOrdersRepository, reactpostgres.DataSourceToken, react.LoggerToken),
))
```

A consumer injects a repository by its token:

```go
users := gioc.MustResolve[*UsersRepository](UsersRepositoryToken, values) // nil without PostgreSQL
```

`Repository` builds the repository once over the data source and resolves
nil when there is no data source. `WithRepository` builds it once with any
injections. A repository without a token or constructor, or a token
registered twice, fails composition with `reactpostgres.ErrInvalid`.

## Configure

The application provides a `*reactpostgres.Config` under
`reactpostgres.ConfigToken`, with `reactpostgres.ProvideConfig` or a
`config.Provider` projection of its loaded configuration. A nil config
resolves the data source, the pool and the repositories built with
`Repository` to nil: the application runs without PostgreSQL.

```yaml
postgres:
  host: db.internal
  port: 5432
  database: orders
  user: orders
  password: secret
  sslMode: verify-full
  maxConnections: 20
  statementTimeout: 5s
```

| Concern | Fields (YAML; env `POSTGRES_*`) |
| --- | --- |
| Server, by URL | `url`, credentials included |
| Server, by fields | `host`, `port`, `database`, `user`, `password` |
| TLS | `sslMode`: `disable`, `allow`, `prefer` (pgx's default), `require`, `verify-ca`, `verify-full` |
| Pool | `maxConnections`, `minConnections`, `maxConnectionLifetime`, `maxConnectionIdleTime`, `healthCheckPeriod` |
| Start | `connectTimeout`: bounds opening the pool and its first ping; default 30s |
| Server-side limits | `statementTimeout`, `idleInTransactionTimeout`: zero keeps the server's setting; at least 1ms when set |

With `url`, a `user` or `password` field is a validation error: put the
credentials in the URL. Pool sizes and lifetimes left at zero keep pgx's
defaults. `Validate` reports a `*react.FieldError` wrapping
`reactpostgres.ErrConfig`; `Config.PoolConfig()` returns the pgx pool
configuration.

## Lifecycle

The module opens the pool and pings it within `connectTimeout`, logs a failure
through `react.ILogger`, and closes the pool on application shutdown. The
data source is a `react.IHealthChecker` (`Probe`).

## Tokens

| Token | Value |
| --- | --- |
| `reactpostgres.ConfigToken` | `*reactpostgres.Config`, provided by the application; nil runs without PostgreSQL |
| `reactpostgres.DataSourceToken` | `*pgxext.DataSource` (nil without a config) |
| `reactpostgres.PoolToken` | `*pgxpool.Pool` of the data source (nil without a config) |

`ResolveDataSource(values)` and `ResolvePool(values)` read them in a factory.
