---
name: react-postgres
description: Use PostgreSQL through github.com/0x626f/react/postgres. Use when connecting a react service to PostgreSQL, registering repositories, writing queries and transactions with pgxext and pgx, configuring the pool and server-side timeouts, sharing a transaction with the outbox or inbox, or testing repositories. Triggers: PostgreSQL, Postgres, database, DB, SQL, repository, pgx, pgxext, pgxpool, pool, DataSource, transaction, Tx, query, migration, connection string, POSTGRES_URL, statement timeout. Read react-usage first. Not for the outbox and inbox store contracts themselves (react-outbox-inbox).
---

# PostgreSQL with `postgres`

For a project that depends on react. Read [react-usage](../react-usage/SKILL.md)
first. The reference is the "PostgreSQL Example" section of react's root
`README.md` and `go doc github.com/0x626f/react/postgres`; queries use
`github.com/0x626f/pgxext` (check its `go doc` for the pinned version).
Import the package as `reactpostgres`.

## 1. Register once, with every repository

```go
reactpostgres.Register(reactpostgres.Options().WithRepositories(
	reactpostgres.Repository(orders.RepositoryToken, orders.NewRepository),     // func(*pgxext.DataSource) *Repository
	reactpostgres.WithRepository(billing.RepositoryToken, billing.NewRepository, // func(gioc.Injections) (T, error)
		reactpostgres.DataSourceToken, react.LoggerToken),
))
```

- The module is global and named `PostgresModule`: one registration per
  container, listing every feature's repositories. A repository without a
  token or constructor, or a token listed twice, fails composition with
  `reactpostgres.ErrInvalid`.
- It provides the `*pgxext.DataSource` (`reactpostgres.DataSourceToken`,
  `react.PostgresDataSourceToken`), its `*pgxpool.Pool`
  (`react.PostgresPoolToken`) and the repositories, all exported. Resolve with
  `reactpostgres.ResolveDataSource` and `ResolvePool`.
- It needs `reactpostgres.ConfigToken` (project it from the process config),
  `react.LoggerToken`, and the application context and lifecycle. It opens
  and pings the pool within `connectTimeout` and closes it at shutdown:
  never close the pool yourself.
- **A nil config disables PostgreSQL**: the data source, pool and
  `Repository` values resolve nil, and a `WithRepository` factory receives a
  nil data source. Check for nil where they are resolved (react-usage
  section 8).

## 2. Configuration

- Give `url` (`POSTGRES_URL`, credentials included) **or** the server fields
  (`host`, `port`, `database`, `user`, `password`); a `user` or `password`
  next to `url` is a validation error. `sslMode` applies to both.
- Pool settings left at zero keep pgx's defaults: `maxConnections`,
  `minConnections`, `maxConnectionLifetime`, `maxConnectionIdleTime`,
  `healthCheckPeriod`; `connectTimeout` defaults to 30s.
- Set `statementTimeout` and `idleInTransactionTimeout` in production so the
  server cancels a runaway statement and ends a session left idle in a
  transaction (at least 1ms when set; zero keeps the server's setting).
- Validation errors are `*react.FieldError` matching `reactpostgres.ErrConfig`.

## 3. Repositories

```go
// orders.repository.go
type Repository struct{ source *pgxext.DataSource }

func NewRepository(source *pgxext.DataSource) *Repository { return &Repository{source: source} }

func (repository *Repository) Find(ctx context.Context, id int64) (Order, error) {
	row, err := repository.source.QueryRow(ctx, `SELECT id, item, quantity FROM orders WHERE id = $1`, id)
	if err != nil {
		return Order{}, fmt.Errorf("orders repository: find: %w", err)
	}
	var order Order
	if err = row.Scan(&order.ID, &order.Item, &order.Quantity); errors.Is(err, pgx.ErrNoRows) {
		return Order{}, ErrNotFound
	} else if err != nil {
		return Order{}, fmt.Errorf("orders repository: find: %w", err)
	}
	return order, nil
}
```

- A repository owns its SQL; services own the business rules. Keep SQL beside
  the repository that runs it.
- Translate `pgx.ErrNoRows` and unique violations into the feature's
  sentinels at the repository boundary; wrap everything else with `%w`.
- Always pass the caller's `ctx`; never `context.Background()`.
- Methods that must join a caller's transaction take the `pgx.Tx` as an
  argument (`Insert(ctx, tx, order)`); start transactions with
  `source.NewTransaction(ctx)` (or `NewCustomTransaction` for an isolation
  level), `defer tx.Rollback(ctx)`, and `Commit` at the end.
- The outbox and inbox use your transaction type: with PostgreSQL that is
  `pgx.Tx`, so a business write and `outbox.Append` share one transaction
  (react-outbox-inbox).
- Migrations belong to the consumer; react runs none.

## 4. Health and tests

- The data source is a `react.IHealthChecker`: probe it with a bounded
  context in the readiness check, when it is not nil.
- Unit tests leave the config nil (nothing dials) and fake the repository
  behind an interface where the service needs one.
- Integration tests read a URL from an environment variable
  (`<PROJECT>_POSTGRES_TEST_URL`) and skip, naming it, when it is absent;
  they clean up only what they created.

## 5. Checklist

- [ ] One `reactpostgres.Register` with every repository; tokens unique.
- [ ] The config is projected under `reactpostgres.ConfigToken`, with
      server-side timeouts set for production.
- [ ] Nil data source and repositories are handled where resolved.
- [ ] Repositories translate not-found and uniqueness errors into sentinels.
- [ ] Transactions are rolled back on every path and shared with the outbox
      where a message must follow the write.
- [ ] Integration tests are gated by an environment variable.
