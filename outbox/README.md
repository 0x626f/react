# outbox

A transactional outbox: records are appended in the consumer's own unit of
work and delivered at least once through the consumer's sink. React ships the
contracts and the `Service[Tx]`, and documents the store requirements. It ships no table,
no store, no transport and no sink, and the package imports no driver or broker
client.

| React owns | The consumer owns |
| --- | --- |
| `Register`, `Service`, `MessageId` helpers, reserved attributes, errors | Tables, columns, indexes and migrations |
| Claim loop, leases, retry timing, retention scheduling, lifecycle | `IStore[Tx]` |
| Port contracts and store requirements | `ISink`, the transaction type `Tx` |

## Layout

```text
outbox/
├── outbox.attributes.go        Attributes methods (Payload, WithPayload, Digest, Attempts)
├── outbox.config.go            Config, Retry, Validate, the Default constants
├── outbox.delivery.go          delivery of one record, settlement, backoff
├── outbox.digest.go            Digest over RFC 8785 canonical JSON
├── outbox.message.id.go        JoinMessageId, DeriveMessageId
├── outbox.module.go            Register
├── outbox.run.go               Start, Stop, claim and purge loops, owners
├── outbox.service.go           Service: Append, Replay, Update
├── outbox.tokens.go            tokens and Provide* helpers
└── outbox.types.go             records, IStore, ISink, errors
```

## Composition

`Register[Tx]()` takes no options. Everything the module needs is provided
under its own token and resolved against its interface:

| Token | Value | Provided by |
| --- | --- | --- |
| `StoreToken` | `IStore[Tx]` | the consumer, `ProvideStore` |
| `SinkToken` | `ISink` | the consumer, `ProvideSink` |
| `ConfigToken` | initial `*Config` | `config.Provider(…)` or `ProvideConfig` |
| `ServiceToken` | `*Service[Tx]` | `Register`, exported; also the service's runtime key |

```go
func DocumentsModule() *gioc.Module {
	return gioc.NewModule("DocumentsModule").Import(
		ConfigurationModule(), StorageModule(), DeliveryModule(),
		outbox.Register[DocumentTx](),
	)
}

func StorageModule() *gioc.Module {
	// Global: gioc does not show a module's own providers to the modules it imports.
	return gioc.NewModule("DocumentStorageModule").Global().Provide(
		outbox.ProvideStore[DocumentTx](NewOutboxStore()),
	)
}
```

- The modules are global and the names are fixed: one outbox per application
  graph, and a second `Register` fails composition.
- Provide each port **exactly once**, from a global module. When two global
  modules provide a token, gioc takes the first without an error.
- The application registers `runtime.Register` under its default token; a
  renamed runtime is not supported.
- A missing token fails `application.Setup`. A nil port, an invalid initial
  config or a failed registration fails the service constructor. A failed
  start (for example `Destinations` errs at boot) is logged and leaves the key
  `Failed`; `Start` or `Update` through the `ConfigurationService` repairs it.
- `sink.Dependencies()` names the runtime keys of the services the sink
  delivers through. The sink must inject those services, so that they are
  constructed and registered before the outbox. The runtime then starts them
  first and stops them after the outbox.

## Records

A record has a `MessageId` (the key), a `Destination`, and `Attributes`, a JSON
object. Reserved keys, all optional:

| Key | Written by | Meaning |
| --- | --- | --- |
| `payload` | producer, `WithPayload` | the body the sink sends; absent means the sink builds it from the consumer's data |
| `digest` | `Service.Append`, when `Config.Digest` | SHA-256 of the RFC 8785 canonical JSON of the destination and attributes; a repeated append with a different digest is `ErrConflict` |
| `attempts` | `Service`, when the retry policy has a budget (the default) or `Retry.MaxDelay > Retry.Delay`, and on every takeover | failed or lost attempts |

A producer that sets `digest` or `attempts` fails `Append` with `ErrInvalid`.

`MessageId` is the fact: compose it once from what makes the fact unique with
`JoinMessageId`, or derive one from another with `DeriveMessageId`. It is never
random per attempt, and it is not parsed: data needed later belongs in
`Attributes`. Appending an existing id reports `Duplicate`, while the record is
pending and after it settles until it is purged.

## Service

- `Append(ctx, tx, records...)` validates, writes the digest, and calls the
  store inside the caller's unit of work. It works in every status.
- `Replay(ctx, messageId)` returns a settled record to pending.
- The claim loop claims at most `min(ClaimBatch, idle workers)` records, so a
  claimed record never waits for a worker. A worker measures the lease on its
  own monotonic clock (`LeaseDuration − LeaseMargin`) and neither delivers nor
  settles past it.
- Settlement: `nil` completes; a `*TerminalError` fails; `Defer(delay)` releases
  after a positive `delay` without counting an attempt (a transport that is off or
  not ready; a zero delay would loop, so it counts as a failed attempt wrapping
  `ErrInvalid`); `RetryAfter(err, delay)` counts the attempt and releases after the
  longer of the backoff and `delay` (a receiver's Retry-After); a stop releases the
  record unchanged and is not a failed attempt; any other error, including
  `DeliveryTimeout`, counts an attempt and releases with the backoff
  `Retry.Delay × 2^(n−1)` capped at `Retry.MaxDelay`, or fails at
  `Retry.Budget`.
- `Retry.Budget` is `DefaultRetryBudget` (10 attempts) when zero; a negative
  budget, for example `-1`, retries for ever. After the budget the record is
  settled as failed: it is never claimed again until `Replay`.
- A takeover of an expired lease always counts as a lost attempt, whatever the
  policy, and is released with at least `Retry.Delay` of backoff before it is
  delivered, so a message that crashes the process slows down and reaches the
  budget instead of looping across the fleet.
- A claim that returns after the local lease ran out delivers nothing: the
  record is released at once, unchanged, and no attempt is counted.
- A store that returns more records than the claim's `Limit` breaks its
  contract: the service logs a warning and releases the extra records at once.
- `Stop(ctx)` ends claiming, lets deliveries finish for `ShutdownTimeout`,
  cancels the rest, and returns at `ctx` at the latest. Unfinished records stay
  leased and expire. A later `Start` waits for the deliveries of a run whose
  `Stop` returned early, so two runs never overlap and `Workers` holds.
- **Shutdown is automatic.** The runtime stops every running service at
  application shutdown, in a pre-shutdown hook, before the infrastructure
  hooks close the database pool. The outbox thus drains in-flight deliveries
  for up to `ShutdownTimeout` and releases the rest unchanged; the consumer
  adds no hook. The runtime bounds the whole stop with its shutdown duration
  (`runtime.Configuration.ShutdownDuration`, `runtime.DefaultShutdownDuration` by
  default): keep `ShutdownTimeout` below it.
- Retention: settled records are purged after `Retention`, `DefaultRetention`
  (a week) when zero, every `PurgeInterval` (`DefaultPurgeInterval`, one
  minute) at most `PurgeBatch` (`DefaultPurgeBatch`, 500) at a time. A
  negative `Retention`, for example `-1s`, keeps them forever and runs no
  purge. `Retention` is also the deduplication and replay window.

### Ordering

The outbox does **not** deliver in order, neither per destination nor per
key. `Claim` returns the oldest claimable records first, but `Workers`
deliveries run in parallel, a failed record waits its backoff while later ones
are delivered, and a taken over record is delivered after its delay. Several
processes claim concurrently as well. A receiver that needs order must restore
it itself, for example from a version or sequence carried in the payload, and
the inbox deduplicates redeliveries.

## Ports

`IStore[Tx]` persists attributes verbatim. **The store's clock** is the
only clock for `CreatedAt`, `UpdatedAt`, lease expiry, the retry gate and
purge. An operation by an owner that does not hold the record's lease returns
`ErrLeaseLost`. `Claim` takes the oldest claimable records first and returns
them ordered by `CreatedAt`, then `MessageId`; delivery itself is unordered
(see [Ordering](#ordering)).

`ISink.Deliver` returns nil only once the target durably accepted the
record, and returns promptly when its context is cancelled.

## Example: PostgreSQL store, RabbitMQ sink, handler

React ships none of this; it is what a consumer writes. `DocumentTx` is a pgx
transaction, so a handler can write its own tables and the outbox in one unit
of work.

### Schema

```sql
CREATE TABLE outbox_records (
    message_id  text PRIMARY KEY,
    destination text        NOT NULL,
    attributes  jsonb       NOT NULL DEFAULT '{}',
    state       text        NOT NULL DEFAULT 'pending',  -- pending | completed | failed
    owner       text        NOT NULL DEFAULT '',         -- the lease holder of a pending record
    failure     text        NOT NULL DEFAULT '',
    retry_at    timestamptz NOT NULL DEFAULT now(),      -- the retry gate
    created_at  timestamptz NOT NULL DEFAULT now(),
    updated_at  timestamptz NOT NULL DEFAULT now()       -- the lease clock
);
-- Claim walks this index once per destination, in created_at order. INCLUDE
-- lets it skip records in backoff or under a live lease without the table.
CREATE INDEX outbox_records_claim ON outbox_records (destination, created_at, message_id)
    INCLUDE (owner, retry_at, updated_at) WHERE state = 'pending';
CREATE INDEX outbox_records_purge ON outbox_records (updated_at) WHERE state <> 'pending';
```

### Store

```go
package documents

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"time"

	"github.com/0x626f/react/outbox"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// DocumentTx is the consumer's unit of work: here, a pgx transaction.
type DocumentTx = pgx.Tx

// OutboxStore implements outbox.IStore[DocumentTx] over PostgreSQL. The
// database clock (now()) is the store's clock.
type OutboxStore struct{ pool *pgxpool.Pool }

var _ outbox.IStore[DocumentTx] = (*OutboxStore)(nil)

func NewOutboxStore(pool *pgxpool.Pool) *OutboxStore { return &OutboxStore{pool: pool} }

func (store *OutboxStore) Append(ctx context.Context, tx DocumentTx, records ...outbox.NewRecord) ([]outbox.AppendResult, error) {
	results := make([]outbox.AppendResult, 0, len(records))
	for _, record := range records {
		attributes, err := marshalAttributes(record.Attributes)
		if err != nil {
			return nil, err
		}
		inserted, err := tx.Exec(ctx, `
			INSERT INTO outbox_records (message_id, destination, attributes)
			VALUES ($1, $2, $3) ON CONFLICT (message_id) DO NOTHING`,
			record.MessageId, record.Destination, attributes)
		if err != nil {
			return nil, err
		}
		if inserted.RowsAffected() == 1 {
			results = append(results, outbox.AppendResult{MessageId: record.MessageId})
			continue
		}
		var stored outbox.Attributes
		if err = tx.QueryRow(ctx, `SELECT attributes FROM outbox_records WHERE message_id = $1`, record.MessageId).Scan(&stored); err != nil {
			return nil, err
		}
		storedDigest, storedHas := stored.Digest()
		digest, has := record.Attributes.Digest()
		if storedHas && has && storedDigest != digest {
			return nil, outbox.ErrConflict
		}
		results = append(results, outbox.AppendResult{MessageId: record.MessageId, Duplicate: true})
	}
	return results, nil
}

func (store *OutboxStore) Claim(ctx context.Context, request outbox.Claim) ([]outbox.Record, error) {
	rows, err := store.pool.Query(ctx, `
		WITH picked AS (
			SELECT candidate.message_id, candidate.takeover
			FROM unnest($2::text[]) AS wanted (destination)
			CROSS JOIN LATERAL (
				SELECT message_id, owner <> '' AS takeover, created_at FROM outbox_records
				WHERE state = 'pending' AND destination = wanted.destination
				  AND ((owner = '' AND retry_at <= now())
				    OR (owner <> '' AND updated_at + make_interval(secs => $4) <= now()))
				ORDER BY created_at, message_id LIMIT $3
				FOR UPDATE SKIP LOCKED) AS candidate
			ORDER BY candidate.created_at, candidate.message_id LIMIT $3)
		UPDATE outbox_records record SET owner = $1, updated_at = now()
		FROM picked WHERE record.message_id = picked.message_id
		RETURNING record.message_id, record.destination, record.attributes, picked.takeover, record.created_at, record.updated_at`,
		request.Owner, request.Destinations, request.Limit, request.LeaseDuration.Seconds())
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	claimed := []outbox.Record{}
	for rows.Next() {
		record := outbox.Record{Owner: request.Owner}
		if err = rows.Scan(&record.MessageId, &record.Destination, &record.Attributes, &record.Takeover, &record.CreatedAt, &record.UpdatedAt); err != nil {
			return nil, err
		}
		claimed = append(claimed, record)
	}
	slices.SortFunc(claimed, func(left, right outbox.Record) int {
		if byTime := left.CreatedAt.Compare(right.CreatedAt); byTime != 0 {
			return byTime
		}
		return strings.Compare(string(left.MessageId), string(right.MessageId))
	})
	return claimed, rows.Err()
}

// fenced runs an UPDATE restricted to the pending record the owner holds.
func (store *OutboxStore) fenced(ctx context.Context, statement string, arguments ...any) error {
	updated, err := store.pool.Exec(ctx, statement, arguments...)
	if err != nil {
		return err
	}
	if updated.RowsAffected() == 0 {
		return outbox.ErrLeaseLost
	}
	return nil
}

func (store *OutboxStore) Renew(ctx context.Context, messageId outbox.MessageId, owner string) error {
	return store.fenced(ctx, `UPDATE outbox_records SET updated_at = now()
		WHERE message_id = $1 AND owner = $2 AND state = 'pending'`, messageId, owner)
}

func (store *OutboxStore) Complete(ctx context.Context, messageId outbox.MessageId, owner string) error {
	return store.fenced(ctx, `UPDATE outbox_records SET state = 'completed', owner = '', updated_at = now()
		WHERE message_id = $1 AND owner = $2 AND state = 'pending'`, messageId, owner)
}

func (store *OutboxStore) Release(ctx context.Context, messageId outbox.MessageId, owner string, delay time.Duration, attributes outbox.Attributes) error {
	encoded, err := marshalAttributes(attributes)
	if err != nil {
		return err
	}
	return store.fenced(ctx, `UPDATE outbox_records
		SET owner = '', attributes = $3, retry_at = now() + make_interval(secs => $4), updated_at = now()
		WHERE message_id = $1 AND owner = $2 AND state = 'pending'`, messageId, owner, encoded, delay.Seconds())
}

func (store *OutboxStore) Fail(ctx context.Context, messageId outbox.MessageId, owner string, failure outbox.Failure) error {
	return store.fenced(ctx, `UPDATE outbox_records SET state = 'failed', owner = '', failure = $3, updated_at = now()
		WHERE message_id = $1 AND owner = $2 AND state = 'pending'`, messageId, owner, failure.Reason)
}

func (store *OutboxStore) Replay(ctx context.Context, messageId outbox.MessageId) error {
	updated, err := store.pool.Exec(ctx, `UPDATE outbox_records
		SET state = 'pending', owner = '', failure = '', retry_at = now(), updated_at = now(),
		    attributes = attributes - 'attempts'
		WHERE message_id = $1 AND state <> 'pending'`, messageId)
	if err != nil || updated.RowsAffected() == 1 {
		return err
	}
	var exists bool
	if err = store.pool.QueryRow(ctx, `SELECT true FROM outbox_records WHERE message_id = $1`, messageId).Scan(&exists); errors.Is(err, pgx.ErrNoRows) {
		return outbox.ErrNotFound
	}
	return err
}

func (store *OutboxStore) Purge(ctx context.Context, olderThan time.Duration, limit int) (int, error) {
	deleted, err := store.pool.Exec(ctx, `DELETE FROM outbox_records WHERE message_id IN (
		SELECT message_id FROM outbox_records
		WHERE state <> 'pending' AND updated_at < now() - make_interval(secs => $1)
		ORDER BY updated_at LIMIT $2)`, olderThan.Seconds(), limit)
	return int(deleted.RowsAffected()), err
}

// marshalAttributes encodes nil attributes as {}, not null.
func marshalAttributes(attributes outbox.Attributes) ([]byte, error) {
	if attributes == nil {
		attributes = outbox.Attributes{}
	}
	return json.Marshal(attributes)
}
```

The queries read time only from the database (`now()`), pass durations, and
fence every settlement on `owner` and `state = 'pending'`. `FOR UPDATE SKIP
LOCKED` makes concurrent claims exclusive without a global lock.

The claim runs one ordered index scan per destination. An index on
`(destination, created_at)` returns rows in `created_at` order for one
destination only, so `destination = ANY($2) ORDER BY created_at LIMIT $3`
would read every pending row of those destinations and sort them before the
limit: a full sort of the backlog on every poll. The `LATERAL` join instead
walks each destination's part of the index in order and stops after `$3`
claimable rows; the outer query merges at most destinations × `$3` rows and
keeps the oldest `$3`. The rows it locks but does not keep are free again when
the statement's transaction ends. Records in backoff or under a live lease are
skipped inside the index scan; a destination with a large backlog of such
records still costs a scan over them, which `PollInterval` bounds.

### Sink

The sink delivers through an `rmq` producer and returns `nil` only after the
broker confirmed the message. It injects the producer, so the producer's
endpoint is registered with the runtime before the outbox and starts first.

```go
package documents

import (
	"context"
	"errors"

	"github.com/0x626f/gioc"
	"github.com/0x626f/react/outbox"
	"github.com/0x626f/react/rmq"
)

// ReportProducerToken is the rmq producer the sink publishes through.
const ReportProducerToken gioc.Token = "ReportsProducer"

// DocumentSink delivers outbox records to RabbitMQ through a producer.
type DocumentSink struct{ reports rmq.IProducer }

var _ outbox.ISink = (*DocumentSink)(nil)

// NewDocumentSink injects the producer, so that it is constructed, and
// registered with the runtime, before the sink and the outbox.
func NewDocumentSink(values gioc.Injections) (outbox.ISink, error) {
	values.Require(ReportProducerToken)
	return &DocumentSink{reports: gioc.MustResolve[rmq.IProducer](ReportProducerToken, values)}, nil
}

func (sink *DocumentSink) Dependencies() []gioc.Token { return []gioc.Token{ReportProducerToken} }

func (sink *DocumentSink) Destinations(context.Context) ([]string, error) {
	return []string{"reports"}, nil
}

func (sink *DocumentSink) Deliver(ctx context.Context, record outbox.Record) error {
	payload, ok := record.Attributes.Payload()
	if !ok {
		return &outbox.TerminalError{Err: errors.New("record has no payload")}
	}
	publication := rmq.NewPublication("report.requested", rmq.Mandatory, rmq.OutcomeMessage{
		MessageId:   string(record.MessageId),
		ContentType: "application/json",
		Body:        payload,
	})
	// PublishConfirmed returns nil only after the broker confirmed the message.
	return sink.reports.Publish(ctx, publication)
}
```

Register the producer with `rmq.Register(rmq.Options().WithProducers(rmq.Producer(ReportProducerToken, nil, newProducer)))`
as in the [rmq guide](../rmq/README.md), and pass that module to
`DocumentsModule`.

### Configuration and composition

```yaml
# documents.yaml
outbox:
  workers: 4
  claimBatch: 16
  leaseDuration: 1m
  leaseMargin: 2s
  renewInterval: 15s
  pollInterval: 1s
  deliveryTimeout: 30s
  shutdownTimeout: 10s
  retry: {delay: 5s, maxDelay: 5m, budget: 12}   # budget 0: 10 attempts; -1: no limit
  digest: true
  retention: 168h        # the default when omitted; -1s keeps settled records forever
  purgeInterval: 1m      # the default when omitted
  purgeBatch: 500        # the default when omitted
inbox:
  window: 336h           # the default when omitted: above the outbox retention plus queueing
  margin: 1m
```

```go
package documents

import (
	"github.com/0x626f/gioc"
	"github.com/0x626f/react"
	"github.com/0x626f/react/application/config"
	"github.com/0x626f/react/inbox"
	"github.com/0x626f/react/outbox"
	"github.com/0x626f/react/rmq"
	"github.com/jackc/pgx/v5/pgxpool"
)

// DocumentsConfig is the domain's own configuration; the outbox and inbox
// configs are parts of it.
type DocumentsConfig struct {
	Outbox outbox.Config `json:"outbox" yaml:"outbox"`
	Inbox  inbox.Config   `json:"inbox" yaml:"inbox"`
}

func (config *DocumentsConfig) Validate() error { return nil }

const DocumentsConfigToken gioc.Token = "DocumentsConfig"

// ConfigurationModule projects the initial configs under the packages' tokens.
func ConfigurationModule() *gioc.Module {
	return config.Register(config.Options[*DocumentsConfig]().
		WithToken(DocumentsConfigToken).
		WithSources(config.Source("documents.yaml", true)).
		WithProviders(
			config.Provider(outbox.ConfigToken, func(c *DocumentsConfig) (any, error) { return &c.Outbox, nil }),
			config.Provider(inbox.ConfigToken, func(c *DocumentsConfig) (any, error) { return &c.Inbox, nil }),
		))
}

// StorageModule is global, so the registrations see its providers.
func StorageModule() *gioc.Module {
	injections := gioc.Inject(react.PostgresPoolToken)
	return gioc.NewModule("DocumentStorageModule").Global().Provide(
		gioc.FactoryProvider(outbox.StoreToken, gioc.NewFactory(injections, gioc.Singleton, func(values gioc.Injections) (outbox.IStore[DocumentTx], error) {
			values.Require(injections...)
			return NewOutboxStore(gioc.MustResolve[*pgxpool.Pool](react.PostgresPoolToken, values)), nil
		}), true),
		gioc.FactoryProvider(inbox.StoreToken, gioc.NewFactory(injections, gioc.Singleton, func(values gioc.Injections) (inbox.IStore[DocumentTx], error) {
			values.Require(injections...)
			return NewInboxStore(gioc.MustResolve[*pgxpool.Pool](react.PostgresPoolToken, values)), nil
		}), true),
	)
}

// DeliveryModule provides the sink, which injects the producer it publishes through.
func DeliveryModule() *gioc.Module {
	return gioc.NewModule("DocumentDeliveryModule").Global().Provide(
		gioc.FactoryProvider(outbox.SinkToken, gioc.NewFactory(gioc.Inject(ReportProducerToken), gioc.Singleton, NewDocumentSink), true),
	)
}

// DocumentsModule imports each registration once.
func DocumentsModule(broker *gioc.Module) *gioc.Module {
	return gioc.NewModule("DocumentsModule").Import(
		ConfigurationModule(), StorageModule(), DeliveryModule(), broker,
		outbox.Register[DocumentTx](),
		inbox.Register[DocumentTx](),
	)
}
```

### Appending in a business transaction

An HTTP handler or a job appends in its own transaction. The record and the
business write commit together or not at all:

```go
func (service *Service) CreateDocument(ctx context.Context, document Document) error {
	tx, err := service.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if err = insertDocument(ctx, tx, document); err != nil {
		return err
	}
	id, err := outbox.JoinMessageId("documents", document.ID, "created")
	if err != nil {
		return err
	}
	attributes, err := outbox.Attributes{}.WithPayload(document)
	if err != nil {
		return err
	}
	if _, err = service.outbox.Append(ctx, tx, outbox.NewRecord{
		MessageId: id, Destination: "reports", Attributes: attributes,
	}); err != nil {
		return err // ErrConflict: the same fact with different content
	}
	return tx.Commit(ctx)
}
```

A deliberate re-send of a settled record is `service.outbox.Replay(ctx, id)`.
The runtime stops the outbox at shutdown, before the connection closes: no
hook is needed.

## Store requirements

React ships no store and no conformance suite: a consumer's store meets these
requirements and proves them against its own database. React checks them only
against its in-memory test double (`TestOutboxStoreContract`, not exported).

- `Append` writes in the caller's unit of work: a rollback leaves no record.
  Parallel appends of distinct ids all land.
- `Append` of an existing id returns `Duplicate`, whatever its state, unless
  both records carry a digest and the digests differ: then `ErrConflict`.
- Attributes come back from `Claim` verbatim, as JSON values.
- `Claim` returns at most `Limit` free records of the listed destinations,
  ordered by `CreatedAt`, then `MessageId`, and leases them to `Owner` for
  `LeaseDuration`. Concurrent claims never return the same record.
- A record whose lease expired is claimed again with `Takeover` set; the
  previous owner's `Renew`, `Complete`, `Release` and `Fail` then return
  `ErrLeaseLost`, as they do on a settled record.
- `Release` frees the record with its new attributes and holds it back from
  `Claim` for the delay.
- Completed and failed records are never claimed. `Replay` returns them to
  free, without the `attempts` attribute and with their payload; it leaves a
  pending record alone and returns `ErrNotFound` for a missing one.
- `Purge` deletes at most `limit` settled records last updated more than
  `olderThan` ago; pending and leased records stay.

## Errors

`ErrInvalid`, `ErrInvalidMessageId`, `ErrConflict`, `ErrLeaseLost`,
`ErrNotFound`, and `*TerminalError` from a sink.

## Unsupported

No built-in store, sink or migration; no cancel, reschedule or backlog queries
(query your own tables); no library limits on sizes or counts; no namespace
field (use `MessageId` parts and namespaced destinations).
