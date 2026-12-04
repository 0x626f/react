# inbox

A transactional inbox: a message's effect is applied at most once per
`(Owner, MessageId)`. React ships the contracts and the `Service[Tx]`, and
documents the store requirements; the consumer implements `IStore[Tx]` over
its own tables. The package imports no driver.

## Layout

```text
inbox/
├── inbox.config.go          Config, Validate, the Default constants
├── inbox.module.go          Register
├── inbox.service.go         Service: Accept, Start, Stop, Update
├── inbox.tokens.go          tokens and Provide* helpers
└── inbox.types.go           MessageId, receipts, IStore, errors
```

## Composition

`Register[Tx]()` takes no options, builds a global module and provides
`*Service[Tx]` under `ServiceToken`, exported. The consumer provides,
from global modules and exactly once, `StoreToken` (`IStore[Tx]`,
`ProvideStore`) and `ConfigToken` (`*Config`,
`config.Provider(…)` or `ProvideConfig`). The same composition rules as the
[outbox](../outbox/README.md#composition) apply: the application registers
`runtime.Register`; a missing token fails `Setup`; a nil port or an invalid
config fails the constructor; a second `Register` fails composition.

A consumer that calls `Accept` is a dynamic service that depends on
`ServiceToken`, so it stops before the inbox and starts after it.

## Accept

```go
acceptance, err := inboxService.Accept(ctx, inbox.Receipt{
	Owner: "documents.index", MessageId: message.MessageId, ProducedAt: message.CreatedAt,
}, func(ctx context.Context, tx DocumentTx) error {
	return tx.Documents().Index(ctx, message.Document) // and outbox.Append in the same tx
})
```

The store records the receipt and runs `apply` in one unit of work, so the
receipt and every write of `apply` commit or roll back together. A committed
receipt returns `Duplicate` with `Existing` and does not call `apply`.
`Accept` works in every status.

`ErrExpired` means **possibly already applied, possibly never applied**:
dead-letter the message for inspection and never drop it as accepted. Size
`Window` above the longest time a message can be delivered or redelivered
after it was produced (see below).

Conflict detection is the consumer's: when one `MessageId` could carry
different content, store a digest in `Attributes` and compare it with
`Existing.Attributes` on `Duplicate`.

## Retention and the watermark

`Config.Window` is how long receipts are kept: `DefaultWindow` (two weeks)
when zero. `Purge(Window, PurgeBatch)` runs every `PurgeInterval` (default one
minute, `DefaultPurgeInterval`; a full batch continues at once) and deletes at
most `PurgeBatch` receipts (default 500, `DefaultPurgeBatch`). A negative
`Window`, for example `-1s`, keeps receipts forever, runs no purge and never
rejects by age.

Size `Window` above the longest time a message can be delivered or redelivered
after it was produced: the producer's retry horizon, its replay window (the
outbox's `Retention`, a week by default) and the transport's queueing time.
The default is twice the outbox's default retention.

The store keeps one purge **watermark**, the latest `now − olderThan` any purge
used. It never moves back, and `Accept` rejects a message produced before
`watermark + Margin` with `ErrExpired`, so a redelivery of a purged receipt can
never apply twice. `Margin` is the largest clock skew between producers and the
store. `ProducedAt`, the producer's clock, is required unless `Window` is
negative, and is not stored. A store skips the age check for a receipt without
`ProducedAt`; a receipt that has one is still checked against the watermark
after `Window` becomes negative, because the watermark never moves back.

## Example: PostgreSQL store and a message handler

React ships no store; this is what a consumer writes. `DocumentTx` is a pgx
transaction.

### Schema

```sql
CREATE TABLE inbox_receipts (
    owner      text        NOT NULL,
    message_id text        NOT NULL,
    attributes jsonb       NOT NULL DEFAULT '{}',
    created_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (owner, message_id)
);
CREATE INDEX inbox_receipts_purge ON inbox_receipts (created_at);

-- One row: the purge watermark. It starts at the epoch and never moves back.
CREATE TABLE inbox_watermark (at timestamptz NOT NULL);
INSERT INTO inbox_watermark VALUES ('epoch');
```

### Store

```go
package documents

import (
	"context"
	"time"

	"github.com/0x626f/react/inbox"
	"github.com/jackc/pgx/v5/pgxpool"
)

// InboxStore implements inbox.IStore[DocumentTx] over PostgreSQL.
type InboxStore struct{ pool *pgxpool.Pool }

var _ inbox.IStore[DocumentTx] = (*InboxStore)(nil)

func NewInboxStore(pool *pgxpool.Pool) *InboxStore { return &InboxStore{pool: pool} }

func (store *InboxStore) Accept(ctx context.Context, receipt inbox.Receipt, margin time.Duration, apply func(context.Context, DocumentTx) error) (inbox.Acceptance, error) {
	// READ COMMITTED, PostgreSQL's default: each statement sees what committed
	// before it started.
	tx, err := store.pool.Begin(ctx)
	if err != nil {
		return inbox.Acceptance{}, err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if receipt.Attributes == nil {
		receipt.Attributes = inbox.Attributes{}
	}
	inserted, err := tx.Exec(ctx, `INSERT INTO inbox_receipts (owner, message_id, attributes)
		VALUES ($1, $2, $3) ON CONFLICT (owner, message_id) DO NOTHING`, receipt.Owner, receipt.MessageId, receipt.Attributes)
	if err != nil {
		return inbox.Acceptance{}, err
	}
	if inserted.RowsAffected() == 0 {
		existing := inbox.StoredReceipt{Owner: receipt.Owner, MessageId: receipt.MessageId}
		err = tx.QueryRow(ctx, `SELECT attributes, created_at FROM inbox_receipts WHERE owner = $1 AND message_id = $2`,
			receipt.Owner, receipt.MessageId).Scan(&existing.Attributes, &existing.CreatedAt)
		return inbox.Acceptance{Duplicate: true, Existing: &existing}, err
	}
	if !receipt.ProducedAt.IsZero() {
		// Read the watermark after the INSERT, in its own statement and
		// without a lock: see the explanation below.
		var watermark time.Time
		if err = tx.QueryRow(ctx, `SELECT at FROM inbox_watermark`).Scan(&watermark); err != nil {
			return inbox.Acceptance{}, err
		}
		if receipt.ProducedAt.Before(watermark.Add(margin)) {
			return inbox.Acceptance{}, inbox.ErrExpired // the rollback removes the receipt
		}
	}
	if err = apply(ctx, tx); err != nil {
		return inbox.Acceptance{}, err
	}
	return inbox.Acceptance{}, tx.Commit(ctx)
}

func (store *InboxStore) Purge(ctx context.Context, olderThan time.Duration, limit int) (int, error) {
	tx, err := store.pool.Begin(ctx)
	if err != nil {
		return 0, err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	// The new watermark and the deletions it allows commit together.
	var watermark time.Time
	if err = tx.QueryRow(ctx, `UPDATE inbox_watermark SET at = greatest(at, now() - make_interval(secs => $1)) RETURNING at`,
		olderThan.Seconds()).Scan(&watermark); err != nil {
		return 0, err
	}
	deleted, err := tx.Exec(ctx, `DELETE FROM inbox_receipts WHERE (owner, message_id) IN (
		SELECT owner, message_id FROM inbox_receipts WHERE created_at < $1 ORDER BY created_at LIMIT $2)`, watermark, limit)
	if err != nil {
		return 0, err
	}
	return int(deleted.RowsAffected()), tx.Commit(ctx)
}
```

`Accept` takes no lock on the watermark row, so a purge never waits for a
running `apply` and accepts never queue behind a purge. It stays correct
because of the order of its statements. A purge commits its watermark and its
deletions in one transaction, so a redelivered message whose old receipt a
purge deletes meets one of three cases:

- the purge has not deleted the old receipt yet: the `INSERT` conflicts with it
  and `Accept` reports a duplicate;
- the purge deleted it but has not committed: the `INSERT` waits for the purge
  on the unique key, then inserts; the `SELECT` that follows starts after the
  purge committed and sees its watermark, so `Accept` rejects the message;
- the purge committed before the `INSERT`: the `SELECT` sees its watermark too.

The watermark read must be a statement of its own after the `INSERT`: a
subquery inside the `INSERT` would read the snapshot taken before the wait.
The transaction must be `READ COMMITTED` (under `REPEATABLE READ` the second
case fails with a serialization error, which is safe to retry). An expired
message rolls back, so its receipt is never committed. The unique key also
serializes concurrent accepts of one message: the second `INSERT` waits for
the first to commit, then reports a duplicate.

### Handler

The handler accepts one message and emits one outbox record in the same unit of
work. A broker consumer calls it and maps the result: `nil` acknowledges,
`errDeadLetter` dead-letters, anything else retries.

```go
package documents

import (
	"context"
	"errors"
	"time"

	"github.com/0x626f/gioc"
	"github.com/0x626f/react/inbox"
	"github.com/0x626f/react/outbox"
)

type Handler struct {
	inbox  *inbox.Service[DocumentTx]
	outbox *outbox.Service[DocumentTx]
}

var HandlerInjections = gioc.Inject(inbox.ServiceToken, outbox.ServiceToken)

func NewHandler(values gioc.Injections) (*Handler, error) {
	values.Require(HandlerInjections...)
	return &Handler{
		inbox:  gioc.MustResolve[*inbox.Service[DocumentTx]](inbox.ServiceToken, values),
		outbox: gioc.MustResolve[*outbox.Service[DocumentTx]](outbox.ServiceToken, values),
	}, nil
}

type IncomingMessage struct {
	MessageId outbox.MessageId
	Document  string
	CreatedAt time.Time
}

// index is the consumer's business write in the same transaction.
func index(context.Context, DocumentTx, string) error { return nil }

// Handle returns nil to acknowledge, errDeadLetter to dead-letter, and any
// other error to retry.
func (handler *Handler) Handle(ctx context.Context, message IncomingMessage) error {
	reportId, err := outbox.DeriveMessageId(message.MessageId, "report")
	if err != nil {
		return errors.Join(errDeadLetter, err)
	}
	attributes, err := outbox.Attributes{}.WithPayload(map[string]string{"document": message.Document})
	if err != nil {
		return errors.Join(errDeadLetter, err)
	}
	_, err = handler.inbox.Accept(ctx, inbox.Receipt{
		Owner: "documents.index", MessageId: message.MessageId, ProducedAt: message.CreatedAt,
	}, func(ctx context.Context, tx DocumentTx) error {
		if err := index(ctx, tx, message.Document); err != nil {
			return err
		}
		_, err := handler.outbox.Append(ctx, tx, outbox.NewRecord{
			MessageId: reportId, Destination: "reports", Attributes: attributes,
		})
		return err
	})
	switch {
	case err == nil:
		return nil // accepted or duplicate
	case errors.Is(err, inbox.ErrExpired), errors.Is(err, inbox.ErrInvalid), errors.Is(err, outbox.ErrConflict):
		return errors.Join(errDeadLetter, err)
	default:
		return err
	}
}
```

Configuration and composition are in the
[outbox example](../outbox/README.md#configuration-and-composition): the
`inbox` block of the same YAML file and one `inbox.Register[DocumentTx]()`.
A handler that is itself a dynamic service declares
`inbox.ServiceToken` and `outbox.ServiceToken` as its dependency keys.

## Store requirements

React ships no store and no conformance suite: a consumer's store meets these
requirements and proves them against its own database. React checks them only
against its in-memory test double (`TestInboxStoreContract`, not exported).

- A failed `apply` leaves no receipt and none of its writes; the message can be
  accepted again.
- A committed receipt makes every later `Accept` of the same owner and id a
  `Duplicate` with the stored receipt, without calling `apply`; concurrent
  duplicates apply once. Owners are isolated, and distinct ids accept in
  parallel.
- `CreatedAt` comes from the store's clock.
- `Purge` deletes at most `limit` receipts older than `olderThan` and raises
  the watermark to `now − olderThan`, in one unit of work; it never lowers it.
- `Accept` of a message without a receipt rejects it with `ErrExpired` when it
  was produced before `watermark + margin`, and writes nothing. A receipt with
  a zero `ProducedAt` skips this check.
- An accept racing a purge never applies a redelivered message twice: it reads
  the watermark after recording the receipt, or excludes the purge with a
  lock.

## Errors

`ErrInvalid` (receipt, config or port) and `ErrExpired`.
