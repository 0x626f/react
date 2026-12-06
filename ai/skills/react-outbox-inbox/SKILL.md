---
name: react-outbox-inbox
description: Implement the transactional outbox and inbox patterns with github.com/0x626f/react/outbox and inbox. Use when a database write and a published message must both happen or neither (dual write), when an event must be published reliably from a transaction, when a received message must take effect at most once (idempotent consumer, deduplication), or when writing the IStore, ISink and inbox IStore implementations, their tables, MessageId scheme, configuration, composition, handlers and store tests. Triggers: outbox, inbox, transactional outbox, transactional inbox, dual write, reliable publishing, event publishing, exactly once, effectively once, at most once, at least once, idempotent consumer, idempotency, deduplication, MessageId, JoinMessageId, DeriveMessageId, sink, Append, Accept, Replay, receipt, watermark, dead letter. Read react-usage first, then outbox/README.md and inbox/README.md in full. Not for plain publishing without a transaction (react-rmq).
---

# Transactional outbox and inbox

For a project that depends on react. Read [react-usage](../react-usage/SKILL.md)
first, then **`outbox/README.md` and `inbox/README.md` in full**: their
"Store requirements" sections are the contract your stores must meet, and
their examples are a complete PostgreSQL + RabbitMQ implementation to start
from.

## 1. When to use which

| Problem | Pattern | React gives | You write |
| --- | --- | --- | --- |
| Publish a message if and only if a transaction commits | outbox | `outbox.Service[Tx]`: claim loop, leases, retries, retention | `outbox.IStore[Tx]`, `outbox.ISink`, the table |
| Apply a received message at most once | inbox | `inbox.Service[Tx]`: `Accept`, purge, watermark | `inbox.IStore[Tx]`, the tables |
| Receive, change state and publish the consequence, each once | both, in one unit of work | both services | both stores, the sink, the handler |

- Delivery is **at least once and unordered**, neither per destination nor
  per key. Receivers that need order restore it from a version or sequence in
  the payload; the inbox removes duplicates.
- React ships no store, sink, table, migration or conformance suite, and the
  packages import no driver. `Tx` is your unit-of-work type (`pgx.Tx`).

## 2. Implement the ports

Files: `<feature>.outbox.go` (store and sink), `<feature>.inbox.go` (store),
migrations beside the project's others.

### `outbox.IStore[Tx]`

Start from the `OutboxStore` and schema in `outbox/README.md`, and keep its
rules:

- `Append` writes in the caller's `tx` (a rollback leaves nothing); an
  existing id is `Duplicate`, or `outbox.ErrConflict` when both digests exist
  and differ.
- Attributes are stored and returned verbatim (JSON); nil is `{}`.
- **The store's clock is the only clock** (`now()` in SQL): the service
  passes durations, never times.
- `Claim` returns at most `Limit` free records of the listed destinations,
  oldest first (`CreatedAt`, then `MessageId`), leased to `Owner`; concurrent
  claims never share a record (`FOR UPDATE SKIP LOCKED`). An expired lease is
  claimed again with `Takeover` set.
- `Renew`, `Complete`, `Release`, `Fail` are fenced on owner and pending
  state, else `outbox.ErrLeaseLost`. `Release` stores the new attributes and
  a retry gate of `delay`.
- `Replay` returns a settled record to pending without `attempts`;
  `ErrNotFound` for a missing id. `Purge` deletes at most `limit` settled
  records older than `olderThan`, never a pending one.

### `outbox.ISink`

```go
type Sink struct{ producer reactrmq.IProducer }

var SinkInjections = gioc.Inject(ProducerToken)

// NewSink injects the producer, so it is registered with the runtime, and
// started, before the outbox.
func NewSink(values gioc.Injections) (outbox.ISink, error) {
	values.Require(SinkInjections...)
	return &Sink{producer: gioc.MustResolve[reactrmq.IProducer](ProducerToken, values)}, nil
}

func (sink *Sink) Dependencies() []gioc.Token { return []gioc.Token{ProducerToken} }

func (sink *Sink) Destinations(context.Context) ([]string, error) { return []string{"orders"}, nil }

func (sink *Sink) Deliver(ctx context.Context, record outbox.Record) error {
	payload, ok := record.Attributes.Payload()
	if !ok {
		return &outbox.TerminalError{Err: errors.New("orders: record has no payload")}
	}
	return sink.producer.Publish(ctx, reactrmq.NewPublication("order.created", reactrmq.Mandatory, reactrmq.OutcomeMessage{
		MessageId:   string(record.MessageId), // the receiver's inbox key
		Timestamp:   record.CreatedAt,         // the receiver's ProducedAt
		ContentType: "application/json",
		Body:        payload,
	}))
}
```

- `Deliver` returns nil **only once the target durably accepted** the record
  (a producer that uses `reactrmq.PublishConfirmed`), a `*outbox.TerminalError`
  when it never will, any other error to retry (`outbox.RetryAfter(err, delay)`
  counts the attempt and waits at least `delay`, for a receiver's Retry-After;
  `outbox.Defer(delay)` with a positive `delay` releases without counting an
  attempt, for a transport that is off); it returns promptly on `ctx`
  cancellation.
- `Dependencies()` lists the runtime keys of the services the sink delivers
  through, and the sink **injects** them. One sink per application; route by
  `record.Destination` when there are several targets.

### `inbox.IStore[Tx]`

Start from the `InboxStore` in `inbox/README.md`:

- `Accept` records the receipt and runs `apply` in **one** unit of work; a
  committed receipt returns `Duplicate` with `Existing` without calling
  `apply`; a failed `apply` leaves no receipt.
- It rejects a message produced before `watermark + margin` with
  `inbox.ErrExpired`, writing nothing, and reads the watermark **after**
  inserting the receipt, in its own statement, under `READ COMMITTED` (or
  excludes a concurrent purge with a lock).
- `Purge` raises the watermark to `now − olderThan` (never lowers it) and
  deletes at most `limit` older receipts, in one unit of work.

## 3. Configure

Both configs are sections of the process configuration, projected under the
packages' tokens:

```go
type AppConfig struct {
	Outbox outbox.Config `json:"outbox" yaml:"outbox" toml:"outbox"`
	Inbox  inbox.Config  `json:"inbox" yaml:"inbox" toml:"inbox"`
	// …
}

config.Provider(outbox.ConfigToken, func(config *AppConfig) (any, error) { return &config.Outbox, nil }),
config.Provider(inbox.ConfigToken, func(config *AppConfig) (any, error) { return &config.Inbox, nil }),
```

- Outbox: `workers`, `claimBatch`, `leaseDuration`, `renewInterval`,
  `pollInterval` are required; `leaseMargin` below the lease;
  `renewInterval` below `leaseDuration − leaseMargin`.
- `retry.budget` 0 means 10 attempts (`DefaultRetryBudget`), negative retries
  forever; backoff is `retry.delay × 2^(n−1)` capped at `retry.maxDelay`.
  After the budget a record is failed until `Replay`.
- `retention` 0 means 7 days (`DefaultRetention`), negative keeps settled
  records forever; it is also the deduplication and replay window.
- Keep `shutdownTimeout` below the runtime's shutdown duration.
- Inbox: `window` 0 means 14 days (`DefaultWindow`); size it **above** the
  producer's retry horizon plus its retention plus queueing time. `margin` is
  the largest clock skew between producers and the store. `Accept` requires
  `ProducedAt` unless the window is negative.

## 4. Compose

```go
func storageModule() *gioc.Module {
	injections := gioc.Inject(react.PostgresPoolToken)
	return gioc.NewModule("OrdersStorageModule").Global().Provide( // global: the registrations see it
		gioc.FactoryProvider(outbox.StoreToken, gioc.NewFactory(injections, gioc.Singleton,
			func(values gioc.Injections) (outbox.IStore[OrderTx], error) {
				return NewOutboxStore(reactpostgres.ResolvePool(values)), nil
			}), true),
		gioc.FactoryProvider(inbox.StoreToken, gioc.NewFactory(injections, gioc.Singleton,
			func(values gioc.Injections) (inbox.IStore[OrderTx], error) {
				return NewInboxStore(reactpostgres.ResolvePool(values)), nil
			}), true),
	)
}

func deliveryModule(broker *gioc.Module) *gioc.Module {
	return gioc.NewModule("OrdersDeliveryModule").Global().Import(broker).Provide(
		gioc.FactoryProvider(outbox.SinkToken, gioc.NewFactory(SinkInjections, gioc.Singleton, NewSink), true),
	)
}
```

The root then imports, once each: the config module, `runtime.Register` with
its configuration store, the PostgreSQL and rmq registrations,
`storageModule()`, `deliveryModule(broker)`, `outbox.Register[OrderTx]()` and
`inbox.Register[OrderTx]()`.

- Each port is provided **exactly once, from a global module**: when two
  global modules provide a token, gioc takes the first without an error.
- A missing token fails `Setup`; a nil port or an invalid config fails the
  service constructor. One outbox and one inbox per container.
- The runtime starts both services and stops them at shutdown, before the
  pool closes: **add no hook**. A service that calls `Append`, `Replay` or
  `Accept` and is itself a dynamic service lists `outbox.ServiceToken` /
  `inbox.ServiceToken` as dependency keys and injects them.
- When the outbox store needs PostgreSQL, PostgreSQL is required: fail the
  constructor on a nil pool instead of building a store over nothing.

## 5. Use

### Identify the fact

`MessageId` is the key of a fact, composed once from what makes it unique,
never random per attempt and never parsed later:

```go
id, err := outbox.JoinMessageId("orders", strconv.FormatInt(order.ID, 10), "created")
reportId, err := outbox.DeriveMessageId(incoming, "report") // a consequence of another message
```

Data the receiver needs goes in the payload (`outbox.Attributes{}.WithPayload(v)`),
not in the id. Enable `Config.Digest` to turn a repeated id with different
content into `outbox.ErrConflict`.

### Append in the business transaction

```go
func (service *Service) Create(ctx context.Context, input CreateOrder) (Order, error) {
	tx, err := service.pool.Begin(ctx)
	if err != nil {
		return Order{}, err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	order, err := insertOrder(ctx, tx, input)
	if err != nil {
		return Order{}, err
	}
	id, err := outbox.JoinMessageId("orders", strconv.FormatInt(order.ID, 10), "created")
	if err != nil {
		return Order{}, err
	}
	attributes, err := outbox.Attributes{}.WithPayload(order)
	if err != nil {
		return Order{}, err
	}
	if _, err = service.outbox.Append(ctx, tx, outbox.NewRecord{
		MessageId: id, Destination: "orders", Attributes: attributes,
	}); err != nil {
		return Order{}, err
	}
	return order, tx.Commit(ctx)
}
```

Never publish to the broker directly from a transaction that also writes the
database: append, and let the sink publish. `outbox.Service.Replay(ctx, id)`
re-sends a settled record on purpose.

### Accept in the consumer

```go
func (consumer *Consumer) Handle(ctx context.Context, message reactrmq.Message) (reactrmq.Disposition, error) {
	_, err := consumer.inbox.Accept(ctx, inbox.Receipt{
		Owner:      "billing.orders", // the consuming identity, fixed
		MessageId:  inbox.MessageId(message.ID),
		ProducedAt: message.Timestamp,
	}, func(ctx context.Context, tx OrderTx) error {
		return consumer.charge(ctx, tx, message.Body) // and outbox.Append in the same tx
	})
	switch {
	case err == nil:
		return reactrmq.Accepted, nil // applied now, or a duplicate
	case errors.Is(err, inbox.ErrExpired), errors.Is(err, inbox.ErrInvalid), errors.Is(err, outbox.ErrConflict):
		return reactrmq.Rejected, err // dead-letter: possibly applied, never drop it
	default:
		return reactrmq.Retrying, err
	}
}
```

- `inbox.ErrExpired` means **possibly applied, possibly not**: dead-letter
  the message for inspection, never acknowledge it as done.
- Conflict detection is yours: store a digest in `Receipt.Attributes` and
  compare it with `Existing.Attributes` on a duplicate when one id could
  carry different content.

## 6. Test

- React tests its services against in-memory doubles only. Prove your stores
  against the real database in integration tests gated by an environment
  variable, one test per bullet of each README's "Store requirements": the
  rollback, duplicates and conflicts, verbatim attributes, claim order,
  limits and exclusivity, takeover and `ErrLeaseLost`, release delay, replay,
  purge, the inbox watermark and its race with purge.
- Unit-test handlers with a fake `inbox.IStore` that runs `apply` and
  records receipts.

## 7. Checklist

- [ ] Both READMEs read in full; each store meets every "Store requirements"
      bullet and has an integration test for it.
- [ ] Stores use only the store's clock and fence every settlement.
- [ ] The sink returns nil only after a confirmed, durable acceptance, lists
      and injects its dependencies, and uses `TerminalError` for permanent
      failures.
- [ ] Message ids are composed from the fact, carried to the receiver as its
      inbox key, with `ProducedAt` from the record's creation time.
- [ ] Business writes and `Append` share one transaction; consumers apply and
      append inside `Accept`.
- [ ] `ErrExpired`, `ErrInvalid` and `ErrConflict` dead-letter; nothing is
      dropped.
- [ ] Configs are projected under `outbox.ConfigToken` and `inbox.ConfigToken`;
      the inbox window exceeds the outbox retention plus retries and queueing.
- [ ] Ports are provided once from global modules; one registration each;
      `runtime.Register` present; no hooks added.
- [ ] Receivers tolerate any order.
