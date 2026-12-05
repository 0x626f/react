# redis

A Redis client with key, set and scan helpers, and an opt-in Redis Streams
service with consumer groups, retries and a dead-letter stream, on go-redis.

`reactredis.Register(options)` builds a global module that provides, exported,
the `*reactredis.Service` under `reactredis.ServiceToken`
(`react.RedisServiceToken`) and, with `Options().WithStreams(true)`, the
`*reactredis.StreamsService` under `reactredis.StreamsServiceToken`. The
service needs the application shell (`application.Register`) and the logger
(`observability.Register`).

```go
import reactredis "github.com/0x626f/react/redis"

container := gioc.NewContainer()
err := container.AddModules(
	gioc.NewModule("Settings").Global().Provide(
		application.ProvideConfig(application.Config().WithName("pricing")),
		observability.ProvideConfig(observability.Config()),
		reactredis.ProvideConfig(&reactredis.Config{URL: "redis://localhost:6379/0"}),
	),
	application.Register(nil),
	observability.Register(),
	reactredis.Register(nil), // or reactredis.Register(reactredis.Options().WithStreams(true))
)
```

## Configure

The application provides a `*reactredis.Config` under `reactredis.ConfigToken`,
with `reactredis.ProvideConfig` or a `config.Provider` projection of its
loaded configuration. A nil config resolves the service, and its streams, to
nil: the application runs without Redis.

```yaml
redis:
  addresses: ["redis-0:6379", "redis-1:6379", "redis-2:6379"]
  cluster: true
  password: secret
  poolSize: 20
  readTimeout: 2s
```

A config names exactly one deployment:

| Deployment | Fields |
| --- | --- |
| One node, by URL | `url` (`REDIS_URL`): `redis://` or `rediss://` (TLS), credentials and database included |
| One node | `host`, `port` |
| Redis Cluster | `addresses` with `cluster: true` |
| Sentinel | `addresses` with `masterName`, and `sentinelUser`, `sentinelPassword` for the Sentinel servers |

The other fields are `user`, `password`, `database`, `tls`, the pool
(`poolSize`, `minIdleConnections`, `maxRetries`) and the timeouts
(`dialTimeout`, `readTimeout`, `writeTimeout`, `connectTimeout`, default 10s).
Every field has a `REDIS_*` env variable. Zero pool sizes and timeouts keep
go-redis's defaults. With `url`, setting `tls`, `user`, `password`,
`database`, `cluster`, `masterName` or the Sentinel credentials is a
validation error: put them in the URL. `Validate` reports a
`*react.FieldError` wrapping `reactredis.ErrConfig`. `Config.NewClient()`
validates the config and builds a client the caller owns.

## Use the service

```go
service := reactredis.ResolveService(values) // nil without a config

if err := service.Set(ctx, "quote:BTC", "64210.5", time.Minute); err != nil {
	return err
}
value, found, err := service.Get(ctx, "quote:BTC")

created, err := service.SetIfNotExists(ctx, "lock:order-42", "worker-7", 30*time.Second)

_, err = service.Add(ctx, "pairs", "BTC", "ETH")
present, err := service.IncludesOne(ctx, "pairs", "BTC")

for key, err := range service.Scan(ctx, "quote:*", 100) { // one page at a time
	if err != nil {
		return err
	}
	_ = key
}
```

| Concern | Methods |
| --- | --- |
| Strings | `Set`, `SetIfNotExists`, `Get`, `GetBool`, `Delete` |
| Sets | `Add`, `Drop`, `Size`, `IncludesOne`, `IncludesMany` |
| Keys | `Scan(ctx, pattern, count)`: an `iter.Seq2[string, error]`; in cluster mode it scans every primary |
| The client | `Client()`: the `goredis.UniversalClient` for any other command |

The service pings within `connectTimeout` at start, logs failures through
`react.ILogger`, closes the client on shutdown and is a
`react.IHealthChecker` (`Probe`).

## Streams

Streams are opt-in: register with `Options().WithStreams(true)` and provide a
`*reactredis.StreamsConfig` under `reactredis.StreamsConfigToken`. Its zero
fields take the values of `reactredis.DefaultStreamsConfig()`.

```go
streamsConfig := reactredis.DefaultStreamsConfig()
streamsConfig.WorkerCount = 8

settings := gioc.NewModule("RedisSettings").Global().Provide(
	reactredis.ProvideConfig(&reactredis.Config{URL: "redis://localhost:6379/0"}),
	reactredis.ProvideStreamsConfig(&streamsConfig),
)
module := reactredis.Register(reactredis.Options().WithStreams(true))
```

```go
type OrderCreated struct {
	OrderID string `json:"order_id"`
}

streams := reactredis.ResolveStreamsService(values)
err := streams.Publish(ctx, "orders", "order-42", OrderCreated{OrderID: "order-42"})

messages, err := streams.Consume(ctx, "billing", "orders",
	reactredis.StreamsConsumerConfig{ConsumerCount: 2, BatchSize: 32})
if err != nil {
	return err
}
for message := range messages { // unbuffered, manual acknowledgement
	var event OrderCreated
	if err := message.Decode(&event); err != nil {
		continue // no Ack: the message is retried
	}
	if err := chargeOrder(ctx, event); err != nil {
		continue
	}
	if err := streams.Ack(ctx, message); err != nil {
		return err
	}
}
```

- The service starts exactly `WorkerCount` workers. A `Consume` reserves
  `ConsumerCount` of them until its context ends; asking for more than remain
  is `ErrStreamsWorkerCapacity`.
- A reader holds at most `BatchSize` fetched entries and keeps them fresh
  every `RefreshInterval` (zero: a third of `ReclaimAfter`), so they are never
  reclaimed from a live reader.
- An entry handed over and not acknowledged is reclaimed after
  `ReclaimAfter`. After `MaximumDeliveries` it is acknowledged and copied to
  `<stream><DeadLetterSuffix>` (default `:dead`).
- `TrimInterval` (zero: no trimming) deletes the entries every group has
  acknowledged. `MaximumStreamLength` caps each `Publish` with an approximate
  `MAXLEN`: a capacity limit that may drop unacknowledged entries.
- In cluster mode a stream name needs a hash tag (`{orders}`), so it shares
  a slot with its dead-letter stream; otherwise `Consume` fails with
  `ErrStreamsHashTag`.
- The streams service closes in the application's close tier, after the
  pre-shutdown hooks have stopped the services that read its channels.

## Tokens

| Token | Value |
| --- | --- |
| `reactredis.ConfigToken` | `*reactredis.Config`, provided by the application; nil runs without Redis |
| `reactredis.ServiceToken` | `*reactredis.Service` (nil without a config) |
| `reactredis.StreamsConfigToken` | `*reactredis.StreamsConfig`, with streams on |
| `reactredis.StreamsServiceToken` | `*reactredis.StreamsService`, with streams on |
