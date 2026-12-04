---
name: react-redis
description: Use Redis through github.com/0x626f/react/redis. Use when connecting a react service to Redis (single node, Sentinel or Cluster), caching values, using sets and key scans, building a lease store on Redis, or producing and consuming Redis Streams with consumer groups. Triggers: Redis, cache, caching, key-value, TTL, SetIfNotExists, scan, set membership, Sentinel, Redis Cluster, REDIS_URL, Redis Streams, stream, consumer group, XADD, XREADGROUP, ack. Read react-usage first. Not for RabbitMQ (react-rmq).
---

# Redis with `redis`

For a project that depends on react. Read [react-usage](../react-usage/SKILL.md)
first. The reference is the "Redis Example" section of react's root
`README.md` and `go doc github.com/0x626f/react/redis`. Import the package as
`reactredis`.

## 1. Register

```go
reactredis.Register(nil)                                          // the service
reactredis.Register(reactredis.Options().WithStreams(true))       // and Redis Streams
reactredis.ProvideStreamsConfig(&streams)                         // required with streams
```

- The module is global and provides `*reactredis.Service`
  (`reactredis.ServiceToken`, `react.RedisServiceToken`) and, with streams,
  `*reactredis.StreamsService` (`reactredis.StreamsServiceToken`). Resolve
  with `reactredis.ResolveService` / `ResolveStreamsService`.
- It needs `reactredis.ConfigToken` (project it from the process config) and
  the base service injections (application, logger). It pings within
  `connectTimeout` and closes the client at shutdown.
- **A nil config disables Redis**: the service and streams resolve nil.
  Check for nil where they are resolved.

## 2. Configuration

The config names one deployment: `url` (`REDIS_URL`, `redis://` or
`rediss://`), `host` and `port`, `addresses` with `cluster`, or `addresses`
with `masterName` (Sentinel, with `sentinelUser` and `sentinelPassword`).
With `url`, setting `tls`, `user`, `password`, `database`, `cluster`,
`masterName` or the Sentinel credentials is a validation error: put them in
the URL and use `rediss://` for TLS. Pool and timeout fields are explicit
(`poolSize`, `dialTimeout`, `readTimeout`, …). `Config.NewClient()` builds a
client **you** own and close; prefer the module's service.

## 3. Key-value helpers

- Every helper takes `ctx` first: `Set(ctx, key, value, ttl)`,
  `SetIfNotExists`, `Get` (value, found, error), `GetBool`, `Delete`, and set
  operations `Add`, `Drop`, `Size`, `IncludesOne`, `IncludesMany`.
- `Scan(ctx, pattern, count)` returns a lazy `iter.Seq2[string, error]`;
  range over it and stop at the first error. In cluster mode it scans every
  primary.
- `Client()` gives the `goredis.UniversalClient` for anything else
  (scripts, hashes); don't close it.
- Namespace keys by feature (`orders:cache:<id>`); always give a cache entry
  a TTL; never store secrets unencrypted (react-cipher).
- A lease store over Redis issues the fencing token with `INCR` on a counter
  key without a TTL, in the same script that writes the lease
  (react-services section 6).

## 4. Redis Streams

- Publish with `Publish(ctx, stream, key, value)`; consume with
  `Consume(ctx, group, stream, configs...)`, which returns an unbuffered
  channel of `reactredis.StreamsMessage`. Acknowledge each message with
  `Ack(ctx, message)` **after** the work succeeds; skip `Ack` to retry.
  Delivery is at least once: make the work idempotent.
- Cancel the `Consume` context to release its workers. Requesting more
  consumers than the remaining `WorkerCount` returns
  `ErrStreamsWorkerCapacity`.
- Start from `reactredis.DefaultStreamsConfig()`. `ReclaimAfter` is the
  longest handling time; `RefreshInterval` (zero: a third of `ReclaimAfter`)
  must stay below it. `TrimInterval` deletes entries every group
  acknowledged (zero trims nothing); `MaximumStreamLength` is a capacity cap
  that may drop unacknowledged entries, not retention.
- In cluster mode a stream name needs a hash tag (`{orders}`), or `Consume`
  fails with `ErrStreamsHashTag`.
- The streams service closes in the close tier, after the services consuming
  its channels stopped in the pre-shutdown tier: run consumers as runtime
  services (react-services).

## 5. Tests

- Unit tests leave the config nil, or use an in-process Redis such as
  `miniredis` behind a `reactredis.Config` pointing at it.
- Integration tests against a real Redis are gated by an environment
  variable and skip, naming it, when it is absent.

## 6. Checklist

- [ ] One `reactredis.Register`; the config is projected under
      `reactredis.ConfigToken` and names one deployment.
- [ ] Nil service and streams are handled where resolved.
- [ ] Keys are namespaced and cache entries have a TTL.
- [ ] Stream messages are acknowledged after the work; handlers are
      idempotent; cluster stream names carry a hash tag.
- [ ] Nothing closes the module's client.
