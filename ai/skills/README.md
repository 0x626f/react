# react agent skills

This directory is the only place react keeps agent instructions. Each skill is
`<name>/SKILL.md`, with a front matter `description` that names its trigger
keywords, so a harness that loads skills by description picks the right one.
An agent that reads files instead starts from the table below.

## Where to start

| You are | Start with | Then |
| --- | --- | --- |
| Writing code in a project that **depends on** react (react is in the module cache, `$(go env GOMODCACHE)/github.com/0x626f/react@<version>/`) | [react-usage](react-usage/SKILL.md), in full | the feature skill whose keywords match the task |
| **Changing react itself** (this repository) | [AGENTS.md](../../AGENTS.md), then [go-style](go-style/SKILL.md) | [react-usage](react-usage/SKILL.md) section 6 when a `Register`, its options or its `Configuration` change |

Read the copy of a skill that matches the react version the consumer pins in
`go.mod`. The code of that version wins over any skill: check every symbol with
`go doc github.com/0x626f/react/<package> <Symbol>`.

## Consumer skills

Use these when react is a dependency. `react-usage` is the guideline every
other consumer skill builds on: read it first, once per session.

| Skill | Trigger keywords | Packages |
| --- | --- | --- |
| [react-usage](react-usage/SKILL.md) | react, gioc module, token, `Register`, `RegisterOptions`, `Options()`, `With…`, `Configuration`, `Config()`, `ConfigToken`, `ProvideConfig`, deployment values, typed provider helper, which react package, consumer conventions | all |
| [react-bootstrap](react-bootstrap/SKILL.md) | new service, bootstrap, scaffold, `main.go`, migrate to react, application shell, `application.Setup`, config loading, env, dotenv, YAML, logger setup, project layout | `application`, `application/config`, `observability` |
| [react-services](react-services/SKILL.md) | service, worker, background job, `BaseService`, dynamic configuration, `IDynamicService`, `runtime`, configuration store, start/stop order, shutdown hook, health check, lease, leader, partition ownership, fencing token | `application`, `application/runtime`, `application/lease`, `observability` |
| [react-rest](react-rest/SKILL.md) | REST, HTTP API, endpoint, controller, route, resource, middleware, guard, auth, interceptor, pipe, validation, exception filter, CORS, request ID, access log | `rest` |
| [react-outbox-inbox](react-outbox-inbox/SKILL.md) | outbox, inbox, transactional messaging, dual write, exactly once, at most once, idempotent consumer, deduplication, `MessageId`, sink, receipt, event publishing | `outbox`, `inbox` |
| [react-rmq](react-rmq/SKILL.md) | RabbitMQ, AMQP, rmq, queue, exchange, consumer, producer, publish, topology, dead letter, retry, broker | `rmq` |
| [react-postgres](react-postgres/SKILL.md) | PostgreSQL, Postgres, database, repository, pgx, pgxext, pool, transaction, SQL, migration | `postgres` |
| [react-redis](react-redis/SKILL.md) | Redis, cache, key-value, set, scan, Redis Streams, stream consumer group, Sentinel, cluster | `redis` |
| [react-cipher](react-cipher/SKILL.md) | encrypt, decrypt, AES-GCM, ChaCha20, key rotation, keyring, hash, HMAC, signature, Ed25519, ECDSA, RSA, password hashing, argon2id, bcrypt | `cipher` |

The packages' own `README.md` files hold the full reference (every field,
default and error). A skill says how and when to use a package and links the
README for the rest; `outbox/README.md` and `inbox/README.md` must be read in
full before either package is used.

## Maintainer skills

Use these only when changing react (they bind every change, see
[AGENTS.md](../../AGENTS.md)).

| Skill | Trigger keywords |
| --- | --- |
| [go-style](go-style/SKILL.md) | any Go change, review, file naming, tests, errors, standard library |

Section 6 of [react-usage](react-usage/SKILL.md) ("Writing a `Register`")
also binds maintainers: apply it when a package's `Register`, `RegisterOptions`,
`Options()`, `With…` builders, `Configuration`, `Config()` or typed provider
helpers change. Its rule "options are wiring, deployment values are
configuration" decides where a new string, number or duration goes.

A change to a package also updates the consumer skill that lists it in the
table above, in the same change.

## Skill format

Every skill has the same shape, so a new one is written the same way:

- front matter with `name` (the directory name) and `description`: what it
  covers, `Use when …`, `Triggers: …` (the keywords of the tables above) and
  what it is not for;
- a first section that says who it is for and what to read before it;
- numbered sections, each a rule set or a recipe with a short example;
- a final checklist (go-style ends with its review and finishing steps).
