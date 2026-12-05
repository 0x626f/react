---
name: go-style
description: Apply and review the owner's general Go source style, the conventions of the Operator backend, in any Go repository (the fiberext, gioc, gota, ingress, pgxext and react libraries, and services, including projects that consume react). Use for every change to Go code — writing, restructuring, naming files, splitting packages, writing tests, or reviewing. It covers file naming and layout, declarations, standard-library-first code (slices, maps, cmp, strings, iterators, sync, context, testing), public API compatibility, errors, concurrency, tests and documentation. Triggers: any Go change, Go review, refactor, rename, file naming, package layout, imports, receivers, errors, sentinel, tests, table tests, standard library, slices, maps, iterators, go fix, gofmt. Not for product architecture or for which react package to use (react-usage).
---

# Go style

These are the conventions the Operator backend uses
(`github.com/0x626f/operator/backend`), made general for any Go repository.
Formatting and layout are part of correctness. Public behavior, wire formats,
storage compatibility and the scope of the task take precedence over cosmetic
uniformity. Exported Go identifiers are not on that list: when a convention
requires a different name, rename it outright (section 5, "Keep the code
clean"), never alias it.

## 1. Establish the baseline first

Before editing:

1. Inspect the worktree and keep unrelated or in-progress changes.
2. Identify the package, its public API, and whether a file is generated or
   copied from upstream. Never hand-edit a file marked `Code generated` or
   `DO NOT EDIT`; change its source and run the declared generator.
3. Read two or three maintained files with the same responsibility as the change,
   plus the build and format configuration.
4. When older code conflicts with this skill, keep its public names and behavior,
   but don't spread the legacy pattern into new code.

## 2. Files and packages

### Name files by architectural role

Use **lowercase, dot-qualified** filenames that state what the file is responsible
for:

```text
<module>.types.go                 interfaces, enums, constants, shared contracts
<module>.errors.go                sentinel errors (every exported ErrXxx of the package)
<module>.config.go                configuration types, defaults, validation
<module>.<noun>.go                a domain noun and its methods (block, receipt, order, wallet …)
<module>.entity.go                canonical persisted entities (services with storage)
<module>.repository.go            persistence for the module
<module>.<entity>.repository.go   persistence for one entity
<module>.service.go               the module's service
<module>.<role>.service.go        a service for one role or network
<module>.client.go                a client of another system
<module>.<transport>.go           one transport (http, ws, grpc …)
<module>.<concern>.go             one concern: spec, query, validation, proxy, batch, filter,
                                  subscription, cache, routes, management, consumer …
<module>.module.go                DI wiring (only in repositories that use a DI container)
<entity>.migration.go             one entity's schema (services with storage)
```

- **`<module>`** is the package's own name (`traffic.client.go` in package
  `traffic`), or a qualified prefix when one package or repository serves several
  networks or variants: `evm.rpc.service.go`, `solana.rpc.service.go`,
  `evm.account.lookup.service.go`. Use one prefix consistently for every file of
  that role group.
- **Segments go from general to specific**: `<network>.<area>.<role>.go`, as in
  `solana.geyser.subscription.request.go`.
- **No generic names**: no `utils.go`, `helpers.go`, `common.go`, `misc.go` or
  `manager.go` when a role can be named. Helpers are named by what they do:
  `<module>.quantity.go`, `<module>.parse.go`, `<module>.encoding.go`,
  `<module>.validation.go`.
- **Conventional exceptions**: `main.go`, `generate.go`, `migrations.go`, and a
  small package's established `types.go` or `config.go`. Do not add `doc.go`:
  a package is documented by its `README.md`.
- In repositories that use a DI container, wiring lives in `<module>.module.go`.
  Never add `<module>.providers.go` or `<module>.resolvers.go`.

### Split by responsibility, not length

- One file per responsibility, never one file per function or method. A file that
  grows because it serves several roles is split by role; a long file with one role
  stays whole.
- Methods of one type may span role files (for example, a client's request
  methods in `<module>.http.go` and its subscriptions in `<module>.subscription.go`).
  Within each file, keep the order of the interface they implement.
- Keep a service, repository, handler or client struct beside its
  implementation, and its request and response types beside the code that owns
  them, or in a `<module>.<noun>.go`.

### Packages

- Package names are short, lowercase, one word, and consistent with the
  directory's existing package clause.
- Don't create packages or directories only to organize files (`types/`,
  `helpers/`, `internal/` for its own sake). Create a package when it is a real
  boundary: a separate consumer, a separate dependency set, or a separate public
  surface.
- Import aliases only resolve collisions or make ownership clear (`sharedconfig`,
  `evmrpc`, `appmodule`).

### Tests mirror production files

- A test file takes its production file's name and ends in `_test.go`:
  `wallet.repository.go` → `wallet.repository_test.go`.
- Live or infrastructure tests end in `.integration_test.go`, again named after
  the production file they exercise: `indexer.cursor.integration_test.go`.
- Shared fakes, fixtures and harnesses go in `<module>.fixtures_test.go`.
- Benchmarks sit beside the tests of the file they measure; a large benchmark
  suite takes its own `<production>.bench_test.go`: `graph.csr.bench_test.go`.
- Don't create test files that don't map to a production file, except for
  fixtures and end-to-end suites with an established name.

### Renaming and restructuring

- Don't rename, reorder or reformat files as part of an unrelated change.
- When a task requires a restructure, do it **first, in its own commit, with no
  behavior change**: move code with `git mv` where a file keeps its role, leave
  exported names and import paths unchanged, and make the existing tests pass
  before any new code lands.
- Limit a restructure to the packages the task touches. Other packages get their
  own task.
- Update any documented layout (README package tree) in the same commit.

## 3. Formatting and declarations

- Run `gofmt` on every edited file and let it decide tabs, grouping and alignment.
- Use **exactly two import groups**: the standard library, then everything else
  (including this module), each sorted by `gofmt`. Remove unused imports.
- Break long signatures and calls with one argument per line and a trailing comma.
  Keep short expressions on one line.
- Group related constants, tokens and sentinel errors in `const` or `var`
  blocks. Keep implementation-only constants and SQL near their owner.
- **Receivers** have descriptive names (`client`, `service`, `repository`,
  `config`, `spec`, `query`), never one letter. Use pointer or value receivers
  consistently for a type's entire method set.
- Loop variables use domain names (`index`, `candidate`, `current`, `block`). Short
  indices are fine in tight numeric code.

### Identifiers

- Follow the package's existing initialism spelling rather than renaming:
  `Evm` in mixed identifiers (`EvmWalletService`) and `EVM` standing alone;
  `ID`, `URL`, `RPC` and `API` as established; legacy forms like `ChainId` stay
  where they already exist.
- Methods that map a wire protocol are the protocol name in Go case
  (`eth_getBlockReceipts` → `GetBlockReceipts`, `getSignaturesForAddress` →
  `GetSignaturesForAddress`).
- DTOs carry the domain noun (`FeeHistory`, `Quote`, `Vault`). No `Dto`, `Data`,
  `Info` or `Model` suffix unless the package already uses one.
- **Exported names never start with their package name.** Callers already write
  the package: `outbox.Service`, not `outbox.OutboxService` (a linter reports
  "name starts with package name"). This covers structs, interfaces
  (`outbox.IStore`, not `outbox.IOutboxStore`), constants, tokens
  (`outbox.ServiceToken`), injection lists (`ServiceInjections`) and helpers
  (`ProvideStore`). A name that is only the package's noun (`cipher.Cipher`)
  or a different word that merely starts with the same letters is fine. When
  two packages export the same short name, the qualifier tells them apart
  (`outbox.Config`, `inbox.Config`); don't re-add the prefix. A token's string
  value stays prefixed (`ServiceToken gioc.Token = "OutboxService"`), because
  the container's namespace is global. New and rewritten packages use the short
  form, and an existing prefixed name is renamed to it outright, with every
  use updated in the same change and no alias left behind.
- Helpers that require a held lock end in `Locked`.
- Protocol and config values are lowercase (`evm`, `uniswap-v3`); JSON fields are
  lower camel case.

## 4. Standard library first

Use the standard library's generic and iterator APIs instead of hand-written
loops and helpers. A loop that only re-implements a library function is a style
violation, the same as a misplaced import.

### The module's Go version decides

- Use only what the `go` directive in `go.mod` allows. Don't raise the directive
  just to use a newer API unless the task includes it; note the opportunity
  instead.
- `golang.org/x/exp/slices`, `golang.org/x/exp/maps` and
  `golang.org/x/exp/constraints` are replaced by `slices`, `maps` and
  `cmp.Ordered`.
- Run `go fix -omitzero=false ./...` (Go 1.26+) to apply the modernizers, then
  review every hunk. `omitzero` changes JSON output: it is a wire change, never
  a style fix.

### Slices (`slices`, Go 1.21+; iterators 1.23+)

| Instead of | Use |
| --- | --- |
| a loop returning `true` on a match | `slices.Contains`, `slices.ContainsFunc` |
| a loop returning the matching index or `-1` | `slices.Index`, `slices.IndexFunc` |
| `sort.Slice`, `sort.Strings`, `sort.Ints` | `slices.Sort`, `slices.SortFunc` with `cmp.Compare` |
| `sort.SliceStable` | `slices.SortStableFunc` |
| `sort.Search` over a sorted slice | `slices.BinarySearch`, `slices.BinarySearchFunc` |
| `append([]T(nil), source...)`, make + copy | `slices.Clone` |
| a pairwise equality loop | `slices.Equal`, `slices.EqualFunc` |
| a filter that removes in place | `slices.DeleteFunc` |
| manual dedupe of a sorted slice | `slices.Sort` then `slices.Compact` |
| a reverse loop that swaps | `slices.Reverse` |
| a loop tracking the largest or smallest element | `slices.Max`, `slices.Min`, `slices.MaxFunc`, `slices.MinFunc` |
| index arithmetic to insert, remove or replace | `slices.Insert`, `slices.Delete`, `slices.Replace` |
| chained `append`s of several slices | `slices.Concat` |
| a capacity check before appends | `slices.Grow` |
| a loop cutting fixed-size batches | `slices.Chunk` |
| collecting an iterator by hand | `slices.Collect`, `slices.AppendSeq`, `slices.Sorted` |

- Comparators return `cmp.Compare(a.Field, b.Field)`; chain keys with
  `cmp.Or(cmp.Compare(a.First, b.First), cmp.Compare(a.Second, b.Second))`.
- `slices.Sort`/`SortFunc` are not stable: use `SortStableFunc` where equal
  elements must keep their order.
- `slices.Delete`, `DeleteFunc`, `Compact` and `Replace` modify the slice in
  place and zero the tail: never call them on a slice the caller still owns;
  clone first at an ownership boundary.
- `slices.Clone(nil)` returns `nil`. Where the API promises an empty non-nil
  result, keep that promise explicitly.

### Maps (`maps`, Go 1.21+; iterators 1.23+)

- Copy with `maps.Clone` (nil-preserving) or `maps.Copy`, never a `for k, v`
  loop.
- Keys or values as a slice: `slices.Collect(maps.Keys(m))`; in deterministic
  order: `slices.Sorted(maps.Keys(m))`. Never expose map iteration order to a
  caller, a log, an encoding or a test assertion.
- Remove matching entries with `maps.DeleteFunc`; compare with `maps.Equal`;
  build from an iterator with `maps.Collect` or `maps.Insert`.
- A set is `map[T]struct{}`.

### Builtins and `cmp`

- `min`, `max` (Go 1.21+) instead of `if a < b` assignments or `math.Min` on
  integers; `clear(m)` / `clear(s)` instead of delete or zeroing loops.
- `cmp.Compare` and `cmp.Less` for ordered values; `cmp.Or` for the first
  non-zero value (defaults: `cmp.Or(config.Name, "default")`).
- `for index := range count` (Go 1.22+) instead of a three-clause counter loop
  when the body doesn't change the counter. Per-iteration loop variables (1.22+)
  make `value := value` copies redundant: remove them.
- `any` instead of `interface{}`; `reflect.TypeFor[T]()` instead of
  `reflect.TypeOf((*T)(nil)).Elem()`; `reflect.Pointer` instead of
  `reflect.Ptr`.
- `new(expression)` (Go 1.26+) instead of a generic `Ptr`/`ToPointer` helper or
  a temporary variable taken by address.

### Strings and bytes

- `strings.Cut`, `CutPrefix`, `CutSuffix` instead of `Index` + slicing or
  `HasPrefix` + `TrimPrefix`.
- Range over `strings.SplitSeq`, `FieldsSeq` or `Lines` (Go 1.24+) when the
  parts are only iterated; keep `Split` when the slice itself is needed.
- `strings.EqualFold` for case-insensitive comparison; `strings.Builder` (or
  `bytes.Buffer`) instead of `+=` in loops; `fmt.Appendf` instead of
  `[]byte(fmt.Sprintf(...))`; `strconv` instead of `fmt.Sprint` for a single
  number.
- The same functions exist in `bytes`: use them on `[]byte` without converting
  to string.

### Iterators (Go 1.23+)

- Expose a sequence as `iter.Seq[T]` / `iter.Seq2[K, V]` (`All`, `Values`,
  `Backward`) instead of a callback-with-bool visitor or a channel-backed
  generator. A goroutine and channel only to yield values is a leak risk.
- Consume them with `for value := range seq` and the `slices`/`maps` adapters
  instead of collecting by hand.
- Keep returning a slice where callers index it, take its length or retain it.

### Concurrency and lifecycle helpers

- `sync.OnceFunc`, `sync.OnceValue`, `sync.OnceValues` (Go 1.21+) instead of a
  `sync.Once` plus captured result variables.
- `wg.Go(func() { … })` (Go 1.25+) instead of `wg.Add(1)` + `go` +
  `defer wg.Done()`.
- Typed atomics (`atomic.Int64`, `atomic.Bool`, `atomic.Pointer[T]`) instead of
  `atomic.AddInt64(&field, …)` on plain fields or `atomic.Value` with type
  assertions.
- `context.WithCancelCause`, `WithTimeoutCause`, `context.Cause`,
  `context.AfterFunc` and `context.WithoutCancel` instead of hand-built
  cause-carrying channels or detached `context.Background()` copies.
- `errors.Join` to combine independent failures (close, shutdown, validation)
  instead of a custom multi-error type or string concatenation;
  `errors.AsType[E]` (Go 1.26+) instead of a declared target plus `errors.As`.

### Tests

- `t.Context()` (Go 1.24+) instead of `context.WithCancel(context.Background())`
  plus a deferred cancel; `b.Loop()` (Go 1.24+) instead of
  `for i := 0; i < b.N; i++`.
- `testing/synctest` (Go 1.25+) for code driven by timers and goroutines,
  instead of sleeps.
- `slices.Equal`, `maps.Equal` or `reflect.DeepEqual` instead of hand-written
  equality loops.

### Helpers that duplicate the standard library

- Replace unexported duplicates (`contains`, `keys`, `uniq`, `minInt`, `ptr`,
  `reverse`) with the standard function and delete them.
- An exported duplicate is public API, so removing it is a breaking change:
  delete it, migrate every caller to the standard function in the same change,
  and list the removal with its migration in the release notes. Don't keep a
  `Deprecated` wrapper around it.

## 5. Types and public APIs

- Put package-wide interfaces, enums, config contracts, criteria, event envelopes
  and constants in `<module>.types.go` when the package has one. Sentinel errors
  never go there: they live in `<module>.errors.go` (section 6).
- **`context.Context` comes first** for anything that blocks, does I/O, waits or
  crosses a boundary. Pass the caller's context through. Don't add parallel `Foo`
  and `FooContext` methods.
- **Constructors**: `New<Type>(…)` returns a ready value or an error, validates its
  inputs, and resolves dependencies once into private fields. In repositories with
  a DI container, constructors take the container's injections and export their
  injection list.
- **Interfaces** are defined at a real consumer or adapter boundary, not to mock
  one implementation. Every exported interface name starts with `I` followed by
  the role (`IPublisher`, `ISource`, `ICoreClient`, `IStore`); never `Publisher`
  for an interface. Unexported interfaces keep a plain lower-case role name
  (`transitional`). Renaming a shipped interface renames it outright, with no
  alias for the old name. Add a compile-time assertion
  (`var _ IPort = (*Adapter)(nil)`) when conformance matters.
- Reuse shared domain types instead of creating stringly duplicates.
- Clone mutable slices, maps and byte slices at ownership boundaries. Return an
  empty non-nil collection for a successful empty result when practical.
- Use generics only when they remove genuinely identical typed behavior.
- Doc comments start with the declaration name and state contracts: ownership,
  lifecycle, units, ordering, security, compatibility. Don't comment
  self-explanatory accessors. Comments explain why, never repeat the next line.

### Keep the code clean

- **Never keep a name alive with an alias or a wrapper.** When a convention (this
  skill, react-usage's `Register` rules, a review) requires a new name for an exported type,
  function, constant, variable, token or interface, rename the declaration
  itself and update every use in the repository in the same change. Don't leave
  `type Old = New`, `const Old = New`, `var Old = New`, a forwarding function,
  a `// Deprecated: use New` shim, a `//go:fix inline` stub or a
  `*.deprecated.go` file. A compatibility shim whose only job is to keep the old
  name compiling is a violation, not a courtesy.
- A rename or removal is a **breaking change**, made openly: mark the commit
  `refactor!:` (or `feat!:`/`fix!:`) and list the old name, the new name and the
  migration in the commit body and the release notes. Callers migrate by
  renaming, which `gofmt -r` or the compiler errors make mechanical.
- Container tokens keep their string value when the Go identifier is renamed,
  because the string is the namespace key and not a Go name.
- Don't leave dead code behind: no unused unexported helpers, commented-out
  code, unreferenced exported duplicates or placeholder parameters.

### Compatibility

- Never change a serialized field name, protobuf field number, database
  identifier, event signature, wire format or migration order unless the task
  includes a compatible migration. Exported Go names and signatures may change
  only as the breaking change described above.
- Extend request types **additively**: new fields whose zero value produces
  exactly the previous behavior and wire bytes. Pin the old behavior with
  golden tests.
- Adding a method to an exported interface breaks every external implementer:
  treat it as a breaking change (a minor bump before v1, a major bump after),
  and list the new methods in the changelog with a migration note.
- Libraries don't impose limits (sizes, counts, batch lengths) on their callers.
  Callers bound them, or the limit is an explicit configuration field. A
  security floor (a minimum key size, a rejected weak algorithm) is not such a
  limit: it may be fixed, provided its doc comment says it is a deliberate
  security floor and the README lists it under what is unsupported.
- Values read from untrusted input or storage (a stored hash's cost, a declared
  length) are bounded before they drive work: by a configuration field with a
  documented default, never left open.

## 6. Errors and validation

- Stable errors are `ErrName` values with a lowercase, package-prefixed message and
  no terminal punctuation: `errors.New("wallet: not found")`.
- **Every package-level sentinel error is declared in `<module>.errors.go`**, not in
  `types.go`, `config.go`, a service or a transport file. Group them in one `var`
  block, each with a doc comment saying when it is returned. Error *types*
  (`TerminalError`, `ConflictError`) stay beside the code that owns them.
  Unexported sentinels used by one file may stay in that file. A package with a
  qualified prefix uses it (`evm.errors.go`). Moving a sentinel between files of
  one package changes no public name, so do it without a deprecation.
- Wrap with context and `%w`: `fmt.Errorf("wallet repository: create wallet:
  %w", err)`. Use `%v` only to deliberately hide a nested identity.
- Validate and normalize external input **once, near the boundary**, before any
  I/O: required fields, mutually exclusive fields, canonical forms (hex, addresses,
  trimmed strings), deduplicated sets, overflow guards. Put validators in
  `<module>.validation.go` when there are several.
- Translate not-found and uniqueness failures into stable errors at the
  repository boundary.
- Callers and tests use `errors.Is` and `errors.As`, never message text.

## 7. Concurrency, lifecycle and logging

- A type has one cohesive responsibility and private mutable fields.
- Guard shared state with a mutex, atomics or a single owning goroutine. Keep
  critical sections small, and don't hold a lock across network or database I/O
  unless the invariant requires it and says so.
- Start, stop and close are idempotent where they can be repeated. Every goroutine
  has an owner, a context and a defined shutdown; no sender or waiter leaks.
- **Contexts are derived in a chain from the owner's root context** (the
  application or service context), never as siblings. A bound on one step is a
  child of the context that owns the work: `context.WithTimeout(owner, limit)`
  with the limit a configuration field, not a second context made from the same
  root. A bounded child covers only the step it bounds; what outlives the step
  (a subscription, a worker) keeps the unbounded owner context. Detach with
  `context.WithoutCancel` only where work must outlive its owner's
  cancellation, and say why in a comment.
- Log structurally with stable lower-camel keys and a low-cardinality
  `component`. The message states the outcome; identifiers go in fields.
- Never log or put in errors, fixtures or examples: private keys, credentials,
  tokens, full signed transactions, private endpoints (URL paths often carry
  provider keys), or unbounded payloads.

## 8. Tests

- Use the standard `testing` package with explicit `t.Fatal`/`t.Fatalf`. Don't add
  an assertion framework.
- Name tests by observable behavior: `TestWalletRepositoryPersistsAndFindsWalletEntities`,
  `TestCallQuerySerializesStateOverride`. Use table tests with meaningful
  lowercase `t.Run` labels.
- Helpers call `t.Helper()`. Use `t.TempDir`, `t.Setenv` and `t.Cleanup` for
  isolated resources.
- Failure messages show the actual and expected values.
- **Unit tests run offline and deterministically**: local fakes, `httptest`,
  channels, barriers, atomics. Never call live networks, databases or brokers
  from unit tests, and never use unconditional sleeps.
- **Integration tests are gated explicitly** by an environment variable
  (`<PROJECT>_<AREA>_INTEGRATION=1`, or a `…_TEST_URL` for infrastructure). Without
  it they call `t.Skip` naming the variable. They clean up only what they created.
- Cover validation, negative paths, cancellation, ordering, concurrency, lifecycle,
  ownership copies and error translation as they apply.
- Changed encodings get golden tests; compatibility promises get regression
  goldens for the previous behavior.
- A test that checks parity (every interface method has its implementation,
  wrapper and registration) is worth adding wherever several parts must stay in
  step.

## 9. Documentation and commits

- **Every package has a `README.md`** in its directory, the root package
  included; a new package adds it in the change that creates the package.
  It opens with a one-paragraph description of what the package is for, then
  shows, with samples that compile against the current API:
  - how to register or construct it (its `Register` call or constructor, and
    what it needs from other modules);
  - how to configure it: its configuration type with a YAML (or env) sample
    and a table of fields, defaults and `With` methods;
  - how to use it: the main calls, with a short example per concern;
  - the tokens or entry points it provides, as a table.

  Internal packages (`internal/…`) and test-only packages are exempt.
- The README documents the package layout as a tree with a one-line comment per
  file, the public surface, and what is intentionally unsupported. Keep it in
  step with the code in the same commit.
- Changelog or release notes list breaking changes and migrations.
- Commits are small and ordered: restructure (no behavior change), then each
  feature part. Don't tag or publish releases unless asked; report the
  proposed version and changelog.

## 10. Reviewing

Distinguish objective violations (formatter, generator, compatibility, test
gating, an alias or shim kept for a renamed identifier) from preferences and
harmless legacy style. Report a convention only when it affects readability,
ownership, correctness, compatibility or the consistency of newly changed
code. Give the exact location, the consequence and the smallest
fix, and don't turn a review into a repository-wide cleanup.

## 11. Finish the change

From the module root:

```sh
go fix -omitzero=false ./path/to/changed/package   # Go 1.26+; review each hunk
gofmt -w <edited-files>
go vet ./path/to/changed/package
go test ./path/to/changed/package
go test -race ./path/to/concurrent/package
go test ./... && go vet ./...
git diff --check
for dir in $(go list -f '{{.Dir}}' ./... | grep -v /internal/); do
	test -f "$dir/README.md" || echo "missing README: $dir"
done
```

Run the focused commands first, then the broad ones. A clean `go fix -diff
-omitzero=false ./...` (no remaining modernizer hunks) is part of a finished
change on Go 1.26+ toolchains. Run the declared generators
when their sources changed. Check the diff for generated output, secrets,
unrelated churn and whitespace errors. Report the commands you ran and the exact
blockers for checks that couldn't run. Formatting alone isn't validation.
