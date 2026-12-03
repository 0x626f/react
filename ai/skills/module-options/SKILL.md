---
name: module-options
description: Design the public entry point of a react package that builds a gioc module, that is, its Register function and its RegisterOptions type. Use when adding or changing a package's Register, Options() builder or With methods, when replacing an exported options struct or a Module() constructor, or when reviewing such an API. It covers the options shape (private fields, the Options() builder, With methods), defaults and nil options, validation as composition failure, the single-entry-point and Import rules, module identity, tests and documentation. It does not decide what a module provides; for style, follow go-style.
---

# Module Register and Options design

Every react package that contributes a gioc module exposes **one** entry point,
`Register`, configured by a **`*RegisterOptions`** value created by the
package function **`Options()`** and configured by `With` methods. `application`, `application/runtime` and `application/config`
are the reference implementations: read `application/application.options.go`
and `application.module.go` before applying this skill. Apply it to a package
only when the task says so; it is not yet applied repository-wide.

A module with nothing to configure has no options at all: `Register()` takes no
arguments (`outbox.Register[Tx]()`, `inbox.Register[Tx]()`, `cipher.Register()`).
Don't add an empty `RegisterOptions` as a placeholder; add the type, `Options()`
and the `With` methods together with the first real option, as a breaking
change to the signature.

## 1. The entry point

```go
// Register builds <what the module provides>. Nil options are the defaults of
// Options().
func Register(options *RegisterOptions) *gioc.Module
```

- The package has exactly one function that returns its module. No `Module()`
  next to `Register`, no second constructor that builds the same providers.
- `options` is a pointer. `nil` means `Options()`: Register starts with
  `if options == nil { options = Options() }`.
- The builder function is named exactly `Options`: no `New` prefix and no
  suffix. Go forbids a function and a type with one name in a package, so the
  type is `RegisterOptions` (the pattern in a package that also has other
  option types is `<Thing>Options`, with the builder still `Options()`).
- It returns `*gioc.Module` and nothing else. Failures surface at composition
  (section 4), never as a second return value or a panic.
- Register reads the options when it is called, into locals or providers, and
  keeps no reference to them. Changing the options afterwards must not change
  the built module.
- A generic package carries the type parameter on both: `Register[T](options
  *RegisterOptions[T])`, `Options[T]()`.
- Keep the unexported variant `register(options, dependencies…)` when tests
  need to substitute a collaborator (a fake broker, a fake store). The exported
  function calls it with the real one.

## 2. The Options type

```go
// RegisterOptions describe the module Register builds. Create them with
// Options and configure them with the With methods; each returns the options
// for chaining.
type RegisterOptions struct {
	token    gioc.Token
	timeout  time.Duration
	disabled bool
	sources  []Source
}

// Options returns empty RegisterOptions. Defaults: <state every default here>.
func Options() *RegisterOptions { return &RegisterOptions{} }
```

- **Private fields only.** An exported field cannot be validated, renamed or
  given a default later without a breaking change.
- **`Options()` returns `*RegisterOptions`, takes no arguments and cannot fail.** A
  required value is set with a `With` method and checked in Register
  (section 4), so the same fluent chain works for every property.
- **The zero value is the default.** A field's zero state is its default
  behavior. A flag whose default is `true` is stored inverted
  (`noShutdownHooks`, set by `WithShutdownHooks(enabled bool)`), so
  `&RegisterOptions{}` and `Options()` agree.
- **`Options()` documents every default**, because it is the place a reader
  looks. Each `With` doc states the property, its unit and its default.
- Name builders `With<Property>`, matching the noun in the field, in the order
  the properties are documented. A boolean property takes the value:
  `WithFileOnly(fileOnly bool)`, never `WithFileOnly()` plus `WithoutFileOnly()`.
- Every `With` method has the pointer receiver `options *RegisterOptions`, mutates it
  and returns it.

### Replace or append

- A scalar or a single set **replaces**: `WithName`, `WithToken`,
  `WithInterruptionSignals` (documented "replacing any set before").
- A list of registrations or sources **appends**, in the order given:
  `WithSources`, `WithProviders`, `WithConsumers`. Say so in the doc ("appends").
- Clone a slice or map the caller passed when the builder keeps it
  (`slices.Clone`, `maps.Clone`); `append(options.list, items...)` already
  copies the elements.

### Never

- No exported options struct with fields, no positional or keyed literals in
  callers.
- No functional options (`func(*RegisterOptions)`), no options passed by value.
- No `Imports`, `Modules` or `Dependencies` field. See section 3.
- No required arguments on `Options()`.

## 3. Imports and composition

`Register` returns a plain `*gioc.Module`, so the caller composes it with the
module's own methods:

```go
module := rmq.Register(rmq.Options().WithConsumers(...)).Import(settingsModule)
```

- Dependencies the module's constructors resolve from other modules arrive
  through `Import` on the result. Options never carry modules.
- Say in the Register doc that constructors resolve from the modules the result
  imports, so the caller knows where `Import` goes.
- A module that other modules inject from is **global** (`application`,
  `runtime`, a shared connection) or exports its providers. A group of
  endpoints is **non-global**. State which in the Register doc, with what is
  private and what is exported.
- When several registrations of a package would share one expensive resource
  (a connection), put that resource in one package-level global module that
  every Register imports (`sync.OnceValue`), instead of an options flag.

## 4. Validation and failure

- Options and builders never validate or return errors; a bad value would
  otherwise need a different shape for every property.
- Register (or the providers it builds) validates and fails **composition**:
  return a module whose one provider returns an error wrapping the package's
  sentinel (`ErrInvalid`, `ErrEndpoint`, `ErrBootstrap`, declared in `<module>.errors.go`), as `application`
  does for a missing name. Collect every problem with `errors.Join`.
- Never panic, never log and continue, never fall back silently for a value the
  caller set. A negative duration, an empty token, a nil constructor or a
  duplicate token is an error naming what is wrong.
- Defaults come only from the documented zero state (`cmp.Or(options.token,
  DefaultToken)`), applied in Register, not in the builders.

## 5. Module identity

- **A module's name is `<Subject>Module`** (`ApplicationModule`, `RedisModule`,
  `RmqConnectionModule`, `OrdersModule`), the subject in PascalCase. A name
  derived from an option keeps the suffix before the bracket
  (`"RuntimeModule[" + token + "]"`). Never a bare subject (`"Runtime"`) or another
  suffix. This covers every `gioc.NewModule` call, including private helper
  modules, examples and tests' fixtures that are meant as examples.
- The module name is a string literal (or built from an option:
  `"RuntimeModule[" + token + "]"`) written in the `gioc.NewModule` call inside
  Register. **Never keep it in a variable or constant, and never export it** as
  a `ModuleToken` or any other token: a module name identifies the module to
  gioc, it is not a value other code injects, and a shared name becomes public
  API. When the package allows one registration per container, say in the
  Register doc that a second registration is rejected as a duplicate module.
- Token constants for provided values live in `<module>.tokens.go` or
  `<module>.types.go`, exported, following the existing `…Token` names.
- Providers that other modules inject are exported (`exportable` true);
  everything else stays private to the module.

## 6. Typed provider helpers

When Options accepts registrations, give each kind a typed builder function
that returns an opaque value:

```go
type ConsumerProvider struct{ registration } // unexported fields only
func Consumer(token gioc.Token, injections []gioc.Token, constructor gioc.Constructor[IConsumer]) *ConsumerProvider
```

- The helper captures its own error (empty token, nil constructor) in the value;
  Register reports it with the others. It never panics and never returns an
  error.
- Give the nil provider a nil-safe accessor (`entry()`), so Register treats a
  nil value as one more error and not as a crash.

## 7. Tests

For every Options and Register change, in `<module>.options_test.go` and
`<module>.module_test.go` (or the file Register lives in):

- Builders: each `With` returns the same pointer, replaces or appends as
  documented, and a second call behaves as documented.
- `Register(nil)` composes like `Register(Options())`.
- The module does not alias the options: change them after Register and
  assert the module is unchanged.
- A table of invalid inputs, each failing composition with the package sentinel
  and none panicking.
- Defaults: build with `Options()` and assert every documented default.
- Make a test fail without the change you just made before you trust it.

## 8. Documentation

Update in the same change: the package README (the entry-point table and every
example), the root README example and package layout, the
`ai/skills/react-usage/SKILL.md` section of the package, and the refactor or
release notes. A removed `Module()`, an exported options field or an `Imports`
option is **Breaking**: list it with its migration. Examples use the builder
chain, never a struct literal.

## 9. Checklist

- [ ] The module is named `<Subject>Module`, and its name is a literal in the `gioc.NewModule` call, never a variable or an export.
- [ ] One exported function returns the module: `Register(*RegisterOptions)`.
- [ ] `RegisterOptions` has private fields; `Options()` and `With…` return `*RegisterOptions`.
- [ ] The zero value is the documented default; defaults are listed on `Options()`.
- [ ] `nil` options work; Register keeps no reference to the options.
- [ ] No imports, modules or exported fields in Options; callers use `Import`.
- [ ] Invalid input fails composition with the package sentinel; nothing panics.
- [ ] List builders append, scalar builders replace, and the docs say which.
- [ ] Tests cover builders, nil options, aliasing, the failure table and defaults.
- [ ] READMEs, react-usage and release notes follow; breaking changes are listed.
- [ ] The go-style finishing commands pass.
