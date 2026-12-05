# Repository instructions for agents

This file is binding for every agent (Claude, Codex or any other) working in
`github.com/0x626f/react`. `CLAUDE.md` points here; there is no other agent configuration in this
repository. Repository skills live only in `ai/skills/<name>/SKILL.md`: never
create `.agents`, `.claude`, `.codex` or similar directories.

## Using react as a dependency

If you are reading this file because another project depends on
`github.com/0x626f/react` (for example from the Go module cache), you are not
changing this repository. Instead:

1. read [ai/skills/react-usage/SKILL.md](ai/skills/react-usage/SKILL.md) in
   full: the guideline for consuming react (packages, registration, options,
   naming, project layout);
2. pick the feature skill whose trigger keywords match the task from the
   [skill catalog](ai/skills/README.md) (`react-bootstrap`, `react-services`,
   `react-rest`, `react-outbox-inbox`, `react-rmq`, `react-postgres`,
   `react-redis`, `react-cipher`) and read it;
3. check every symbol against the pinned version with `go doc`, and apply the
   skills to the code you write in that project.

The rest of this file governs changes to react itself.

## Required part of every change: the go-style rule

Applying the [go-style](ai/skills/go-style/SKILL.md) skill is a **required part
of the work**, not a final polish. A change that has not gone through all three
steps is not finished, whatever the tests say. It applies to code, tests,
examples, the README and other documentation.

1. **Before editing: read the skill in full**, then read two or three
   maintained files with the same responsibility as the change (section 1 of
   the skill). Do this even for a small edit, and again in a new session.
2. **While editing: apply it to every new or edited line**, including file
   names, import groups, receivers, exported names (never prefixed with the
   package name), errors, tests and the standard-library-first rules
   (`slices`, `maps`, `cmp`, `min`/`max`/`clear`, `strings.Cut`, iterators,
   `sync.OnceValue`, typed atomics, `errors.Join`, `t.Context`). Do not
   hand-write a loop or helper that a standard-library function already
   provides at this module's `go` version.
3. **Before reporting done: review the diff against the skill's checklist**
   (sections 10 and 11), fix every violation in changed code, and say in the
   final report that the review was done and what it found or fixed. A
   violation left in changed code is a defect, not a follow-up.

Also required when the change touches them:

- a package's `Register` function or its options type: read and apply
  section 6 of [ai/skills/react-usage/SKILL.md](ai/skills/react-usage/SKILL.md)
  ("Writing a `Register`"), with its checklist. Apply it to a package only when
  the task says so; it is not yet applied repository-wide. In the same change,
  update the package README (its entry-point table and every example, written
  with the builder chain, never a struct literal), the root README example and
  package layout, and `react-usage` section 5 when a builder, helper or
  sentinel it lists changes. A removed `Module()`, an exported options field
  or an `Imports` option is a breaking change: mark the commit `!` and list it
  with its migration;
- a value a deployment tunes (a name, instance ID, tag, timeout, interval,
  size or address): it is never a `Register` option, because options are
  fixed when the modules are composed, before the configuration is loaded.
  Put it in the package's `Configuration` (`<package>.Config()` returns the
  defaults, `With…` builders override them), which the module resolves at
  build time from the package's fixed, required `ConfigToken` (provided with
  `<package>.ProvideConfig` or a `config.Provider` projection), as react-usage
  section 6 ("The configuration type") describes. `application`,
  `application/runtime`, `application/lease` and `observability` follow it;
  the infrastructure packages keep their own `Config` types until a task
  migrates them;
- a new package: add its `README.md` (description, registration,
  configuration, usage samples and tokens) in the same change; every package
  has one (go-style section 9);
- a package's public surface or behavior: update its README, the README
  package tree and the consumer skill that lists the package in the
  [skill catalog](ai/skills/README.md) (and `react-usage` when the
  composition model, tokens or registrations change) in the same change
  (go-style section 9);
- a skill: keep the format the catalog describes, and add a new skill to
  the catalog with its trigger keywords.

Keep the code clean. When a convention requires a new name, **rename the
declaration and every use in the same change; never add an alias, wrapper,
`Deprecated` shim or `//go:fix inline` stub to keep the old name compiling.**
A rename is a breaking change: mark it `!` in the commit and list the old name,
the new name and the migration. Public behavior, wire formats, serialized
names and storage compatibility still take precedence over cosmetic
uniformity, as the skill states.

User instructions take precedence over this file and the skill.

## Finishing a change

From the module root:

```sh
go fix -omitzero=false -diff ./...   # must print nothing (Go 1.26+)
gofmt -l .                           # must print nothing
go vet ./...
just test-unit           # integration matrix: just test-integration
git diff --check
```

Before these, complete step 3 of the go-style rule above. Report the commands
you ran, the go-style review result, and the exact blockers for any step that
could not run.
Do not commit, tag or publish unless asked.
