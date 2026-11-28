# Repository instructions for agents

This file is binding for every agent (Claude, Codex or any other) working in
`github.com/0x626f/react`. `CLAUDE.md` points here; there is no other agent configuration in this
repository. Repository skills live only in `ai/skills/<name>/SKILL.md`: never
create `.agents`, `.claude`, `.codex` or similar directories.

## Using react as a dependency

If you are reading this file because another project depends on
`github.com/0x626f/react` (for example from the Go module cache), you are not
changing this repository: read
[ai/skills/react-usage/SKILL.md](ai/skills/react-usage/SKILL.md) in full and
apply it to the code you write in that project. The rest of this file governs
changes to react itself.

## Mandatory: the go-style skill

**Before any change — code, tests, examples, README or other documentation —
read [ai/skills/go-style/SKILL.md](ai/skills/go-style/SKILL.md) in full and apply
it.** It is not optional guidance:

- Every new or edited line must conform to it, including file names, import
  groups, receivers, errors, tests and the standard-library-first rules
  (`slices`, `maps`, `cmp`, `min`/`max`/`clear`, `strings.Cut`, iterators,
  `sync.OnceValue`, typed atomics, `errors.Join`, `t.Context`).
- Do not hand-write a loop or helper that a standard-library function already
  provides at this module's `go` version.
- Code review applies the skill's checklist; a violation in changed code is a
  defect to fix before the change is finished.
- Public behavior, exported names, wire formats and storage compatibility take
  precedence over cosmetic uniformity, as the skill states. Do not break the
  public API to satisfy a convention: deprecate and migrate instead.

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

Report the commands you ran and the exact blockers for any that could not run.
Do not commit, tag or publish unless asked.
