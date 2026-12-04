# Claude instructions

Read and follow [AGENTS.md](AGENTS.md). It is binding.

The [go-style](ai/skills/go-style/SKILL.md) skill is a **required part of every
change** in this repository, in three steps (details in AGENTS.md):

1. Before editing, read the skill in full.
2. While editing, apply it to every new or edited line.
3. Before reporting done, review the diff against the skill's checklist, fix
   every violation, and state in the final report that the review was done.

Keep the code clean: when a convention requires a rename, rename the
declaration and all its uses. Never leave an alias, wrapper or `Deprecated`
shim for the old name; report the rename as a breaking change with its
migration.

When a change touches a package's `Register` function or its options, also
apply section 6 ("Writing a `Register`") of the
[react-usage](ai/skills/react-usage/SKILL.md) skill.

Every skill, with its trigger keywords, is listed in the
[skill catalog](ai/skills/README.md). A change to a package's public surface
also updates the consumer skill (`react-*`) that covers it.
