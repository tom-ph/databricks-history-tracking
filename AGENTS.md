# Repository instructions

## Changelog

Add a Markdown fragment in `changelog.d/` in the same commit as each user-facing change. Cover changes to behavior, configuration, deployment requirements and the data contract. Use the `changed` type for data contract changes and link to any required migration. Internal refactoring, tests, CI and internal documentation do not need fragments.

Use a unique `+<slug>.<type>.md` filename and write a short English note without a leading bullet. Update `CHANGELOG.md` through Towncrier when preparing a release. See the [changelog workflow](README.md#changelog) for categories and commands.
