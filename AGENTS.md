# Repository instructions

## Engineering

- Protect correctness and data integrity first. Prioritize measurable savings in runtime, memory and cost. When results are comparable, prefer the simplest solution that is easy to read and maintain.
- Solve the current problem. Avoid speculative abstractions, unused configuration options and unrelated refactoring.
- If an edge case would add significant complexity, explain its impact and discuss the trade-offs with the user before implementing it.
- Use comments to explain non-obvious decisions, constraints and trade-offs. Skip comments that restate the code.

## Testing

- Review coverage for the change as a whole. Add or update tests in the existing suites to cover observable outcomes, edge cases, failures and recovery. Avoid coupling tests to implementation steps. Verify performance when it is a requirement.
- Batch related edits. Run focused tests locally only to resolve a specific uncertainty or diagnose a failure. Skip routine test runs after individual edits and before handoff.
- Leave full regression runs to the user and pull request CI unless the user explicitly requests a full local run.

## Changelog

- Describe the net user-facing changes since the last published release. Maintain fragments in `changelog.d/` in the same commit as the change. Skip internal refactoring, tests, CI and internal documentation.
- Use `added` for new features, including the first release. Fold fixes and revisions into the existing fragment. Delete it if the feature is withdrawn before release.
- Reserve `fixed`, `changed` and `removed` for previously released behavior. Use `changed` for revisions to a published data contract and link to any required migration.
- Use a unique `+<slug>.<type>.md` filename and a short English note without a leading bullet. Update `CHANGELOG.md` only through [Towncrier](docs/development.md#changelog) at release time.
