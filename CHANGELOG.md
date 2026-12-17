# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

See the [changelog fragments](changelog.d/) for changes planned for the next release.

<!-- towncrier release notes start -->

## [0.1.0] - 2026-12-17

### Added

- Collect `DESCRIBE HISTORY` results from multiple Delta tables in [`table_commits`](docs/data-model.md#table_commits). Query saved commits after they expire from the source logs and follow each table through renames.
- Control collection with the [`history_tracking` tag](docs/selecting-tables.md) in Unity Catalog. Set `full` or `disabled` on catalogs, schemas or individual tables. The most specific valid tag wins unless the catalog is excluded.
- Deploy a [scheduled serverless job](release/README.md) from the release ZIP or install the same wheel from [PyPI](https://pypi.org/project/databricks-history-tracking/) to use the [Python API](docs/python-api.md). Releases include SHA-256 checksums, a CycloneDX SBOM and [attestations](docs/development.md#release).
- For each table, the collector saves all available history on the first read, then [resumes from its checkpoint](docs/how-it-works.md#interrupted-runs). Matching commits by `(table_id, version)` prevents duplicates on retry.
- If a table cannot be read, the collector saves results for the other tables and records [`PARTIAL`](docs/operations.md#check-a-run). The job [fails by default](docs/configuration.md#fail_on_partial) and can send [email notifications](docs/configuration.md#notification_emails).
- Monitor run status, table counts and collection lag in [`collector_runs`](docs/data-model.md#collector_runs). Check [`collector_events`](docs/operations.md#gaps-and-invalid-tags) for gaps in history, version regressions and invalid tags.
- Track [DBU usage per job run](docs/costs.md#attribute-serverless-usage) by joining `collector_runs` with `system.billing.usage`. The `prod` target requires a [serverless usage policy](docs/configuration.md#usage_policy_id) by default.
- Tune [parallelism and batch sizes](docs/configuration.md#performance) for your workload. Use the separate [benchmark bundle](scripts/benchmark/README.md) to compare runtime and DBU usage on up to 9,900 synthetic Delta tables.
- Uninstalling the collector [keeps all four destination tables](docs/operations.md#uninstall) by default. You can redeploy and resume from the saved checkpoints.
