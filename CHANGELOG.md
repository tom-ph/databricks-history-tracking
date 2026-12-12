# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added

- Incremental reads of Delta history. The reader retries with a larger limit if concurrent writes push older commits out of the result.
- `read_table_history` checks missing versions against `table_commits` for the same table ID. A retry reports only the gaps that remain after accounting for commits saved before a run stopped.
- `ensure_tables` creates `table_commits`, `collector_state`, `collector_events` and `collector_runs` in an existing schema. It checks each table's `history_tracking.schema_version` property and stops on an incompatible version.
- `table_commits` stores the known columns of `DESCRIBE HISTORY` alongside the table ID, name, collection time and run ID. The writer ignores extra history fields and fills missing optional fields with null.
- `discover_targets` selects Delta tables using `history_tracking` tags on catalogs, schemas and tables. It excludes the collector's own tables, returns deduplicated `invalid_tag` events and reports unresolved Unity Catalog IDs separately.
- `run_collector` discovers targets, reads checkpoints once and collects histories with bounded parallelism. It groups small reads on compatible runtimes, retries failed groups by table and merges commits across tables before saving events and state.

### Changed

- The incremental reader reuses the first window when it covers all new versions. One new commit now needs only one standalone history request.

- Destination schema version 2 requires the catalog, schema and table name in `table_commits`. Version 1 tables require a separate migration.
- Failed reads preserve `last_version` and `last_success_at` in `collector_state` while updating error details.
- `collector_events` includes `object_type` and `tag_value`. Event IDs remain stable across retries, including invalid tags on catalogs and schemas.
- `collector_runs` now keeps one row per `run_id`. It records `RUNNING` at startup, then `SUCCESS`, `PARTIAL` or `FAILED` on completion, with run-level errors, maximum collection lag, parallelism and compute type.
