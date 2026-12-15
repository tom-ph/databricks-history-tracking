# How collection works

This page explains what happens during a run and what the collector guarantees. You do not need it to install or use the project.

## A run, step by step

1. Create the four destination tables if they are missing, and check their version.
2. Open a row in `collector_runs` with status `RUNNING`.
3. Read the tags and list the tables to track, with their Unity Catalog IDs.
4. Read the new commits of each table, starting from its checkpoint.
5. Check that each table name still points to the same ID.
6. Save the commits, then the events, then the checkpoints.
7. Close the row in `collector_runs` with the outcome and the counters.

## Incremental reads

- **First read.** The collector takes all the commits still in the source log.
- **Later reads.** It reads a small window of recent commits, at first four versions. If the window does not reach the checkpoint, it reads again with a larger one.
- **Grouped reads.** It combines up to [`history_batch_size`](configuration.md#history_batch_size) tables in one SQL request. If the result for a table is incomplete or the group fails, it reads those tables one by one. One unreadable table does not block the others.
- **Fallback.** If the runtime rejects the grouped query, the run switches to individual reads.

## Interrupted runs

Commits are saved before checkpoints. If a run stops halfway, the next one reads some commits again and skips those already saved. Writes match commits by `(table_id, version)`, so no duplicates are created.

## Gaps

A gap is reported only for versions missing from **both** the source log and `table_commits`.

For example, a run saves versions 101 to 105 and stops before moving the checkpoint from 100. At the next run the source log starts at 104. Versions 101 to 103 are already saved, so there is no gap. If only 101 had been saved, the gap would be 102 to 103.

Commits that expired before a table was first tracked are outside the tracked period and are not reported as a gap.

## Renamed and replaced tables

History is read by table name but stored by table ID. After each read, the collector checks that the name still has the same ID. If the ID changed or cannot be confirmed, it discards the read, keeps the checkpoint and reports the table as failed. The next run uses the current names.

## Limitations

- Commits that expired from the source log before collection cannot be recovered.
- If two tables swap names and swap back during the same read, the change can go unnoticed.
- The full history of a table is loaded in memory during its first read. Very long histories can need a lower [`parallelism`](configuration.md#parallelism).
- The collector cannot report tables that its identity is not allowed to see.
- Run one collector at a time for each destination. The job enforces this for its own runs.
