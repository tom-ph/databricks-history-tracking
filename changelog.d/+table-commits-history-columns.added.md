`table_commits` stores `DESCRIBE HISTORY` fields, the full table name, collection time and run ID. Merging on `(table_id, version)` prevents duplicate commits when a run is retried.
