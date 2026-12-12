`read_table_history` checks missing versions against `table_commits` for the same table ID. A retry reports only the gaps that remain after accounting for commits saved before a run stopped.
