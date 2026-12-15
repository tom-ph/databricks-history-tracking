The collector creates four [destination tables](docs/data-model.md) and requires schema version 3. If saved checkpoints exist but `table_commits` is missing, it stops so you can restore the history.
