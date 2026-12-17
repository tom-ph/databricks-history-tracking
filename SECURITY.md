# Security policy

## Supported versions

During the pre-1.0 development phase, security fixes ship only in new releases, without
backports to earlier versions. Upgrade to the
[latest release](https://github.com/tom-ph/databricks-history-tracking/releases)
to receive them.

## Report a vulnerability

[Report vulnerabilities privately on GitHub](https://github.com/tom-ph/databricks-history-tracking/security/advisories/new).
Please do not open a public issue.

- Include the collector version from `collector_runs.collector_version` or the ZIP filename.
  If you run from source, include the commit hash.
- Describe what an attacker could do and which permissions they would need.
- Provide steps to reproduce the problem using synthetic data.

Leave out credentials, access tokens, workspace URLs and rows of collected history.

Reports are handled on a best-effort basis. Response times may vary.

## Scope

This policy covers the collector, the deployment bundle, the uninstall script and
the release files. Please report problems like these.

- unauthorized access to collected history or credentials
- SQL or command injection through table names, tags or configuration values
- tables changed or deleted outside the configured destination
- release files that do not match their published checksums

Report vulnerabilities in Databricks itself to [Databricks](https://www.databricks.com/trust).

## Protect collected history

Anyone who can run `DESCRIBE HISTORY` on a source table can already see the user
names and filter values recorded in its history. The collector saves these details
unchanged. Anonymizing sensitive values in query filters is on the
[roadmap](README.md#roadmap).

`table_commits` combines history from all tracked tables, including commits that
have since expired at the source. Grant read access to each destination table only to users
who need to see all the data it contains. Grant the service principal only the
[permissions it needs](release/README.md#prepare-the-workspace).
