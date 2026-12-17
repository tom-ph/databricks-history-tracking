# Development

- [Set up and test](#set-up-and-test)
- [Deploy from source](#deploy-from-source)
- [Build the deployment ZIP](#build-the-deployment-zip)
- [Workspace check](#workspace-check)
- [Changelog](#changelog)
- [Release](#release)

## Set up and test

You need [uv](https://docs.astral.sh/uv/). The package supports Python 3.10 or later, and the repository uses the version in `.python-version`.

```bash
uv sync --locked
uv run ruff check
uv run ruff format --check
uv run pytest tests/unit
```

| Tests | Command | Also needed |
|---|---|---|
| Unit | `uv run pytest tests/unit` | |
| Bundle and ZIP | `uv run pytest tests/bundle` | Databricks CLI 1.17.0 or later and a package index |
| Spark and Delta Lake | `uv run --group spark pytest tests/spark` | Linux or WSL with JDK 17 or 21 |
| Benchmark | See the [benchmark guide](../scripts/benchmark/README.md#local-verification) | |

None of them needs a Databricks workspace. The bundle tests use a local HTTP server in its place. [CI](../.github/workflows/ci.yml) runs all of them on every push and pull request.

CI also checks GitHub Actions workflows with [actionlint](https://github.com/rhysd/actionlint)
and [zizmor](https://docs.zizmor.sh/). With both tools installed, run `actionlint` and
`zizmor --offline --strict-collection .` from the repository root. CI also runs the
audits that need the GitHub API.

Dependabot opens pull requests only for security fixes. We update dependencies
manually when we need a bug fix, a feature or a compatibility change.

## Deploy from source

The steps are those of the [installation guide](../release/README.md), run from the repository root. Two things change.

- `uv sync --locked` replaces [Install the tools](../release/README.md#install-the-tools).
- The wheel is built at each deployment, and its version gets a unique suffix.

To run the uninstall script directly, use `uv run --no-sync python scripts/uninstall.py`.

## Build the deployment ZIP

Use uv 0.13.12 or later for this step. The release build uses uv's preview support for build dependency hashes and CycloneDX export.

```bash
uv run --no-sync python scripts/build_bundle.py
uv run --locked --isolated --only-group release twine check --strict dist/release/*.whl dist/release/*.tar.gz
```

The build takes the version from `pyproject.toml`, builds the source distribution and then builds one wheel from it. Both isolated builds use the versions and hashes from the `build` group in `uv.lock`. When upgrading Hatchling, update the pins in `build-system` and the `build` group together and run `uv lock`.

The files are written to `dist/release/`.

| File | Contents |
|---|---|
| `databricks-history-tracking-<version>-bundle.zip` | Bundle configuration, wheel, pinned requirements, uninstall script, example configuration, installation guide and license |
| `databricks_history_tracking-<version>-py3-none-any.whl` | The same wheel as in the ZIP |
| `databricks_history_tracking-<version>.tar.gz` | Python source distribution |
| `sbom.cdx.json` | CycloneDX 1.5 software bill of materials for the deployment ZIP |
| `SHA256SUMS` | SHA-256 digests of the other four files |

The ZIP always deploys the wheel it contains. Use the same ZIP in every environment.

The SBOM lists the collector and the Python dependencies installed by the ZIP's `requirements.txt` (the `deploy` group). The wheel declares no runtime dependencies. Databricks provides Spark, Delta Lake and the Databricks SDK. The SBOM excludes those platform components and the tools used for builds, validation and tests.

On pushes to `main`, CI attaches the tested files to its run as `databricks-history-tracking-<commit-sha>`.

## Workspace check

This optional check deploys the collector to a real workspace in a temporary schema, runs it and removes everything it created. It reads the catalog, service principal and usage policy from `.databricks/bundle/dev/variable-overrides.json`.

```bash
uv run --no-sync python tests/workspace/run.py --profile <name>
```

Without other options it only validates the configuration. **`--run` creates temporary resources and starts two billable runs on serverless Standard.** Use a test catalog.

| Who | Needs to |
|---|---|
| Deployer | Create and remove the test schema and job |
| Service principal | Create and tag tables in the test schema, and tag the schema |

The check covers tag inheritance, incremental collection, duplicates, a write during a read, missing versions and recovery after a failed read. If it is interrupted, use the job ID and schema name it printed to look for leftovers.

## Changelog

The changelog describes what changed for users since the last published release. Each change adds, edits or removes a fragment in `changelog.d/` in the same commit. Refactoring, tests, CI and internal documentation do not need one.

Name the file `+<slug>.<type>.md` and write a short note in English without a leading bullet.

| Type | Use it for |
|---|---|
| `added` | New features. Until release, fold later fixes into the same note and delete it if the feature is withdrawn |
| `changed`, `fixed`, `removed` | Behavior that was already released. For a change to the data contract, link the migration |
| `deprecated`, `security` | Deprecation notices and security updates |

To preview the notes:

```bash
uv run towncrier build --draft --version 0.1.0
```

## Release

The [Trusted Publisher](https://docs.pypi.org/trusted-publishers/using-a-publisher/) for `databricks-history-tracking` must match `tom-ph/databricks-history-tracking`, workflow `release.yml` and GitHub environment `pypi`. The environment must allow release tags. No PyPI API token is needed.

Replace `0.1.0` with the version to release.

1. Update the version and generate the changelog. This deletes the fragments.

   ```bash
   uv version 0.1.0
   uv run towncrier build --yes --version 0.1.0
   ```

2. Review and commit `pyproject.toml`, `uv.lock`, `CHANGELOG.md` and the deleted fragments.
3. Merge the release PR into `main` and wait for CI on the resulting commit. Download its artifact and try the deployment ZIP in a test workspace.
4. Tag that exact commit when ready to publish. **Pushing the tag starts publication.**

   ```bash
   git tag v0.1.0 <commit-sha>
   git push origin v0.1.0
   ```

The [release workflow](../.github/workflows/release.yml) runs only for new `vX.Y.Z` tags. It checks the version and Towncrier notes, requires a successful push build on `main` for the same commit, verifies the filenames and checksums, and creates a GitHub draft with the five tested files.

GitHub attests the provenance of the release files and binds the SBOM to the deployment ZIP. After any required `pypi` environment approval, a separate job publishes the wheel and source distribution with [PEP 740 attestations](https://docs.pypi.org/attestations/producing-attestations/) using OIDC. The workflow compares the PyPI and draft hashes to the tested files and checks the tag again before making the GitHub release public.

If publication stops, use **Re-run failed jobs** on the same tag. The workflow can resume with an identical draft and skip files already on PyPI. A mismatch blocks the GitHub release. Investigate it before retrying. If CI files expire before a draft exists, rerun the original `main` CI build for that commit first.

To check a downloaded release with the GitHub CLI, run these commands in the directory containing all five files.

```bash
gh attestation verify SHA256SUMS --repo tom-ph/databricks-history-tracking
sha256sum --check SHA256SUMS
```
