# Ptah GitHub Action

Ptah ships a Marketplace GitHub Action as `stokaro/ptah-action@v1` and keeps
the source composite action at `.github/actions/ptah`. The action generates a
migration plan for a pull request, evaluates the safety verdict, optionally
lints a migration directory, and updates one sticky pull request comment. It
also writes a dedicated `Ptah destructive-change verdict` check run from the
machine-readable safety report.

For repository use:

```yaml
name: Ptah

on:
  pull_request:

permissions:
  checks: write
  contents: read
  issues: write
  pull-requests: write

jobs:
  ptah:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v7

      - uses: stokaro/ptah-action@v1
        with:
          dir: ./internal/models
          db-url: ${{ secrets.PTAH_DATABASE_URL }}
          dialect: postgres
          migration-dir: ./migrations
          lint: "true"
          comment: "true"
```

Use `stokaro/ptah/.github/actions/ptah@master` only when validating changes to
the in-repository composite action before they are published to
`stokaro/ptah-action`.

The action downloads the requested Ptah release. Set `version` to pin a tag
or `binary-path` to use a binary you built. A failed release lookup stops the
action. If the release has no archive for the runner, the installer runs
`go install ptah.run/cmd/ptah@<tag>` with `GOPROXY=direct`. For `latest`,
it uses the tag returned by the release API. With `verify-signature: "true"`, the
installer also verifies the Sigstore signature of the release with `cosign`.

The installer verifies a downloaded archive against the release's
`checksums.txt` before it unpacks anything, and stops when the digest differs,
when `checksums.txt` has no line for the archive, or when the release has the
archive and no `checksums.txt`. It builds from source only when the release has
no archive for the runner. The action installs Ptah only. A workflow that needs
a database provider, such as the YDB provider, runs
`ptah providers install ydb` in a step after the action.

The `checks: write` permission is needed for the destructive-change check run.
The `issues: write` and `pull-requests: write` permissions are needed for
sticky pull request comments. On forked pull requests without write-scoped
tokens, the action skips the comment or check-run write and still completes the
local Ptah validation path.

## Inputs and outputs

The Action's [README](../.github/actions/ptah/README.md#inputs) lists every input
with its default and every [output](../.github/actions/ptah/README.md#outputs).
It ships with the published Action, so it describes the version a workflow runs.

## Behavior

The action sets up Go by default, downloads the selected Ptah release unless
`binary-path` is provided, and then runs:

```bash
ptah migrations plan --report text
ptah migrations plan --report json --check-destructive
ptah migrations lint --format json
```

With `generate: "true"` it also runs `ptah migrations generate` before lint and
writes the missing migration files into `migration-dir`. It does not commit them;
the README's
[Generating the migration](../.github/actions/ptah/README.md#generating-the-migration)
has the step that does. The pull request comment includes the generation exit
code. If generation fails, the comment includes the command output, the check
run reports failure, and the action fails after reporting the error.

The text plan is always generated without `--check-destructive` so the pull
request comment still contains the SQL reviewers need to inspect. The separate
JSON safety command controls the destructive-change failure gate. When
`allow-destructive` is `false`, destructive plans fail the job after the comment
is posted. Lint failures also fail the job after the comment is posted.

The pull request comment and the job summary list each lint finding with its
severity, rule, file, line and message. A finding with a line is also an
annotation on the migration file.

`env`, `config` and `vars` select an environment of `ptah.yaml` or `atlas.hcl`,
and `working-directory` the service it belongs to. `lint-dev-url` gives lint a
disposable database on which it replays the migrations. The README's
[Using a project file](../.github/actions/ptah/README.md#using-a-project-file)
has an example.

The action requires a database URL, or an environment that names one. Use a
disposable database for pull request workflows. For SQLite smoke tests, `sqlite:///${{ runner.temp }}/ptah.db` is
enough; for PostgreSQL, MySQL, MariaDB, SQL Server, CockroachDB, or YugabyteDB,
start the database as a service container or provide a secret URL.

## Lint the changeset, not all of history

The action lints the whole migration directory unless told otherwise. On a
repository with history that reports migrations which shipped long ago and
cannot be edited, and with the default `lint-fail-on: error` the gate is then
permanently red. An immutable history is not a changeset.

A pull request has a changeset, so compare against its base; a push has none, so
lint the newest migration. A shallow checkout does not fetch the base ref, and
the lint then fails with `bad revision <base>...HEAD`, which is why the checkout
asks for history:

```yaml
- uses: actions/checkout@v7
  with:
    fetch-depth: 0

- uses: stokaro/ptah-action@v1
  with:
    db-url: ${{ secrets.DATABASE_URL }}
    lint-git-base: ${{ github.event_name == 'pull_request' && github.base_ref || '' }}
    lint-latest: ${{ github.event_name == 'pull_request' && '' || '1' }}
```

`lint-git-base` wins when both are set.

## Resolve the conflict in the integrity file

Two branches that each add a migration conflict in `ptah.sum`. The second action
of the directory, `stokaro/ptah-action/rebase@v1`, merges the base branch, moves
the branch's migrations after those of the base and pushes the result. It stops
when any other file conflicts. The README's
[section](../.github/actions/ptah/README.md#resolving-the-conflict-of-two-branches-that-add-migrations)
has the workflow, and `scripts/smoke-action-rebase.sh` runs it on branches of a
throwaway repository.

## Where the action lives

`stokaro/ptah-action` is a published copy of `.github/actions/ptah` in this
repository, not a second place to edit. `publish-action.yml` mirrors the
directory there on a push to master that touches it, and moves the `v1` tag so
a workflow pinning `stokaro/ptah-action@v1` receives the change.

`scripts/check-action-publishable.sh` runs on every pull request and refuses a
tree that could not be published: a missing `README.md` or `LICENSE`, a script
`action.yml` names but does not ship, or a path reaching outside the directory,
which exists here and does not once published.

Publishing authenticates as a GitHub App holding `Contents: Read and write`,
read from the `PUBLISH_APP_ID` variable and the `PUBLISH_APP_KEY` secret. The
workflow narrows the token it mints to `stokaro/ptah-action` alone, so a key
that leaks cannot write to the repository that stores it.

An app beats a personal token for a job that runs unattended. It is not tied to
whoever created it, so it survives that person's access changing, and the token
expires in an hour rather than on a date somebody picked. The variable is named
for publishing rather than for this action because the Homebrew formula and the
site redeploy write into a sibling repository the same way, and one app narrowed
per run is the credential the three should share.

Without them a push reports in its summary that the tree is publishable and was
not published; a manual dispatch fails instead, because someone asking for a
publish should not be told about it in a summary nobody opens.

The action's desired-schema inputs mirror the CLI's source selectors: `dir`
becomes `--root-dir`, `schema-file` becomes `--schema-file` and takes SQL,
YAML, HCL, DBML or `oci://` values, and `schema-cmd` with `schema-format`
becomes the external-loader pair. `dir` and `schema-file` accept one value per
line and compose. A run selecting no Go source installs no Go toolchain.
