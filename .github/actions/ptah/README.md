<!--
This file is published to stokaro/ptah-action from stokaro/ptah. Edit it at
.github/actions/ptah/README.md in that repository; a change made in the
published copy is overwritten by the next publish.
-->

# Ptah Action

Run Ptah migration planning, safety checks, lint, sticky pull request comments,
and a destructive-change Check Run from GitHub Actions.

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
```

## Inputs

| Input | Default | Description |
| --- | --- | --- |
| `version` | `latest` | Ptah release tag to download. |
| `binary-path` | empty | Existing Ptah binary path. Skips release download. |
| `setup-go` | `true` | Set up the Go toolchain before running Ptah. |
| `go-version` | empty | Go version passed to `actions/setup-go`. Empty reads the toolchain from `go-version-file` instead; set it only to override. |
| `go-version-file` | `go.mod` | Go module file the toolchain is read from, relative to the calling repository. Used when `go-version` is empty. |
| `dir` | empty | Root directories scanned for Go schema entities, one per line. |
| `schema-file` | empty | SQL, YAML, HCL, DBML, or `oci://` sources, one per line. |
| `schema-cmd` | empty | External program whose standard output is the desired schema. |
| `schema-format` | empty | Format of the `schema-cmd` output: `sql`, `hcl`, or `yaml`. |
| `db-url` | empty | Inspect an existing database. Set exactly one of `db-url` and `dev-url`. |
| `dev-url` | empty | Replay `migration-dir` on a disposable database before each plan, safety check and generation. |
| `dialect` | empty | Dialect passed to `ptah migrations lint`. |
| `migration-dir` | `migrations` | Migration directory for lint, replay and generation. |
| `schemas` | unset | Comma-separated database schemas to inspect. Left out, `db-url` decides which schemas are read. A value that names no schema, such as an unset repository variable or `,` between two of them, is refused. |
| `name` | empty | Give each database its own comment and check. Use 1 to 80 ASCII letters, digits, dots, underscores or dashes. Start with a letter or digit. |
| `comment` | `true` | Whether to write a sticky PR comment. |
| `lint` | `true` | Whether to run `ptah migrations lint`. |
| `lint-fail-on` | `error` | Lint failure threshold: `error`, `any`, or `none`. |
| `lint-git-base` | empty | Base Git ref for lint, passed through as `--git-base`: only the migrations the pull request adds are linted. Needs `fetch-depth: 0`. Empty lints the whole directory. |
| `lint-latest` | empty | Lint only the newest N migrations, passed through as `--latest`. Ignored when `lint-git-base` is set. |
| `allow-destructive` | `false` | Allows destructive plans after review. |
| `allow-value-rounding` | `false` | Plans and generates a column type change that rounds or cuts the values it converts without reading the stored values. |
| `output-dir` | temporary | Directory for generated reports. |
| `generate` | `false` | Write the migration files the plan describes into `migration-dir`. |
| `generate-name` | empty | Name passed to `ptah migrations generate`. Empty lets Ptah name it. |

## Outputs

| Output | Description |
| --- | --- |
| `plan-path` | Text migration plan report. |
| `safety-path` | JSON safety report. |
| `safety-error-path` | Text stderr captured from the safety report command. |
| `lint-path` | JSON lint report. |
| `generate-path` | Path to the combined output of validation, generation and hashing, or empty when disabled. |
| `generate-exit-code` | Exit code of validation, generation or hashing, or `0` when `generate` is off. |
| `generated-sum-path` | Path to the refreshed `ptah.sum`, empty if unchanged. |
| `generated-list-path` | File listing the migration files generation wrote, one per line. |
| `generated-count` | How many migration files generation wrote. |
| `lint-error-path` | Text stderr captured from the lint command. |
| `destructive` | `true`, `false`, or `unknown`. |

## Behavior

With `generate: "true"`, the pull request comment includes the generation
exit code. If generation fails, the comment includes the command output,
the check run reports failure, and the action fails after reporting the error.

The action downloads the requested Ptah release. Set `version` to pin a tag
or `binary-path` to use a binary you built. A failed release lookup stops the
action. If the release has no archive for the runner, the installer runs
`go install ptah.run/cmd/ptah@<tag>` with `GOPROXY=direct`. For `latest`,
it uses the tag returned by the release API.

A downloaded release archive is verified against the release's `checksums.txt`
before anything is unpacked. The action stops with an error when the digest
differs, when `checksums.txt` has no entry for the archive, when the release
has the archive but no `checksums.txt`, or when the runner has neither
`sha256sum` nor `shasum`. It does not build from source in any of those cases.
The source build runs only when the release has no archive for the runner.

The action installs Ptah only. A database provider is installed separately: a
workflow that needs YDB runs `ptah providers install ydb` in a step after the
action. That command installs the newest provider release whose minimum provider
contract version this Ptah meets, and checks it against the release's
`checksums.txt`.

The action runs:

```bash
ptah migrations plan --report text
ptah migrations plan --report json --check-destructive
ptah migrations lint --format json
```

The text plan is generated without `--check-destructive` so the pull request
comment still contains SQL for review. The separate JSON safety command drives
the destructive-change failure gate and Check Run.

A column type change that rounds or cuts the values it converts, such as a
decimal with a lower scale or a timestamp declared as a date, makes both plan
commands and `ptah migrations generate` read the rows of the column. While a row holds a value the server would round, they
exit `2`: the plan report holds the refusal, the safety report is empty, and no
file is written. After review,
`allow-value-rounding: "true"` passes `--allow-value-rounding` to all three, and
the generated file then carries a note in place of the check that reads the rows
where it runs.

## Linting a changeset rather than all of history

The action reads `ptah migrations lint --help` to select the directory flag
the installed CLI supports (`--migrations-dir` or `--dir`). When lint is
enabled, the action stops before planning or generating files if it cannot
identify a supported flag.

By default the action lints the whole migration directory. On a repository with
history that reports migrations which shipped long ago and cannot be edited, and
with the default `lint-fail-on: error` the gate is then permanently red. An
immutable history is not a changeset.

Scope it instead. A pull request has a real changeset, so compare against its
base; a push has none, so lint the newest migration:

```yaml
- uses: actions/checkout@v7
  with:
    # A shallow checkout does not fetch the base ref, and the lint then fails
    # with `bad revision <base>...HEAD` rather than linting nothing.
    fetch-depth: 0

- uses: stokaro/ptah-action@v1
  with:
    db-url: ${{ secrets.DATABASE_URL }}
    lint-git-base: ${{ github.event_name == 'pull_request' && github.base_ref || '' }}
    lint-latest: ${{ github.event_name == 'pull_request' && '' || '1' }}
```

`lint-git-base` wins when both are set, so the expressions above need not be
exclusive; they are written that way to say which build uses which.

## Provenance

This repository packages the composite action source maintained in
[`stokaro/ptah`](https://github.com/stokaro/ptah) under
`.github/actions/ptah`.

## Generating the migration

With `generate: true` the Action runs `ptah migrations generate` into
`migration-dir` and lists the files in the sticky comment, with their SQL, so a
reviewer reads what would be committed rather than a plan of it. It is off by
default: a job that only reviews should not write files.

If `ptah.sum` exists, the Action validates it first. A mismatch stops
generation and fails the job even with lint disabled. After writing new
migration files, the Action refreshes the checksum file before lint runs.
Commit it with the SQL files. A directory without `ptah.sum` stays that way.

The files are written into the workspace and **not committed**. What happens to
them is the workflow's decision, because the two answers have different
requirements:

```yaml
      - uses: stokaro/ptah-action@v1
        id: ptah
        with:
          dir: ./internal/models
          db-url: ${{ secrets.PTAH_DATABASE_URL }}
          generate: "true"

      # Commit them to the contributor's branch. Needs `contents: write`, and
      # does nothing useful on a pull request from a fork, where the token has
      # no write access to the head repository.
      - if: steps.ptah.outputs.generated-count != '0'
        env:
          FILE_LIST: ${{ steps.ptah.outputs.generated-list-path }}
          SUM_PATH: ${{ steps.ptah.outputs.generated-sum-path }}
        run: |
          while IFS= read -r file; do git add -- "$file"; done < "$FILE_LIST"
          if [ -n "$SUM_PATH" ]; then git add -- "$SUM_PATH"; fi
          git -c user.name=ptah -c user.email=ptah@users.noreply.github.com \
            commit -m "chore: generate migration"
          git push
```

The alternative is to leave them uncommitted and let the author take the SQL
from the comment. That needs no write scope and works on forks, at the cost of
a manual step.

### The line generation must stay behind

`ptah migrations rebase` refuses a migration the target database has already
applied. That check reads one database, and **unapplied is not unpublished**: a
migration already pushed to an OCI registry lives in an immutable artifact, so
renumbering the local files produces a directory whose migration identities
disagree with an artifact someone may already be deploying. Re-hashing and
`--verify-sum` do not catch it, because the renumbered directory does agree
with its own integrity file.

Nothing refuses a rebase because a version was published. So generation belongs
before the publication step, and an automation that renumbers has to know where
that line is -- in practice, that a version is published once its branch merged
and the publish job ran.

## Choosing the desired schema

The Action forwards the source to Ptah rather than reinterpreting it. Each
input maps to the flag Ptah already has, so anything Ptah accepts works here:

```yaml
      # Go annotations, as before
      - uses: stokaro/ptah-action@v1
        with:
          dir: ./internal/models
          db-url: ${{ secrets.PTAH_DATABASE_URL }}

      # A SQL, YAML, HCL, DBML, or OCI source. No Go toolchain is installed.
      - uses: stokaro/ptah-action@v1
        with:
          schema-file: ./schema.sql
          db-url: ${{ secrets.PTAH_DATABASE_URL }}

      # An external program that prints the schema
      - uses: stokaro/ptah-action@v1
        with:
          schema-cmd: go run ./loader
          schema-format: sql
          db-url: ${{ secrets.PTAH_DATABASE_URL }}
```

`dir` and `schema-file` take one value per line and compose, the way repeating
`--root-dir` and `--schema-file` composes on the command line.

### Two behaviours worth knowing

**`dir` no longer defaults to `.`** A run that selected a SQL file used to scan
the working directory for Go entities as well, and silently composed a schema
nobody asked for. Selecting nothing at all still falls back to `--root-dir .`,
so an existing workflow is unaffected.

**Go is installed only when a Go source is selected.** `setup-go` still
decides, but a run whose schema is a SQL file installs no toolchain even with
the default `setup-go: true`.

**A `schema-format` with no `schema-cmd` fails with exit 2** before Ptah runs.
The format describes the output of a command that is not there, and running
anyway would silently ignore the input.
