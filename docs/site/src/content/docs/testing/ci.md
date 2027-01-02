---
title: CI
description: Gate pull requests with the Ptah GitHub Action or shell checks, and read exit codes correctly.
type: how-to
audience:
  - "ci-operator"
readerQuestion: "How do I gate pull requests with the Ptah GitHub Action or shell checks, and read exit codes correctly?"
goal: "Gate a pull request on stable Ptah exit codes."
sourceOfTruth:
  - "internal/cli/migrationstest"
  - "internal/cli/schema"
  - "integration"
generated: false
searchAliases:
  - "use Ptah Action with schema file"
overlaps: []
disposition: keep
sourceMode: source-neutral
---

Run Ptah in CI to catch migration drift, destructive changes, hash mismatches,
and unsupported capabilities before merge. The source-neutral path invokes the
CLI directly and names the desired-schema source explicitly:

```bash
ptah schema validate --schema-file schema.sql --dialect postgres
ptah migrations plan \
  --schema-file schema.sql \
  --db-url "$PTAH_DATABASE_URL" \
  --format json --check-destructive
ptah schema drift \
  --schema-file schema.sql \
  --db-url "$PTAH_DATABASE_URL"
```

Replace `--schema-file schema.sql` with the exact selector for another source.
Use a disposable database for the plan and a controlled long-lived environment
for the drift gate.

## GitHub Action

Ptah ships a Marketplace GitHub Action as `stokaro/ptah-action@v1`. On a pull
request it generates a migration plan, evaluates the safety verdict, optionally
lints the migration directory, updates one sticky pull request comment, and
writes a `Ptah destructive-change verdict` check run from the machine-readable
safety report.

The action takes the same desired-schema sources the CLI does. `dir` selects
Go annotation roots, `schema-file` selects SQL, YAML, HCL, DBML or `oci://`
sources, and `schema-cmd` with `schema-format` selects an external loader. Each
one forwards to the flag of the same meaning, and `dir` and `schema-file` take
one value per line and compose.

A run that selects no Go source installs no Go toolchain, even with the default
`setup-go: true`.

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

To review several databases on one pull request, give each matrix entry a
stable `name`. The Action updates one comment per name and creates checks
such as `Ptah destructive-change verdict (orders)`. An unnamed run keeps
the shared comment and the check name without a suffix. Use 1 to 80 ASCII
letters, digits, dots, underscores or dashes. Start with a letter or digit.

Use the permissions above and set a database secret in each GitHub environment.

```yaml
jobs:
  plan:
    strategy:
      fail-fast: false
      matrix:
        service: [orders, billing]
    runs-on: ubuntu-latest
    environment: ${{ matrix.service }}
    steps:
      - uses: actions/checkout@v7
      - uses: stokaro/ptah-action@v1
        with:
          name: ${{ matrix.service }}
          db-url: ${{ secrets.PTAH_DATABASE_URL }}
          schema-file: services/${{ matrix.service }}/schema.sql
          migration-dir: services/${{ matrix.service }}/migrations
```

Behind the scenes the action runs:

```bash
ptah migrations plan --format text
ptah migrations plan --format json --check-destructive
ptah migrations lint --format json
```

The text plan keeps the SQL in the pull request comment for reviewers; the
separate JSON safety run drives the destructive-change gate. The comment and the
job summary list each lint finding with its file, line and reason, and GitHub
shows the findings on the changed lines. With
`allow-destructive: "false"` (the default), a destructive plan fails the job
after the comment is posted; lint failures also fail the job after the comment
is posted.

A column type change that rounds or cuts the values it converts, such as a
decimal with a lower scale or a timestamp declared as a date, makes both plan
commands and `ptah migrations generate` read the rows of the column. While a row holds a value the server would round, they
exit `2`: the plan report holds the refusal, the safety report is empty, and no
file is written. After review,
`allow-value-rounding: "true"` passes `--allow-value-rounding` to all three; see
[A change that rounds stored values](../../direct/plan-and-approve/#a-change-that-rounds-stored-values).

### What the Action posts

The comment is assembled from the three commands above. On a pull request that
adds one table it reads:

````markdown
## Ptah migration plan

Safety: safe.
Plan command: exit 0.
Safety command: exit 0.
Lint command: exit 0.

<details><summary>Migration SQL and safety text</summary>

```sql
Generating migration from ./models to database sqlite://app.db
=== GENERATE MIGRATION SQL ===

Safety classification:
  #  severity      subject                  reason
  1  safe         users                    nothing Ptah reads in the statement removes data or tightens a constraint
=== MIGRATION SQL ===

-- Migration generated from schema differences
-- Source: ./models
-- Target: sqlite://app.db

CREATE TABLE "users" (
  "id" INTEGER PRIMARY KEY,
  "email" TEXT NOT NULL
);

Generated 1 migration statements.
⚠️  Review the SQL carefully before executing!

```

</details>

<details><summary>Safety JSON</summary>

```json
{
  "highest": "safe",
  "destructive": false,
  "assessments": [
    {
      "index": 1,
      "node_type": "*ast.CreateTableNode",
      "subject": "users",
      "statement": "CREATE TABLE \"users\" (\n  \"id\" INTEGER PRIMARY KEY,\n  \"email\" TEXT NOT NULL\n)",
      "severity": "safe",
      "reason": "nothing Ptah reads in the statement removes data or tightens a constraint"
    }
  ]
}

```

</details>

<details><summary>Lint JSON (0 finding(s))</summary>

```json
{
  "failed": false,
  "failure_threshold": "error",
  "dialect": "sqlite",
  "dir": "./migrations",
  "findings": []
}

```

</details>
````

The summary lines are the review surface; the collapsed sections carry the
evidence. A reviewer who only reads the four lines still learns the safety
verdict and whether any command failed.

The check run beside it, `Ptah destructive-change verdict`, carries the same
facts in the form a branch protection rule can require:

```text
Ptah migration safety: safe

Safety verdict: safe.
Destructive changes: no.
Plan command exit code: 0.
Safety command exit code: 0.
Lint command exit code: 0.
Lint findings: 0.
```

The check fails if any command fails. A destructive plan fails the safety
command unless `allow-destructive` is set. When the workflow allows the
change, the title still identifies it as destructive.

With `generate: "true"`, an existing `ptah.sum` must match the directory
before generation. The Action updates it alongside new migrations before
lint runs. Commit `generated-sum-path` when set, together with the SQL files
listed in `generated-list-path`.

To reproduce the comment body without a pull request, run the three commands
into files and call the Action's own assembler, which is exported for this:

```bash
node -e '
  const { buildComment } = require("./.github/actions/ptah/comment.js");
  console.log(buildComment());
'
```

with `PTAH_PLAN_PATH`, `PTAH_SAFETY_PATH`, `PTAH_LINT_PATH`, their `_ERROR_`
counterparts, and the three `_EXIT_CODE` variables pointing at that run.

### Inputs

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

### Outputs

Later workflow steps read the reports and the verdict from these outputs.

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

### Write the missing migration files

With `generate: "true"` the Action runs `ptah migrations generate` into
`migration-dir` and shows the new files in the pull request comment. It does not
commit them. The Action's
[README](https://github.com/stokaro/ptah-action#generating-the-migration)
has the workflow step that commits them. That step needs `contents: write`, so
it does not work on a pull request from a fork.

### Lint the changeset, not all of history

The action lints the whole migration directory unless told otherwise. On a
repository with history that reports migrations which shipped long ago and
cannot be edited, and with the default `lint-fail-on: error` the gate is then
permanently red. An immutable history is not a changeset.

A pull request has a changeset, so compare against its base; a push has none, so
lint the newest migration. A shallow checkout does not fetch the base ref, and
the lint then fails with `bad revision <base>...HEAD` rather than linting
nothing, which is why the checkout asks for history:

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

### Use the settings of a project file

`env` selects an environment of `ptah.yaml` or `atlas.hcl`, and
`working-directory` the directory of the service it belongs to. All relative
paths of the other inputs start there. `config` names a project file with
another name, and `vars` takes its variables, one `name=value` per line.

```yaml
- uses: stokaro/ptah-action@v1
  with:
    name: api
    working-directory: services/api
    env: ci
    schema-file: schema.sql
    lint-dev-url: sqlite:///${{ runner.temp }}/lint.db
```

`lint-dev-url` names a disposable database. Lint replays the migrations there,
so it also finds a migration that cannot run. Ptah resets this database.

### Repair a branch after another one added a migration

When two branches each add a migration, the second one to merge has a conflict
in `ptah.sum`. A second action merges the base branch, moves the branch's
migrations after those of the base, and pushes the result. It changes nothing
when the merge is clean, and it stops when any other file conflicts.

```yaml
on:
  push:
    branches-ignore: [main]

permissions:
  contents: write

jobs:
  rebase:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v7
        with:
          fetch-depth: 0
      - uses: stokaro/ptah-action/rebase@v1
        with:
          migration-dir: migrations
```

A push with the workflow's own token starts no other workflow. Give
`actions/checkout` the token of a GitHub App to run the checks on the new commit.

### Database, permissions, and pinning

Set exactly one database input. Use `dev-url` to plan a pull request
against its checked-in migration history. Ptah replays the directory on the
disposable database for the plan, safety check and generation. It resets
the database after each replay. Use a dedicated, empty database and a
binary that supports `migrations plan --replay`.

```yaml
- uses: stokaro/ptah-action@v1
  with:
    schema-file: schema.sql
    migration-dir: migrations
    dev-url: sqlite:///${{ runner.temp }}/ptah-dev.db
    dialect: sqlite
```

Use `db-url` to inspect a database as it stands. An empty database makes the
plan create the whole schema and hides drops. To use this mode with a disposable
database, first run `ptah migrations up --db-url "$DB_URL" --migrations-dir migrations`
against it. Then pass the same URL as `db-url`.

- `checks: write` is needed for the destructive-change check run;
  `issues: write` and `pull-requests: write` for the sticky comment. On forked
  pull requests without write-scoped tokens, the action skips those writes and
  still completes the local validation path.
- Pin `version` to a release tag instead of `latest`, or point `binary-path`
  at a Ptah built from source earlier in the workflow.
- `verify-signature: "true"` verifies who made the release, not only that the
  download is complete. Run `sigstore/cosign-installer` in an earlier step.

## Any CI platform

The Action is GitHub-shaped, and the parts of it that are not are the two
machine-readable outputs it renders. Both are available to any platform:

| Output | What it answers |
| --- | --- |
| `ptah migrations plan --format json --check-destructive` | Whether the plan is destructive, as a document rather than an exit code |
| `ptah migrations lint --format json` | Every finding, with rule, severity, file and line |

`--format sarif`, `--format github-actions` and `--format gitlab` are the same
findings in a form a particular platform ingests. A platform with no format of
its own reads the JSON and renders it however it reports.

Ptah ships a container image, so a platform with no marketplace entry needs no
installation step. Its entry point is `ptah`, so the image takes the arguments
directly:

```bash
docker run --rm -v "$PWD:/src:ro" -w /src \
  -e GIT_CONFIG_COUNT=1 -e GIT_CONFIG_KEY_0=safe.directory -e GIT_CONFIG_VALUE_0=/src \
  ghcr.io/stokaro/ptah:latest \
  migrations lint --migrations-dir ./migrations --dialect postgres --git-base origin/main --format json
```

Use a Ptah image that includes Git and accepts `--migrations-dir`.
Mount a full checkout including `.git`.
The example trusts only the mounted checkout if the container runs as a
different user. Use it only with a repository you trust. Fetch the target
branch and replace `origin/main` with your review base. Omit `--git-base` to
audit the full directory.

Pin the image by digest in a pipeline that must be reproducible, the same way
the [deployment path](../../operate/deliver/) pins a migration artifact, and
verify that digest's signature as
[Verify the image signature](../../start/install-options/#verify-the-image-signature)
shows.

### GitLab CI

`--format gitlab` is a Code Quality artifact GitLab renders on the merge
request. The job is [below](#report-findings-on-a-gitlab-merge-request).

### Any platform with no findings format

Azure DevOps, CircleCI and Bitbucket Pipelines have no findings format of their
own here, so the report is published as a plain build artifact. Each takes two
runs: one that writes the file and one that decides the outcome.

The report is on stdout whatever the outcome, so one run can write the file
and fail the step. The two runs below keep publishing apart from the verdict:
the first, with `--fail-on none`, writes the report and exits `0`, and the
second, at the real threshold, is the one that fails the job. On a platform that
skips later steps once one fails, that order is what keeps the publishing step
running.

These jobs assume `ptah` and Git are on `PATH` and target `main`. Keep
the full history for the merge base. For Azure DevOps, use a read-only
checkout token on a trusted runner for the fetch. On CircleCI, disable any
custom shallow clone step.

### Azure DevOps

```yaml
- checkout: self
  fetchDepth: 0
  persistCredentials: true
- script: |
    git fetch origin refs/heads/main:refs/remotes/origin/main
    ptah migrations lint --migrations-dir ./migrations --dialect postgres --git-base origin/main \
      --fail-on none --format sarif > ptah-lint.sarif
  displayName: Write the lint report
- task: PublishBuildArtifacts@1
  inputs:
    pathToPublish: ptah-lint.sarif
    artifactName: ptah-lint
- script: ptah migrations lint --migrations-dir ./migrations --dialect postgres --git-base origin/main
  displayName: Fail on lint findings
```

### CircleCI

```yaml
- checkout:
    method: full
- run: git fetch origin refs/heads/main:refs/remotes/origin/main
- run:
    name: Write the lint report
    command: >
      ptah migrations lint --migrations-dir ./migrations --dialect postgres --git-base origin/main
      --fail-on none --format json > ptah-lint.json
- store_artifacts:
    path: ptah-lint.json
- run:
    name: Fail on lint findings
    command: ptah migrations lint --migrations-dir ./migrations --dialect postgres --git-base origin/main
```

### Bitbucket Pipelines

```yaml
- step:
    name: Lint migrations
    clone:
      depth: full
    script:
      - git fetch origin refs/heads/main:refs/remotes/origin/main
      - >
        ptah migrations lint --migrations-dir ./migrations --dialect postgres --git-base origin/main
        --fail-on none --format json > ptah-lint.json
      - ptah migrations lint --migrations-dir ./migrations --dialect postgres --git-base origin/main
    artifacts:
      - ptah-lint.json
```

The report is redirected rather than piped. A pipeline's exit status is its
last stage's, so `ptah ... | tee ptah-lint.json` reports `tee` and the step
passes with findings outstanding.

What none of these get is the sticky comment and the check run. Those are
rendered by `comment.js` and `check-run.js` in the Action and have no
equivalent elsewhere yet.

## Minimal shell checks

The same gate on any CI system, without a container:

```bash
ptah migrations validate --migrations-dir ./migrations
ptah migrations lint --migrations-dir ./migrations --dialect postgres
ptah schema render --schema-file schema.sql --dialect postgres >/tmp/ptah-schema.sql
```

`schema render` writes executable SQL to stdout and diagnostics to stderr. A CI
job can apply `/tmp/ptah-schema.sql` unchanged to a disposable database to test
the public command path, including cyclic foreign key ordering.

Use a disposable database for `migrations plan`, `migrations generate`, and
`migrations up` in pull requests.

## Upload lint findings to code scanning

`ptah migrations lint --format sarif` emits a SARIF 2.1.0 document that
GitHub code scanning ingests, turning findings into pull-request annotations
with stable rule identifiers:

```yaml
      - name: Lint migrations
        run: >
          ptah migrations lint --migrations-dir ./migrations --dialect postgres
          --fail-on none --format sarif > ptah-lint.sarif
      - uses: github/codeql-action/upload-sarif@v3
        with:
          sarif_file: ptah-lint.sarif
          category: ptah-lint
```

The upload step needs the `security-events: write` permission. Use
`--fail-on none` when code scanning owns the failure policy: the report is on
stdout either way, and exit `0` lets the upload step run when there are
findings. Prefer `--format github-actions` when inline annotations are wanted
without the code-scanning permission model.

## Report findings on a GitLab merge request

`ptah migrations lint --format gitlab` emits a GitLab Code Quality report.
GitLab reads it as a `codequality` artifact and annotates the changed lines of
a merge request:

```yaml
ptah-lint:
  image:
    name: ghcr.io/stokaro/ptah:latest
    entrypoint: [""]
  rules:
    - if: '$CI_PIPELINE_SOURCE == "merge_request_event"'
  variables:
    GIT_DEPTH: "0"
  script:
    - git config --global --add safe.directory "$CI_PROJECT_DIR"
    - ptah migrations lint --migrations-dir ./migrations --dialect postgres
        --git-base "$CI_MERGE_REQUEST_DIFF_BASE_SHA"
        --fail-on none --format gitlab > gl-code-quality-report.json
  artifacts:
    reports:
      codequality: gl-code-quality-report.json
```

Ptah's three severities map onto GitLab's scale as `error` to `major`,
`warning` to `minor`, and `info` to `info`. A file-level finding carries no
line, and GitLab requires one, so those anchor to the first line of the file
they name.

Use `--fail-on none` when the merge request widget owns the outcome. Without
it the same run also fails the job on findings at the threshold, and the report
still reaches the merge request, because GitLab uploads an `artifacts:reports`
file whatever the job's result.

A run that fails before it can lint is reported as one `blocker` entry rather
than as an empty report, because an empty Code Quality artifact is
indistinguishable from a clean one on the merge request.

## Recommended pull-request checks

| Check | Why it exists |
| --- | --- |
| `migrations validate` | Fails when committed migration files and `ptah.sum` disagree. |
| `migrations lint` | Catches risky SQL before it reaches a database. |
| `schema render` | Proves the desired schema source parses and produces executable, capability-valid SQL. |
| `migrations plan` against a disposable DB | Shows the SQL Ptah would apply. |
| `migrations up --verify-sum --dry-run` | Exercises the apply path without changing the shared target. |
| `schema drift` | Fails when a long-lived environment diverged from the desired schema. |
| `schema validate --dialect <each target>` | Checks the desired schema offline. An unknown target stops the entire command with exit code `2`. |
| `schema validate --no-skipped` | Also fails when rendering for a target would drop a declared object or property. |
| `schema fmt --check` | Fails when an HCL schema file is not canonically formatted. |
| `schema security --fail-on any` | Fails on a privilege, owner or role finding. Without `--fail-on any` the check reports and never fails, because no rule is error-severity. |

[Validate and format schema files](../../schema/validate-and-format/) and
[Report schema security findings](../../schema/security/) cover the last three.

For live checks, prefer throwaway databases or service containers. Do not point
a pull-request job at a production database.

## Exit behavior

See [Exit codes](../../reference/exit-codes/) before using Ptah as a gate. For
native Ptah commands, `0` means success, `1` is reserved for command-specific
negative check results such as drift, lint findings, pending migrations with
`--exit-code`, or migration hash drift, and `2` means a usage, parse,
connection, unsupported-dialect, or other command failure. Atlas-compatible
surfaces use `1` for both negative results and command failures to match Atlas
CE. A recovered internal panic remains exit `2` on either surface, so scripts
should interpret the code according to the selected CLI surface.

## Keep CI deterministic

- Pin the Ptah version used by CI.
- Commit migration files and `ptah.sum` together.
- Keep database URLs in secrets.
- Run Atlas-compatible scripts through `ptah-compat`, renamed or symlinked as
  `atlas` when preserving existing Atlas scripts.
- Link CI failures to [Troubleshooting](../../operate/troubleshooting/) so users
  have recovery steps.

## Next steps

- Assert behavior rather than safety:
  [Test migrations and schemas](../migrations-and-schema/).
- Understand the gates the contour relies on:
  [Integrity and safety](../../versioned/integrity-and-safety/) and
  [Lint and gate unsafe SQL](../../versioned/lint/).
- Add a drift gate for long-lived environments:
  [Compare and drift](../../direct/compare-and-drift/).
- Get a message when somebody changes a database by hand:
  [Run the check on a schedule](../../versioned/drift/#run-the-check-on-a-schedule).
