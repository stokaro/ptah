---
title: Report drift from the applied history
description: "Use `ptah migrations drift` to check whether a database still holds the schema its applied migrations produce, without applying anything."
type: how-to
audience:
  - "database-engineer"
  - "ci-operator"
readerQuestion: "Has anyone changed this database outside its migrations?"
goal: "Compare a database with its applied migration history and read the differences, the diff and the statements that would undo them."
sourceOfTruth:
  - "internal/cli/migrationsdrift"
  - "internal/driftgate"
  - "internal/cli/atlas"
generated: false
searchAliases:
  - "migrate drift"
  - "migration drift"
  - "scheduled drift check"
  - "drift alert"
overlaps: []
disposition: keep
owns:
  - cli-ptah-migrations-drift
---

Checksums prove that the migration files are the files the database ran. They
cannot see a column added by hand or an index dropped during an incident.
`ptah migrations drift` compares the schema itself, and applies nothing.
Set `migration.runner` or pass `--runner golang-migrate` when the files open
their own transactions. The findings identify changed comments with both
values, table collations, index visibility, and extra procedures. A baseline
shadow check uses the same bookkeeping exclusions and compares grants in
the target database's namespace.

A PostgreSQL URL without a `search_path` restriction compares all user schemas
visible to the connected database role. A URL restricted to one schema or the
project `schemas` list narrows the check.
The migration history table and a schema used only to hold that table are
excluded from the comparison.

The command reads the revision table under the migration lock, replays the
migrations it records as applied on a disposable shadow database, and compares
the database with the schema the replay produced. The baseline is the applied
history, not the directory, so a pending migration is listed and never read as
drift. It is the comparison
[`ptah migrations up --check-drift`](../apply/#check-the-schema-against-its-history)
makes before it applies, reported on its own.

## Run the report

Give the database, the migration directory and a shadow database. The shadow
database must be empty and must not be the target under another name; the
report empties it again when it ends. A `docker://` URL starts a disposable
container for the run, and a project's `dev_url` is the default. A directory that
was [pushed with its schemas](../stored-schemas/) needs no shadow database.

```console
ptah migrations drift --db-url "$DATABASE_URL" --migrations-dir ./migrations --shadow-db "$SHADOW_URL"
```

A database that matches its history prints where it stands and exits with
status 0:

```text
Dialect: postgres
Revision table: "public"."schema_migrations"
Current version: 1
Expected schema: replayed on the shadow database
Pending migrations: 1
  - 2

No drift: the database matches the schema its 1 applied migration produces.
```

A database that differs lists each difference by object, never by row, prints
the statements that would bring it back to its history, and exits with status
1. Here a column and a table were added by hand:

```text
Dialect: postgres
Revision table: "public"."schema_migrations"
Current version: 1
Expected schema: replayed on the shadow database
Pending migrations: 1
  - 2

Drift: the database differs from the schema its 1 applied migration produces:
  - extra table audit_log
  - extra column users.nickname

Statements that would bring the database back to its history (review them; nothing ran):
ALTER TABLE "users" DROP COLUMN "nickname";

DROP TABLE "audit_log";
```

Nothing runs those statements. Read them before you run any: they drop what no
applied migration created, and the data it holds goes with it. When the change
is one to keep, record it in a new migration instead.

## Leave objects out

`--exclude`, which can be repeated, leaves out objects the migrations do not
manage, such as a table another tool owns. It takes the selectors
`schema diff --exclude` takes, and adds to the project's list: the `exclude`
list of `ptah.yaml`, or of the `atlas.hcl` env. An `atlas.hcl`
`check "migrate_apply"` block whose `drift` block sets its own `exclude` list
replaces the env's list, for this report as for `ptah migrations up`, so the
report and the check before an apply leave out the same objects.

```console
ptah migrations drift --db-url "$DATABASE_URL" --migrations-dir ./migrations --shadow-db "$SHADOW_URL" --exclude audit_log
```

A selector that matches nothing in the database or in the replayed history is a
warning on standard error, and the report goes on. The JSON report lists it in
`check.unmatched_exclude`. Over the targets of an env the warning comes once,
after the last target, for a selector that matched nothing on any target, since
one that matched on a target took effect there. Each target's `check` lists the
selectors that matched nothing on that target.

## Read the JSON report

`--format json` prints one document on standard output. Its fields:

| Field | What it holds |
| --- | --- |
| `check` | The result, in the shape the run document of `migrations up --check-drift` carries in `drift_check`: `outcome` is `clean`, `drifted` or `unable`, `expected_schema` says where the schema came from, `replayed` lists its versions, `findings` lists the differences, and `unmatched_exclude` the exclude selectors that matched nothing. |
| `revision_table` | The table the history was read from, quoted and qualified as the engine names it. |
| `current_version`, `pending` | Where the database stands. |
| `diff`, `statements` | The change that brings the database back, and the statements that make it. Present only on drift. |
| `plan_error` | Replaces `statements` when the change could not be planned; the drift still stands. |
| `undecided` | The objects the comparison could not decide on, each with the reason. Present only when there are some. |
| `warnings` | What to know before acting on the report; see [below](#a-history-the-report-cannot-find). Present only when there are some. |

`expected_schema` is `replayed`, or `stored` when the directory was
[pushed with its schemas](../stored-schemas/).

`check.not_compared` lists what Ptah does not read from a server, such as the values of a
[ClickHouse named collection](../../databases/clickhouse/#changes-and-hidden-values).
Nothing shows whether the database holds another value, so it is no drift.

A change the plan leaves out is a warning on standard error, as
`ptah schema compare` reports it. The `diff` below is shortened to the part
that changed:

```json
{
  "contract_version": 1,
  "command": "migrations drift",
  "dialect": "postgres",
  "revision_table": "\"public\".\"schema_migrations\"",
  "current_version": "1",
  "pending": ["2"],
  "check": {
    "outcome": "drifted",
    "expected_schema": "replayed",
    "replayed": [1],
    "replayed_keys": ["1"],
    "findings": [
      {
        "kind": "extra_column",
        "object": "users.nickname",
        "table": "users",
        "column": "nickname",
        "message": "extra column users.nickname"
      }
    ]
  },
  "diff": {
    "tables_modified": [{ "table_name": "users", "columns_removed": ["nickname"] }]
  },
  "statements": ["ALTER TABLE \"users\" DROP COLUMN \"nickname\""]
}
```

A run that could not start prints the failure document instead, with an
`error` object and no `check`; see
[Why a command failed](../../reference/exit-codes/#why-a-command-failed).

## How each applied migration replays

The revision table does not record the transaction mode a migration ran in, so
the replay decides it for each file and takes no mode from the run.
`ptah migrations up --tx-mode`, `PTAH_TX_MODE` and the project's
`migration.tx_mode` name the mode pending migrations run in, and the replay
reads none of them.

- A file whose `-- atlas:txmode` or `-- +ptah no_transaction` directive names
  a mode replays in that mode.
- A file that a transaction refuses replays without one. It ran, so only
  `--tx-mode none` applied it.
- Every other file replays in a transaction of its own.

A transaction refuses a file in one of these ways:

- Before the file runs, Ptah finds a statement that cannot run in a
  transaction, such as PostgreSQL `CREATE INDEX CONCURRENTLY` or SQLite
  `VACUUM`, or on MySQL and MariaDB a statement Ptah cannot verify inside one.
- Before the file's first statement, on MySQL and MariaDB, Ptah finds a table
  it cannot verify a transaction over, such as a `MyISAM` table an earlier
  migration created.
- PostgreSQL refuses a statement for running in a transaction, with SQLSTATE
  `25001`, `2D000` or `55P04`: a `CALL` of a procedure that runs `COMMIT`, or
  an enum value used in the transaction that added it. The transaction rolls
  back, and the replay runs the file again without one. First it puts back
  what the rollback does not undo: each sequence value the first attempt
  changed, each statement it named with `PREPARE`, and each session-level
  advisory lock it took. It puts back only the sequences of the schema the
  shadow database URL selects, or of every schema when the URL selects none,
  and never one that an extension such as `pg_cron` owns, because another
  session may advance such a sequence while the file runs. A row the first
  attempt inserted then takes the same `serial` value the second time, and a
  later foreign key to it holds. That includes a sequence with `CACHE` above 1,
  whose values the session hands out from memory and the server does not
  record: the replay reads the session's `currval` and assumes the session
  still holds the rest of its block. That read costs one round trip per such
  sequence that the server records as called, before each file the replay may
  run a second time, which is each file with no transaction directive that a
  run without a transaction accepts. It cannot be one SQL query: `currval`
  raises an error for a sequence the session has not called, the error ends
  the whole statement, and the server keeps no list of the sequences a session
  called. Only a PL/pgSQL block can catch the error, and a `DO` block returns
  no rows, so its answer would have to come back through a notice or a session
  setting. An `ALTER SEQUENCE` on that sequence, run
  on the same session after it took the value, drops the block, and nothing the
  replay can read shows it, so the second attempt then takes a value the apply
  did not. What the attempt released or deallocated is not taken back. A pending
  file that PostgreSQL refuses this way stays refused.

CockroachDB and YugabyteDB do not roll schema changes back with a transaction,
so the replay does not run a refused file a second time, and the report fails
with the server's refusal. Such a file replays only if it carried
`-- atlas:txmode none` when it was applied.

A transaction can also change the result of a statement that succeeds
either way. Consider a PostgreSQL session in UTC and this migration.

```sql
SET LOCAL TimeZone TO 'Asia/Tokyo';
CREATE TABLE t2 (id int, at timestamptz DEFAULT '2020-01-01 00:00:00'::timestamptz);
```

Under `--tx-mode none`, PostgreSQL ignores `SET LOCAL` outside a transaction.
The default is midnight UTC. In a transaction the setting lasts until commit,
so the replay reads midnight in Tokyo, or 15:00 UTC on the preceding day.
The report finds a different default for `t2.at` and exits with `1` even
though nobody changed the table.

Give such a file `-- atlas:txmode none` before it is applied, and the apply and
the replay both run it without a transaction. A file that is already applied
cannot take the directive: the edit changes its checksum, and the report and
`ptah migrations up --check-drift` refuse the history. Leave the object it
created out of the comparison instead:

```console
ptah migrations drift --db-url "$DATABASE_URL" --migrations-dir ./migrations --shadow-db "$SHADOW_URL" --exclude public.t2
```

`ptah migrations up --check-drift` takes the same selector as
`--drift-exclude public.t2`. A run with the selector does not compare the
table at all, so it does not report a later change made to `public.t2` by hand
either. A file applied with `--tx-mode all` shared one transaction with the
rest of its run, and replays in a transaction of its own.

## Report every target of an env

An `atlas.hcl` env with `for_each` names several databases. Select it with
`--env`, and the report runs over each target in the order the env expands,
one after the other, each under its own migration lock:

```hcl
env {
  for_each = ["postgres://db1.example/app", "postgres://db2.example/app"]
  name     = atlas.env
  url      = each.value
  dev      = "docker://postgres/17/dev"
}
```

```console
ptah migrations drift --config atlas.hcl --env tenants --migrations-dir ./migrations
```

Each target is the database its instance's `url` names. `--db-url` and
`PTAH_DB_URL` would replace every one of those URLs with one database, so the
run refuses either one over such an env, before it opens anything. Leave both
unset to report each target. An env without `for_each` takes `--db-url` over
its `url`.

A target that drifted, one whose comparison could not decide, and one the run
could not open are each reported, and the run goes on to the next. The text
report names each target before its report, with the password and the secret
parameters of its URL hidden, prints `Error:` and the reason for a target that
made no report, and closes with a count:

```text
Instance 1 of env "tenants": postgres://db1.example/app
Dialect: postgres
...
No drift: the database matches the schema its 3 applied migrations produce.

Instance 2 of env "tenants": postgres://db2.example/app
Error: error connecting to database: failed to ping database: ...

Summary: 2 targets: 1 without drift, 0 with drift, 1 not compared.
```

The run exits with the most serious status of any target: 2 when a target
could not be compared, otherwise 1 when a target drifted, otherwise 0.

Each line a target writes to standard error, a warning or a note, begins with
the target's heading, as in
`Instance 2 of env "tenants": postgres://db2.example/app: Warning: ...`, so it
names the database it is about.

With `--format json` the run prints one document with the `env` it selected and a
`targets` list. Each entry holds:

- `instance`: the target's position, from 1, in the `for_each` expansion;
- `url`: the target database, with its password and secret parameters hidden;
- `exit_code`: the status a run over that target alone exits with;
- `report`: the document that run prints, or `error`, the reason it made none.

A run stopped before it reported every target, such as one canceled with
SIGINT or SIGTERM, still prints the document: `targets` lists the targets it
finished, and an `error` beside `targets` says why it stopped. It exits with
the interrupt's status.

The run of the text example above prints:

```json
{
  "contract_version": 1,
  "command": "migrations drift",
  "env": "tenants",
  "targets": [
    {
      "instance": 1,
      "url": "postgres://db1.example/app",
      "exit_code": 0,
      "report": {
        "contract_version": 1,
        "command": "migrations drift",
        "dialect": "postgres",
        "revision_table": "\"public\".\"schema_migrations\"",
        "current_version": "3",
        "check": { "outcome": "clean", "replayed": [1, 2, 3], "replayed_keys": ["1", "2", "3"] }
      }
    },
    {
      "instance": 2,
      "url": "postgres://db2.example/app",
      "exit_code": 2,
      "error": {
        "kind": "database_unreachable",
        "message": "error connecting to database: failed to ping database: ..."
      }
    }
  ]
}
```

`contract_version` 1 covers the report over one database, which carries
`check`; the report over the targets of an env, which carries `targets` and no
`check`, and `error` too when the run stopped early; and the failure document,
which carries `error` and no `check` or `targets`.

A `for_each` env whose `name` selects one instance prints this shape too, so a
script reads the same document however many targets the env holds.

## Run the check on a schedule

Run the report from a scheduler and send a message when the status is not `0`.
Keep the statuses apart. Status `1` means that the database changed. Status `2`
means that the check did not work, so the database was not compared, and it must
not be read as a match. A scheduler that only runs the command and ignores its
status reports nothing in both cases.

The JSON report names objects and holds SQL. Send it only to a channel whose
members may see the schema.

### GitHub Actions

This workflow posts a summary to a Slack incoming webhook. The `shadow` service
is the empty database that the history is replayed on. Replace `<version>` with
the Ptah release you use.

```yaml
name: Database drift

on:
  schedule:
    - cron: "17 5 * * *"
  workflow_dispatch:

permissions:
  contents: read

jobs:
  drift:
    runs-on: ubuntu-latest
    services:
      shadow:
        image: postgres:17
        env:
          POSTGRES_PASSWORD: shadow
        ports:
          - 5432:5432
        options: --health-cmd pg_isready --health-interval 2s --health-retries 30
    steps:
      - uses: actions/checkout@v7
      - name: Compare the database with its history
        env:
          PTAH_DB_URL: ${{ secrets.PROD_DATABASE_URL }}
          PTAH_SHADOW_DB: postgres://postgres:shadow@localhost:5432/postgres?sslmode=disable
          WEBHOOK_URL: ${{ secrets.SLACK_WEBHOOK_URL }}
        run: |
          status=0
          docker run --rm --network host -v "$PWD/migrations:/migrations:ro" \
            -e PTAH_DB_URL -e PTAH_SHADOW_DB ghcr.io/stokaro/ptah:<version> \
            migrations drift --migrations-dir /migrations --format json > report.json || status=$?
          case "$status" in
            0) exit 0 ;;
            1) title="The production schema changed outside its migrations" ;;
            *) title="The drift check did not work (status $status)" ;;
          esac
          details=$(jq -r '[.check.findings[]?.message, .check.message, .error.message] | map(select(. != null)) | join("\n")' report.json || true)
          jq -n --arg text "$title"$'\n'"$details" '{text: $text}' |
            curl --fail --silent --show-error -H 'Content-Type: application/json' --data @- "$WEBHOOK_URL"
          exit "$status"
```

The last line fails the run for status `1` and `2`, so the run history shows
them too. GitHub can start a scheduled run late, and it disables the schedule of
a public repository that had no activity for 60 days.

### Kubernetes CronJob

This CronJob posts the whole JSON report. The receiver reads `check.outcome`,
which is `drifted` or `unable`, or finds `error` in a run that could not start.
The Secret `ptah-drift` holds the two database URLs and the webhook address.

```yaml
apiVersion: batch/v1
kind: CronJob
metadata:
  name: ptah-drift
spec:
  schedule: "17 5 * * *"
  concurrencyPolicy: Forbid
  jobTemplate:
    spec:
      backoffLimit: 0
      activeDeadlineSeconds: 900
      template:
        spec:
          restartPolicy: Never
          containers:
            - name: drift
              image: ghcr.io/stokaro/ptah:<version>
              workingDir: /tmp
              envFrom:
                - secretRef:
                    name: ptah-drift # PTAH_DB_URL, PTAH_SHADOW_DB, WEBHOOK_URL
              env:
                - name: PTAH_MIGRATIONS_DIR
                  value: oci://registry.example.com/acme/app-migrations:production
              command: ["/bin/sh", "-c"]
              args:
                - |
                  status=0
                  ptah migrations drift --format json > report.json || status=$?
                  [ "$status" -eq 0 ] && exit 0
                  [ -s report.json ] || echo "{\"error\":{\"message\":\"status $status and no report\"}}" > report.json
                  wget -q -O /dev/null --header 'Content-Type: application/json' \
                    --post-file report.json "$WEBHOOK_URL"
                  exit "$status"
```

A registry that asks for a login needs a Docker `config.json` in the container.
Mount it from a secret and name its directory in `DOCKER_CONFIG`; see
[OCI registry](../../operate/oci-registry/).

`backoffLimit: 0` keeps a failed Job from running again and sending the message
twice. A missed message looks like a match, so watch the schedule itself too:
alert when the last successful or failed Job is older than the schedule allows.

## When the report cannot decide

A comparison that cannot decide is never reported as a match. The report names
the `stage` and `reason` it stopped at and exits with status 2, when:

- a statement cannot run in the shadow database. For example, PostgreSQL
  accepts `SET search_path` and `SET LOCAL search_path` during a migration,
  but [the replay rules](../../concepts/database-urls-and-dev-databases/#statement-forms-that-fail-closed)
  refuse both. Neither `--trust-replay-sql` nor `--exclude` permits them.
  An exclusion applies only after the history has run.
- the history cannot be replayed: an applied revision whose file is gone, an
  applied file that changed after it ran, a revision that is not cleanly
  applied, or a history that applied a lower version after a higher one. A
  changed file is refused whatever the edit, a comment included, as
  `ptah migrations up` refuses it, because the directory no longer holds what
  the database ran. A history out of order is refused even where
  `ptah migrations up` accepts it, because the report replays versions in
  order and that order is not the one the database ran;
- the shadow database cannot be used: it is the target under another name, it
  is not empty, or the replay of the applied migrations fails on it;
- the database read cannot describe an object the applied migrations create,
  so whether the database holds it is unknown;
- the database holds an object with a setting that no statement changes in
  place, such as the `SQL SECURITY` clause of a ClickHouse materialized view that
  no applied migration states.

Drift found beside an object the report cannot decide on is still drift, and
the report exits with status 1. It lists the object it could not decide on and
says why. No statement settles that reason, also where one creates the object
again for another difference.

## A history the report cannot find

A report that reads the wrong revision table finds no applied migration. Every
object in the database then reads as drift, and the statements drop all of
them, the revision table that does hold the history included. The report
still exits with status 1, and when no applied migration is recorded and the
database holds objects it says so first, in the text report and in
`warnings`.

The likeliest cause is a history recorded in the other revision format: one
written with `--revision-format atlas` and read with the default `ptah`, or the
reverse. The report then reads the other format's revision table where that
format keeps it, and when the table records applied migrations the warning
names it and the `--revision-format` value that reads it:

```text
Warning: the revision table "public"."schema_migrations" records no applied migration, or does not exist, but the atlas-format revision table "atlas_schema_revisions"."atlas_schema_revisions" records 1 applied migration: run the report again with --revision-format atlas; the statements below would drop every object the report compares.
```

Otherwise the warning names the flags to check: `--migrations-table` and
`--migrations-schema` for where the history is, and `--revision-format` for
its format.

## The migration lock

The report holds the migration lock while it reads the history and the
database, so a cooperating runner cannot move the history in between. A runner
that holds the lock makes the report wait. `--migration-lock-timeout` bounds
the wait, and `--migration-lock-name` selects the lock, as on
`ptah migrations up`. DDL from a session that does not take the lock can still
land after the report. The revision state is only read: on a database no
migration ran on, the report creates no revision table, and every migration is
pending.

On Oracle the migration lock is a row in the table `ptah_locks`, beside the
revision table, and taking it writes. The first lock in a schema creates the
table, which needs `CREATE TABLE` (`CREATE ANY TABLE` in a schema another
account owns), and a new lock name adds its row. Where the account may not
create it, a DBA creates the table and grants `SELECT` and `INSERT`; see
[the migration lock on Oracle](../../databases/oracle/#the-migration-lock).

## From `ptah-compat`

`ptah-compat migrate drift` runs this report under the Atlas flag names. It is
off by default: until
[`PTAH_ATLAS_MIGRATE_DRIFT=1`](../../reference/extension-variables/#ptah_atlas_migrate_drift)
is set, it answers as the community CLI does, with the `migrate` group help,
and a flag after it is refused as unknown. Strict mode refuses the variable.

```console
PTAH_ATLAS_MIGRATE_DRIFT=1 ptah-compat migrate drift --env tenants
```

The report reads the Atlas revision table, `atlas_schema_revisions`, and a
directory in the Atlas layout, as `ptah-compat migrate apply` writes them.
If the report finds no applied migration, use `--revisions-schema` for
a history in another schema. For a history in Ptah format, run
`ptah migrations drift` with `--revision-format ptah`.
`--dir` is read relative to the directory that holds `atlas.hcl`, and a
`data.template_dir` directory is read as rendered. `-u`/`--url` is the
database and `--dev-url` the dev database the history replays on. `--exclude`
leaves objects out as [above](#leave-objects-out). `--no-cache` is accepted and
changes nothing, because Ptah keeps no cache of the expected state. The default
output is the text report on this page.

Use `--format '{{ json . }}'` to read one `atlasexec.MigrateDrift` report per
target. You can set the template with `format { migrate { drift = ... } }`
in an environment. The command line takes precedence. The template can
read `.URL`, `.Dir`, `.Mode`, `.Version`, `.Pending`, `.Drifted`,
`.Fingerprint`, `.Cached`, `.Summary`, `.Changes` and `.Error`. Ptah replays
the directory locally, so the mode is `local` and `Cached` is false.
Each change identifies an extra, missing or modified object and lists
the reconciliation statements Ptah can associate with it. The fingerprint
identifies the findings and SQL independently of the connection URL or
the order of the findings.

`--lock-timeout` and `--lock-name` bound and name the migration lock: the
report waits for a `migrate apply` that holds the lock of that name. A blank
`--lock-name` or `PTAH_LOCK_NAME` is refused, as `migrate apply` refuses it. On
an engine with no advisory lock, such as SQLite, the report takes no lock under
that name and prints a note on standard error that says so, as `migrate apply`
does; the native `--migration-lock-name` is refused there. `--skip-lock` is
refused, because the history is read under the migration lock.
`--skip-lock=false` and `PTAH_SKIP_LOCK=false` ask for that lock, and are
accepted.

In `atlas.hcl`, Ptah also refuses `migration { skip_lock = true }`.
`skip_lock = false` asks for the lock the report takes, and is accepted. A
`skip_lock` the targets of an env disagree on is refused.

`migration { lock_name = ... }` supplies the lock name for each target.
An explicit `--lock-name` or `PTAH_LOCK_NAME` overrides that setting.

An env with `for_each` is reported target by target, as in
[Report every target of an env](#report-every-target-of-an-env), and each target
takes its own `url`, `dev` and migration `dir`. `--dir` names one directory for
every target. This surface forwards the `migration` block's `format`,
`revisions_schema` and `lock_timeout` once for the run, so they must be the
same on every target or be given as a flag. `--url` or `PTAH_URL` over such an
env is refused, because it would point every target at one database; leave both
unset to report each target. The variables of the native flags, such as
`PTAH_DB_URL` and `PTAH_SHADOW_DB`, are not read here.

With text output the exit codes match `ptah migrations drift`. The status is
0 when every database matches its history, 1 when one differs and every
target could be compared, and 2 when the command could not decide.
A lock failure, a comparison error or a refused setting gives status 2.

With a template, a completed set of reports with a target error exits 1.
This lets `atlasexec` read every report. Check `Error` before `Drifted`.
An invalid template fails with status 2. In either output mode an interrupted
run exits 130 for SIGINT and 143 for SIGTERM.

## What it does not cover

`ptah schema drift` answers a different question: whether a database matches a
declared desired schema. `ptah migrations drift` asks whether it matches the
history it claims to have run.
