---
title: Atlas-compatible commands
description: Per-command status for every ptah-compat verb, with Atlas differences and known gaps.
type: reference
audience:
  - "all-users"
readerQuestion: "Which Atlas-compatible commands are implemented, limited, or unavailable?"
goal: "Determine which Atlas-compatible commands are implemented, limited, or unavailable."
sourceOfTruth:
  - "internal/cli/atlas"
  - "internal/cmdref"
generated: false
overlaps:
  - "/reference/command-flags/"
  - "/reference/native-commands/"
disposition: keep
---

The Atlas-compatible reference records what each `ptah-compat <command>` does,
where it differs from Atlas, and which inputs fail explicitly. Usage, flags,
and worked examples live on
[Atlas migrate commands](../../atlas/migrate-commands/) and
[Atlas schema commands](../../atlas/schema-commands/); the surfaces and
translation model are on the
[Atlas compatibility overview](../../atlas/overview/). Native verbs are on
[Native commands](../native-commands/).

The Atlas-compatible commands are hosted by the separate `ptah-compat` binary,
a drop-in replacement for scripts that need Atlas-style root commands; the main
`ptah` binary has no Atlas command paths. The invocations on this page are
written as `ptah-compat <command> ...`, the name the binary ships under. Each
verb section names its native `ptah` twin.

## Every Atlas-compatible command

The index below is generated from the `ptah-compat` command tree, so it names
every command path the binary answers to and no path it does not. Rows are
sorted, which keeps a namespace's verbs together, and the **What it does**
cell is the command's own one-line description. What each verb does in full,
and where it differs from Atlas, is the section for that verb further down;
`version`, `license` and `completion` are under
[Utility commands](#utility-commands).

A row marked `group` is a namespace rather than an operation. `ptah-compat
help` and the four `ptah-compat completion` shells have rows because the
shipped binary answers to them; `__complete` and `__completeNoDesc` ship too,
and no walk of the tree reaches them, so they are named here rather than
listed.

<div class="ptah-reference-filter" data-mode="next-table">
  <label for="atlas-command-filter">Filter commands <input id="atlas-command-filter" type="search" placeholder="migrate apply, schema diff…" /></label>
  <p data-ptah-filter-status role="status" aria-live="polite"></p>
</div>

<!-- BEGIN GENERATED COMPAT COMMANDS -->
| Command | What it does | Notes |
| --- | --- | --- |
| `ptah-compat completion` | Generate the autocompletion script for the specified shell | group |
| `ptah-compat completion bash` | Generate the autocompletion script for bash | — |
| `ptah-compat completion fish` | Generate the autocompletion script for fish | — |
| `ptah-compat completion powershell` | Generate the autocompletion script for powershell | — |
| `ptah-compat completion zsh` | Generate the autocompletion script for zsh | — |
| `ptah-compat help` | Help about any command | — |
| `ptah-compat license` | Print license information | — |
| `ptah-compat migrate` | Atlas migrate commands | group |
| `ptah-compat migrate apply` | Apply pending migrations | — |
| `ptah-compat migrate checkpoint` | Squash migration history into a cumulative-schema checkpoint | — |
| `ptah-compat migrate diff` | Compute migration diff against a desired schema | — |
| `ptah-compat migrate down` | Roll back migrations | — |
| `ptah-compat migrate drift` | Report drift between a database and its applied migration history | hidden |
| `ptah-compat migrate edit` | Edit a migration file and update the directory checksum | — |
| `ptah-compat migrate hash` | Write or update the migration directory checksum | — |
| `ptah-compat migrate import` | Import migrations from another tool | — |
| `ptah-compat migrate lint` | Lint migration files | — |
| `ptah-compat migrate ls` | List the migration files in the directory | — |
| `ptah-compat migrate new` | Create a new migration file | — |
| `ptah-compat migrate push` | Publish a migration directory to its configured repository | — |
| `ptah-compat migrate rebase` | Move migrations to the end of history and update the directory checksum | — |
| `ptah-compat migrate rm` | Remove a migration file and update the directory checksum | — |
| `ptah-compat migrate set` | Set migration revision state | — |
| `ptah-compat migrate show` | Print the contents of one or more migration files | — |
| `ptah-compat migrate status` | Show migration status | — |
| `ptah-compat migrate test` | Run declarative migration tests against a dev database | — |
| `ptah-compat migrate validate` | Validate migration directory integrity | — |
| `ptah-compat schema` | Atlas schema commands | group |
| `ptah-compat schema apply` | Apply a desired schema to a database | — |
| `ptah-compat schema clean` | Clean database schema objects | — |
| `ptah-compat schema diff` | Diff desired schema against another schema | — |
| `ptah-compat schema fmt` | Format schema files | — |
| `ptah-compat schema inspect` | Inspect a database schema | — |
| `ptah-compat schema lint` | Check naming and custom rules over the desired schema | — |
| `ptah-compat schema plan` | Plan a declarative migration for a schema transition | group |
| `ptah-compat schema plan approve` | Approve a plan in a remote registry | — |
| `ptah-compat schema plan lint` | Run analysis (migration linting) on a plan file | — |
| `ptah-compat schema plan list` | List plans in a remote registry | — |
| `ptah-compat schema plan new` | Create a new plan file for the schema transition | — |
| `ptah-compat schema plan pull` | Pull a plan from a remote registry | — |
| `ptah-compat schema plan push` | Push a plan to a remote registry | — |
| `ptah-compat schema plan rm` | Remove a plan from a remote registry | — |
| `ptah-compat schema plan test` | Run schema plan tests | — |
| `ptah-compat schema plan validate` | Validate a plan file against the schema transition | — |
| `ptah-compat schema push` | Publish the desired schema to its configured repository | — |
| `ptah-compat schema stats` | Schema statistics | group |
| `ptah-compat schema stats inspect` | Count the objects in a live schema and emit them as OpenMetrics | — |
| `ptah-compat schema test` | Run declarative schema tests against a dev database | — |
| `ptah-compat schema validate` | Report structural problems in a desired schema without a database | — |
| `ptah-compat script` | Run a declared data operation | group |
| `ptah-compat script exec` | Run a declared exec script | — |
| `ptah-compat script loop` | Run a declared loop script | — |
| `ptah-compat script push` | Publish script files to their configured repository | — |
| `ptah-compat script query` | Run a declared query script | — |
| `ptah-compat script test` | Run script tests against a dev database | — |
| `ptah-compat security` | Security checks of connected databases | group, hidden |
| `ptah-compat security scan` | Report known server vulnerabilities of connected databases | — |
| `ptah-compat tool` | Tools for working with databases | group |
| `ptah-compat tool docker` | Start a named database container and print its URL | group |
| `ptah-compat tool docker kill` | Remove a database container that tool docker started, with its data | — |
| `ptah-compat version` | Print Ptah version information | — |
<!-- END GENERATED COMPAT COMMANDS -->

## Utility commands

`ptah-compat version` prints Ptah build information.

`ptah-compat license` prints Ptah's MIT license and the license-clean Atlas
compatibility notice.

`ptah-compat completion <shell>` generates completion output for the
Atlas-compatible command tree under the invoked executable name, so an
installation renamed for a drop-in completes under the name it was invoked as.
The [Atlas compatibility overview](../../atlas/overview/) documents that
rename.

## Push receipts

On `migrate push`, `schema push` and `script push`, pass `--format '{{ json . }}'`
to write one JSON document after publication. The template accepts the report
functions, including `upper`. `URL` pins the artifact by digest. `Slug` and
`Name` identify the repository. `Link` is empty because an OCI registry
offers no standard artifact page. `Tag`, `Digest` and `Version` identify the
published content. `script push` has no `Slug` and no `Version`. Its `Files` counts
the published files, and `Backups` lists the backup repositories.

## Script commands

`ptah-compat script query`, `script exec` and `script loop` run one `script`
block against `--url`. Repeat `--file` for local paths, `file://` URLs or
directories of `.script.hcl` files. Use `--env` and optionally `--config`
to read the environment's `url` and `script.src`. Explicit options take
precedence. `--run` is a regular expression. Atlas runs every match. Ptah
requires exactly one matching script of the requested kind to prevent an
unintended write. Use `--var name=value` for inputs, `-q` for quiet mode
and `--format '{{ json . }}'` for a structured report. Strict mode removes
the group.

`script push` publishes script files, so that a job runs them by name and carries
no copy of them:

```bash
ptah-compat script push --env prod --file file://scripts db-monitors
ptah-compat script query --env prod --file atlas://db-monitors --run '^pending_orders$'
```

The `repo` block of the env's `script` block says where the repository is kept. Its
`url` is an `oci://` or `ecr://` registry or a bucket, `backup` lists mirrors, and
`name` is the repository that a push without an argument writes:

```hcl
env "prod" {
  url = getenv("DATABASE_URL")
  script {
    src = "file://scripts"
    repo {
      name = "db-monitors"
      url  = "oci://ghcr.io/acme"
    }
  }
}
```

Without a `url`, the repository is beneath `PTAH_ATLAS_REGISTRY`. A push writes the
tag in its argument, such as `db-monitors:v2`, or `latest`. A published file keeps
its base name, so two files with one base name are refused. It is published as it is
written, with its literals and the defaults of its variables, so give a secret to the run
with `--var` and not to the file. `--file` and
`script.src` also accept an `oci://`, `ecr://`, `s3://`, `gs://` or `azureblob://`
reference, and refuse an artifact that holds a migration directory or a desired
schema.

Ptah rejects unknown attributes and nested blocks with the file and line
before connecting. Put `expect_rows` on an `exec` step and `use` or an inline
`mask` on a `query` step. Both `expect_rows` and `keep_right` take
nonnegative whole numbers. ClickHouse and YDB do not report the affected
row count. On those engines Ptah refuses a script with `expect_rows` before
it runs any step, including an iterator.

A query writes its header and rows as CSV by default. Set `format = CSV`
to omit the header or `format = TABLE` for a table. An `output` step writes its
message to standard output in step order, even with `--quiet`. Omit
`output` steps if a program reads the rows as a single CSV file.

A query script accepts one read-only `SELECT` per query step. It uses the
same static checks and isolated sessions as migration assertions. Providers
validate queries on their read-only statement handle. On engines without a
read-only mode, use a read-only account. Static checks cannot prove the
effects of stored functions.

An exec script opens one transaction. A loop opens one per batch. MySQL
and MariaDB can commit before DDL. ClickHouse cannot undo statements.
If a rollback cannot guarantee that a failed script or batch left nothing
behind, the error names the attempted steps. Check their effects before
retrying, including a step that missed `expect_rows`.

Each `columns` entry in a script mask matches a result column by name or glob
without regard to case. For example, `*_enc` matches `phone_enc`. Ptah rejects
invalid patterns before connecting. If any entry matches no column, the query
fails before it prints rows.

A `condition` reads the first column of the first row. A nonzero number,
including a decimal sent as text, is true. The text values `true`, `t`, `yes`,
`y` and `on` are true regardless of case. Zero, `false`, `f`, `no`, `n`, `off`
and an empty result are false. `NULL` or an unreadable value fails the command.

Use `variable` and `locals` for parameters, `assert` for a required result
and `check` for a named check. A failed assertion in a transaction rolls
back the exec script or the current loop batch. Earlier batches stay
committed. A loop's `do` block can use a keyset iterator, a range, or no
iterator. A keyset stops on an empty page and rejects a repeated cursor.
Use `break`, `continue` and `log` inside the batch. A `policy` can set
`schedule` limits and delays and ramp the page size. Script and query
masks accept bare method names. Ptah rejects mask groups, `http`, `sleep`,
`pause_when` and transaction mode overrides.

Run `ptah-compat script test --env ci --run items` to execute
`test "script" "items"` on the dev database. Use `--dev-url` to select
it explicitly. Schema, migration, plan and script cases can call a script
on the same connection as the other steps. For example, after seeding rows:

```hcl
script "query" {
  file   = "items.script.hcl"
  run    = "^count$"
  vars   = { id = 1 }
  output = "1"
}
```

Compare the output with `output` or a regular expression in `match`. Use
`error` to require a matching execution failure. The same step is available
to native database tests.

## Security commands

`ptah-compat security scan` runs the
[server vulnerability scan](../../operate/vulnerability-scan/#from-ptah-compat)
against each `-u`/`--url`, and reads an `atlas.hcl` environment's `url` under
`--env`. The env's `url` outranks the native `PTAH_DB_URL`, which names the
database only when no flag, `PTAH_URL` or env does. `--fail-on` and
`--min-severity` take the levels `NORMAL`, `ELEVATED`, `HIGH` and `CRITICAL`, and
`--ignore` takes an advisory ID. Without `--fail-on`, findings do not fail the run.
The group is hidden and off by default: until
[`PTAH_ATLAS_SECURITY_SCAN=1`](../extension-variables/#ptah_atlas_security_scan)
is set, every spelling of `security` is the unknown command the community CLI
reports, `help security` prints the root's help, and shell completion offers
neither the group nor its flags. Strict mode removes the group and refuses the
variable.

### Placeholder arguments

A statement takes its values through `args`, one element per placeholder, in
the order written. The SQL uses the driver's own placeholder: `?` on SQLite and
the MySQL family, `$1` on the PostgreSQL family, and `$p1` on YDB.

A constant binds as its own type. A whole number binds as a 64-bit integer,
signed or unsigned, any other number as a float, a string as a string, and
`true` or `false` as a boolean. A constant that none of these holds exactly,
such as `12345678901234567.0001`, is refused. An engine that types its
parameters, such as YDB, refuses a number bound as text.

What an element may read depends on where it is written:

| Where | What an element reads |
| --- | --- |
| A step of a `query` or `exec` script, and the iterator's `init` | Constants, `var`, `local` and values from earlier named queries such as `query.ids.rows[*].id`. |
| The iterator's `next` | `cursor.<col>`, the last row of the previous page. |
| A step inside a loop's `do` | `iterator.keyset.cursor.<col>`, the last row of the page; `iterator.keyset.batch[*].<col>`, the page as a list; `self.index`, the 0-based iteration. |

A list fills no placeholder by itself, so bind the page through `jsonencode`
and read it in SQL, as SQLite's `json_each` does. `length` counts it. These are
the only two functions an element may call.

An element that only names a column, such as `cursor.id` or
`iterator.keyset.batch[0].id`, binds the value the database returned, so it
compares equal to the row it was read from. A number or a boolean in a column
declared `string` binds as its text, so that it also fits a text column. It
stays a number on SQLite and on an engine a provider serves, and for a MySQL or
MariaDB `BIT`.

Each page is read in a transaction of its own, which commits only when the page
can be bound. An iterator query that writes, such as `DELETE ... RETURNING`,
runs once per page, and a page that stops the loop keeps its rows. On
PostgreSQL, a `CALL` or a `DO` runs outside that transaction, since either can
commit.

Any other element computes its value from the declared types. The loop stops
before the body runs when such an element reads a value the computation would
change:

- text that is not in Unicode Normalization Form C, or bytes that are not UTF-8;
- a number with more digits than an expression keeps, NaN, or an infinity;
- a result that no integer or float holds exactly, computed from a decimal that
  a float does not hold.

On SQLite, a date or time column is bound as the text it stores. To do that,
the loop reads a page with such a column a second time. A query it cannot read
twice, such as one that writes or holds more than one statement, has to select
the column with `CAST(... AS TEXT)` to bind it. On Oracle, a time value is
bound as a `DATE` or a `TIMESTAMP` as its column is, and an interval is
refused.

```hcl
script "loop" "mark" {
  iterator "keyset" {
    cursor {
      id = int
    }
    init {
      sql = "SELECT id FROM items ORDER BY id LIMIT 100"
    }
    next {
      sql  = "SELECT id FROM items WHERE id > ? ORDER BY id LIMIT 100"
      args = [cursor.id]
    }
  }
  do {
    exec "mark" {
      sql  = "UPDATE items SET done = 1 WHERE id IN (SELECT value FROM json_each(?))"
      args = [jsonencode(iterator.keyset.batch[*].id)]
    }
  }
}
```

The `cursor` and `batch` blocks declare each column with a type: `int`,
`number`, `string` or `bool`. `batch` is optional and defaults to the cursor's
columns. A column is matched to the query result by name, so alias an
expression in the `SELECT`. A page that lacks a declared column, or carries it
as another type, stops the loop with an error that names the column.

The script is refused before it connects when an element names something its
place cannot read. The refused forms include:

- the bare `cursor.<col>` inside `do`;
- a column the `cursor` or `batch` block does not declare;
- a list bound to one placeholder;
- `null`;
- a function other than `jsonencode` and `length`.

## Commands strict mode removes

`PTAH_ATLAS_STRICT_COMPAT=1` selects a separate Atlas Community Edition policy,
which constructs a smaller command tree before dispatch. The
[Atlas compatibility overview](../../atlas/overview/) states what that selector
is for and what else it narrows. The table below describes how the command
line responds to a path that strict mode removes.

- **refused** — The command stays registered but hidden. Its error names
  the requested path.
- **refused by its group** — The group rejects the command. The message names
  the group and omits the requested verb.
- **absorbed by the group** — The parent group runs in place of the missing
  command.
- **unknown command** — The root command reports the first segment it
  cannot resolve.

Check the output as well as the exit code. In strict mode, `ptah-compat
migrate drift`, `ptah-compat migrate ls`, `ptah-compat migrate show` and
`ptah-compat schema lint` can print their parent group's help and exit `0`.
Without arguments, the group writes help to standard output and leaves
standard error empty. Leave `PTAH_ATLAS_STRICT_COMPAT` unset to run these
commands.

A real invocation usually carries a flag, and that one fails:

```text
$ PTAH_ATLAS_STRICT_COMPAT=1 ptah-compat migrate ls --dir file://migrations
Error: unknown flag: --dir
```

The message is about a flag, for a verb that is not there, and it exits `1`.

The fourth class names only the first segment it could not resolve, so the
sub-verb never appears:

```text
$ PTAH_ATLAS_STRICT_COMPAT=1 ptah-compat script query
Error: unknown command "script" for "atlas"
```

The name in that message is the one the binary reports itself under rather than
the file name it was installed as.

<!-- BEGIN GENERATED STRICT COMPAT CLASSIFICATION -->
<div class="ptah-wide-table">

| Command | Under `PTAH_ATLAS_STRICT_COMPAT=1` | Exit | Stream | The answer names |
| --- | --- | --- | --- | --- |
| `ptah-compat migrate checkpoint` | refused | `1` | stderr | `ptah-compat migrate checkpoint` |
| `ptah-compat migrate down` | refused | `1` | stderr | `ptah-compat migrate down` |
| `ptah-compat migrate drift` | absorbed by the group | `0` | stdout | `ptah-compat migrate` |
| `ptah-compat migrate edit` | refused | `1` | stderr | `ptah-compat migrate edit` |
| `ptah-compat migrate ls` | absorbed by the group | `0` | stdout | `ptah-compat migrate` |
| `ptah-compat migrate push` | refused | `1` | stderr | `ptah-compat migrate push` |
| `ptah-compat migrate rebase` | refused | `1` | stderr | `ptah-compat migrate rebase` |
| `ptah-compat migrate rm` | refused | `1` | stderr | `ptah-compat migrate rm` |
| `ptah-compat migrate show` | absorbed by the group | `0` | stdout | `ptah-compat migrate` |
| `ptah-compat migrate test` | refused | `1` | stderr | `ptah-compat migrate test` |
| `ptah-compat schema lint` | absorbed by the group | `0` | stdout | `ptah-compat schema` |
| `ptah-compat schema plan` | refused | `1` | stderr | `ptah-compat schema plan` |
| `ptah-compat schema plan approve` | refused by its group | `1` | stderr | `ptah-compat schema plan` |
| `ptah-compat schema plan lint` | refused by its group | `1` | stderr | `ptah-compat schema plan` |
| `ptah-compat schema plan list` | refused by its group | `1` | stderr | `ptah-compat schema plan` |
| `ptah-compat schema plan new` | refused by its group | `1` | stderr | `ptah-compat schema plan` |
| `ptah-compat schema plan pull` | refused by its group | `1` | stderr | `ptah-compat schema plan` |
| `ptah-compat schema plan push` | refused by its group | `1` | stderr | `ptah-compat schema plan` |
| `ptah-compat schema plan rm` | refused by its group | `1` | stderr | `ptah-compat schema plan` |
| `ptah-compat schema plan test` | refused by its group | `1` | stderr | `ptah-compat schema plan` |
| `ptah-compat schema plan validate` | refused by its group | `1` | stderr | `ptah-compat schema plan` |
| `ptah-compat schema push` | refused | `1` | stderr | `ptah-compat schema push` |
| `ptah-compat schema stats` | refused | `1` | stderr | `ptah-compat schema stats` |
| `ptah-compat schema stats inspect` | refused by its group | `1` | stderr | `ptah-compat schema stats` |
| `ptah-compat schema test` | refused | `1` | stderr | `ptah-compat schema test` |
| `ptah-compat schema validate` | refused | `1` | stderr | `ptah-compat schema validate` |
| `ptah-compat script` | unknown command | `1` | stderr | `ptah-compat script` |
| `ptah-compat script exec` | unknown command | `1` | stderr | `ptah-compat script` |
| `ptah-compat script loop` | unknown command | `1` | stderr | `ptah-compat script` |
| `ptah-compat script push` | unknown command | `1` | stderr | `ptah-compat script` |
| `ptah-compat script query` | unknown command | `1` | stderr | `ptah-compat script` |
| `ptah-compat script test` | unknown command | `1` | stderr | `ptah-compat script` |
| `ptah-compat security` | unknown command | `1` | stderr | `ptah-compat security` |
| `ptah-compat security scan` | unknown command | `1` | stderr | `ptah-compat security` |
| `ptah-compat tool` | unknown command | `1` | stderr | `ptah-compat tool` |
| `ptah-compat tool docker` | unknown command | `1` | stderr | `ptah-compat tool` |
| `ptah-compat tool docker kill` | unknown command | `1` | stderr | `ptah-compat tool` |

</div>

<!-- END GENERATED STRICT COMPAT CLASSIFICATION -->

## Migrate commands

The hidden `--log` alias selects the same template as `--format` on
`migrate apply`, `migrate lint`, `migrate status`, `schema apply` and
`schema inspect`. Passing both flags is an error. The alias also works in
strict mode.

### `ptah-compat migrate apply`

The hidden `--context` flag takes Atlas deployment metadata as a JSON
object. With `--env`, Ptah validates the JSON. Local runs send no metadata
to a cloud report.

Applies Atlas-format migration directories with Atlas-compatible apply flags
and Atlas revision bookkeeping by default. With `--env`, reads `env.url`,
`migration`, and `format.migrate.apply` from `atlas.hcl`.

Executes every Atlas OSS directory format selected by `migration.format` or a
`?format=` directory URL query; non-`atlas` formats are converted in memory to
up-only migrations. A report names each converted file as the directory holds
it, so a golang-migrate file is `2_b.up.sql` in `--format` output and in the
out-of-order refusal.

The positional amount is a base-10 integer of at least `1`, and `--baseline`
names a file by the version its name spells or by the number of that version. Both
are refused with the pinned community binary's lines, such as
`cannot apply '0' migration files` and `baseline version "7" not found`. The second
one goes on with the versions the directory holds.

Honors the `-- atlas:checkpoint` file directive: a fresh database applies
only the latest checkpoint plus post-checkpoint migrations, and a database
that already applied pre-checkpoint history silently skips the checkpoint,
matching measured Atlas behavior.

**Fails before the target database is opened:** unknown formats, two Flyway
files with the same exact revision identity, goose/dbmate files missing their
up directive, colliding versions, an Atlas directory that fails `atlas.sum` verification, and
an Atlas directory that carries no `atlas.sum` at all while holding at least one
top-level `.sql` file — both checksum refusals are byte-identical to
`ptah-compat migrate validate` and nothing is applied. A directory with no
top-level `.sql` file reports `No migration files to execute` and exits `0`.

Direct Flyway apply records each source version token byte for byte, including
dotted, dot-prefixed, padded, nonnumeric, baseline, token-ending-`R`, and empty
repeatable tokens. `--baseline` and the extended `--to-version` address those
exact tokens; the numeric projection controls execution order only. One
repeatable migration can own the empty token and remains settled after its body
is edited and rehashed. Two repeatables collide and are refused before the
target opens. Applied opaque history remains readable after its source file is
removed, without recreating pending work; its exact token still protects
source order. The known `.atlas_cloud_identifier` bookkeeping row remains
metadata rather than becoming a migration.

In `--format '{{ json . }}'` output, an exact empty current or target identity
is emitted as an explicit empty `Current` or `Target` member. Pending and
applied file records likewise keep an explicit empty `Version`. A genuinely
absent current or target state omits that member.

The revision table must distinguish every exact source token under its
configured version collation. Ptah-created MySQL and MariaDB tables use
`utf8mb4_bin`, and SQL Server tables use `Latin1_General_100_BIN2`. An existing
table whose collation aliases two covered tokens, such as `A` and `a`, is
refused before migration SQL runs rather than applying one body and failing on
the second primary-key write.

Atlas CE accepts a Ptah-written exact-token history, and Ptah continues a
CE-written one. Each side records a different per-revision checksum:

- CE stores the source directory's `atlas.sum` h1.
- Ptah stores the digest of the migration body.

Ptah accepts either when verifying a row, so an existing CE-managed Flyway
database needs no `migrate set` or revision-table rewrite before Ptah applies
the next migration. Ptah keeps writing its own encoding for rows it adds,
because an `atlas.sum` h1 chains over every preceding file and a history keyed
on it stops verifying whenever an unrelated migration is inserted ahead of it.
A file edited after it was applied is still refused, since neither checksum
matches bytes that changed.

A
same-token `V2`/`B2` row is also refused when CE's ordinary applied type cannot
prove which byte-identical source ran; Ptah's own executed-baseline marker still
renders as `applied` and does not create `--baseline` boundary semantics. A
successful explicit `--baseline 2` that selects `B2` writes the ordinary
baseline type plus a durable source-baseline marker, settling that exact
identity on this and later runs. Baselining `V2` does not authorize a `B2`
introduced later with the same token. A Ptah `migrate set` of an executed
baseline renders as `manually set` while retaining a separate settled-baseline
marker; CE can still read the row.

The scan is top-level-only, matching what `atlas.sum` covers and what Atlas CE
reads. A `.sql` file in a subdirectory, or a top-level `.SQL`, is not a
migration and is not executed; each one is named on stderr as declined, which
Atlas CE does not do — see [#976](https://github.com/stokaro/ptah/issues/976).

A leading `-- atlas:txmode file` or `-- atlas:txmode none` header overrides
global `file` or `none` for that migration. File-level `all`, unknown values,
duplicates, and explicit file modes under global `all` fail before the affected
body or revision row changes. The directive belongs to the initial line-comment
header; a blank line after the header is accepted but not required. Txtar
`migration.sql` and `down.sql` sections carry independent modes; a mode before
the `-- atlas:txtar` marker is rejected as an unsafe archive classification.

Directories in an external tool's format are gated on the `atlas.sum` the source
directory carries, verified before the source layout is parsed and before the
database is opened. The covered file set is Atlas's for that layout, so a
golang-migrate down file and a Flyway undo file are not covered, and a layout
that carries no `atlas.sum` and whose covered set is empty is not a checksum
error. What executes is what the verified checksum covers, for every layout.

**Rejected on this verb, matching Atlas OSS:** `--dir-format`.

`--to-version` bounds the run at a migration version: every pending migration up
to and including it runs, and nothing above it does. The bound is enforced where
the apply plan is built, inside the migration lock, so a concurrent writer
cannot turn it into a different set of migrations; a version the directory does
not carry is refused rather than rounded to a neighbor, and the bound cannot be
combined with the amount argument, because the two select different prefixes and
neither outranks the other. The pinned community binary does not register the
flag — Atlas's published CLI reference does, which is what makes this a
Pro-surface addition rather than a CE parity row.

```bash
ptah-compat migrate apply --url "$DB" --dir file://migrations --to-version 20240101000002
```

Migrator warnings follow `PTAH_LOG_FORMAT` and `PTAH_LOG_LEVEL` on
`migrate apply`. Set `PTAH_LOG_FORMAT=json` for JSON records on stderr.
`PTAH_LOG_LEVEL=error` hides warnings.

The `migration` block in `atlas.hcl` supplies `lock_name` and `skip_lock`
as defaults for `migrate apply`. For `for_each`, each target can name its
own lock. A flag overrides the corresponding setting. A lock name and
`skip_lock = true` conflict.

**`--lock-name`** replaces the name of the session advisory lock that
serializes migration runs (`ptah_migrate` by default). Runs serialize only
against other runs naming the same lock. A lock another process holds makes the
run wait, bounded by `--lock-timeout` (a duration, `10s` by default; zero or a
negative value does not wait, as on Atlas); an elapsed timeout fails the run
before any migration executes. An empty `--lock-name` is refused rather than
silently falling back to the default. On a dialect with no advisory-lock
semantics the run prints a stderr note naming the lock it did not acquire.

**`--skip-lock`** takes no lock at all, so a lock another process holds is
ignored rather than waited on and concurrent runs can interleave. It cannot be
combined with `--lock-name`.

Pre-migration checks — `-- +ptah check` directives and Atlas txtar
`checks.sql` / `checks/*.sql` sections — are enforced here as they are natively.
Atlas registers no `--skip-checks` on `migrate apply` (measured: CE v1.2.0
answers with `unknown flag`, and Atlas's own help surface registers it only
on `migrate down`), so the emergency bypass is the `PTAH_SKIP_CHECKS`
environment variable rather than a flag this surface must not grow:

```bash
PTAH_SKIP_CHECKS=1 ptah-compat migrate apply --url "$DB" --dir file://migrations
```

It reads like every other boolean `PTAH_*` variable — unset enforces the checks,
a valid boolean is honored, and anything else, an exported empty value included,
fails the run before a migration is applied. It warns on stderr while active and
bypasses checks only: `atlas.sum` verification and revision bookkeeping are
unaffected. See
[Pre-migration checks](../../versioned/integrity-and-safety/) and
[Boolean environment variables](../configuration/#boolean-environment-variables).

What the server said about a failed statement, such as the DETAIL that names
the key a foreign key refused, is behind the `PTAH_SERVER_DETAILS` variable for
the same reason. It is the variable native `ptah migrations up --server-details`
reads:

```bash
PTAH_SERVER_DETAILS=1 ptah-compat migrate apply --url "$DB" --dir file://migrations
```

The details follow the error line on stderr. With `--format` the template's
output stays as it is, since it has no field for them, and the details go to
stderr. They name the file as the directory holds it. Only a server that speaks
the PostgreSQL protocol sends them. They may contain application data, so leave
the variable unset where logs are published.
[What the server said](../../versioned/apply/#what-the-server-said) lists the
fields and what is taken out of them. The variable reads like every other
boolean `PTAH_*` variable, changes no exit code, and is refused when set to true
under `PTAH_ATLAS_STRICT_COMPAT=1`.

[`PTAH_ATLAS_REPEATABLE_MIGRATIONS=1`](../extension-variables/#ptah_atlas_repeatable_migrations)
runs `R__<identity>.sql` as a repeatable migration, again whenever it changes,
where the default runs it once as the version `R`. Unset over a database whose
record of repeatable migrations holds a row, the verb refuses before anything
runs. `PTAH_ATLAS_STRICT_COMPAT=1` refuses the enabled value.

Native twin: [`ptah migrations up`](../native-commands/).

### `ptah-compat migrate status`

Reports Atlas-format migration status with Atlas revision-table metadata and
Atlas-format migration directories by default. Supports `--dir-format atlas`,
`--revisions-schema`, and Atlas Go-template `--format` output over `.Env`,
`.Available`, `.Applied`, `.Pending`, `.Current`, `.Next`, `.Status`, and — on
a half-applied migration — `.Count`, `.Total`, `.SQL`, and `.Error`.

For a direct Flyway directory, available, applied, pending, current, and next
versions use the exact source tokens. Numeric keys remain internal ordering
values and never replace those identities in the report. Current follows the
pinned binary's textual maximum over applied source tokens; numeric high-water
continues to govern execution internally. In JSON templates, a present empty
current identity and each empty file or revision identity remain explicit
empty members rather than disappearing through `omitempty`.

The default (no `--format`) report mirrors the Atlas shape, because this is the
verb pipelines parse:

```text
Migration Status: PENDING
  -- Current Version: No migration applied yet
  -- Next Version:    20260721120000
  -- Executed Files:  0
  -- Pending Files:   2
```

`Executed Files` counts revision rows and `Pending Files` counts directory files
not yet recorded. A half-applied migration annotates the first three lines
(`(1 statements applied)`, `(1 statements left)`, `(last one partially)`) and
adds a `Last migration attempt had errors:` block naming the failing statement.

Under [`PTAH_ATLAS_REPEATABLE_MIGRATIONS=1`](../extension-variables/#ptah_atlas_repeatable_migrations)
the report adds a `Repeatable Migrations` block after the Atlas-shaped part, and
a JSON template a `Repeatables` key, only when there is repeatable work. Unset over a
database whose record of repeatable migrations holds a row, the verb refuses.
`PTAH_ATLAS_STRICT_COMPAT=1` refuses the enabled value.

Native twin: [`ptah migrations status`](../native-commands/), which keeps its
own block — only the compatibility surface is a contract with an existing
pipeline.

### `ptah-compat migrate hash`

The deprecated `--force` flag prints a warning and has no effect on hashing.

Writes `atlas.sum` for the migration directory. `--dir-format` defaults to
`atlas`, so the compatibility path writes `atlas.sum` by default, and the
atlas layout forwards to `ptah migrations hash`. A successful compatibility
hash is silent, matching Atlas CE; inspect or commit the resulting `atlas.sum`
instead of relying on a progress message.

When `migration.dir` is a `data.template_dir` URL, the checksum belongs to the
immutable rendered view. The command remains silent and does not create an
`atlas.sum` beside the source templates.

### `ptah-compat migrate validate`

Silently verifies `atlas.sum` on success. Missing or mismatched checksum files
use Atlas-compatible exit-1 stdout/stderr diagnostics, and `--dev-url` cleans
the dev database and replays the migration directory to validate SQL
execution. Native `ptah migrations validate` keeps its own banner and exit
contract.

A `data.template_dir` URL is validated through its rendered snapshot; the
source templates are not modified.

### `ptah-compat migrate ls`

Lists the migration files the directory holds, oldest version first, one file
per line. `-s/--short` collapses each migration to its version, dropping the
description and the `.sql` suffix, and `-l/--latest` keeps only the newest
migration. No database is contacted and none of the SQL is executed.

The directory is verified against its `atlas.sum` before anything is listed, and
a directory carrying no `atlas.sum` is refused. An empty directory is not: there
is nothing to verify and nothing to list, so it exits 0 having printed nothing.

Native twin: [`ptah migrations ls`](../native-commands/), which defaults to
Ptah's own layout, offers `--dir-format`, and runs the checksum gate only under
`--verify-sum` — it is a read-only verb, so it describes a directory that has
drifted instead of refusing to.

### `ptah-compat migrate show`

Prints the SQL of each named migration, exactly as it sits on disk. A migration
is named by version or by file name, the positional is repeatable, and the
bodies are printed in the order named, separated by a blank line, with a
migration named twice printed once. Every named migration is located before any
of it is printed, so a run naming one migration that is not there prints
nothing.

The same `atlas.sum` gate as `ls` applies, for the same reason.

Native twin: [`ptah migrations show`](../native-commands/), which takes the
version on a repeatable `--version` flag rather than a positional and adds
`--direction` to select which half of a reversible Ptah pair is printed.

### Source directory layouts on the verbs that read a directory

`apply`, `diff`, `hash`, `lint`, `new`, `set`, `status` and `validate`
accept a layout query such as `?format=goose` in either `--dir` or
`migration.dir` in `atlas.hcl`. The project path stays inside its
project directory. `ls` and `show` always read the Atlas layout.

Both of these commands select Goose and produce the same `atlas.sum`.

```bash
ptah-compat migrate hash --dir "file://migrations?format=goose"
ptah-compat migrate hash --dir file://migrations --dir-format goose
```

Accepted values are `atlas` (the default), `golang-migrate`, `goose`, `flyway`,
`liquibase`, and `dbmate`. `migration.format` in `atlas.hcl` selects the same
thing under `--env`. When the query and the flag disagree, the query wins: an
empty `?format=` selects the atlas layout whatever the flag says.

Each layout covers a different set of source files, matching Atlas:

| Layout | Files the checksum covers |
| --- | --- |
| `atlas`, `goose`, `liquibase`, `dbmate` | every top-level `*.sql`, ordered by name |
| `golang-migrate` | every top-level `*.up.sql`. The down file of a pair is not covered, so editing it is invisible to `validate` |
| `flyway` | the whole tree: `V` and `B` files, then `R` repeatables last. `U` undo files are dropped, and everything at or below the highest baseline is squashed |

A file outside this set that the source tool runs, such as `2_b.up.pgsql` for
golang-migrate, refuses `migrate apply`, `status`, `lint` and `import`; see
[the list of such files](../../atlas/migrate-commands/#a-file-the-source-tool-runs-and-atlassum-does-not-cover).

Format names are matched exactly, so `GOOSE` and `" goose "` are unknown
formats rather than `goose`. A directory with nothing for the layout to cover —
an empty directory, or a `golang-migrate` directory holding only a down file —
hashes to the empty-set checksum and validates clean.

An empty `--dir-format`, a query parameter other than `format`, and a repeated
`format` parameter are all accepted and read exactly as Atlas reads them: the
empty value and the unknown key select the atlas layout, and a repeated key
takes the first value.

`format` is the only query key that selects anything. A key that selected
nothing is named on standard error and the run continues, on each of the eight
verbs that accepts a `--dir` query — `apply`, `diff`, `hash`, `lint`, `new`,
`set`, `status` and `validate`:

```text
note: atlas migrate apply --dir: ignoring migration directory URL query key
"fromat". Only ?format= selects the directory layout. Set
PTAH_STRICT_DIR_QUERY=1 to refuse an unrecognized key instead.
```

The exit code and everything on standard output are unchanged, so a script
reading either sees exactly what Atlas produces. The note exists because
dropping the key is what Atlas does and saying nothing about it is not: a
misspelled `?fromat=goose` selects no layout on either tool, so the directory is
read as the atlas layout while you believe it is being read as Goose. Set
[`PTAH_STRICT_DIR_QUERY=1`](../extension-variables/#ptah_strict_dir_query) to make that a
refusal instead.

`checkpoint`, `down`, `edit`, `rebase`, `rm` and `test` register `--dir` too and
refuse any query on it — `migration directory URL query parameters are not
supported for this command` — so neither the note nor the variable applies
there. The pinned community binary answers `unknown flag: --dir` on all six, so
this is stricter than a CLI with no contract on those verbs rather than a parity
gap.

Inputs that stay refused where Atlas CE exits 0, all of them loudly:

- a semicolon in the query, such as `?format=flyway;x=1`, which Atlas drops
  whole and reads as the atlas layout;
- a query on a `--dir` that a later `--dir` overrides;
- a stray positional argument, including one after `--`.

Ptah rejects these inputs to surface mistakes. The query checks also apply
to `migrate apply`, which uses the selected layout to verify integrity.

`migrate apply` registers no `--dir-format` at all, matching Atlas. It gates a
directory read through `?format=` over the same per-layout file set `hash`
writes, so what `migrate hash` writes is what `migrate apply` verifies.

`migrate new` and `migrate diff` both write the selected layout, gating the
directory over that layout's covered file set first. `migrate diff` composes
each layout's own files: a forward and a rollback file for `golang-migrate`
(`.up.sql` / `.down.sql`) and `flyway` (`V…` / `U…`), both halves under
directives in one file for `goose` and `dbmate`, and a changeset carrying
`--rollback` lines for `liquibase`. `atlas.sum` is written over that layout's
covered file set, so the community binary's own `migrate validate` reads back
what Ptah wrote.

The generated SQL is Ptah's renderer's, on every layout including `atlas` — the
layout is what these follow, not the DDL text. On `liquibase`, Ptah writes ONE
changeset carrying the whole migration and all of its `--rollback` lines, where
the community binary writes one changeset per statement; rolling the migration
back is exact either way, but Ptah does not offer per-statement rollback there,
because pairing each forward statement with a reverse statement would be a guess
about a reverse plan that is computed for the run as a whole. Each rollback line
is `--rollback <SQL>`, which Liquibase runs, where the community binary writes
`--rollback: <SQL>`, which Liquibase reads as a comment.

The rollback half is planned against the state the migration starts from, not
the state it produces, so a forward migration that DROPS a table rolls back into
the CREATE TABLE that puts it back. That re-created table carries its own
primary key and its single-column foreign keys, and the rollback does not repeat
them; a rollback that did is refused by the server outright. A CHECK constraint
is not in the table body at all, so it is restored by its own statement.

Two differences survive that round trip, on this verb and on
`ptah migrations generate` alike. The restored primary key takes the server's
default name rather than the name it had, because the table body has nowhere to
put one. A column that was UNIQUE comes back both from the table body and from
the named constraint, so the restored table holds two unique constraints where
it held one. Neither stops the rollback from applying; both mean a
`schema diff` immediately after a rollback can report work to do.

### `ptah-compat migrate lint`

Runs Ptah migration linting with Atlas `--dir-format` defaulting to `atlas`.
It reads every Atlas source layout under both spellings, so a directory
another tool wrote can be linted without importing it first:

```bash
ptah-compat migrate lint --dir "file://migrations?format=golang-migrate" \
  --dev-url "sqlite://dev.db" --latest 1
```

The checksum step covers the file set that layout's `atlas.sum` covers, not the
Atlas one: on a `golang-migrate` directory, editing the covered `*.up.sql`
fails the lint and editing the uncovered `*.down.sql` does not, and a Flyway
`sub/V2__nested.sql` is covered.

Flyway lint reports exact source tokens in its migration detail lines. A single
repeatable uses a blank version detail and the generic analysis header, matching
the pinned community binary. If replay of an exact empty identity fails, the
error names it as `""` rather than leaving an anonymous gap in the diagnostic;
numeric and nonempty identities retain their ordinary spelling.

| Flag | Behavior |
| --- | --- |
| `--latest N` | Positive N selects the latest revision keys and remains exclusive with `--git-base`. Zero disables latest selection and configured `lint.latest`; explicit or configured Git may still select. With neither, the command returns `--latest or --git-base is required`. |
| `--git-base`, `--git-dir` | Map to native changeset linting. `--git-base` is the alternative to `--latest`. Changed Atlas repeatable files are selected by `R` or `<number>R`, not by a lossy numeric version. |
| `--dev-url` | Required. Infers the lint dialect, and cleans and replays migrations on directly connectable dev databases. |
| `--format` | Atlas Go-template output over `.Env`, `.Schema`, `.Steps`, `.Files`, and the counts the pinned binary offers; [Format template fields](../../atlas/migrate-commands/#format-template-fields) lists them. The default is Atlas's migration-analysis text report. |

Both requirements are the community binary's, reproduced word for word — a run
missing `--dev-url` answers `required flag(s) "dev-url" not set` and one naming
no changeset answers `--latest or --git-base is required`, each at exit 1. Either
selector may come from the selected `atlas.hcl` env instead of the command line.
`PTAH_ATLAS_LINT_WITHOUT_DEV_URL=1` runs the analysis with no dev database, which
Ptah can do and that binary cannot.

A `docker://` dev database is provisioned: the container is started, used and
removed by the command. Atlas web reports remain an explicit gap.
Native twin: [`ptah migrations lint`](../native-commands/).

### `ptah-compat migrate new`

Creates a skeleton migration and updates `atlas.sum`; the native equivalent is
`ptah migrations create`. Every Atlas source layout is supported under both
spellings, and the created files follow the selected tool's convention:

| Layout | Files created |
| --- | --- |
| `atlas` | `<version>_<name>.sql`, empty |
| `golang-migrate` | `<version>_<name>.up.sql` and `.down.sql`, both empty |
| `flyway` | `V<version>__<name>.sql` and `U<version>__<name>.sql`, both empty |
| `goose` | `<version>_<name>.sql` holding `-- +goose Up` / `-- +goose Down` |
| `dbmate` | `<version>_<name>.sql` holding `-- migrate:up` / `-- migrate:down` |
| `liquibase` | `<version>_<name>.sql` holding `--liquibase formatted sql` |

`atlas.sum` is rewritten over the set the selected layout covers, so
`golang-migrate` and `flyway` create two files and cover one. On `atlas`,
`--edit` opens the created file in `$VISUAL`/`$EDITOR` before `atlas.sum` is
refreshed; on every other layout it is refused, as it is by Atlas.

For a project `migration.dir` backed by `data.template_dir`, the new root SQL
file and `atlas.sum` are synchronized to the template source directory. The
existing templates remain unchanged and the command stays silent.

A migration name is required on a non-`atlas` layout. Atlas accepts an omitted
name and writes the version alone, but such a file is one Ptah's own
`migrate apply` cannot read back on `golang-migrate`, `goose`, `liquibase` and
`dbmate`, so it is not created.

A migration name may not contain a path separator on this verb or on
`migrate diff`: the name becomes part of the file name, so a `/` in it selects a
directory that is not there. The run is refused and nothing is written, matching
the community binary's refusal of the same input
([#1231](https://github.com/stokaro/ptah/issues/1231)). Nothing else about a
name is refused — a space, a backslash and `..` are accepted, as they are there.

The directory's existing `atlas.sum` is verified first — over the selected
layout's covered file set — with the same output `migrate apply` and
`migrate validate` produce, and nothing is created when the check fails; see
[Which verbs enforce `atlas.sum`](../../atlas/migrate-commands/#which-verbs-enforce-atlassum).
An unrecognized `--dir` query key is ignored here and named on standard error,
as it is on the other seven verbs that accept a `--dir` query — `apply`,
`diff`, `hash`, `lint`, `set`, `status` and `validate`. It is not ignored on
`checkpoint`, `down`, `edit`, `rebase`, `rm` or `test`: those refuse a `--dir`
query outright, as the shared rules above record.

`--dir` must name a scheme on `migrate new`, `diff`, `hash`, `validate`,
`status`, `lint`, `apply` and `set`: `--dir migrations` is refused on those verbs with
`missing scheme for dir url. Did you mean "file://migrations"?` and creates
nothing. The stderr line ends with the bytes `20 0a`: one ASCII space followed
by the line feed. The same applies to its `PTAH_DIR` twin. A directory selected
by `atlas.hcl` `migration.dir` [also accepts a bare path](../../atlas/retained-divergences/#a-directory-without-a-scheme-in-a-project-file).

Omitted entirely, `--dir` defaults to `file://migrations`, so
`ptah-compat migrate new add_users` creates `./migrations` and writes into it
([#1241](https://github.com/stokaro/ptah/issues/1241)). Missing parents are
created too: `--dir file://db/migrations` creates `db` and `db/migrations`. A
path component that exists and is not a directory is still refused, and nothing
is written. See
[The `--dir` default](../../atlas/migrate-commands/#the---dir-default) for how
the default ranks against `PTAH_DIR` and `atlas.hcl`.

### `ptah-compat migrate set [version]`

If the database has revisions, omit the version to sync to the last file.
Omitting the version with an empty directory clears the history. Without
recorded revisions, a positional version is required.

Moves Atlas revision history to the positional version without executing
migration SQL, with Atlas revision-table metadata and Atlas-format migration
directories by default. With `--env`, reads `env.url`, `migration.dir`, and
`migration.revisions_schema` from `atlas.hcl`; explicit `--dir`, `--url`, and
`--revisions-schema` flags keep CLI precedence. All layouts require the
exact version in the file name. For example, `1` cannot select
`000001_init.up.sql`. The summary keeps the file's spelling. In an Atlas
directory `PTAH_ATLAS_REPEATABLE_MIGRATIONS=1` prevents setting a target
that would record a repeatable file as version `R`.

For Flyway, an explicit empty positional operand selects a single
repeatable's empty token.
The success summary renders that identity as `""`, both on the current-version
line and beside the changed revision, so the present token is not an anonymous
gap in operator output.

When the directory no longer owns an applied identity, metadata moves only if
the stored row preserves enough Flyway role information to order it against the
target. A known retired baseline stays before versioned migrations regardless
of its token. A known retired versioned row uses numeric component order
against a versioned target, but uses Flyway's raw-token squash cut against a
surviving baseline target: for example, B2 keeps retired V10 because `"10"`
sorts before `"2"`. The same raw-token order applies when both migrations are
known baselines: selecting B3 keeps retired B2, while selecting B10 removes
retired B20.

A single repeatable target follows retired versioned history even
though its exact identity is empty. This is deliberately safer
than Atlas CE: CE exits `0` but deletes the retired versioned row,
while Ptah exits `0` and keeps both revision identities. Rows that do not
distinguish those roles, including ordinary Atlas CE applied rows, refuse
before any revision row changes instead of guessing from token bytes.

Native twin:
[`ptah migrations set`](../native-commands/).

### `ptah-compat migrate down`

Forwards to `ptah migrations down` with mapped Atlas flags.

With no amount, `--to-version` or `--to-tag`, it reverts the last applied
migration, as the [Atlas documentation](https://atlasgo.io/versioned/down)
describes. The optional amount argument counts back from the last applied
migration: `ptah-compat migrate down 2` reverts two, and an amount larger than
the history reverts every applied migration. The amount is read the way
`migrate apply` reads its own, so `0`, a negative number and a non-number are
refused in the same words, with `revert` in place of `apply`. It forwards as
the native `--limit`. An amount beside `--to-version` or `--to-tag` is refused,
and so is a `--to-version` or `--to-tag` that is empty, since it names no stop.

The native `--limit` typed here is refused, and the native `PTAH_TARGET` and
`PTAH_LIMIT` are not read: `PTAH_TO_VERSION` names the version on this surface.
Nor are the native `PTAH_DB_URL`, `PTAH_SHADOW_DB`, `PTAH_MIGRATIONS_DIR` and
`PTAH_MIGRATION_LOCK_TIMEOUT`. The database, dev database and directory come
from `--url`, `--dev-url`, `--dir`, their `PTAH_URL`, `PTAH_DEV_URL` and
`PTAH_DIR` variables, and `atlas.hcl`, as on `migrate apply` and `migrate
status`, with and without `--format`. See
[Native environment variables](../../atlas/migrate-commands/#native-environment-variables)
for the other `migrate` verbs.
The community binary has no `migrate down`, so the documentation is the
reference for this behavior.

`PTAH_MIGRATIONS_TABLE`, `PTAH_MIGRATIONS_SCHEMA` and `PTAH_REVISION_FORMAT`
are not read either: the revision table is `atlas_schema_revisions` in the
schema `--revisions-schema` names, as on `migrate apply` and `migrate status`.
`migrate edit`, `migrate rebase`, `migrate rm` and `migrate test` do not read
these three variables. An empty
or blank `PTAH_TO_VERSION`, `PTAH_TO_TAG` or `PTAH_REVISIONS_SCHEMA` is
refused, as `migrate apply` refuses `PTAH_TO_VERSION`.

| Flag | Behavior |
| --- | --- |
| `--dev-url` | Replays and verifies the rollback plan on the dev database before the target is touched (native `--shadow-db`). |
| `--format` | Flag or `PTAH_FORMAT`; renders an Atlas Go-template report. Overrides `format.migrate.down` in `atlas.hcl`. Real and dry-run rollbacks are non-interactive. |
| `--revision-format` | Defaults to the `atlas` table layout, like `migrate set`. The native `ptah` pass-through selects the `ptah` layout. Both retain recoverable failed-down state. |

Because the forward defaults to the Atlas revision-table layout, a bare invocation
reverts the revisions `ptah-compat migrate apply` wrote.

The replay on `--dev-url` runs through the dev replay guard, and the rollback
is refused before the target is touched when the history holds a statement the
guard cannot confine to the dev database. `PTAH_TRUST_REPLAY_SQL=1` trusts that
SQL; the native `--trust-replay-sql` is refused here. `PTAH_DEV_SERVER_DISPOSABLE`
is not read, because the dev database holds a replay of the history, as a
shadow database does; see
[SQL you trust](../../concepts/database-urls-and-dev-databases/#sql-you-trust).

A failed rollback stays dirty even with the Atlas layout. Resume it with
`ptah migrations repair --dir-format atlas --revision-format atlas`, using the
same database, directory, revision schema, version, and required
`--resume-from` statement as the failed compat run.

The command starts a real rollback without reading stdin, matching Atlas. It
does not accept the native `--confirm` flag. Review `--url`, `--dir`, and
`--to-version` before running it. Native `ptah migrations down` keeps its
interactive confirmation.

`--to-tag` rolls back to the version a tag names. Tags are recorded with `ptah
migrations tag` and live in the database beside the revisions, so resolving one
contacts nothing. A tag records a number, so a directory whose files run under
their positions in file-name order, because a version such as `00` or `v1` is
not a decimal number above zero, refuses `--to-tag`: there a number is a
position, which moves when a file is added before it. `ptah migrations tag`
records no tag over the history of such a directory. Name the version the file
spells with `--to-version` instead:

```bash
ptah migrations tag release-v1 --db-url "$DATABASE_URL" --version 20260801000001
ptah-compat migrate down --url "$DATABASE_URL" --dir file://migrations --to-tag release-v1
```

A tag nobody recorded is refused rather than resolved to zero. Version 0
reverts the whole history, where the operator asked to stop at a tag, and
reading the tag as absent would revert only the last applied migration, which
the operator did not ask for either. Passing `--to-version`
as well is refused too: both name where to stop, and picking one silently would
roll back to a version nobody chose.

`--skip-checks` bypasses the pre-migration checks the down bodies being rolled
back carry — the `-- +ptah check` directives that abort a rollback when their
assertion does not hold. It means on this verb exactly what it means on
`migrate apply`, including through `PTAH_SKIP_CHECKS`. `PTAH_SERVER_DETAILS`
shows what the server said about a failed down statement, as on `migrate apply`.

`PTAH_ALLOW_VALUE_ROUNDING=1` skips only checks of kind `rounded-values` and
`time-zone-loss`, leaving ordinary checks in force and warning for each skipped
check. Generated down files carry these checks when the reverse type conversion
rounds or cuts the values it converts or removes their zone. The choice also reaches verification on `--dev-url`, with or
without `--format`, and the rollback `--plan` derives, which reads the rows of
each column it narrows and refuses while a row would change. The native
`--allow-value-rounding` flag is refused here;
see [the variable's contract](../extension-variables/#ptah_allow_value_rounding).

A database whose record of repeatable migrations holds a row is refused, as
`ptah migrations down` refuses it. While
[`PTAH_ATLAS_REPEATABLE_MIGRATIONS`](../extension-variables/#ptah_atlas_repeatable_migrations)
is set, a directory that holds an `R__` file is refused too, before connecting.
`PTAH_ATLAS_STRICT_COMPAT=1` refuses the enabled value.

`--plan` derives the rollback from the schema difference instead of running the
down bodies, which is what makes a migration with **no** down body revertible:

```bash
ptah-compat migrate down --url "$DATABASE_URL" --dir file://migrations \
  --to-version 1 --plan --dev-url "docker://postgres/16/dev"
```

The target version's schema is built on `--dev-url` and compared against the live
database, so the flag needs one: that schema exists nowhere else — not in the
live database, which is what is being changed, and not in any single file, since
a version's schema is the accumulation of every migration up to it.

Ptah's own revision and tag tables are excluded from the comparison. The live
database and the dev replay can name them differently, and a table one side has
and the other does not otherwise looks exactly like a table the rollback should
drop. So are the objects the selected environment's exclude list names, from
`env.exclude` or from the `exclude` of `ptah.yaml` merged under it: a table
another tool created after the target version reads as one the rollback should
drop, and the list is what says it should not.

A derived plan is an inference about structure, while a down file is a statement
of intent. A down body can preserve data a derived `DROP` will not, and can order
operations in a way a structural comparison has no reason to choose. That is why
`--plan` is opt-in and the authored bodies stay the default.

### `ptah-compat migrate drift`

Forwards to [`ptah migrations drift`](../../versioned/drift/#from-ptah-compat)
with mapped Atlas flags while
[`PTAH_ATLAS_MIGRATE_DRIFT=1`](../extension-variables/#ptah_atlas_migrate_drift)
is set. The verb is hidden. Until the variable is set, every spelling of it
answers as the community CLI does: `migrate drift` prints the `migrate` group
help at exit 0, a flag after it is refused as unknown, `help migrate drift`
prints the group help, and shell completion offers neither the verb nor its
flags. Strict mode removes the verb and refuses the variable.

The report reads `atlas_schema_revisions` and a directory in the Atlas layout,
as `migrate apply` writes them. With `--env`, it reads `url`, `dev` and the
`migration` block from `atlas.hcl`, and an env with `for_each` is reported
target by target. With text output the run exits 0 when every database matches its history, 1
when one drifted and every one could be compared, and 2 for a run that could
not decide, a lock it could not take and a refused flag among them, as
`ptah migrations drift` does. The community binary has no `migrate drift`, so the
flags follow the [Atlas documentation](https://atlasgo.io/versioned/drift-detection),
and the default output is Ptah's text report. With a template, a target
error in the completed reports gives status 1 so `atlasexec` can read them. Check
`Error` before `Drifted`.

| Flag | Behavior |
| --- | --- |
| `-u`, `--url` | The database to check (native `--db-url`). Refused over an env with `for_each`, as `PTAH_URL` is. |
| `--dev-url` | The dev database the applied migrations replay on (native `--shadow-db`). |
| `--dir`, `--dir-format` | The migration directory, read relative to the directory that holds `atlas.hcl`, and its layout. `--dir` is the one directory every target reads. |
| `--revisions-schema` | The schema that holds `atlas_schema_revisions`. |
| `--exclude` | Leaves matching objects out of the comparison; repeats. |
| `--lock-timeout`, `--lock-name` | The migration lock wait and name (native `--migration-lock-timeout`, `--migration-lock-name`). On a dialect with no advisory lock, a stderr note names the lock the report did not acquire. |
| `--no-cache` | Accepted; every run computes the expected state. |
| `--format` | Go template for each target. Overrides `format.migrate.drift` in `atlas.hcl`. Use `{{ json . }}` for `atlasexec`. |
| `--skip-lock` | Refused, as `migration.skip_lock = true` is: the report reads the history under the migration lock. `--skip-lock=false`, `PTAH_SKIP_LOCK=false` and `skip_lock = false` are accepted. |

Over an env with `for_each`, each target reads the `dir` its instance names.
The `migration` block's `format`, `revisions_schema` and `lock_timeout` must be
the same on every target or be given as a flag, because this surface forwards
each once for the run. `migration.lock_name` sets the lock name for a
target unless `--lock-name` or `PTAH_LOCK_NAME` overrides it. The native flags, such as `--db-url` and
`--shadow-db`, are refused, and their variables, such as `PTAH_DB_URL`, are not
read. `--trust-replay-sql` is refused too, but `PTAH_TRUST_REPLAY_SQL=1` is
read: it trusts the SQL the replay runs on the dev database, as it does on
[`migrate down`](#ptah-compat-migrate-down) and
[`migrate checkpoint`](#ptah-compat-migrate-checkpoint-tag); see
[SQL you trust](../../concepts/database-urls-and-dev-databases/#sql-you-trust).

### `ptah-compat migrate diff`

Verifies the directory's `atlas.sum`, replays the selected migration layout on
`--dev-url`, diffs it against `--to`, and writes new migration files in that
layout. `atlas.sum` updates only after every file was written; a failed write
rolls the whole generation back.

Atlas registers no `--exclude` flag on this command, and neither profile of
`ptah-compat` does. The selected env's `exclude` list removes the objects it
selects from both sides of the diff in both profiles, so a caller can leave
externally managed policies, functions, or triggers intact. Excluding every
policy also leaves row-security switches under the caller's control. In full
Ptah compatibility mode, `PTAH_ATLAS_MIGRATE_DIFF_EXCLUDE` takes the same
selectors, comma-separated. A value naming at least one selector replaces the
env's list; an empty value, or one of nothing but commas and spaces, leaves it
in place. `PTAH_EXCLUDE` does not apply here: it is the twin of `--exclude` on
the commands that register the flag. Strict Community Edition mode refuses
`PTAH_ATLAS_MIGRATE_DIFF_EXCLUDE`, even when it is empty.

`PTAH_ATLAS_MIGRATE_DIFF_INCLUDE`, in full Ptah compatibility mode, keeps only
the objects its selectors select on both sides of the diff, with the meaning
`schema apply --include` gives them, after the exclusion. The migration neither
creates nor drops anything else, and a selected table keeps the children the
exclusion leaves it. A malformed selector, and selectors that select nothing,
are refused with an error that names the variable. The selected env's `include`
list is the default, and an empty value leaves it in place, or selects everything
where the env sets none. Strict Community
Edition mode refuses the variable, even when it is empty.

Strict mode applies the env's `exclude` list deliberately. Measured on SQLite
and on PostgreSQL 18, Atlas CE v1.3.0 accepts the list on this command and
still writes the objects it names; applying it keeps what the project author
wrote. A selector is counted from the dev URL, as on `schema apply`: on a
PostgreSQL URL without `search_path` it is realm-relative, so
`public.notes.body` names a column; with `search_path` set, the same column is
`notes.body`.

For a project `migration.dir` backed by `data.template_dir`, replay uses the
immutable rendered snapshot while publication writes the new root SQL files and
`atlas.sum` to the template source directory. Existing templates are not
rewritten, and a successful writing run is silent so the backing host path does
not leak through the virtual migration URL.

The checksum refusal comes first — before the dev database is connected to and
before `--to` and `--dev-url` are required at all, which is the order Atlas uses
— so nothing is created on a directory it refuses. A directory that has never
been hashed and already holds a migration is refused; one that does not exist
yet, or holds no top-level `*.sql`, is not, which is how a project's first
migration gets written. An unrecognized `--dir` query key is ignored;
`?format=` and `--dir-format` select any of the six writable layouts. The
directory is verified over that layout's covered file set before the dev
database is opened.

In full Ptah compatibility mode, a file whose statement converts a column to a
type that rounds or cuts its values carries the
`-- +ptah check kind=rounded-values` a native generated migration carries, in
every layout, and `migrate apply` reads the rows of the database the file runs
on before the conversion; see
[A check a generated file carries](../../versioned/integrity-and-safety/#a-check-a-generated-file-carries).
With `PTAH_ALLOW_VALUE_ROUNDING=1` the file carries a note that no check reads
the rows instead. `atlas.sum` hashes the file as written, over the layout's
covered file set. Strict Community
Edition mode writes the file the community binary writes, with no check,
because it refuses a Ptah check in a migration it applies.

Goose carries a whole-file `-- +goose NO TRANSACTION` directive when either the
forward or exact reverse plan requires no-transaction execution. The directive
governs both sections. golang-migrate, Flyway, dbmate, and Liquibase remain
fail-closed for those plans because their safe transaction metadata has not
been proven. The Atlas layout remains forward-only and carries `-- atlas:txmode
none` on its own file when required.

Both spellings of the layout are read the way the other verbs that accept a
`--dir` query read them. The value is matched verbatim, so `--dir-format ATLAS`
and `--dir-format " atlas "` are rejected rather than coerced, and an explicit
`?format=` outranks `--dir-format` — `--dir "file://migrations?format=atlas"
--dir-format golang-migrate` writes the Atlas-layout migration. An
unrecognized query key selects no layout, so `--dir-format` still decides
there.

The verb takes at most one positional, the migration name, and a second one is
refused with `accepts at most 1 arg(s), received 2`
([#1231](https://github.com/stokaro/ptah/issues/1231)). The name may not contain
a path separator, checked where the file would be written: a diff that finds no
changes writes nothing, never reaches the name, and still exits 0 — which is
what the community binary does.

**Desired state (`--to`)** accepts one of: local `.hcl`, `.yaml`, `.yml`, or
`.sql` files; one directly connectable database URL; one local Atlas migration
directory; or one `env://` reference into the evaluated `atlas.hcl`
environment. Source kinds cannot be mixed, the database source must use the
`--dev-url` dialect, and a desired database must not identify the same database
as `--dev-url`, by its URL or by what the two servers answer about the database
each session selected.

**Flags**

| Flag | Behavior |
| --- | --- |
| `--dry-run` | Atlas-hidden; prints the generated SQL instead of writing files. It creates no directory and needs no write access. |
| `--format` | Renders generated SQL over `.Changes` with the `sql` helper, as Atlas does. The default is Atlas's `{{ sql . }}`, each statement on one line; `{{ sql . "  " }}` puts the columns of a new table two spaces in. `.MarshalSQL` and the shared helpers need `PTAH_ATLAS_TEMPLATE_EXTENSIONS=1`. |
| `--schema`/`-s` | Narrows the current and desired schemas used for comparison and output. |
| `--edit` | Opens the generated migrations in `$VISUAL`/`$EDITOR` before `atlas.sum` is finalized. |
| `--env` | Reads `env.schema.src`, `env.dev`, `migration.dir`, `migration.lock_timeout`, `env.include`, `env.exclude`, `env.schema.mode`, `format.migrate.diff`, and supported `diff` policy from `atlas.hcl`. |

`--schema` narrows comparison only: migration replay and cleanup still own the
complete [dev database realm](../../concepts/database-urls-and-dev-databases/).

**Concurrent indexes.** With `diff.concurrent_index.create`, new indexes are
planned as `CREATE INDEX CONCURRENTLY` and their files are tagged with the
Atlas `-- atlas:txmode none` directive, splitting mixed plans into a
transactional file followed by a concurrent-index file. Unsplittable mixes are
refused.

**`--lock-timeout`** bounds waiting for both Ptah's local migration-directory
lock and the exclusive dev-database lock. The flag overrides
`migration.lock_timeout` in the selected environment. The default is `10s`.
Zero or a negative duration tries each lock once without waiting.

- PostgreSQL, YugabyteDB 2025.1 and later, MySQL, MariaDB, and SQL Server use session advisory
  locks;
- SQLite, ClickHouse, and CockroachDB use an operating-system lock keyed by
  normalized database identity. An in-memory SQLite database takes none, because
  no other process can reach it;
- dialects without a safe dev-database lock fail before cleanup.

Local PGlite Socket clients share one PostgreSQL session, so a PostgreSQL
advisory lock cannot exclude another client. Ptah uses a local file lock for
PGlite migration operations. Set `default_query_exec_mode=describe_exec` in
the target and dev PGlite URLs to avoid named statement collisions; Ptah keeps
pgx's normal execution mode for other PostgreSQL connections. The file lock
serializes Ptah processes on the same host, not application queries. PGlite
Socket [may interleave concurrent extended-protocol batches](https://github.com/electric-sql/pglite/issues/1046),
so coordinate schema changes with application traffic.

A session advisory lock lives on a database session of its own while the
replay runs on other connections. When the server ends that session, the
replay stops and the command fails with the lost lock, because another run may
hold the dev database by then. The dev database is left as it was rather than
cleaned, and the next run refuses it as not clean until it is emptied by hand.

Cross-host ClickHouse and CockroachDB replay is unsupported.

**`--qualifier`** prefixes every object in the generated statements with a
custom schema qualifier on PostgreSQL-family, MySQL, and MariaDB dev databases.
Invalid values, unsupported dialects, multi-schema plans, and statement kinds
Ptah cannot re-qualify yet (for example enum types) fail explicitly before any
file or checksum is written.

A `docker://` dev database is provisioned: the container is started, used and
removed by the command.
Native twin: [`ptah migrations generate`](../native-commands/).

### `ptah-compat migrate import`

Imports local `file://` migration directories from `atlas`, `golang-migrate`,
`goose`, `flyway`, `liquibase`, or `dbmate` format into a separate Atlas
single-file directory and writes `atlas.sum`. Flyway repeatable migrations are
converted to one-time versioned Atlas files rather than emitted with an `R`
suffix, so the imported directory remains stable under Ptah's revision model.

A conventional Liquibase formatted-SQL name such as `changelog.sql` makes the
importer parse every covered SQL file and emit one numeric Atlas file per
changeset, in lexical file and changeset appearance order. Versions are padded
to the digit width of the final version so lexical checksum order stays numeric.
Headerless or malformed members refuse the whole import before destination
creation. On either path, a changeset Liquibase runs on one database only, or
runs again after its first run (`dbms`, `context`, `labels`, preconditions,
`runAlways`, `runOnChange`), refuses the import by name; Atlas CE copies it and
applies it everywhere.

A Liquibase changeset whose `ignore` is true is left out, because Liquibase
never runs it, and each one is named in a warning on stderr; `runInTransaction`
set to false becomes an Atlas no-transaction migration. The lines an
`--ignoreLines` directive skips are left out of every conversion, and a property
reference such as `${tbl}` refuses it. A changeset's rollback is left out as
well, since an Atlas migration is up-only, and each changeset whose rollback
runs something is named with its file in a warning on stderr.

A successful compatibility import writes nothing to stdout; inspect the
destination directory and its `atlas.sum` instead of relying on a progress
message. Failures, and warnings about what the import left out, go to stderr. The native `ptah migrations import` converts the same source
formats into Ptah-native migrations instead, and reports what it wrote.

`--from` and `--to` are resolved by the same rules as every other verb's
`--dir`. Both require a scheme, the source layout comes from `--from`'s
`?format=` query or from `--dir-format` with the query winning, and the value is
matched verbatim — `FLYWAY` and `" flyway "` are refused. An empty `?format=`
selects the Atlas layout and outranks `--dir-format`, which makes the import a
no-op that is refused rather than performed. A `?format=` in `--to` must name a
known layout too. The import always writes the Atlas layout, so any other known
value there has no effect, and a warning on stderr says so.

Refusals are answered in Atlas's order: the source scheme, then the layout
value, then whether the source directory exists, then whether it is already in
the Atlas layout, then the target scheme, then the source checksum, then the
target layout. A source directory that is not there
is reported as missing rather than as a layout conflict.

### `ptah-compat migrate checkpoint [tag]`

Forwards to `ptah migrations checkpoint`, replaying the migration directory on
the `--dev-url` dev database and writing a cumulative-schema checkpoint.

| Argument | Maps to |
| --- | --- |
| `--dir` | The native migrations directory. |
| Positional tag (optional) | The native `--tag`: stored after the directive, as in `-- atlas:checkpoint v1.0`. The file keeps the name `<version>_checkpoint.sql`. |
| `--dir-format=atlas` | Writes the Atlas single-file checkpoint (default). |
| `--dir-format=ptah` | Writes the ptah reversible checkpoint pair. |
| `-s, --schema` | The native `--schemas` allow-list; repeat the flag or pass one comma-separated value. |
| `--qualifier` | The native `--qualifier`: prefixes every object the checkpoint creates with a schema qualifier. |
| `--lock-timeout` | The native `--migration-lock-timeout`, bounding the wait for the dev database's migration lock during the replay. |
| `--edit` | The native `--edit`: opens the written checkpoint files in `$VISUAL`, then `$EDITOR`, and refreshes the directory checksum afterwards. |

A tag is one word of letters, digits and the characters `.`, `_`, `+`, `/` and
`-`. Another value is refused, because the file would not read back as a
checkpoint. The pair that `--dir-format=ptah` writes stores no tag, so there the
argument is the description in the file names.

`--edit` refuses before it replays anything when the session could not finish:
with no editor configured, and when standard input is not a terminal. The second
refusal is the one that matters in CI, where an interactive editor launched
without a terminal does not fail but waits. Set
`PTAH_ALLOW_NONINTERACTIVE_EDIT=1` when `$EDITOR` is a script that edits and
exits on its own; that is an environment variable rather than a flag because
Atlas registers no flag for it. The native `--editor` selects a specific editor
command and is deliberately not part of this verb's Atlas flag surface.

`--lock-timeout` bounds a lock only on dialects that implement advisory locking.
On one that does not — SQLite, ClickHouse — the run says so on stderr rather than
accepting a bound that binds nothing.

The replay runs through the dev replay guard, and the checkpoint is not written
when the history holds a statement the guard cannot confine to the dev
database. `PTAH_TRUST_REPLAY_SQL=1` trusts that SQL; the native
`--trust-replay-sql` is refused here. `PTAH_DEV_SERVER_DISPOSABLE` is not read;
see
[SQL you trust](../../concepts/database-urls-and-dev-databases/#sql-you-trust).

`--qualifier` is refused on a dialect Ptah cannot qualify, so a checkpoint is
never written half-qualified.

Not registered here: `--format`, whose Go-template report needs the compat
formatting path this verb does not have yet, and `--lock-name`, which belongs to
the named-lock family.

`--dir-format` selects the checkpoint convention, and **on this verb it
defaults to `atlas`**, matching the default Atlas registers and every other
compat migrate verb:

- **`atlas`** writes one up-only file, `<version>_<name>.sql`, whose first line
  is the `-- atlas:checkpoint` directive, and refreshes `atlas.sum`. The version
  is a UTC timestamp, raised to one above the newest migration in the directory
  when that is higher. A `.sql` file in a subdirectory is left out of the
  checkpoint and named on standard error. There is no
  down file: the Atlas format is up-only, so an Atlas checkpoint is not
  reversible.
- **`ptah`** writes the reversible pair
  `NNNNNNNNNN_<name>.checkpoint.up.sql` / `.checkpoint.down.sql` and refreshes
  `ptah.sum`.

The native `ptah migrations checkpoint` keeps `ptah` as its default; only the
compat surface defaults to `atlas`. Native accepts `--dir-format=auto` as a
spelling and refuses it with a named message, because writing under it would
have to guess the file convention and which integrity file to refresh. On the
compat surface `auto` is not an Atlas directory format at all, so it draws the
ordinary unknown-format rejection instead.

A directory must end up with one integrity file and one file convention, so two
shapes are refused before anything is written:

- a checkpoint that would leave both `ptah.sum` and `atlas.sum` behind, which
  `--dir-format auto` cannot read; and
- an Atlas-format checkpoint into a directory holding ptah-convention
  migrations, hashed or not. There the checkpoint would be permanently
  invisible: discovery reads the ptah files and never sees it, while
  verification finds the `atlas.sum` and reports the directory as valid.

Re-hash or convert the directory into one format first.

The read side honors the `-- atlas:checkpoint` directive either way: applying a
checkpoint directory bootstraps a fresh database from the latest checkpoint and
silently skips the checkpoint on a database that already applied the
pre-checkpoint history, matching measured Atlas behavior.

Atlas keeps `migrate checkpoint` in its Pro build — the pinned CE binary
registers the verb but aborts with "not supported by the community version" and
registers none of its own flags — so this is a free Ptah capability rather than
an Atlas CE stub.

`?format=` on this verb's `--dir` URL is still refused; use `--dir-format`. CE
aborts every `migrate checkpoint` invocation, so there is no CE behavior to
diverge from here and refusing an unimplemented spelling loudly is the intended
outcome. The eight verbs that accept a `--dir` query honor the parameter;
`migrate diff` writes forward and reverse SQL in the selected layout.

### `ptah-compat migrate test [paths]`

Forwards to `ptah migrations test`.

| Atlas flag | Native equivalent |
| --- | --- |
| `--dir` | The native migration directory, Atlas-format by default via `--dir-format`. |
| `--dev-url` | An empty dev database. Ptah resets it after the run. Without this flag, each case gets a temporary SQLite database. |
| `--run` | The native case-name filter. |
| `--var` | Repeatable `name=value` input to `.test.hcl` variables. |
| `--revisions-schema` | The native `--migrations-schema`: the schema a `migrate_to` step records revisions in. |
| Optional paths | YAML or `.test.hcl` files and directories of cases. The default is `./tests`. |

`PTAH_DIR` names the migration directory, as on the other `migrate` verbs. The
positional paths name the test documents. Names must be unique across the run.

Exit codes match the native runner: 0 when all cases pass, 1 on test failure.

Atlas keeps `migrate test` in its Pro build, so this is a free Ptah capability
rather than an Atlas CE stub.

### `ptah-compat migrate edit {name | version}`

Forwards to `ptah migrations edit`: the positional maps to the native
`--version` (a migration file name contributes its leading version digits),
`--dir` maps to the native migration directory (Atlas-format by default via
`--dir-format`), the editor resolves from `$VISUAL`, then `$EDITOR`, and the
directory checksum is rewritten afterwards. Atlas keeps `migrate edit` outside
its community build, so this is a free Ptah capability rather than an Atlas CE
stub.

### `ptah-compat migrate rebase {name | version}...`

Forwards to `ptah migrations rebase`: re-timestamps the selected migrations
past every existing version, in the order given, and rewrites the directory
checksum once. If one of them cannot move, no file is renamed. An `a...b`
version range is refused. Atlas keeps `migrate rebase` outside its community build,
so this is a free Ptah capability rather than an Atlas CE stub.

### `ptah-compat migrate rm {name | version}`

Forwards to `ptah migrations rm`: deletes the selected migration's files and
rewrites the directory checksum. Atlas keeps `migrate rm` outside its
community build, so this is a free Ptah capability rather than an Atlas CE
stub.

### `ptah-compat migrate push`

Publishes the migration directory selected by `--dir` or `migration.dir`.
The command checks its checksum and uses `migration.repo` to choose storage.

Pass the repository as `name` or `name:tag`. An untagged name uses `latest`
unless `--tag` selects a tag. Use
[repository storage in atlas.hcl](../../atlas/project-config/#the-repo-block-names-the-storage)
to configure the primary and backups. Strict CE mode refuses this command.

## Schema commands

### `ptah-compat schema validate`

Use `--env ci` to validate the local files in `schema.src` together against
the dialect of `dev`. Without a project, pass `-u`/`--url` for each local
source and `--dev-url` for the dialect. Ptah reads the URL without opening
a dev database. Use `PTAH_SCHEMA_FILE` to select files through the
environment. Validation ignores the connection variable `PTAH_URL`.
Explicit `--schema-file`, `--root-dir` and `--dialect` work
as on `ptah schema validate`. Validation exits 1 on structural errors.

### `ptah-compat schema stats inspect`

Pass `-u`/`--url` or set the database URL with `--env`. Choose schemas with
`-s`/`--schema`. The native `--db-url` and `--schemas` spellings also work.
`--include` and `--exclude` select objects as on `schema inspect`. This verb
emits OpenMetrics and refuses `--format`, including `{{ json .Realm }}`.
It ignores `PTAH_FORMAT`. Use `schema inspect` to render an object report.

### `ptah-compat schema inspect`

Inspects the `--url` source and writes Atlas-compatible schema output without
Ptah status banners.

**Sources (`--url`)** accepts one of: a live database URL; a local `.hcl`,
`.yaml`, `.yml`, or `.sql` schema file; a migration directory (a directory
containing `atlas.sum`); or an `env://` reference resolved through the
evaluated `atlas.hcl` env.

Non-database sources require `--dev-url` and are evaluated on the dev database:
it is reset, the source is materialized on it (schema files executed, migration
directories replayed), and the result is introspected. Inspecting a file
without `--dev-url` fails with Atlas's `--dev-url cannot be empty` message, and
with Atlas's link to its dev-database page when the source is SQL or a
migration directory.

**Output formats**

| Output | How to request it |
| --- | --- |
| HCL | The default, or `--format '{{ hcl . }}'`. |
| SQL | `--format '{{ sql . }}'`: the plan that creates the schema on a new database, as `schema diff` from one writes it. |
| JSON | `--format '{{ json . }}'`. |
| Custom templates | `{{ .MarshalHCL }}`, `{{ hcl . }}`, `{{ sql . }}`, `{{ mermaid . }}`. |

Bare `--format hcl`, `--format sql`, and `--format json` write those literal
words. They add no line feed, and database contents do not change the values.
Surrounding whitespace is also preserved: `--format ' hcl '` writes hex
`20 68 63 6c 20`, with no line feed. Those literal cases match Atlas CE.
Native `ptah schema inspect --format hcl|sql|json` keeps its rendered
shorthands.

**Split-write exports.** `{{ hcl . | split | write "schema" }}` and
`{{ sql . | split | write "schema" }}` support the documented Atlas split
strategies: per object (the default, with a `main.sql` `atlas:import` entry
point for SQL), `split "schema"`, and `split "type"`, plus an optional
file-extension argument. That entry point reads back: pointing a schema-file
source at `main.sql` loads every file it imports.

Exports render one output plan applied by a single writer. Duplicate output
paths, traversal or escape from the output directory, planned file/directory
collisions, and existing-directory destinations fail explicitly before anything
is written. The pinned Atlas CE binary rejects `split`, `write`, and `hcl` as
non-community template functions, so these exports are an open Ptah extension.

**Filtering**

- `--schema`/`-s` narrows inspection when supported by the database reader.
- `--include` positively selects the top-level resources that survive, with
  Atlas-style globs and `[type=...]` selectors. Repeated and comma-separated
  values union. Composition order is `--schema`, then `--include`, then
  `--exclude`. A selection that matches nothing renders no objects and keeps
  exit status 0, and reports itself on standard error; an empty value carries
  no selection and leaves inspection unfiltered.
- The OSS `--exclude` flag filters inspected resources with Atlas-style globs
  and `[type=...]` selectors, including the Atlas-documented
  `*[type=extension].version` field selector with schema-qualified globs.
- Child resources (columns, indexes, constraints, triggers, policies, grants)
  cannot be included on their own with `[type=column]`, which fails before any
  database is contacted.
- A positional spelling such as `table.column` is not refused on its shape: it
  is indistinguishable from a table literally named that. An identifier
  holding a dot is therefore selectable as `main."my.table"`, `a\.b\.c`, or
  bare `a.b.c`.
- Whether a selector matched is decided by the projection, not by the selector
  text: `path.Match` treats `.` as an ordinary character, so `table.column`,
  `table*column`, `table?column`, and `table[.]column` all reach past a
  top-level resource and select nothing. `schema apply` and `schema diff`
  refuse an empty `--include` selection; `schema inspect` keeps exit status 0
  and reports it on standard error.
- A selection that drops a dependency of a selected object is refused rather
  than rendered.
- Other field-level exclude selectors fail explicitly, and the refusal names
  the fields the selected resource types do support. Type selectors on
  non-final pattern segments fail too, except for the leading `[type=schema]`
  segment documented under
  [Leading schema type selector](../../atlas/retained-divergences/#leading-schema-type-selector);
  exporter blocks remain an explicit gap.

The selector `base_table` is another spelling of `table`. It matches both
declared and inspected tables, including the `.comment` field.

<!-- BEGIN GENERATED EXCLUDE FIELD SELECTORS -->

#### Subtractable fields

A field is subtractable when Ptah can remove it from the inspected document and
still write a document that means what the database holds. That is the whole
criterion, and it is narrower than "a field the reader captured": a column's
type is captured and cannot be subtracted, because a column without one is not
a column. A comment can go, and the table is still that table.

| Resource type | Subtractable fields |
| --- | --- |
| `base_table` | `comment` |
| `extension` | `version` |
| `materialized_view` | `comment` |
| `synonym` | `comment` |
| `table` | `comment` |
| `view` | `comment` |

`.*` names every field in the row for the selected type. A selector naming
anything else is refused rather than ignored, because a selector that silently
does nothing is how a user comes to believe a field was excluded.

A common type's fields are `excludeFieldSelectors` in `internal/atlasfilter`,
and an owner's are the `Fields` of its scope selection, such as the synonym
owner's `comment`. This table is checked against both
(`TestExcludeFieldSelectors_MatchTheDocumentedSet`), so they cannot drift.

<!-- END GENERATED EXCLUDE FIELD SELECTORS -->

The pinned Atlas CE binary rejects `schema inspect --include` with
`unknown flag: --include`; Atlas registers it. The measured
behavioral differences are tabulated under
[`schema inspect --include`](../../atlas/retained-divergences/#schema-inspect---include).

Native twin: [`ptah schema inspect`](../native-commands/).

### `ptah-compat schema apply`

Diffs a live database against the `--to` desired state, prints the planned
changes, and applies them after interactive confirmation or explicit
`--auto-approve`. Provider-native operations retain their captured order and
owner assessments through approval and execution. They are displayed as the
statement the provider writes for them where it writes every operation of the
plan as text, and otherwise by kind and subject; their opaque payloads are not
printed. A dry run validates the
complete batch and writes nothing.

Execution input references are shown before approval and retained with their
exact units. Values are read from the host environment only at dispatch. A
missing value refuses the batch before its first statement. SQL editing and
report templates refuse these references because those paths cannot preserve
the approved input binding.

Native operations cannot enter a SQL editor or an Atlas SQL report template.
These options refuse before execution. An explicit `atlas.hcl` SQL lint policy
also refuses native operations unless `--skip-lint` is selected after
reviewing the owner assessments. With `--dev-url`, a plan that holds native
operations or input references is planned again for the dev database, after
the target's current schema is recreated there, and runs there through the
provider before the target is touched. Its operations must be the target
plan's, one by one, or the apply is refused.

**Desired state (`--to`)** accepts one of:

- local `file://` `.hcl`, `.yaml`, `.yml`, or `.sql` schema files;
- one `file://` directory of `.sql` or `.hcl` schema files, read in filename
  order as an ordered script — the two formats together are ambiguous, other
  extensions are ignored, an empty directory is refused, a subdirectory is
  refused rather than descended into, and a file that declares an object an
  earlier file already declared is refused (`read state from "2_b.sql": table
  "users" already exists`) unless the file drops it first or the declaration
  carries `IF NOT EXISTS` or `OR REPLACE`;
- one directly connectable database URL;
- one migration directory (a `file://` directory containing `atlas.sum`)
  replayed on the required `--dev-url` dev database;
- one `atlas://<repository>` reference to a schema artifact, when
  `PTAH_ATLAS_REGISTRY` or a `repo` block of `atlas.hcl` names the registry;
- one `env://<attribute>` reference (`src`, `schema.src`, `url`, `dev`,
  `migration.dir`) resolved through the evaluated `atlas.hcl` env.

All `--to` values must be one source kind, database and migration-directory
sources accept one URL, and an unsupported scheme fails before the target
database is contacted.

**Flags**

| Flag | Behavior |
| --- | --- |
| `--dry-run` | Prints the plan without applying. Mutually exclusive with `--auto-approve` on the command line. |
| `--auto-approve` | Applies without the interactive confirmation. Mutually exclusive with `--dry-run` on the command line. |
| `--tx-mode` | `file` (the default) executes the generated plan in one transaction; `none` executes statements without transaction wrapping. Any other value is refused as Atlas refuses it, `unknown tx-mode "<value>"`; `--plan` also takes `all`. |
| `--format` | Atlas-style templates over Atlas's report, `.Changes.Pending` and `.Changes.Applied`. Use `{{ json . }}` for `{Driver, URL, Changes}`. Requires `--dry-run` or `--auto-approve`. Set `PTAH_ATLAS_TEMPLATE_EXTENSIONS=1` to use `sql`, `.MarshalSQL` or a prompting run. |
| `--exclude` | Filters matching resources out of both sides of the comparison before planning, as do disabled `schema.mode` values. |
| `--edit` | Opens the planned SQL in `$VISUAL`/`$EDITOR` before approval; the edited SQL is what gets applied. |
| `--file`/`-f` | Atlas's hidden alias, accepted for local HCL or SQL paths. |
| `--env` | Reads `env.url`, `env.src`, `env.schema.src`, `env.dev`, `env.include`, `env.exclude`, `env.schema.mode`, `format.schema.apply`, and supported `diff` policy from `atlas.hcl`. |

The apply report counts only statements confirmed as applied. The remaining
statements stay pending. On failure, `.Changes.Error.Text` gives the error
and `.Changes.Error.Stmt` identifies the statement when known. A policy
refusal or full rollback leaves all statements pending.

`--dry-run` and `--auto-approve` contradict each other — one asks for the plan
and no execution, the other for execution with no prompt — and the pair is
refused rather than silently resolved
([#1231](https://github.com/stokaro/ptah/issues/1231)):

```text
Error: if any flags in the group [dry-run auto-approve] are set none of the others can be; [auto-approve dry-run] were all set
```

The rule reads the command line, not the environment. `PTAH_DRY_RUN` is not a
typed `--dry-run` for this purpose, so a wrapper that exports it does not turn
every `--auto-approve` in the pipeline into a refusal: the run behaves the way
`--dry-run` alone does, printing the plan and applying nothing.

```bash
PTAH_DRY_RUN=1 ptah-compat schema apply -u "$DATABASE_URL" \
  --to file://schema.sql --dev-url "$DEV_URL" --auto-approve
# -- Planned Changes: … (exit 0, nothing executed)
```

The variable does not work in the other direction either. Typing both flags is
still typing both, so adding `--dry-run` to the command line above is refused
with the same sentence whether or not the variable is exported.

`--env` evaluation includes local variable defaults, locals, `getenv`, `file`,
`fileset`, `format`, `jsondecode`, `jsonencode`, `tolist`, and the supported
`hcl_schema`, `sql`, `external`, `runtimevar`, and `template_dir` project data
sources. Data sources execute only when the selected config depends on them;
dependency order is resolved before command settings are read.

**`--schema`/`-s` and `--include`** scope both sides of the comparison.
`--schema` restricts them to the named schema scopes; `--include` positively
selects top-level resources with Atlas-style glob selectors and `[type=...]`
filters. Repeated values union deterministically, `--exclude` plus disabled
`schema.mode` values subtract afterward, cross-scope dependencies refuse the
plan with explicit diagnostics, and an explicit include selection matching
nothing refuses the apply.

For a live PostgreSQL desired schema, a selected extension outside the default
schema retains its installation schema. A create plans `CREATE SCHEMA IF NOT
EXISTS` followed by `CREATE EXTENSION ... WITH SCHEMA ...`, identical live
placements compare as synced, and drops remain supported. A placement change
plans `ALTER EXTENSION ... SET SCHEMA`, after `CREATE SCHEMA IF NOT EXISTS`
when the schema is new; an extension that is not relocatable fails before SQL
output.

**`--plan file://<path>`** executes a pre-approved local plan file instead of
re-planning. Both plan formats are accepted, detected by content: the Atlas
`.plan.hcl` shape and Ptah's native format_version-1 `.plan.json`.

- A JSON plan is verified against its recorded source fingerprint — a drifted
  target refuses with a stale-plan error — and may run without `--to`.
- An Atlas-format plan requires `--to`, as Atlas does: its
  hashes are Atlas-computed with no local recipe, so the plan is replayed on
  a dev database from the target's current schema, and the reached state must
  equal the `--to` desired state before the target is touched. SQLite targets
  get a throwaway dev database automatically; every other dialect requires
  `--dev-url`.
- Before replaying, statements matching a deny-list of known escape
  constructs are refused by name before anything executes. The lint covers
  SQLite (`ATTACH`/`DETACH`, `VACUUM INTO`, storage-directory pragmas,
  `load_extension`), PostgreSQL (`DO` blocks, routine bodies and dynamic SQL
  calling file-access or `dblink` functions, `COPY ... PROGRAM` or `COPY` with
  a file path, `postgres_fdw`, `file_fdw`), MySQL/MariaDB
  (`LOAD DATA INFILE`, `INTO OUTFILE`/`DUMPFILE`, `LOAD_FILE`,
  `ENGINE=FEDERATED`, `CREATE SERVER`, `INSTALL PLUGIN`/`COMPONENT`,
  `DATA`/`INDEX DIRECTORY`), SQL Server (`xp_cmdshell`, `xp_dirtree`,
  `OPENROWSET`, `OPENDATASOURCE`, `BULK INSERT`, `sp_addlinkedserver`), and
  ClickHouse (`URL`, `File`, `S3`, `HDFS`, `MySQL`, `PostgreSQL` table
  engines).
- **The lint is best-effort, not exhaustive, and it is not a sandbox.** String
  concatenation alone defeats any scanner, so a `--dev-url` must point at a
  database you are willing to have a foreign plan file execute arbitrary SQL
  against.
- **Real enforcement exists only on SQLite dev databases** — the ephemeral one
  Ptah creates for SQLite targets, and an operator-supplied SQLite
  `--dev-url`, since the restriction keys on the dev dialect. Their sessions
  refuse `ATTACH`, `DETACH`, and `VACUUM INTO` at the engine level and cannot
  load extensions; Ptah verifies the restriction is in force before rehearsing
  and refuses to rehearse if it is not. Storage-directory pragmas and
  `writable_schema` are not covered, so the converges-to-`--to` verdict is a
  good-faith check rather than an adversarial one. See
  [Save and execute plan files](../../atlas/schema-commands/#where-enforcement-is-real).
- The replay also runs under `--dry-run`, so a plan can be verified without
  committing to apply it.
- Whenever a desired state is available, the end state is verified again on
  the target after the apply and a mismatch fails loudly; the verification is
  always on, like Atlas's.
- Registry `atlas://` plan URLs are rejected. `--plan` cannot be combined
  with `--file`, `--exclude`, `--schema`, `--include`, or `--edit`, and
  `--dev-url` combines with `--plan` only together with `--to`.

**`--lock-timeout`** bounds waiting for the session advisory lock that
serializes concurrent schema applies against one target. The lock is acquired
before target inspection and planning, held through simulation, confirmation,
and execution, and released on every exit path. It is a duration that defaults
to `10s`; zero or a negative value tries the lock once without waiting, as on
Atlas, and a value that is not a duration is refused by the flag parser. An
elapsed timeout fails before the target is inspected.

PostgreSQL, YugabyteDB, MySQL, MariaDB, SQL Server, and Oracle take a real
lock, and so does an engine whose executable provider offers a lock service;
every other target proceeds unlocked with a stderr note. On Oracle the lock is
a row lock that Ptah keeps on a session of its own; see
[the Oracle page](../../databases/oracle/#the-migration-lock). On a target
that takes no lock, the native `ptah schema apply` refuses a typed
`--lock-timeout` rather than noting it — see
[Apply a desired schema](../../direct/apply/).

**`--lock-name`** replaces the lock name for the run (`ptah_schema_apply` by
default). Runs serialize only against other runs naming the same lock, which is
both how a run coordinates with a different tool and how it opts out of the
default. An empty value is refused; on a dialect without advisory locks the
stderr note names the lock that was not acquired.

**`--skip-lock`** takes no lock at all: a lock another process holds is ignored
rather than waited on, so concurrent applies can interleave. It cannot be
combined with `--lock-name`.

If there are no planned statements and Ptah could not check a declared
object, the closing line says how many objects remain undecided. The
diagnostic on stderr names each object.

**`--dev-url` rehearsal.** `--dev-url` is required when `--to` is a SQL file,
a directory of SQL files or a migration directory, and the apply is refused
without one, with Atlas's `--dev-url cannot be empty` sentence and its link to
Atlas's dev-database page. A database, an HCL or YAML file or a directory of
HCL files needs none, and `PTAH_ATLAS_APPLY_WITHOUT_DEV_URL=1` plans a SQL file
or directory without one.

Before the apply, `--dev-url` rehearses the exact ordered plan on the dev
database — reset, the target's current schema recreated, then the planned (or
edited) statements executed under the same transaction mode. A failed rehearsal
refuses the apply with the target unchanged; the dev database must not be the
target, by its URL
or by what the two servers answer about the database each session selected,
and must share its schema scope. Both comparisons run before the dev database
is reset. The rehearsal runs under `--dry-run` too, so a dry run cannot report
a plan the real apply would refuse.

Native twin: [`ptah schema apply`](../native-commands/).

### `ptah-compat schema plan`

Computes a declarative migration between `--from` and `--to` and saves a
local plan file. A file, published schema or selected project source in
`--from` requires `--dev-url`. Ptah builds the starting state on that empty
database, reads its fingerprint and restores the database. A live database
URL still works directly. The default format is
the Atlas `.plan.hcl` shape — one `plan` block with `from`/`to` fingerprints
and the migration SQL — so the saved file is readable by Atlas's plan reader;
an `--output` path ending in `.json` writes the native fingerprinted JSON
plan (format version 1) instead. Without `--save`/`--output`/`--dry-run`, the
plan document prints to stdout.

**Flags**

| Flag | Behavior |
| --- | --- |
| `--include` | Selects objects on both sides. The selection requires JSON. Omit `--output` or give a `.json` path. |
| `--save` | With `--include`, saves a JSON plan. Otherwise atomically writes `<name>.plan.hcl`, using an Atlas-style UTC timestamp default name or `--name`. Refuses to replace any existing entry at the default path, including a concurrent writer or symlink. |
| `--output <path>`/`-o` | Chooses the location and atomically replaces that entry; a `.json` path selects the native JSON plan format. The plan name recorded inside a JSON plan stays fingerprint-derived unless `--name` is given. |
| `--dry-run` | Prints the plan document without saving. |
| `--auto-approve` | Accepted for Atlas CLI compatibility; a locally saved plan file is approved by operator review, so there is no prompt to skip. |
| `--edit` | Opens the planned SQL in `$VISUAL`, then `$EDITOR`, and saves the plan rebuilt from valid UTF-8 text. Comments round-trip, and dialect-aware statement severity and the destructive marker are re-derived from what you wrote. An edit leaving no statement is refused, and nothing is written. |
| `--name-format <template>` | Templates the name over `.FromHash` and `.ToHash`; hashes use Atlas's measured untagged standard-Base64 representation, and the Atlas template helpers (`json`, `upper`, `add`, `indent_ln`, …) are available. Cannot be combined with `--name`. A rendered `/` or `\` requires explicit `--output`. |
| `--skip-lint` | Accepted as an explicit no-op: `schema plan` runs no lint step, so there is nothing to skip. |
| `--format <template>` | Renders the plan through a Go template instead of printing the plan document. See [Plan report payload](#plan-report-payload). |
| `--directive <line>`/`-d` | Writes a migration directive into the plan file. See [Plan directives](#plan-directives). |
| `--env` | Reads `url` (the plan target), `schema.src`, `dev`, `include`, `exclude`, `schema.mode`, and supported `diff` policy from `atlas.hcl`. |

Rehearsal and end-state verification use the schemas recorded by a native
plan and apply the active environment's `diff.skip` policy in both file
formats. Use the same environment to plan, validate, lint and apply.

The JSON plan preserves provider-native operations alongside SQL, including
their owner binding, safety assessments, and transaction requirements.
It also preserves approved execution input names, without their values.
`schema apply --plan` verifies the source fingerprint and preflights the whole
captured batch before approval. Save native operations with a `.json` output;
HCL, SQL editing, and SQL report templates cannot represent them and refuse.

The JSON plan records the ordered SQL statements with per-statement safety
severity, the dialect, the include and exclude patterns, the schemas the plan reads beyond
a `--from` URL pinned to one schema, and SHA-256 fingerprints of the source and
desired schema states. The `.plan.hcl` shape carries only the
name, the fingerprints, and the migration SQL; Ptah writes its own sha256
fingerprints there (Atlas parses the file but verifies its own
base64 hashes, which have no local recipe), re-derives statement severity at
read time, and refuses to save as `.plan.hcl` a plan computed with `--include` or `--exclude`,
or one whose desired schema names a schema the pinned `--from` URL does not
cover. The shape cannot record either, and without the second the stale-plan
check would not read that schema.

The `.FromHash` and `.ToHash` field names and their untagged standard-Base64
representation were verified against Atlas's own reference; their values still
differ because Ptah fingerprints its independent
representation.

Editing changes the statements and leaves `to` as it was. `from` still describes
the live source database, so apply-time staleness detection keeps working. The
role memberships it covers include those of the roles the statements name, so
after an edit `schema plan` reads the database again and records the `from` the
edited statements call for. A database that moved while the editor was open
keeps the planned value, which apply refuses. `to`
still describes the schema the plan was computed against, which edited SQL may
no longer reach: `schema apply` replays an Atlas-format plan on a dev database
and requires it to converge on `--to` before touching the target, but a native
`.json` plan carries no such replay, so an edited JSON plan is only as good as
its review.

Everything that can refuse the plan without reading its statements — the
`--exclude`/`.plan.hcl` incompatibility, and every `--name-format` failure —
happens before the editor opens, so an edit is never thrown away over a problem
that was decidable beforehand.

A default plan name becomes a file name, so `--name` and `--name-format`
refuse path separators unless `--output` supplies the location separately.
Both flags always refuse control characters, `.`/`..`, and the characters
Windows forbids in a file name (`:*?"<>|`). Atlas's documented
`plan_{{ slice .ToHash 0 8 }}` example works against Ptah's untagged
standard-Base64 hash value; because standard Base64 can contain `/`, use an
explicit `--output` when the rendered name must never depend on file-system
path rules.

#### Plan report payload

`--format` takes the same Go template `schema apply`, `schema diff`,
`migrate apply` and the other reporting verbs take, and renders it instead of
printing the plan document. It selects the output rather than adding to it: a
plan asked to be saved is still saved, and the `Plan saved to file://…` line is
suppressed so it cannot land inside a rendered document.

The JSON report follows Atlas's published `atlasexec.SchemaPlan` type.
`.File` carries `Name`, `FromHash`, `ToHash`, `Migration`, and `Stmts`.
Each statement exposes its SQL as `Text`. Ptah also exposes the following
fields for templates that read the risk assessment of each statement.

| Field | Meaning |
| --- | --- |
| `.Name` | Plan name, which is also the default plan file's base name. |
| `.Dialect` | Target dialect the statements were rendered for. Empty for a plan read back from `.plan.hcl`, which has no field for it. |
| `.From`, `.To` | The plan's source and desired-state fingerprints, the two values the plan file records. |
| `.Exclude` | Exclusion patterns the plan was computed with; omitted when there are none. |
| `.Destructive` | Whether any statement was classified destructive. |
| `.Changes` | Ordered planned statements, each with `.Cmd`, `.Severity` and `.Reason`. Always a list, so a synced schema renders an empty array rather than a sentence. |
| `.Changes[].Access`, `.Changes[].AccessReason` | The access assessment the plan recorded for a statement a feature owner's operation rendered: `widens`, `narrows`, `unchanged` or `unknown`, and why. Empty for every other statement, and left out of `{{ json . }}`. |
| `.MigrationBody` | The plan file's `migration` attribute exactly as written, directives included. Read this to reproduce the artifact; read `.Changes` or `sql` to describe it. |

`sql` renders the statements as one script and takes the same optional indent
argument it takes on `schema diff`. The shared helpers (`json`, `json_merge`,
`upper`, `add`, `indent_ln`, and the color helpers) are all registered — on
`schema diff` the shared set is behind `PTAH_ATLAS_TEMPLATE_EXTENSIONS`
because Atlas offers `sql` alone there, and no such narrower surface exists on
a verb Atlas does not run at all.

```console
$ ptah-compat schema plan --from "$DB" --to file://schema.sql --dry-run --format '{{ json . }}'
$ ptah-compat schema plan --from "$DB" --to file://schema.sql --dry-run --format '{{ sql . }}'
```

An empty or unparseable `--format` is refused before any database is opened,
and nothing is written.

#### Plan directives

`-d`/`--directive` writes a migration directive into the plan file, in the
leading comment block its readers honor — the unbroken run of line comments
that starts the migration body, closed by a blank line. A directive below that
block governs nothing, which is why the position is not the operator's to
choose.

A directive attaches to the first SQL statement. The plan retains its change
comments and any native operations. A plan with no SQL cannot carry a
directive.

Both spellings of a line are accepted: `atlas:txmode none` as the flag's help
spells it, and `-- atlas:txmode none` as a migration file spells it.

| Directive | Honored by |
| --- | --- |
| `atlas:txmode none`, `atlas:txmode file` | `schema apply --plan`, which executes the plan in that transaction mode. |
| `atlas:nolint [<selector>…]` | `schema plan lint`, which silences the named rules over the plan's SQL. |

Anything else is refused rather than recorded, including `atlas:checkpoint`:
a directive a plan file carries and nothing acts on is an instruction the
reviewer approves and the run ignores. `atlas:txmode all` is refused too, and
the refusal names `file` as the value to write instead — a transaction mode is
a file-level directive, and `all` is a global one.

A second `atlas:txmode` is refused whether or not it agrees with the first;
repeated `atlas:nolint` lines are ordinary, since each names its own selectors.

At apply time the directive resolves against `--tx-mode` under the rule a
versioned migration's directive already answers to, through the same code: the
directive wins, except under `--tx-mode all`, where the combination is refused
rather than silently decided.

```console
$ ptah-compat schema plan --from "$DB" --to file://schema.sql -o app.plan.hcl -d 'atlas:txmode none'
$ ptah-compat schema apply --url "$DB" --to file://schema.sql --plan file://app.plan.hcl
```

**Not implemented**

- Registry-bound `--push`, `--pending`, and `--repo` are recorded waivers
  that fail loudly.
- `--schema`, `--include`, and `--lock-timeout` fail explicitly until
  implemented.
- The registry sub-verbs (`approve`, `list`, `pull`, `push`, `rm`) stay
  unsupported-boundary stubs: they arbitrate plan state in a remote registry.
- `test` and `lint` are implemented and have their own sections below. Both are
  separate verbs over a saved plan file, and neither puts a lint or test step on
  `schema plan` itself, so `--skip-lint` is still a no-op there.

Atlas keeps `schema plan` in its Pro registry flow, so this is a free Ptah
capability rather than an Atlas CE stub.
Native twin: [`ptah schema plan`](../native-commands/).

#### `ptah-compat schema plan new`

Creates a plan file for the schema transition. It is `schema plan` restricted
to the flag set Atlas registers on this sub-verb, with saving always on:
Atlas gives `new` neither `--save` nor `--dry-run`, and its documented purpose
is to create the plan file.

The plan is written to `--output`/`-o` when given, and to `<name>.plan.hcl` in
the working directory otherwise; an existing default-named plan file is never
overwritten. An `--output` path ending in `.json` writes the native JSON plan
format. `--edit`, `--name`, `--name-format` and `--format` behave exactly as they do on
`schema plan`, and the same refusals apply to `--repo`, `--lock-timeout`,
`--schema` and `--include`.

`--save`, `--dry-run`, `--push`, `--pending`, `--skip-lint` and `--directive`
are **not registered** here, because Atlas does not register them here.

#### `ptah-compat schema plan validate`

Checks that the plan file named by `-f`/`--file` describes the transition from
the `--from` starting state to the `--to` schema. A file or published
starting state is built and checked on the dev database. On success it writes nothing to stdout and exits 0.

Two checks run, and they are the two `schema apply --plan` runs before it
touches anything:

1. the plan's recorded from-fingerprint must match the live `--from` database,
   for plans carrying Ptah's own `sha256:` fingerprints. An Atlas-written plan
   file carries Atlas hashes with no local recipe, so this check is skipped for
   those and the replay below is the only from-state gate.
2. the plan's statements are replayed on a dev database seeded from the
   target's current schema, and the state they reach must equal `--to`.

The replay always runs, in both plan formats — unlike `schema apply --plan`,
which may skip it for a fingerprint-verified native plan. A matching
from-fingerprint says the plan was computed against this database, not that its
statements reach `--to`, and the second question is the one this command exists
to answer. A SQLite target gets a throwaway dev database; every other dialect
requires `--dev-url`.

An explicit `--dev-url` is refused when it identifies the `--from` target,
even through an equivalent or percent-encoded SQLite path, a symlink or hard
link, or a network URL with different credentials, default-port spelling,
loopback alias, or driver-level endpoint/database override. Network URLs with
the same dialect and selected database name fail closed even across different
endpoints because DNS aliases and replicas cannot be proven independent.
Malformed target and desired-state URLs also fail closed. These shared checks
protect both `schema apply` simulation and `schema plan validate`, and run
before the dev database can be reset.

The plan's SQL is **not** required to equal a freshly computed plan's. Atlas
documents editing a saved plan's `migration` attribute, so what is checked is
where the statements arrive, not how they are spelled.

`--to` is required; without it the command reports Atlas's own wording,
`the flag "to" is required to verify the provided plan`. `--exclude` is
refused: a JSON plan records the patterns it was computed with and the Atlas
`.plan.hcl` shape records none at all, so flag-supplied patterns would verify a
different transition than the plan describes. Registry plan URLs
(`atlas://…`) are refused like they are on `schema apply --plan`.

#### `ptah-compat schema plan lint`

Analyzes the SQL of the plan file named by `-f`/`--file` and prints what Ptah's
migration lint rules find, without changing the target database.

The plan is verified before it is analyzed, with the same two checks
`schema plan validate` runs and on the same terms, including the `--dev-url`
refusals above. A plan that fails either check is refused, and nothing is
analyzed: a report about a plan that does not describe this transition would be
an accurate report about a change nobody is about to make.

The analysis is the one `ptah-compat migrate lint` runs over a migration file
holding the same SQL — the same rules, named the same way, and the same
`atlas:nolint` directives silence it. The report goes to stdout: a header
naming the number of statements analyzed, the findings grouped by analyzer with
their suggested fixes, and a summary carrying the schema-change and diagnostic
counts.

**Findings do not change the exit code.** A plan carrying a destructive change
exits 0 with the change described. A plan is a document an operator reviews and
approves, the lint report is what they review it with, and a report that
refuses on their behalf is one they cannot approve anything with. Both of the
following are deliberate:

- Set `PTAH_ATLAS_PLAN_LINT_FAIL_ON_ERROR=1` when a pipeline needs the report
  to gate. An error-severity finding then exits 1, with the report still on
  stdout so the failure names its own reason.
- Every run states on stderr what the report is a statement about. Ptah's rule
  set is its own and does not name every hazard a schema change can carry, so
  "no diagnostics found" means "these rules found nothing", not "this plan is
  safe". [Lint rules](../lint-rules/) records what each rule covers. The
  statement is printed on the clean run too, because that is the run that reads
  as an all-clear; it goes to stderr so a pipeline capturing stdout keeps a
  document of findings and nothing else.

`--format` renders the verified plan with the migration lint report under
`.Lint`. Use `{{ json . }}` to read both `File` and `Lint` with `atlasexec`.
`--exclude`, `--repo`,
`--lock-timeout`, `--schema` and `--include` are refused for the same reasons
they are on `schema plan validate`.

#### Evidence for the three local sub-verbs

The **flag sets** of `new` and `validate` match a sanitized standard Atlas
v1.3.0 help bundle captured on 2026-08-02 with the exact binary and artifact
SHA-256 values pinned in testdata, and the published
[Atlas CLI reference](https://atlasgo.io/cli-reference). The flag set of `lint`
comes from that published reference alone; it carries the same set as
`validate`, and the two are written out separately in the tests so a later
divergence in one cannot silently rewrite the assertion for the other. Their
**behavior** is not established by help, and Atlas Community Edition (CE)
settles nothing because it aborts the entire `schema plan` path. Ptah records
that limitation in tests and documentation instead of printing development
provenance during normal commands; successful `new` and `validate` runs keep
stderr empty, and a `lint` run keeps stdout to its report. The runtime comparison is limited
to the behaviors covered by the artifact tests.

The validation tests do not rely only on plans written by Ptah. They also run
an Atlas-produced `.plan.hcl` artifact against live
SQLite, then mutate the source, desired schema, migration SQL, HCL syntax, and
statement set. Its versioned bundle includes source and desired SQL plus a
manifest of file hashes, known capture facts, and the original evidence that
was not preserved. Every invalid semantic variant is refused without changing
the target. Structurally valid Atlas Base64 SHA-256 `from` and `to` hashes are
treated as unauthenticated metadata because their derivation is not public;
malformed values are rejected. The replayed end state, not a foreign hash, is
the integrity boundary.

#### `ptah-compat schema plan test [paths]`

Pass one or more files or directories, or omit the paths to read the working
directory. Each case resolves `file()`, schema snapshots and saved plan paths
relative to its own test document. Duplicate case names fail across all paths.

The command runs `test "plan"` cases from Atlas `.test.hcl` files against a throwaway
database. A case establishes a starting state, applies a saved plan file, and
asserts what the plan did:

```hcl
test "plan" "add_email" {
  schema {
    url = "file://snapshots/v1.sql"
  }

  exec {
    sql = "INSERT INTO users (id, name) VALUES (1, 'Ada')"
  }

  apply {
    url = "file://plans/add_email.plan.json"
  }

  exec {
    sql    = "SELECT email FROM users WHERE id = 1"
    output = "ada@example.com"
  }
}
```

| Block | Does |
| --- | --- |
| `schema { url }` | Brings the database to the state that source describes. Applied through the same convergence path `apply_schema` uses. |
| `apply { url }` | Reads the plan file and runs its statements, through the same reader and executor as `schema apply --plan`. |
| `exec { sql }` | Runs a statement. With `output`, compares the entire result in CSV or table format. |

Steps run in the order they are written, which is what makes a case mean
anything: a plan describes a transition **from** a state, so `schema` has to
establish that state before `apply`.

Before the plan runs, its recorded from-state is checked against the database
the case established. A snapshot that has drifted away from the state the plan
was computed for is testing that plan against a state it was never meant for,
and the case fails rather than reporting whatever the statements happened to do
there. Only a plan carrying Ptah's own sha256 fingerprint is checked: an
Atlas-authored plan's hashes have no local recipe.

The plan's own statements are executed, never recomputed. A plan file that
stopped matching what the planner now produces is precisely what this verb
exists to catch, and recomputing would hide it.

`--dev-url` names the throwaway database, and takes a `docker://` value like
every other verb that provisions one. Without it a SQLite database is created
per case and removed afterwards. An explicit dev database must be empty.
Ptah resets it even if a case fails. Pass `--var name=value` for variables
that the test document declares. `--run` filters cases by name, and a filter
matching nothing is refused rather than reported as a pass.

A `schema` snapshot is read as the dialect of the server the dev database
answers with, not the dialect its URL scheme names. A `postgres://` URL that
reaches CockroachDB reads a snapshot holding a `NOT VISIBLE` index, and a
`mysql://` URL that reaches MariaDB reads one holding an `IGNORED` index.

`test "schema"` and `test "migrate"` cases in the same files are left to
`schema test` and `migrate test`.

`lint` was deferred alongside it for a different reason, and that reason is
answered rather than outstanding. The worry was a linter in a gating position
reporting clean on a plan a wider rule set would flag. Ptah's answer is to take
the gate out of the default and put the coverage on the output: the verb
reports, the exit code is not a verdict unless a pipeline asks for one with
`PTAH_ATLAS_PLAN_LINT_FAIL_ON_ERROR`, and every run says on stderr that a
report without findings describes the rules rather than the plan. The analyzer
coverage itself is not private to this verb — it is the published set in
[Lint rules](../lint-rules/), reported identically by `ptah-compat migrate
lint`.

#### Registry sub-verbs

`ptah-compat schema plan approve`, `list`, `pull`, `push` and `rm` are
registered and not implemented, because each targets an account-bound hosted
registry protocol. `--help` reports that the command is not implemented and
exits `0`; direct execution reports the same and exits `1`:

```text
$ ptah-compat schema plan list
Error: ptah-compat schema plan list is not implemented by Ptah
```

`new`, `validate`, `lint` and `test` are the sub-verbs that run locally, and
each has a section above.

### `ptah-compat schema diff`

Diffs two desired-state sources and prints migration SQL.

**Sources.** Each of `--from`/`-f` and `--to` accepts one of:

- local `file://` schema files with `.hcl`, `.yaml`, `.yml`, or `.sql`
  extensions;
- one directly connectable database URL, whose live schema is introspected;
- one migration directory (a `file://` directory containing `atlas.sum`)
  replayed on the required `--dev-url` dev database;
- one `atlas://<repository>` reference to a schema artifact, when
  `PTAH_ATLAS_REGISTRY` or a `repo` block of `atlas.hcl` names the registry;
- one `env://<attribute>` reference resolved through the evaluated `atlas.hcl`
  env.

An unsupported scheme fails during validation. The SQL dialect is pinned by `--dev-url` first, then by `--from` and `--to` database URLs.

**Dev database.** A side that is a schema file, a schema directory or a
migration directory needs `--dev-url`, and without one the diff exits 1 with
Atlas's `--dev-url cannot be empty` before any database is contacted; Atlas
appends a link to its dev-database page when the first such side is SQL or a
migration directory, and so does Ptah. Two database URLs need none.
`PTAH_ATLAS_DIFF_WITHOUT_DEV_URL=1` compares a schema file with a database
without one, as the native twin does.

**Flags**

| Flag | Behavior |
| --- | --- |
| `--format` | Atlas-style templates over `.From`, `.To`, `.Changes` and `.MarshalSQL`, with `sql` alone, as in Atlas. `PTAH_ATLAS_TEMPLATE_EXTENSIONS=1` adds each change's statement and the shared helpers. |
| `--exclude` | Filters resources out of both sides before diffing, as do disabled `schema.mode` values. |
| `--schema`/`-s`, `--include` | Positively scope both sides, with the same selection semantics as `schema apply`. |
| `--env` | Reads `env.schema.src`, `env.dev`, `env.include`, `env.exclude`, `env.schema.mode`, `format.schema.diff`, and supported `diff` policy from `atlas.hcl`. |

Selection order matches `schema apply`: schema universe for schema-owned
resources, include selection, exclusion last, and cross-scope dependency
diagnostics. Database-wide extensions remain on both sides regardless of
installation placement. An extension-only `--include` selects their qualified
or bare identities; when a non-extension resource matches, all extensions ride
as non-removing support even beside extension selectors. Schema-only and
extension-only scopes remain authoritative for extension removal. Exclusions
still subtract afterward. A selection that matches neither side exits 1 with
no diff output rather than reporting a synced schema.

Native twin: [`ptah schema diff`](../native-commands/).

### `ptah-compat schema fmt`

Formats local `.hcl` files using HCL canonical layout. Native twin:
[`ptah schema fmt`](../native-commands/).

### `ptah-compat schema clean`

Cleans user-owned schema objects through Ptah's destructive database-cleanup
runtime.

| Flag | Behavior |
| --- | --- |
| `--dry-run` | Prints the planned cleanup. |
| `--auto-approve` | Skips the interactive confirmation, which is otherwise preserved. |
| `--include` | Full mode only. Keeps objects matched by Atlas resource selectors; dependent cleanup rows such as foreign keys and implicit sequences ride with their table. An owned sequence cannot be selected without its table. |
| `--exclude` | Full mode only. Subtracts objects matched by Atlas resource selectors. Every independently writer-owned object kind remains selectable; an owned sequence cannot be preserved while its table is selected for removal. |
| `--format` | Renders Atlas-style templates over the cleanup plan. The template's `.Applied` is a boolean. JSON carries an `Applied` file with the executed statements under `Applied.Applied` and omits the file on a dry run. |
| `--env` | Reads `url`, `format.schema.clean`, `exclude`, `schema.mode` and `schemas` from the env in `atlas.hcl`. The cleanup drops nothing outside `schemas`: a URL selecting a schema the list leaves out is refused, and on a whole MySQL or MariaDB server only the listed databases are dropped. |

The plan reports the object kinds the target dialect's cleanup really destroys,
so a `--dry-run` or `--format` report is not narrower than the apply:

| Dialect | Reported and destroyed |
| --- | --- |
| PostgreSQL family | Foreign keys, tables, views, materialized views, enum, domain, composite and range types, and functions. |
| MySQL, MariaDB | Foreign keys, tables, views, stored functions and procedures, events, and MariaDB sequences. |
| SQLite | Tables and views. |
| SQL Server | Foreign keys and tables. Views are not dropped, so they are not reported. |
| ClickHouse | Tables of every engine, views, materialized views, live and window views, and dictionaries. A materialized view is removed with `DROP VIEW`, after the storage table it owns and the table a failed refresh left, which the plan drops first and a selector keeps or drops with its view. Each `Cmd` names its object with the database. |

PostgreSQL also reports standalone sequences, foreign tables, procedures,
aggregates, operators, operator classes and families, collations, conversions,
text search objects, user casts that depend on a type or function in scope,
and default privileges. PostgreSQL drops internal casts with their type.
Setting `objects = false` keeps user casts, conversions and text search
objects out of the cleanup plan.

On a database an executable provider serves, the plan is the provider's own
list of what its cleanup removes, each object under the provider's name for its
kind. Its changes carry an empty `Cmd`, because the provider runs its own
statements, and the text output names each object by kind and name instead.
The provider removes the whole list or nothing, so a plan that `--include` or
`--exclude` narrowed is refused before anything is dropped.

Ptah's own migration revision table is included in that accounting. On
PostgreSQL, MySQL, MariaDB and SQL Server the cleanup destroys it like any other
table, so the plan names it and the operator confirming a destructive run is
confirming the loss of the record of which migrations have been applied. On
SQLite the cleanup keeps it, so it is neither reported nor destroyed. Both
revision-table layouts are covered, Ptah's `schema_migrations` and the
Atlas-compatible `atlas_schema_revisions`, and a revision table configured under
any other name is reported as the ordinary table it is.

Objects that vanish as collateral of a listed drop are not listed separately:
indexes, triggers, non-foreign-key constraints, RLS policies, and comments. The
report order is alphabetical by object kind rather than an execution order. An
unscoped cleanup rebuilds its statements from the live catalog; a scoped
cleanup executes the reported `Cmd` values in a separate deterministic order
that removes known dependents before their dependencies. PostgreSQL uses live
catalog depth to order dependent views and materialized views of the same kind.
ClickHouse orders every object by the loading dependencies its catalog reports,
so a Dictionary-engine table goes before the dictionary it reads.
Every PostgreSQL-family target retries selected dependencies after a `RESTRICT`
refusal.

Where the server drops a second object with a listed one, a plan that keeps
that object is refused before anything is dropped, and so is its `--dry-run`.
ClickHouse 24.10 does this
with `DROP VIEW` to a table that took the name of a materialized view's storage
after the storage moved to another database.

Whether an external dependency undoes the earlier selected drops depends on the
server:

- PostgreSQL runs the complete scoped plan in one transaction, so the refusal
  rolls back earlier selected drops instead of leaving a partially cleaned
  schema.
- CockroachDB 25 and later commit each schema statement as it runs, so each
  drop runs on its own. The drops that ran before the refusal stay, and the
  error names them.
- YugabyteDB runs each selected drop separately at its default setting. A
  refused plan keeps earlier drops, and the error names them.

PostgreSQL `SERIAL` and identity sequences are recognized as implicit table
children, execute after their parent table, and are not reported as forbidden
standalone sequences by the strict CE oracle profile. A selector that tries to
make the owned sequence and its table disagree is refused before mutation.
Function objects and changes expose full declaration `Parameters`.

PostgreSQL-family scoped drops use `RESTRICT`, so the database refuses a
selected parent when an unselected view, foreign key, or other catalog
dependency still refers to it. The narrowed command cannot cascade beyond the
objects its plan reports.

Function `Cmd` values use PostgreSQL identity arguments, so overloaded,
defaulted, and OUT-only functions remain distinct and executable.

Native twin: [`ptah db drop-all`](../native-commands/), which drops supported objects
in the same scope. PostgreSQL cleans only the connected schema (`public` by
default) and lists the other user schemas it keeps. It registers no `--include` or `--exclude`, so the
narrowed cleanup this command performs is reachable only here.

### `ptah-compat schema test [paths]`

Forwards to `ptah schema test`.

| Atlas flag | Native equivalent |
| --- | --- |
| `-u`/`--url` | `--root-dir`. Accepts Go annotations, a SQL or HCL file, or a live database URL. |
| `--dev-url` | An empty dev database. Ptah resets it after the run. Without this flag, each case gets a temporary SQLite database. |
| `--run` | The native case-name filter. |
| `--var` | Repeatable HCL schema-variable values. An explicit `--url` keeps these values; a project `data.hcl_schema` source uses its block-scoped `vars`. |
| Optional paths | YAML or `.test.hcl` files and directories of cases. The default is `./tests`. |

With `--env`, `schema.src` supplies the desired schema URL and `dev` the dev
database. The native `PTAH_ROOT_DIR`, `PTAH_SCHEMA_FILE`, `PTAH_SOURCE_DB_URL`
and `PTAH_DB_URL` are not read, with or without `--env`: name the desired schema
with `-u`, `PTAH_URL` or `atlas.hcl`. The positional paths name the
test documents. `PTAH_DIR` names the migration directory on this surface. A
source from `data.hcl_schema` keeps that source's variable scope, including an
empty scope that excludes run-wide values.
Exit codes match the native runner: 0 when all cases pass, 1 on test failure.

Atlas keeps `schema test` in its Pro build, so this is a free Ptah capability
rather than an Atlas CE stub.

### `ptah-compat schema push`

Publishes the desired schema selected by `--url` or `src`.
The command uses `schema.repo` to choose storage and supports a write-once
`--version`.

Pass the repository as `name` or `name:tag`. An untagged name uses `latest`
unless `--tag` selects a tag. Use
[repository storage in atlas.hcl](../../atlas/project-config/#the-repo-block-names-the-storage)
to configure the primary and backups. Strict CE mode refuses this command.

## Related pages

- Runnable migrate workflows and format template fields:
  [Atlas migrate commands](../../atlas/migrate-commands/).
- Runnable schema workflows and format template fields:
  [Atlas schema commands](../../atlas/schema-commands/).
- Measured compatibility evidence: [Conformance](../../atlas/conformance/).
