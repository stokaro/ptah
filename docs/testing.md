# Declarative Database Testing

Ptah provides two native commands for repeatable migration and desired-schema
tests:

- `ptah migrations test` runs migration steps and assertions.
- `ptah schema test` applies a desired schema before running assertions.

Both commands use the exported `migration/dbtest` engine, require no account or
cloud service, and support text, JSON, and HTML reports. Atlas keeps the
corresponding testing framework outside its open-source core. On the
Atlas-compatible surface, the `ptah-compat` binary's `migrate test` and
`schema test` verbs forward to these
native runners: `--dir` / `-u --url` select the migration directory or desired
schema, `--dev-url` the throwaway database, and `--run` the case filter. The
executable payload is either a Ptah-native YAML file or an Atlas `.test.hcl`
file; the two live side by side in one directory and the section below says
what each `.test.hcl` may contain.

## Test Case Format

Each `*.yaml` or `*.yml` file under `--dir` contains a top-level `cases` list.
Files are loaded in lexical order. A case has a name and an ordered list of
steps. It may also set `cleanup`, a list of steps that run after the case in
reverse order, `skip: true`, and `parallel: true`. They behave as
[the HCL attributes and blocks of the same name](#what-a-case-takes). Every step
must set exactly one action:

| Action | Behavior |
| --- | --- |
| `migrate_to` | Migrate to a non-negative integer version, `latest`, or `0`. The step fails when no migration has the version. Migration tests only. |
| `apply_schema` | Apply the Go-annotation desired schema from `--root-dir`. Write `apply_schema: true`. |
| `seed` | Apply matching seed files through `migration/seeder`. Requires `env`; `dir` overrides the run-level seed directory. |
| `exec` | Execute raw SQL. |
| `dataset` | Load the rows a manifest names, from CSV files or generators, sampled and masked, in one transaction. Requires `manifest`. PostgreSQL only. |
| `assert` | Execute a query and check one assertion. |
| `script` | Run the statements of a data script file. Requires `kind` and `file`; takes `run`, `vars` and one of `output`, `match` or `error`. |
| `log` | Write a message to the report. It reaches no database and cannot fail. |
| `external` | Run a program. Requires `program`, a list of arguments; takes `working_dir` and one of `output` or `match`. See [When an `external` step is allowed to run](#when-an-external-step-is-allowed-to-run). |

A step may also set `name`, a label for the report, and `profile: true`, which
marks the change that `--profile` measures.

Schema tests converge the desired schema before each ephemeral case, or once for
a shared explicit database. An `apply_schema: true` step repeats the live
introspection, diff, and apply operation. It reports `desired schema already
applied` when nothing changed and repairs supported drift otherwise.

`apply_schema` owns only objects declared by the desired schema. It does not
drop unrelated objects created by migration steps. For example, it keeps
ClickHouse row policies, settings profiles and named collections, SQL Server storage objects, security policies and extended properties,
and TimescaleDB continuous aggregates that the schema leaves out.
Planning uses the live
server's dialect capabilities and identifier semantics. Roles and grants are
rejected because they can mutate cluster-scoped security state outside the
throwaway database lifecycle.

```yaml
cases:
  - name: users migration
    steps:
      - name: migrate history
        migrate_to: latest
      - name: apply desired audit schema
        apply_schema: true
      - name: load test fixtures
        seed:
          dir: ./seeds
          env: test
      - name: insert user
        exec: INSERT INTO users (name) VALUES ('ada')
      - name: one user exists
        assert:
          query: SELECT id FROM users
          row_count: 1
```

Unknown YAML fields are rejected. Multi-document YAML files are supported, and
all documents contribute cases.

Case names must be unique across everything one run loads: a name repeated in
two files, in two documents of one file, or twice in one `cases` list fails the
load. A collision between two files names both of them; a collision inside one
file names that one.

Comparison removes surrounding whitespace but does not fold case, because that
is the line `--run` already draws. `--run` is an unanchored regular expression,
so `--run dup` selects both `dup` and `dup ` — write it expecting one case and
you silently run two. It selects only the first of `dup` and `DUP`, so those
stay two distinct cases.

## Atlas `.test.hcl` Files

For `ptah-compat migrate test`, `ptah-compat schema test` and
`ptah-compat schema plan test`, pass any mix of files and directories.
The runner reads paths in argument order and files in each directory in
name order. Case names must be unique across the selected kind. `file()`
reads relative to the document that calls it. An explicit file must be a
test document.

Both commands also read Atlas-format `*.test.hcl` files from `--dir` alongside
the YAML above. A file is a sequence of `test` blocks, each labeled with its
kind and its name, whose body is an ordered list of step blocks:

```hcl
test "schema" "users_insert_select" {
  exec {
    sql = "INSERT INTO users (id, name) VALUES (1, 'ada')"
  }
  exec {
    sql    = "SELECT name FROM users WHERE id = 1"
    output = "ada"
  }
}
```

Three kinds exist, and each is loaded by one command:

| Kind | Loaded by |
| --- | --- |
| `test "migrate" "..."` | `ptah migrations test` |
| `test "schema" "..."` | `ptah schema test` |
| `test "plan" "..."` | `ptah-compat schema plan test` |

| Step | Attributes | Behavior |
| --- | --- | --- |
| `exec` | `sql`, optional `output` or `match`, optional `format` | Runs the statement, and compares its result when either assertion attribute is present. See below. |
| `catch` | `sql`, optional `error` | Expects the statement to fail. Without `error` the expectation is only that something failed; with it, the message must match that unanchored regular expression. A statement that succeeds fails the case either way. |
| `assert` | `sql`, optional `error_message` | Expects the statement to answer a single true value. A false answer is a failing test rather than an invalid case, and `error_message` is appended to the failure so the report says what the question meant. |
| `log` | `message` | Records the message where it stands among the steps. It reaches no database and cannot fail, so it never decides whether a case passed. |
| `cleanup` | `sql` | Runs after the case body rather than in it. See below. |
| `external` | `program`, optional `working_dir`, optional `output` or `match` | Runs a program. Refused unless the run authorizes it. See below. |
| `migrate` | `to` | Migrates to that version, as `migrate_to` does in YAML. |
| `schema` | `url` | Establishes the starting state. Plan cases only. |
| `apply` | `url` | Applies the saved plan file that URL names. Plan cases only. |

Everything above is available in a `test "plan"` case too, and `for_each` earns
its place there: an instance can select the plan file it applies, so one case
covers several plans.

```hcl
test "plan" "each_plan" {
  for_each = { email = "add_email", nickname = "add_nickname" }
  parallel = true

  schema { url = "file://snapshots/v1.sql" }
  catch  { sql = "SELECT ${each.key} FROM users" }
  apply  { url = "file://plans/${each.value}.plan.hcl" }
  exec   { sql = "SELECT ${each.key} FROM users" }
}
```

The `catch` before the `apply` is what makes the case measure anything: it
establishes that the column is absent, so the `exec` after the plan can only
pass because the plan added it.

### What a case takes

A `test` block carries three attributes of its own, beside the step blocks in
its body:

| Attribute | Behavior |
| --- | --- |
| `for_each` | Expands the case into one instance per element. A mapping names its instances by key, `<case>/<key>`; a collection names them by position, `<case>/1` and so on. |
| `skip` | An expression. When it is true the instance is reported as skipped and none of its steps run. |
| `parallel` | An expression. When it is true the case may run at the same time as other parallel cases. |

A mapping is named by its key rather than by its position because a mapping
iterates in sorted key order, so a position moves whenever a key sorting earlier
is added. A `--run` naming an instance would then select a different case
without saying so, and a report would name an instance nothing could be traced
back to. A collection has no such identity, so there position is the name.

A top-level `variable` block accepts `description`, `type` and `default`.
Supply a required variable with `--var name=value`. Ptah converts the default
and any override to the declared type and names the variable on error.
For `type = bool`, `--var on=true` lets `skip = var.on` read a boolean.
For `type = list(string)`, `--var xs=a` supplies a one-element list.

```hcl
variable "prefix" {
  default = "acct"
}

test "schema" "accounts" {
  for_each = { small = 1, large = 1000 }
  skip     = each.key == "large"

  exec {
    sql = "INSERT INTO accounts (name, size) VALUES ('${var.prefix}-${each.key}', ${each.value})"
  }
}
```

Test expressions use the schema HCL functions. They include `format`,
`join`, `upper`, `trimspace`, `length`, `replace`, `jsonencode` and
`urluserinfo`. In an `external` step, for example,
`urluserinfo(self.dev_url, "testing_user", "pass")` selects a test account.
Use a `log` step to write to the report.

A null leaves an optional attribute unset, so an instance of a `for_each` case
can go without one: `output = each.value == "" ? null : each.value`. A null in a
required attribute such as `sql` or `program`, or as an element of `program`, is
refused with the file, the line and the attribute.

Inside a case the following references also resolve.

| Reference | Resolves to |
| --- | --- |
| `each.key` | The element's position over a collection, and the key itself over a mapping. |
| `each.value` | The element. |
| `self.name` | The instance's own name, `accounts/1` rather than `accounts`. |
| `self.dev_url` | In steps and cleanup, the address of the database assigned to this case, including an isolated database for a parallel case or a profiling run. |
| `file("payload.sql")` | The file's contents, read from the directory holding the test. |

Two of those repay a second reading. `each.key` differs by what is iterated, so
a case written against a mapping and later pointed at a list changes what its
key means. And a mapping iterates in **sorted key order** rather than the order
its keys were written, which is what makes a report reproducible.

`file()` reads only inside the directory that holds the test file, which is the
directory `--dir` names rather than wherever the command was run from. An
absolute path, a parent traversal, and a symbolic link pointing outward are each
refused, because a test file is repository-controlled and evaluated before
anything runs.

### When a case may run in parallel

`parallel` is honored only where each case gets a database of its own, which is
what `ptah schema test` and `ptah migrations test` do when no database URL is
given: a case is provisioned a throwaway database, runs against it, and it is
removed afterwards.

Naming a database URL does not take that away. A file that asks for `parallel`
opts into per-case isolation, so each case gets a database of its own **on the
server that URL names**, created for it and dropped afterwards -- which is what
lets `ptah-compat schema test` and `ptah-compat migrate test` run a parallel
file at all, since an Atlas-shaped invocation always supplies `--dev-url`.

The opt-in is per RUN rather than per case, and that is worth knowing before
using it: one `parallel` case anywhere in `--dir` gives EVERY case in that run a
database of its own, including the cases that never asked. A suite whose second
case reads what its first case wrote will stop working the moment a third case
is marked parallel.

For native test commands, serial cases share an explicit `--db-url`.
With `ptah-compat migrate test`, `schema test` and `schema plan test`,
a single case runs on the empty dev database you selected. With multiple
cases, each gets its own database on that server. A schema test
applies the desired schema there before its steps run. A failed case
cannot leave objects or rows for the next one.

Where a dialect has no way to give a case its own database, a parallel case is
**refused** before anything runs rather than quietly sharing one. On an engine
an executable provider serves, a case gets a realm the provider creates inside
the database the URL names, when the engine declares `database.dev-realms`; a
URL the provider creates no realm in is refused the same way.

A disposable database provisioned by `--dev-url docker://...` is released when
the command returns, including the return an interrupt causes, because the
release is deferred at the point the container is provisioned. Nothing else in
the test path starts a container.

Two properties hold whatever the schedule was. The report lists cases in
document order, so two runs of one file are comparable; and every case
contributes a result: a suite that reported success while some of its cases
never ran would be green, shorter by however many went missing, and silent about
which ones.

`parallel` is per case, so a file may mix parallel and ordinary cases, and a
skipped case stays skipped either way.

### When a `cleanup` runs

A `cleanup` block leaves the case body and joins the case's teardown, wherever
it is written among the steps. These rules decide its behavior, and each is a
promise rather than an implementation detail:

- **It runs in reverse written order.** A cleanup written beside the setup it
  undoes is therefore correct without the author arranging anything: the last
  thing created is the first thing removed.
- **It runs whatever the body did** — after it passes, after a step fails, after
  a `catch` handles an expected failure, and after the run is canceled. A
  teardown that only ran on success would release nothing on exactly the runs
  that left something behind.
- **Its SQL runs on the session of the case and on no other.** A cancellation
  usually ends that session. The steps then do not run, and the error names
  them: on another session they would act without the search path, role and
  temporary tables the case had set.
- **It does not stop at its own first failure.** A cleanup exists to release
  something, and stopping would leave everything after the failure held.
- **It runs against the case's own database**, the one the body used.

A cleanup failure fails the case without displacing the body's failure. Both
appear as steps, in the order they happened, and each report marks which is
which: the text report writes `cleanup step`, the JSON document carries
`"kind": "cleanup"` on the step and `cleanup_failed` on the case, and the HTML
page labels the step. A reader sees the check that failed and the teardown that
failed as the two separate problems they are: a
failed check is a defect in what the case asserts, and a failed teardown is a
database left dirty. The JSON document carries `cleanup_failed` on the case for
a consumer that needs to tell them apart without reading the steps.

A skipped case runs no cleanup, because nothing was set up.

### When an `external` step is allowed to run

An `external` step runs a program on the machine executing the suite, which is a
larger authority than the rest of a test file has. Ptah therefore refuses one by
default and the refusal is a **load** failure: it happens before any database is
provisioned, so a directory whose last case runs a program does not first create
a database and apply a schema. Pass `--allow-config-exec` to authorize it. The
refusal names that flag, the case, the step and the program. The variables
`PTAH_ALLOW_CONFIG_EXEC` and `PTAH_ALLOW_EXTERNAL_TEST_COMMAND` grant the same
permission.

`program` is a list, and that is the security property rather than a spelling
convention. Its elements become an argument vector, so the program is executed
directly and nothing a test file writes is interpreted as shell syntax; a value
holding spaces, quotes or semicolons is one argument. A `program` written as a
string is refused rather than split, because splitting it is how an argument
vector silently becomes a command line.

The step passes when the program exits zero and whichever expectation it carries
holds: `output` compares the standard output after surrounding whitespace is
removed, and `match` tests it against an unanchored regular expression. Writing
both is refused. A step with neither only asserts a successful exit, which is
what a fixture whose job is a side effect wants. Standard error is not compared,
so a warning or a progress line does not fail the check. When the step fails,
its message shows what the program wrote there.

The combined standard output and standard error must fit in 1 MiB. A larger
result fails the step even if its final lines match. A timeout or cancellation
stops the program and its process group on Unix.

There is no `timeout` attribute. The bound belongs to the runner rather than the
document, so a test file can neither raise nor remove it.

### What an `exec` compares

A case keeps its SQL session across `exec`, assertions and cleanup. For
example, you can start a transaction in one step and roll it back in another.
On PostgreSQL and SQLite an open transaction after cleanup fails the case and
Ptah rolls it back. Finish the transaction before a migration, seed or schema
step. Those steps may run on another connection. On SQLite, `migrate_to`
shares the SQL session so it can use a database you attach in an `exec` step.

A step runs its statements in order on one connection and stops on the
first error. It checks the result of the final statement. A temporary table
created in the step is visible to that final query.

`output` compares the **whole** result rather than its first value, so a query
answering more rows or columns than the author expected fails instead of passing
on the first one it finds. `format` selects the rendering: `csv`, the default,
puts one row per line with values separated by commas; `table` draws a header, a
rule beneath it, and one padded cell per value.

Write `format = table` or `format = csv`. Quoted values work too. A
table comparison ignores the optional space before the first heading,
padding at the end of each line and the last newline of a heredoc.
CSV comparison preserves whitespace.

In a result set, Ptah writes `NULL` as `<nil>`. A date reads `2024-01-23`.
A timestamp reads `2024-01-23 00:51:54`, with a fractional part when needed.
The separate YAML `scalar` comparison keeps its RFC 3339 rule. CSV quotes a
cell containing a comma, a double quote or a line break and doubles any
double quotes inside it. The row returned by `SELECT 'a,b', 'c'` therefore
reads `"a,b",c`.

`csv` and `table` are the whole set, and a `format` naming anything else is
refused with its file and line rather than rendered as the default. The two
renderings genuinely differ, so an author who wrote `tabel` and was given CSV
would have their assertion checked against a layout they did not ask for and be
told it held.

In `.test.hcl`, `match` searches the whole rendered result with an unanchored
regular expression. Choose `output` or `match`. Either takes `format`. Ptah
rejects an empty `format` and a `format` without either check. In YAML,
`match` searches the first value unless you set `result_layout` to `csv` or
`table`.

### What a report marks

A report tells three passing outcomes apart, because `passed` alone describes
two of them wrongly. An ordinary step carries no marker; a `log` is marked
`LOG`, since it reached no database and checked nothing; and a `catch` whose
statement failed as expected is marked `CAUGHT`, since it passed *because*
something went wrong. A cleanup step keeps the ordinary `PASS` or `FAIL` word -- whether it worked is
the same question as for any other step -- and says which half of the case it
belongs to beside its name, as `cleanup step`.

The marker appears in the text report's status column, as
`kind` in the JSON document -- absent for an ordinary step, so a report of
nothing else is byte-identical to one from before the field existed -- and as
the label and CSS class in the HTML page.

A YAML case's `error_contains` step is marked `CAUGHT` for the same reason an
HCL `catch` is: it passed *because* something went wrong. The step's verdict,
its detail and the run's exit code are unchanged -- only the word in the status
column is, and the JSON gained `kind` alongside the fields it already had.

An interruption is never one of these. A caught step passes because the database
refused what it was asked, so a canceled context or an expired deadline fails
the step rather than satisfying it -- otherwise an interrupted run would report
that all of its expected failures occurred.

A **case** has a fourth state beside passed and failed. A skipped case is marked
`SKIP`, carries no steps because none ran, counts in its own column of the
summary line, and is neither a pass nor a failure: folding it into the passes
would tell a reader that a check they rely on ran, and dropping it from the
report would make a skipped case indistinguishable from one nobody wrote. The
summary line therefore always states four numbers:

```text
4 cases, 2 passed, 1 failed, 1 skipped
```

Ptah rejects nested blocks in a step or `variable` declaration, even in a
test of another kind. The error names the block, file and line.
An unknown step, an unknown attribute, a `test` block without exactly two
labels, and a `schema` or `apply` step outside a plan case are each refused by
name rather than ignored. Step order is significant and is preserved, so an
`exec` that writes a row runs before the `exec` that reads it back.

A run loads only blocks of its own kind, so uniqueness is checked over what
that run actually loads rather than over everything on disk. A directory pairing
`dup` in `a.yaml` with a `test "migrate" "dup"` block therefore loads clean
under `ptah schema test`, which never sees the migrate case, and is rejected by
`ptah migrations test`, which loads both.

## Assertions

An `assert` step requires `query` and exactly one condition:

| Condition | Behavior |
| --- | --- |
| `row_count` | Count returned rows and compare with the non-negative integer value. |
| `scalar` | Compare the first column of the first row as text. |
| `match` | Search the first value with an unanchored regular expression, or the whole result when `result_layout` is set. |
| `true` | Require one value that is true. `message` is added to the failure. |
| `result_set` | Compare the whole result, in the layout `result_layout` names: `csv`, the default, or `table`. |
| `error_contains` | Require the query to fail with an error containing the configured text. |
| `error_matches` | Require the query to fail with an error the unanchored regular expression matches. |
| `expect_any_error` | Require the query to fail, whatever the error says. |

Scalar values are normalized deterministically. Text and byte values compare as
strings, timestamps use RFC 3339, SQL `NULL` compares as `<nil>`, and other
driver values use their standard string representation.

The runner stops a case after its first failed step because later steps usually
depend on state the failed step should have created. Other cases continue.

## Migration Tests

```bash
ptah migrations test \
  --dir ./tests \
  --migrations-dir ./migrations \
  --root-dir ./models \
  --seeds-dir ./seeds \
  --dir-format ptah \
  --run '^users' \
  --format text
```

| Flag | Default | Purpose |
| --- | --- | --- |
| `--dir` | `./tests` | Directory containing YAML and `.test.hcl` test cases. |
| `--migrations-dir` | `./migrations` | Migration directory used by `migrate_to`. |
| `--migrations-schema` | Empty | Schema of the migration tracking table. |
| `--root-dir` | `./models` | Go annotation root used by `apply_schema`. |
| `--seeds-dir` | Empty | Default directory for seed steps that omit `dir`. |
| `--dir-format` | `ptah` | Migration format: `auto`, `ptah`, or `atlas`. |
| `--db-url` | Empty | Explicit throwaway database URL. |
| `--var` | Empty | Repeatable `name=value` override for `.test.hcl` variables. |
| `--run` | Empty | Run only case names matching a Go regular expression. |
| `--format` | `text` | Report format: `text`, `json`, or `html`. |
| `--profile`, `--profile-*` | Off | Measure the marked steps and set limits on them. See [the profiling flags](site/src/content/docs/reference/test-cases.md#profiling-flags). |

`--migrations-dir` is required only when a case uses `migrate_to`.
`--root-dir` is required only when a case uses `apply_schema`. A seed step must
set `dir` unless `--seeds-dir` supplies the run-level default.

The migration test command captures `--migrations-dir` once, verifies its
integrity file when present, and supplies that immutable filesystem to every
`migrate_to` step. A pathname change during the test cannot switch later steps
onto bytes that were not checked at command entry.

A `--migrations-dir` that does not exist is an error rather than an empty
history, so a `migrate_to` step cannot report success having executed nothing.
The directory is required only when a selected case carries a `migrate_to` step;
a suite of `apply_schema`, `exec`, `seed`, `dataset` and `assert` cases never
reads it.

## Schema Tests

```bash
ptah schema test \
  --dir ./tests \
  --root-dir ./models \
  --seeds-dir ./seeds \
  --run '^users' \
  --format json
```

| Flag | Default | Purpose |
| --- | --- | --- |
| `--dir` | `./tests` | Directory containing YAML and `.test.hcl` test cases. |
| `--root-dir` | `./models` | Directory of Go annotations applied before test steps. |
| `--schema-file` | Empty | Desired-schema file: SQL, YAML, HCL or DBML. Repeatable. |
| `--source-db-url` | Empty | Database whose live schema is applied before test steps. |
| `--schema` | All schemas | Keep only the objects of these schemas. Repeatable. |
| `--plain-http` | Off | Allow an unencrypted connection to a trusted local OCI registry. |
| `--seeds-dir` | Empty | Default directory for seed steps that omit `dir`. |
| `--db-url` | Empty | Explicit throwaway database URL. |
| `--var` | Empty | Repeatable `name=value` override for an HCL desired-schema file. |
| `--run` | Empty | Run only case names matching a Go regular expression. |
| `--format` | `text` | Report format: `text`, `json`, or `html`. |
| `--profile`, `--profile-*` | Off | Measure the marked steps and set limits on them. See [the profiling flags](site/src/content/docs/reference/test-cases.md#profiling-flags). |

A `migrate_to` step fails in a schema test because that surface has no migration
history.

The Atlas-compatible `schema test` adapter forwards an explicit source's
`--var` values. A project source selected through `data.hcl_schema` uses that
block's `vars` instead, including an explicitly empty scope. `PTAH_VAR` is
inside that scope rather than around it: the adapter reads the variable itself
and forwards only what the scope decided, so an empty scope refuses an
environment value exactly as it refuses a flag.

## Database Isolation

When `--db-url` is omitted, each case receives its own ephemeral SQLite
database. Ptah provisions and cleans it through the same disposable-database
lifecycle used by shadow verification. State cannot leak between cases.

The compatibility test commands require a clean `--dev-url` and reset it
after the run. A failed reset prints a warning. A native command with
`--db-url` shares the explicit database across cases unless a parallel case
or profiling requires isolation. Ptah does not
delete the caller-owned database after the run, so the caller must create,
isolate, and clean it. Reusing the same URL is supported for idempotent cases,
but Ptah does not serialize concurrent test processes or roll back arbitrary
SQL between cases. Never point a test command at production or another database
whose schema or data must be preserved. Migration, schema, seed, and raw SQL
steps all mutate the target; seed steps deliberately bypass protected
environment checks because the target is required to be disposable.

## Reports And Exit Codes

Text reports are intended for terminals. JSON reports include the test kind,
summary counts, cases, steps, pass status, and failure details. HTML reports are
self-contained.

The native CLI exits:

- `0` when every case passes;
- `1` when the runner completes and any case fails;
- `2` for invalid flags, invalid test cases, unreadable inputs, connection
  failures, interrupted runs, schema setup failures, or report errors.

## Embedding

Import `ptah.run/migration/dbtest` and construct `Case`, `Step`,
and `Assertion` values directly, or load YAML with `ParseCases` / `LoadCases`.
Use `FilterCases` for the same regular-expression selection as `--run`. Call
`RunMigrationTest` or `RunSchemaTest`; `Options.SeedDir` and
`SchemaOptions.SeedDir` provide the same run-level seed default as `--seeds-dir`.
`dbtest.Options.MigrationsFS` lets an embedder pass an immutable, already
authorized history for every `migrate_to` step; when it is nil, the engine opens
`Options.MigrationsDir` for compatibility with existing callers.
Render the returned `Report` and check `Report.Failed`.

See [Public Go API](public_api.md) for the compatibility contract and the
[testing workflow](site/src/content/docs/testing/migrations-and-schema.mdx) for CI-oriented
guidance.
