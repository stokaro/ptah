# Migration assertion checks

A check is a SQL predicate a migration file carries. A check runs **before** the
migration's statements by default and aborts the migration if the precondition
is not met — the motivating case is guarding a destructive migration on a
data-state precondition, for example refusing to `DROP TABLE users` unless the
table is already empty. A check written with `phase=after` runs once the body
has committed, so a migration can also state what it produced.

This is a **local, offline** capability: no network, no external service, no
account. It is the open, MIT, embeddable half of Atlas's Pro "pre-migration
checks" feature. The reviewer-approval-policy half (gated on Atlas Cloud) is
intentionally **not** implemented.

## Directive

Declare a check in the migration file with a `-- +ptah check` directive line,
part of Ptah's existing `-- +ptah` directive family:

```sql
-- +ptah check name="users_empty" assert="SELECT count(*) = 0 FROM users" on_fail=abort
DROP TABLE users;
```

Keys:

| Key | Required | Meaning |
| --- | --- | --- |
| `assert` | yes | One top-level `SELECT` that returns exactly one column and one row containing a truthy scalar. |
| `name` | no | A label for the check, shown in error output. |
| `on_fail` | no | What to do when the assertion is not satisfied. Only `abort` is supported; it is the default. |
| `phase` | no | When the predicate is evaluated: `before` the body (the default) or `after` it. |
| `kind` | no | `rounded-values`, `time-zone-loss`, or no `kind` for an ordinary check. Any other value is refused. |
| `keep` | no | For `kind=rounded-values`, the type that holds every value, or the types, such as `nchar(25) or nvarchar(25)`, which a failed check asks to declare. Refused on any other check, whatever its value, and refused empty. |

- `kind=rounded-values` is the check `ptah migrations generate` writes in each
  direction whose column type change rounds or cuts the values it converts:
  fewer digits after the point, including a float under a decimal or an
  integer, fewer significant digits under a floating-point type, no time of day
  under a date, an array of these, or on SQL Server an `nvarchar` under a
  `varchar`, which holds only its code page's characters. Its assertion reads a value converted to
  or from a float, a value under a date, or an array back in the type the
  column holds. A run
  asked to round the values (`--allow-value-rounding` on `ptah migrations up` or
  `ptah migrations down`, `PTAH_ALLOW_VALUE_ROUNDING=1` on `ptah-compat migrate apply`
  or `ptah-compat migrate down`) skips this kind and `time-zone-loss`
  and warns once for each check skipped; `--skip-checks` skips it with
  every other check and warns the same way. The kind refuses `phase=after`.
  Where the change takes something from a value that no other value can stand
  in for, such as a SQL Server `datetime` under `varchar(25)`, whose text
  depends on the session's language, the check carries `keep`, and a failed
  check asks to declare that type, `nchar(25)` or `nvarchar(25)` here, rather
  than asking for values the new type keeps. A generated check of a conversion
  Ptah reads no values of, or of one that removes the date, keeps the type the
  column holds.
- `kind=time-zone-loss` requires a column losing its time zone or offset to
  hold no non-NULL value, or for an array no non-NULL element, even when
  fractional precision stays unchanged.
  Generated down files carry it when their up files add a zone. The same
  explicit opt-in permits this information loss, with a warning naming it.
  This kind also refuses `phase=after`.
- `assert` is a single top-level `SELECT` returning exactly one column and one
  row. A boolean result uses its value; a number passes when non-zero; a
  text/`bytea` result accepts the common
  truthy spellings (`t`/`true`/`1`/`y`/`yes`, case-insensitive) and otherwise
  parses as a number. A `NULL` or unrecognized result **fails** the check — a
  precondition that cannot be shown to hold blocks the migration.
  A MySQL or MariaDB `BIT` column arrives as the raw bytes it stores, which are
  neither a word nor a number, so `SELECT b FROM a` fails the check even where
  `b` holds 1. Write `SELECT b + 0 FROM a` or a comparison instead.
- The `assert` value is double-quoted so it can contain spaces and `=`. A literal
  double quote inside the value is escaped by doubling it (`""`).
- Multiple `-- +ptah check` lines per migration are allowed and run in file
  order within their phase: every `before` check runs ahead of the first
  migration statement, and every `after` check once the body is committed.
- A check is the one directive whose **position** is not significant. Every
  other `-- +ptah` and `-- atlas:` directive is honored only above the first
  executable statement; a check written below the statements still runs, still
  before them, because its position never decided which statements ran. It is
  therefore not reported as a misplaced directive.
- A malformed check directive (missing `assert`, unknown key, unsupported
  `on_fail`, unsupported `phase` or `kind`, unterminated quote, multi-statement `assert`)
  and an assertion that is not a read-only `SELECT` are refused before the run
  changes anything, in either phase, whichever file of the run holds them. The
  refusal is a property of the text, so an `up` reads every pending file for it
  first, and a `down` every down file it is about to run.

## Execution semantics

A check's `assert` runs as a **separate read against the database's committed
state, before the migration's statements** — not inside the migration
transaction. (The migration transaction has no query path, and reading on the
pool while the transaction held its connection would starve a single-connection
pool.) Because the check runs before any body statement, committed state is
exactly the pre-migration state the migration is about to change.

- **Default (per-file transaction) and `no_transaction` migrations**: the check
  runs, then the migration body runs. A failing or erroring assertion aborts
  before any statement or transaction, so nothing is applied.
- **`--tx-mode all`**: pre-migration checks are **not supported** and are
  rejected before anything is applied. Under one shared transaction a check
  reading committed state cannot see earlier batched migrations' uncommitted
  changes, so it would silently evaluate a precondition against stale state. Run
  such migrations with the default per-file mode.

A `-- +ptah check` runs in the direction it was written. One in the up body
guards `ptah migrations up`; one in the down body guards the rollback and, in
the default phase, runs before any rollback statement, so a failing assertion
aborts with nothing rolled back. Neither direction's directive guards the other: an up-body check is not
re-evaluated during a rollback. A failing assertion produces a
`CheckFailedError` that names the migration version and assertion. An Atlas
`oneof` file in which every assertion is falsy produces a
`CheckGroupFailedError` that names the file and assertion count. In both cases
the verb that ran the check -- `ptah migrations up` or `ptah migrations down` --
exits non-zero.

A generated widening can need a check only in its down file. For example,
`numeric(8,1)` to `numeric(8,3)` accepts a later value of `1.567`; rolling back
would round that value to `1.6`. The down check reads the rows at rollback time
and refuses before changing the column. Shadow rollback verification uses the
same rounding choice as the target, including on both compatibility output
paths. A down file with no check gains none at execution. A rollback derived
with `--plan` executes no down file; it reads the rows of each column it
narrows before it shows the plan and again right before the statement that
converts it, and refuses while a row would change, under the same rounding
choice.

A change of `real` to `text` is the same case for a conversion Ptah reads no
values of: the up file keeps every value, and the down file casts the text back
to `real`, so its check refuses while the column holds a value that is not NULL.

A check of kind `rounded-values` or `time-zone-loss` is evaluated a second time
where the body converts the column it names, under a table lock that keeps
writers out until the conversion has run, so a row written after the first
evaluation cannot reach the conversion unread. Each engine holds it its own way:

- PostgreSQL and SQL Server take the lock at the start of the migration's
  transaction, or in a transaction of the converting statement's own when the
  file runs without one. On SQL Server an exclusive application lock comes
  first, so a second run that converts a column in the same database waits for
  the first.
- MySQL and MariaDB take `LOCK TABLES ... WRITE` around the converting
  statement alone, on every table it converts in one statement, since a second
  `LOCK TABLES` releases the locks of the first.
- CockroachDB, YugabyteDB and ClickHouse have no such lock: the check is
  evaluated again right before the statement without one, and the run warns,
  naming each table and the reason.

A failed precondition writes **no revision row**, unless it fails only at the
second evaluation above, which runs with the body and is recorded as a failed
migration. Checks run before the migration's
bookkeeping row is created, so a blocked migration is recorded as never
started rather than as dirty: the revision table is left byte-identical, and
`migrations status` keeps reporting the previous version with the blocked
migration merely pending. Once the data the check guarded is corrected, the
next run applies it with no bypass flag and no `migrations repair`. It matches
Atlas, which also records nothing when its own checks fail.

This matters most on `ptah-compat migrate apply`, which registers no
`--skip-checks` flag (neither does Atlas). It does register `--allow-dirty`, and
that flag clears a dirty row: the retry rewrites the existing revision row and
restarts the body at the first unapplied statement, only after validating the
recorded statement count and committed source prefix. So a recorded check
failure would have a working in-band recovery. Recording nothing in the first place is still
better: it needs no flag at all. The `PTAH_SKIP_CHECKS` bypass is an emergency
override, not that recovery path: correcting the guarded data is, and it needs
no bypass at all.

## Post-migration checks

`phase=after` moves the predicate to the other side of the body:

```sql
-- +ptah check name="every_row_has_a_tier" phase=after assert="SELECT count(*) = 0 FROM accounts WHERE tier IS NULL"
ALTER TABLE accounts ADD COLUMN tier TEXT;
UPDATE accounts SET tier = 'free' WHERE id > 0;
```

The predicate is evaluated once, on the migration that owns it, after the body
has committed and its revision row says applied. It is read the same way, with
the same result contract and the same session isolation as a precondition.

**A failure means applied, postcondition failed.** The body is committed, so
nothing is rolled back, the revision is not marked dirty, and the migration is
not re-run: a later `ptah migrations up` sees it as applied and moves on. The
run exits non-zero with a `PostMigrationCheckFailedError` naming the version,
the direction and the assertion. On a rollback it says the opposite thing,
because the database holds the opposite state: the rollback ran, its revision
is gone, and nothing was re-applied. What to do about a database that took the change without reaching
the state the change was for is an operator's decision, and Ptah's part is to
say so rather than to guess.

A postcondition runs once, where the migration runs. Re-verifying a database
later — after a restore, or before a release — is what `ptah db verify` is for:
the same `-- +ptah check` directives, evaluated against a database on demand,
with no migration history involved.

The same directive works in a down body: a `phase=after` check there is
evaluated once the rollback has committed and its revision is gone. A dry run
defers those too, and names the versions it deferred on `stderr`.

### Phases and the rest of the migration model

- **A dry run defers every postcondition.** A precondition on the first
  migration executed in the run observes exactly the state a real apply would
  give it, so it is evaluated; a postcondition asks about the state the body
  produces, and a dry run refuses to produce it. On rollback only the first
  down file has its preconditions evaluated. The run reports which versions
  it deferred. The verdict on the text is not deferred: an assertion that is
  malformed or not a `SELECT` is refused in a preview too.
- **`ptah migrations baseline` evaluates neither phase and says so.** Baseline
  records migrations as applied without running their bodies, so there was no
  statement for a precondition to guard and no moment at which a postcondition
  was true. The run warns, naming the versions whose checks it skipped.
- **A checkpoint carries its own checks.** A checkpoint is a migration; the
  checks in its body are about the state it establishes, and the squashed
  history's checks are not re-run.
- **`ptah migrations rebase` moves the directive with the body.** It refuses to
  rewrite applied history, so a rebased migration is still unapplied and its
  checks run when it applies.
- **`--tx-mode all` rejects both phases**, for the reason below.

## Assertion result shape

The `assert` predicate is contracted to return one row with one column.

- **More than one column** fails the check closed: the result cannot be
  interpreted, and a check that cannot be evaluated blocks the migration
  rather than passing it.
- **More than one row** fails the check closed. Use an aggregate
  (`SELECT count(*) = 0 FROM ...`) or an `EXISTS` form when the underlying query
  can match multiple rows.

Checks use a dedicated physical session that Ptah discards afterward (in-memory
SQLite retains its sole connection after rollback because that connection owns
the database lifetime). On transaction-capable drivers they execute in a
transaction that is always rolled back; ClickHouse executes directly on the
disposable session because its driver does not implement transactions. Each
assertion must be a top-level `SELECT` returning exactly one column and one row.
PostgreSQL-family and MySQL-family drivers additionally enforce database-level
read-only mode. SQL Server assertions cannot use `NEXT VALUE FOR`, whose
sequence advance survives rollback.

The check still precedes the migration body and is not atomic with it: a
concurrent session can commit between the check and the body. Keep checks as
guards against pre-existing state, not as serialization primitives. Keep each
`assert` cheap because it is bounded only by the caller's context, not the
migration's `statement_timeout`.

## Atlas txtar check files

An Atlas txtar migration can carry the default `checks.sql` section and ordered
named sections under `checks/*.sql`. Ptah enforces every check file through the
same machinery as `-- +ptah check`, matching Atlas's
enforcement point (measured). Each statement is a
top-level `SELECT` that must return exactly one column and one row containing a
truthy scalar. Statements are split using the target database dialect and files
run in archive order before any `migration.sql` statement.

Every assertion in a check file must pass by default. A file-level
`-- atlas:assert oneof` directive changes that file so at least one assertion
must pass. Query errors and invalid result shapes still fail closed inside a
`oneof` group; this directive does not turn invalid SQL into a passing check.
An empty `oneof` file also fails because none of its zero assertions passed.
A failure names the embedded file and assertion position, such as
`checks/users.sql#2`. A `oneof` group where every assertion is falsy names the
group itself.

```sql
-- atlas:txtar

-- checks.sql --
SELECT NOT EXISTS (SELECT * FROM users);

-- checks/roles.sql --
-- atlas:assert oneof
SELECT NOT EXISTS (SELECT * FROM roles);
SELECT NOT EXISTS (SELECT * FROM user_roles);

-- migration.sql --
ALTER TABLE users ADD COLUMN email TEXT;
```

Txtar checks follow the truthiness interpretation, the `--tx-mode all`
refusal, and the `--skip-checks` bypass. They do not follow the direction rule:
a `checks.sql` section is read from the up file and evaluated in both
directions, so it guards the rollback as well as the forward migration. A
`.down.sql` file can be an archive too, and its check files guard the rollback
alone. `ptah-compat migrate apply` has no `--skip-checks` flag (parity with
Atlas, which has none either); it reads the `PTAH_SKIP_CHECKS` environment
variable instead — see [Bypassing checks](#bypassing-checks).

A run refuses a pending pair of `.up.sql` and `.down.sql` files with a
`down.sql` section before it changes anything. The rollback of such a pair is
the `migration.sql` section, or the plain SQL, of the `.down.sql` file, so
nothing would run the section. An applied `.up.sql` file can no longer change,
so its section stops neither `status` nor the files after it, and a rollback
warns that it does not run the section.

The `#N` suffix counts only non-empty statements, so comment-only spans and
stray separators (`;;`) do not consume a number: the third assertion you can
read in `checks/users.sql` is always `checks/users.sql#3`.

Ptah preserves each assertion's SQL text when executing it. Dialect-aware
lexing recognizes PostgreSQL `E'...'` escape strings, MySQL/MariaDB's required
whitespace after a `--` comment marker, and MySQL/MariaDB executable comments
and optimizer hints. These constructs therefore cannot hide a later assertion
or be stripped into a query with different semantics.

Before execution, Ptah expands executable-comment bodies into an effective SQL
form and applies version guards against the connected server version. A numeric
prefix is a version guard only when it contains at least five digits; shorter
prefixes remain part of the executable SQL body. The effective form must still
contain exactly one top-level `SELECT`, so an internal statement delimiter or a
non-`SELECT` body fails closed before the query runs.

A guard is compared the way the server compares it: the body counts as real SQL
whenever the guard is less than or equal to the server's own version number,
encoded as `major*10000 + minor*100 + patch`. `/*!80000 ... */` is therefore live
on MySQL 8.0 and on everything newer, not only on 8.0. Do not use a large guard
to park SQL you intend to stay inert — server versions keep rising, and a guard
that was unreachable when it was written stops being unreachable. MySQL 26.7
encodes as `260700`, so it honors `/*!99999 ... */`. MariaDB is the exception in
one band only: it ignores MySQL guards from `50700` through `99999` outright
whatever its own version is, and reads anything above that band as a MariaDB
version.

## Bypassing checks

Checks are an additive, finer-grained safety gate that composes with the coarse
`--check-destructive` / `--allow-destructive` gate. For an emergency override,
`ptah migrations up --skip-checks` skips all pre-migration checks — both
`-- +ptah check` directives and all Atlas txtar check files — mirroring the
`--allow-destructive` bypass. `ptah migrations down --skip-checks` is the same
override for the checks a rollback would run. Use either only after review.

On the Atlas-compatible surface the same bypass is spelled as an environment
variable, `PTAH_SKIP_CHECKS`:

```bash
PTAH_SKIP_CHECKS=1 ptah-compat migrate apply --url "$DB" --dir file://migrations
```

The name is not a second convention. Ptah binds its native flags to a
`PTAH_<FLAG>` environment twin, so `ptah migrations up --skip-checks` already
answers to `PTAH_SKIP_CHECKS`; `ptah-compat migrate apply` reads the same
variable. A run with the bypass active prints a warning on stderr, because
unlike a flag it leaves no trace in the command line.

The two binaries agree on the name, on every valid boolean, and on every invalid
one. An unset variable enforces checks and so does a valid false spelling; any
other value — a typo, surrounding whitespace as in `" 1"`, or an exported empty
value — is a configuration error that stops the run before the database is
opened, on both binaries:

```console
$ PTAH_SKIP_CHECKS=notabool ptah migrations up --db-url "$DB" --migrations-dir migrations
error: invalid boolean value "notabool" for PTAH_SKIP_CHECKS
$ PTAH_SKIP_CHECKS=notabool ptah-compat migrate apply --url "$DB" --dir file://migrations
Error: invalid boolean value "notabool" for PTAH_SKIP_CHECKS
```

A typo in a CI environment file therefore cannot read as a bypass that silently
was not one. See
[Boolean environment variables](site/src/content/docs/reference/configuration.mdx).

It is an environment variable rather than a flag because Atlas registers no
`--skip-checks` on `migrate apply` and `ptah-compat` does not add flags Atlas
does not have. Measured, not assumed: Atlas CE v1.2.0 answers
`migrate apply --skip-checks` with `unknown flag: --skip-checks`, identically to
a nonsense flag, and Atlas's own help surface registers `--skip-checks`
only on `migrate down`. For `data "external_schema"`, `ptah-compat` runs the selected
program without a prompt. Native `ptah` requires `--allow-config-exec` or
`PTAH_ALLOW_CONFIG_EXEC=1` for a program in a project file.

`PTAH_SKIP_CHECKS` bypasses pre-migration checks and nothing else. In particular
`atlas.sum` verification still refuses a tampered or unhashed migration
directory, and revision bookkeeping is unchanged.

`ptah-compat migrate down` registers the same `--skip-checks` flag Atlas does,
and implements it. A down body's checks run before its statements and abort the
rollback, so there is a real thing to bypass. The flag reads `PTAH_SKIP_CHECKS`
like every other native flag's environment twin, and `migrate down --help`
prints the `[env: PTAH_SKIP_CHECKS]` suffix.

The variable therefore means the same thing on both verbs. A value exported for
an apply also skips the checks a rollback in the same shell would run, so scope
the export to the command that needs it. `--to-tag` and `--plan` are implemented
on this verb as well, and keep their `PTAH_TO_TAG` and `PTAH_ROLLBACK_PLAN` twins.

## Integrity

Check directives live in the migration file, so they are covered by the existing
`ptah.sum` integrity verification with no new checksum surface — editing a check
out of band changes the file hash and fails verification.

Know what that does and does not establish. `ptah.sum` records the bytes the
directory is *expected* to have; it detects a file edited without re-hashing.
Editing the check and re-running `ptah migrations hash` produces a directory
that verifies clean, because re-hashing is how an intentional edit is recorded
and nothing distinguishes an intentional one from a hostile one. Over an
`oci://` tag the same limit is sharper still, because the sum travels inside
the artifact: anyone who can push to the repository can rewrite the checks,
re-hash, repoint the tag, and watch `--verify-sum` pass. Review the migration
diff, and pin a digest you reviewed — pinning whatever digest a tag happens to
resolve to today fixes the bytes without telling you whose they are. Control
who can push, and use a registry-native signature policy where that matters.

## Relationship to Atlas

Atlas keeps pre-migration checks in its proprietary Pro build, requiring the
closed-source binary, and not embeddable. Ptah offers the local assertion half as an open,
no-account, in-process capability. The Atlas Cloud approval-policy half is out of
scope.
