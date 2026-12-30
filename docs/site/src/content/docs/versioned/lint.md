---
title: Lint and gate unsafe SQL
description: Analyze migration files for production-unsafe patterns, set the rule policy, declare rules of your own, and gate destructive statements at apply time.
type: how-to
audience:
  - "database-engineer"
  - "ci-operator"
readerQuestion: "How do I analyze migration files for production-unsafe patterns, set the rule policy, declare rules of your own, and gate destructive statements at apply time?"
goal: "Define and enforce a migration safety policy."
sourceOfTruth:
  - "internal/cli/migrations"
  - "migration"
generated: false
overlaps: []
disposition: keep
owns:
  - cli-ptah-migrations-lint
---

[Generate a migration directory](../generate/) and define which SQL
findings block a release. The destructive gate enforces your policy at
apply time. To check that the files match what you reviewed, see
[Integrity and safety](../integrity-and-safety/).

`ptah migrations lint` reports dropped tables and columns, lock-heavy DDL, and
dialect-specific hazards:

```bash
ptah migrations lint --migrations-dir ./migrations --dialect sqlite
```

A finding names the file, line, rule, and remediation (exit `1`):

```text
migrations/0000000003_drop_users.up.sql:1 [error] destructive/drop-table: DROP TABLE permanently deletes table users and every row in it; take a verified backup first and consider a rename-and-retire window instead (table dropped)

1 finding(s).
```

A clean run prints `No lint findings.` and exits `0`. A statement the SQL parser
could not read is not clean:
[`coverage/unparsed-statement`](../../reference/lint-rules/#a-statement-the-parser-could-not-read) reports it and
keeps the exit code.

[Lint rules](../../reference/lint-rules/) lists every rule identifier with its
meaning, dialects, surface, and origin.

## Which server the run plans against

The server version affects DDL costs. `ADD COLUMN` with a non-volatile
default rewrites the table on PostgreSQL 10 and edits the catalog on 11.
`DROP COLUMN` copies the table on MySQL 8.0.28 and is `INSTANT` on
8.0.29. Use `--server-version` to select the applicable rules.

```bash
ptah migrations lint --migrations-dir ./migrations --dialect postgres --server-version 17
```

Use a version such as `17`, `8.4.6`, `10.11.6-MariaDB` or a full server
banner. Ptah resolves the version and dialect in this order.

1. `--server-version` and `--dialect`.
2. `server-version` and `dialect` in `.ptah-lint.yaml`.
3. The server banner on the `--dev-url` replay connection.

The banner identifies the product. A `mysql://` URL can reach MariaDB, and
`postgres://` can reach CockroachDB or YugabyteDB. An explicit dialect takes
priority.

Without a version, Ptah uses the dialect's default capabilities and omits the
version from reports. Without a dialect, only dialect-independent rules run.
An invalid version, a product mismatch or a version without a dialect
exits with code `2`.

`migrations up` and `ptah-compat migrate lint` read the same policy.
The apply gate uses the connected engine's dialect, even when it can only
run dialect-independent rules.

For an unmeasured version, Ptah uses the nearest measured release line.
JSON reports include `server_version_note`. Other formats and
`ptah-compat migrate lint` send the warning to stderr after the report.

```text
warning: postgres 99 is newer than the newest measured release line 19.x; capabilities were planned as 19.x
```

## Which direction each rule reads

Most rules, including `data-dependent/alter-column-type`, read only
`.up.sql`. PostgreSQL enforces these restrictions in both directions.

- `locking/drop-index` reports `DROP INDEX` without `CONCURRENTLY` because it
  blocks writes.
- `transaction/concurrent-index` reports a concurrent index operation inside
  the migration transaction.
- `transaction/requires-autocommit` reports statements such as `VACUUM` and
  `REINDEX ... CONCURRENTLY` that need `-- +ptah no_transaction`.
- `transaction/mixed-statements` — a file mixing autocommit-only statements with transactional DDL.
  PostgreSQL requires a commit before use of a value added to an existing
  enum. PostgreSQL 16 also requires it when the same transaction creates the
  type. PostgreSQL 17 and later allow immediate use on a type created in the
  same transaction. Lint and the migrator apply the same version check.
  `RENAME VALUE` adds no value. A literal in hand-written SQL can name a
  pending value even when its target type is unknown. Generated apply plans
  recognize plain defaults on known text columns.

Useful controls:

- `--base <directory>` selects additions to a published snapshot. Use a
  local path, OCI artifact or object storage reference. If a published
  migration is missing or differs, the command stops before replay. Do
  not combine this option with Git selectors or `--latest`.
- `--latest N` lints only the newest N migration revision keys — the changeset
  of a pull request rather than all of history. Atlas-format repeatables keep
  their string keys (`R` or `<number>R`), and bare `R` sorts after numeric
  files. `--git-base <branch>` selects the changeset from Git instead.
  Git's path quoting settings do not affect selection. Names can include
  non-ASCII characters in the file or in a parent directory.
  `file-form/out-of-order` warns when a new migration sorts before the latest
  version on the base branch. `file-form/edited-migration` warns on edits and
  deletions of versioned files. Both skip repeatable migrations.
- `--fail-on error` (default) fails only on error-severity findings;
  `--fail-on any` fails on warnings too; `--fail-on none` always exits `0`.
- `--format json`, `--format sarif`, `--format github-actions`, and
  `--format gitlab` feed code scanners and merge-request annotations.
  A SARIF 2.1.0 report on stderr at exit `2` includes a failed invocation
  and a notification with the cause. GitHub code scanning reads SARIF,
  and `gitlab` is a GitLab Code Quality report that GitLab CI reads as a
  `codequality` artifact — [CI](../../testing/ci/) shows both upload steps.
  GitLab, GitHub Actions, and SARIF use paths relative to the working
  directory for files under it. SARIF encodes the paths as URIs. GitLab
  fingerprints distinguish reports on different lines. Removing a finding
  on one line leaves the fingerprints on other lines unchanged.
- `--dialect` gates dialect-specific rules; accepted values are `postgres`,
  `mysql`, `mariadb`, `sqlite`, `sqlserver`, `clickhouse`, `cockroachdb` and
  `yugabytedb`, or an engine a provider serves, such as [`ydb`](../../extend/providers/ydb/)
  or [`spanner`](../../extend/providers/spanner/). These dialects add
  [rules for YDB](../../reference/lint-rules/#ydb) or
  [rules for Spanner](../../reference/lint-rules/#spanner).
  Aliases resolve to the canonical name —
  see [Dialects and capabilities](../../concepts/dialects-and-capabilities/). `--dev-url` infers the dialect and replays the
  directory on the dev database. Before each version, rules can read
  column types, nullability, defaults, character sets, collations, index
  keys, and column dependencies. PostgreSQL includes every user schema unless
  the URL selects one. A view's qualified references distinguish tables
  with the same name. A routine that selects the same column into several
  outputs counts once when `dependency/drop-column-in-use` names its readers.
  Without this state, rules that require it stay silent and rules that can
  use SQL alone report from the text. The report lists both as unmet.
  The informational rule `rewrite/in-place-column-change` identifies
  changes applied in place and the algorithm that applied them. For MySQL,
  a `COLLATE` clause can select a character set even when `CHARACTER SET`
  is absent. Changing that character set can require a table rewrite.
- `--disable destructive/drop-table` (a rule name, or a category such as `locking`)
  skips rules ad hoc; a committed `.ptah-lint.yaml` does it persistently and adds per-rule
  severity and path scoping — see below.
- `--provider-config` selects an
  [executable provider](../../extend/executable-providers/), which splits and
  checks its engine's files.

For OCI-distributed directories, `lint --migrations-dir oci://...` lints the published
artifact, and `--attach` stores the canonical report next to it — see
[OCI registry artifacts](../../operate/oci-registry/).

The constraint rules also read `ADD COLUMN`. With a non-null default,
an inline `UNIQUE`, `CHECK` or PostgreSQL `REFERENCES` constraint can
reject existing rows. PostgreSQL also locks the referenced table when
new values are null. To stage validation, add the column first and add
the check or foreign key separately with `NOT VALID`.

## Configure rules with `.ptah-lint.yaml`

Commit a `.ptah-lint.yaml` next to the migration files to make lint policy
part of the reviewed migration directory. Use `--config` or `PTAH_CONFIG` to
select the project file. Use `--lint-config` or `PTAH_LINT_CONFIG` to select
a lint policy. Without an explicit policy, `ptah migrations lint` loads
`<dir>/.ptah-lint.yaml` when present. If only `.ptah-lint.yml` exists, the
command stops. Rename the file or specify its path with `--lint-config`.

For example, set the dialect in the policy file.

```yaml
dialect: postgres
server-version: "17"
disabled-rules:
  - file-form/file-name
  - locking
rules:
  data-dependent/alter-column-type:
    severity: error
  integrity/drop-not-null:
    severity: info
  destructive/drop-column:
    severity: error
    exclude:
      - legacy/**
```

When `ptah migrations lint` reads a project file and a lint policy together,
it combines their `disabled-rules` lists and adds any `--disable` flags.
An empty list adds nothing. It merges `rules` by key, keeping the complete
policy entry when both files set the same key. The policy's `naming` block
replaces the project block. A nonempty policy `dialect` overrides the project
dialect, and `--dialect` takes priority over both.

- `dialect` sets the default lint dialect; `--dialect` overrides it. It takes
  the same spellings as `--dialect`, aliases included, and is stored
  canonicalized — `dialect: pgx` and `dialect: postgres` select the same rules.
- `server-version` names the server the migrations will run against, in the
  same spelling `--server-version` takes: `"17"`, `"8.4.6"`,
  `"10.11.6-MariaDB"`. It decides the capability set a rule reads, because
  whether a statement is safe against a live database is decided by the server
  version at least as often as by the statement. `--server-version` overrides
  it, and it overrides what a dev database reports about itself. A value that
  names no server, or one naming a different product than `dialect`, fails
  config parsing (exit `2`). See [Which server the run plans
  against](#which-server-the-run-plans-against).
- `disabled-rules` lists the rules to skip entirely, each a [rule name or
  category](../../reference/lint-rules/#rule-names-and-categories); entries
  merge with `--disable` flags. A name or a category matches exactly and never
  as a prefix: `data-dependent/add-unique-index` disables the unique-index
  check and leaves the missing-down rule `file-form/missing-down` running,
  while `file-form` disables every file-form rule and `file` disables nothing.
  Ptah rules have no numeric code, so a word written as one, such as `DS102`
  or `MY`, is refused. The same rules decide a `ptah:nolint` selector.
- `rules` keys name a rule or a category, written `locking` or `locking/`;
  the more specific key wins, so a `destructive/drop-column` entry beats a
  `destructive` entry. A declared rule takes a name of the same form, with a
  category from the lint rules reference.
- `severity` accepts `info`, `warning` or `error` and replaces the rule's
  default severity on its findings — the level that `--fail-on` and the
  apply-time destructive gate below evaluate. Only `error` gates: a rule set to
  `info` or `warning` is reported and exits `0`. `info` exists so a rule can be
  introduced to a repository that still violates it, and so a team can say
  "surface this, never block on it" without the alternatives being loud enough
  to fail or absent from the report entirely. In SARIF the three levels are
  `note`, `warning` and `error`. GitHub Actions uses `notice` for `info`.
  Any other value fails config parsing (exit
  `2`).
- `exclude` lists slash-separated path globs (`**` crosses directory
  levels) where the rule is skipped. Prefer paths relative to the migration
  directory, such as `legacy/**`; these match regardless of how `--migrations-dir` was
  spelled. A directory-prefixed pattern such as `migrations/legacy/**`
  matches only when the command path has that prefix, for example
  `--migrations-dir migrations`, and need not match an absolute `--migrations-dir` path. Patterns
  must already be normalized: repeated separators, `.` or `..` segments, and
  trailing separators are configuration errors rather than being rewritten
  into a broader match.

- `gate` names the rules and categories whose error-severity findings refuse
  `ptah migrations up`, beyond the data-safety rules the apply gate checks
  by default. You can name a rule declared in the same file. `gate: { rules: [rewrite/alter-column-type] }` with `rules: {
  rewrite/alter-column-type: { severity: error } }` makes a table copy stop a
  deploy; without the section the same finding is reported by `ptah migrations
  lint` and applies. A name or category no rule has, and an empty list, fail
  config parsing.

- `online: require` selects the online mode, which reports every statement it
  cannot prove takes no blocking lock and refuses the apply. See
  [The online mode](../online-mode/).

- `naming` and `complexity` turn on rules that are silent without them. See
  [Enforce a naming convention](../lint-conventions/#enforce-a-naming-convention)
  and [Limit routine complexity](../lint-conventions/#limit-routine-complexity).

`message`, `title`, `dialects` and `applies-to-down` declare properties of a new
rule and require `match` in that entry. This also applies to a `rule` block
in `atlas.hcl`, which spells the last field `applies_to_down`.

Configuration decoding is strict. Unknown keys, misspelled keys such as
`severty`, selectors written as codes, whitespace-padded selectors, selectors that match
no registered rule, unsupported dialects or severities, empty or malformed
or non-normalized exclusion globs, and multiple YAML documents fail before
linting or migration execution instead of silently weakening policy.

Precedence: a rule listed in `disabled-rules` never runs, regardless of its
`rules` entry; then `exclude` skips the matching files; then `severity`
relabels the findings that remain. Per-rule entries apply to custom
analyzer rules the same way as to built-in ones — see
[Reusable components](../../extend/components/) for registering custom
rules from Go.

## Declare a rule of your own

A `rules` entry that carries `match` **defines** a rule instead of configuring
one. Its key is a rule name like any other: a category from the
[lint rules reference](../../reference/lint-rules/#rule-names-and-categories)
and a rule joined by a slash. The rule runs on `ptah migrations lint` and on the compat `migrate lint`
alike, with no Go build anywhere:

```yaml
dialect: postgres
rules:
  design/no-varchar:
    title: varchar(n) instead of text
    severity: warning
    match: 'strcontains(lower(statement.sql), "varchar(")'
    message: use text, not varchar(n) — postgres stores them identically
```

The same rule in an `atlas.hcl` env, read under `--env local`, where `match` is
a bare expression:

```hcl
env "local" {
  lint {
    rule "design/no-varchar" {
      title    = "varchar(n) instead of text"
      severity = "warning"
      match    = strcontains(lower(statement.sql), "varchar(")
      message  = "use text, not varchar(n)"
    }
  }
}
```

A rule fires where `match` is true. Statement expressions run once per statement.
Object expressions run once per matching object in the schema. `message` is required — a finding whose text is its own rule name says
what fired and not why it matters. `severity` defaults to `warning`, `title`
defaults to the name, `dialects` restricts the rule to named dialects, and
`applies-to-down` (`applies_to_down` in HCL) extends it to the down half of a
migration.

The code follows the same form as every other rule — uppercase ASCII letters
and digits — because it is what findings print and what `--disable`,
`disabled-rules` and a `ptah:nolint` directive select. Put the readable name in
`title`. A code that already belongs to a built-in rule is refused rather than
overridden: replacing a data-safety check with an expression that never fires
would leave the report naming a rule that is not running.

### Check the whole schema

Run `ptah schema lint --schema-file schema.sql --dialect sqlite` to check a
desired schema without connecting to a server. Select additional files or
Go roots as on `schema render`. The command combines the project policy
with `.ptah-lint.yaml` in the working directory. Use `--lint-config` for
a different file. It checks names, applies statement rules to rendered SQL,
and runs object rules against the desired catalog. Error findings exit 1.

Outside strict mode, `ptah-compat schema lint --env ci` reads the environment's
schema sources, dev dialect and lint policy. Use `--url` for the source,
`--dev-url` for the dialect and `--schema` to restrict the schema names.

### Object rules

For `migrations lint`, supply a disposable dev database with `--dev-url`.
Ptah reads the state before and after each selected up migration. A rule
checks each object present afterward, even if an earlier migration created
it. Without a dev database, object rules fail the run. For example:

```yaml
rules:
  design/primary-key:
    match: "table.primary_key == null"
    message: Every table needs a primary key.
    severity: error
  design/foreign-key:
    match: "!foreign_key.indexed"
    message: Index the referencing columns.
  design/row-security:
    match: "table.added && !table.rls_enabled"
    message: Enable row-level security for new tables.
    dialects: [postgres]
```

Choose one object kind per expression. Each provides `name`, `schema`,
`added` and `changed`. Both flags are false when checking a desired
schema without a previous version. A column, index or foreign key also
provides its `table` name.

| Kind | Other fields |
| --- | --- |
| `table` | `columns`, `primary_key` (column names or null), `rls_enabled` |
| `column` | `type`, `nullable` |
| `index` | `columns`, `unique` |
| `foreign_key` | `columns`, `referenced_table`, `indexed` |

`indexed` checks that the foreign key columns lead a primary key or a
complete, unfiltered index in the same order. Rules use the native expression
format. Ptah does not load Atlas `.rule.hcl` files.

### What a statement expression can read

| Name | Meaning |
| --- | --- |
| `statement.sql` | the statement as written, comments included |
| `statement.canonical` | comment-stripped, whitespace-collapsed, uppercased |
| `statement.words` | token words; string literals and quoted identifiers stay whole |
| `statement.line` | 1-based line of the statement's first token |
| `file.path` | the path findings report |
| `file.is_up`, `file.is_down` | which direction the statement belongs to |
| `dialect` | the dialect being linted |

Use `statement.words` to distinguish SQL keywords from quoted identifiers
and literals. `contains` tests list membership. `strcontains(haystack, needle)`
tests substrings. Expressions support `atlas.hcl` functions such as `lower`,
`upper`, `join`, `regexall` and `length`. To keep findings reproducible,
they exclude `file`, `fileset`, `getenv` and `print`.

Expressions must return a boolean. An empty or invalid expression, an
unknown field or function, a missing message or an unsupported dialect fails the run
before it reports findings.

## Suppress a single statement inline

When one reviewed statement is acceptable but the rule should stay active
everywhere else, put a `ptah:nolint` comment directly above it:

```sql
-- ptah:nolint destructive/drop-column
ALTER TABLE users DROP COLUMN archived_note;
```

Text before the marker may contain non-ASCII characters. A directive
suppresses its named rules only for the following statement.
A blank line detaches it. Separate rule names with spaces or commas, name
a category, or use bare `-- ptah:nolint` to suppress every rule for that
statement. Unknown rules or categories fail the run, as do rule codes such
as `DS102`.

For [SQL Server control flow](../../databases/sqlserver/#scripts-and-batches),
put the directive directly above the statement inside the block. A directive
above the condition or the block opener does not suppress the nested statements.

A directive above a PostgreSQL `DO` block covers every statement in it, and one
inside the body covers the next statement.

`-- atlas:nolint` is Atlas's directive. `ptah-compat migrate lint` reads it,
with Atlas's codes and analyzer names (`destructive`, `data_depend`,
`concurrent_index`, `incompatible`, `nestedtx`), and so does the whole-file
header form. The default surface also accepts a Ptah rule name there; under
`PTAH_ATLAS_STRICT_COMPAT=1` a rule name matches nothing, as in the community
binary; see [Atlas migrate commands](../../atlas/migrate-commands/).
Native `ptah migrations lint` and `ptah migrations up` refuse an
`atlas:nolint` comment at its line, because a code is not a rule name. Write
`ptah:nolint` with the rule name instead.

## Where each rule runs, and what a finding does there

A rule being implemented, a rule running on a command, and a rule refusing to
proceed are three different facts, and the page you are reading keeps them
apart. The [lint rules reference](../../reference/lint-rules/) lists what is
implemented. This table says where each of those rules runs and what a finding
does on that surface:

| Surface | Rules that run | What a finding does |
| --- | --- | --- |
| `ptah migrations lint` | the whole registry, gated by `--dialect` | reported; exit `1` at `--fail-on` |
| `ptah migrations up` | every rule but the advisory ones (migration-file form, backward compatibility, and the PostgreSQL and MySQL locking and rewrite rules) | an error-severity data-safety or gated finding refuses the apply, exit `2` |
| `ptah-compat migrate lint` | the same registry, under the `atlas.hcl` policy | reported in Atlas's format; an error exits `1` |
| `ptah-compat schema apply` | the rules the `atlas.hcl` `lint` block names | an error-severity finding refuses the apply |
| `ptah-compat schema plan lint` | the whole registry, over the plan's SQL | reported; exit `0` unless told to fail |
| the `ptah` GitHub action | `ptah migrations lint` | the job fails at `lint-fail-on` |

What each row leaves out:

- `ptah migrations lint` runs the rules that need a dev database when
  `--dev-url` is given and names them as unmet otherwise. `--fail-on` takes
  `error`, the default, `any`, or `none`. Nothing is applied.
- `ptah migrations up` treats the migration-file form, backward compatibility,
  and PostgreSQL and MySQL locking and rewrite rules as advisory and drops
  their findings without printing them. A rule or category named under `gate`
  in `.ptah-lint.yaml` refuses on its error-severity findings the way the
  data-safety rules do, and `--allow-destructive` bypasses the refusal.
- `ptah-compat migrate lint` exits `0` for a version whose findings are
  warnings alone.
- `ptah-compat schema apply` runs no lint pass without a `lint` block, and
  `--skip-lint` applies anyway.
- `ptah-compat schema plan lint` fails the command on an error-severity
  finding only under `PTAH_ATLAS_PLAN_LINT_FAIL_ON_ERROR=1`.
- The GitHub action runs the lint step with `lint: "true"`; `lint-fail-on`
  is `error` by default.

Lint and apply are separate on purpose: a locking hazard, a naming convention,
or a rewrite the operator has planned for is something to review, not
something the migrator should refuse to run on its own. A project that wants a
finding to stop a deploy has two explicit places to say so: the lint run in
CI with `--fail-on`, and the `gate` section, which widens the apply-time gate
by rule name or category for the rules the project has rated `error`.

## The destructive-change gate

Destructive statements require explicit policy at two points:

- **At generation**, `plan`/`generate --check-destructive` refuse to write
  destructive SQL without `--allow-destructive` — see
  [Generate migrations](../generate/).
- **At apply**, `ptah migrations up` refuses pending migrations, and
  [repeatable ones](../repeatable/), that contain destructive statements (exit
  `2`):

```text
error: error running migrations: pending migrations contain destructive statements; rerun with --allow-destructive after review:
- 0000000003_drop_users.up.sql:1 destructive/drop-table error: DROP TABLE permanently deletes table users and every row in it; take a verified backup first and consider a rename-and-retire window instead
```

Use `--allow-destructive` only after you reviewed the plan and know the way back.

Both points read a statement with the same code. `ptah migrations up` refuses:

- a dropped, replaced or truncated table, a dropped column or partition, and a
  cleared column;
- a `DELETE` whose condition does not limit the rows, a `MERGE` with a `DELETE`
  arm, and MariaDB's `ALTER IGNORE TABLE` with a new key;
- a dropped object of any kind but an index, a temporary object and a workload;
- `DROP CONSTRAINT`, `DROP NOT NULL`, and row-level security turned off.

A file can drop a table or helper object it created itself. `up` also
recognizes a generated column dropped and added back as generated when
the target reports its generation. Replacing an ordinary column with a
generated one still loses client data.
[A drop that loses nothing](../../reference/lint-rules/#a-drop-that-loses-nothing)
lists the kinds, the drops that stay refused, and the planned changes that only
`--check-destructive` refuses.

What a statement runs beside its own words counts: the body of a PostgreSQL
`DO` block, an Oracle anonymous block or a MariaDB block outside a routine, a
prepared text, an `EXPLAIN ANALYZE`. A `DROP TABLE` in a branch is refused
whatever its condition.

`up` runs these statements, since neither point can read them:

- a `CALL`, an `EXEC` or a `SELECT` of a routine, whose body is not read, and a
  `DO` block in a language other than PL/pgSQL;
- SQL built when it runs: of `EXECUTE format('DROP TABLE %I', name)` the literal
  words count, of `EXEC(@sql)` nothing does;
- a ClickHouse `DROP VIEW` before a `CREATE VIEW`, where the view may be a
  materialized one with its own rows.

Lint reports the last two as `coverage/routine-body` and `coverage/view-storage`.

`ptah migrations up` always loads and validates the conventional
`<migrations-dir>/.ptah-lint.yaml`; when the apply-time gate is active, it
blocks on error-severity data-safety findings, and on error-severity
findings from any rule or category the policy's `gate` section names. What the gate
lints is always the dialect the connection reports, never the policy's — a
policy `dialect` is a statement about the directory, not a scanner selector.

A nonempty policy `dialect` must name the **same engine family** as the
connected database, and a cross-family mismatch fails before migration analysis
or execution. The families are the ones on
[Dialects and capabilities](../../concepts/dialects-and-capabilities/):

| Policy `dialect` | Connected database | Verdict |
| --- | --- | --- |
| `postgres`, or any alias such as `pgx` | PostgreSQL | matches |
| `postgres` | CockroachDB, YugabyteDB | matches — they ride the PostgreSQL family |
| `mysql` | MariaDB | matches — one family |
| `mariadb` | MySQL | matches — one family |
| `mysql` or `mariadb` | PostgreSQL | **does not match** |
| `postgres` | MySQL or MariaDB | **does not match** |
| `sqlite`, `sqlserver`, `clickhouse`, `spanner`, `ydb` | anything else | **does not match** — each stands alone |

Naming a family member rather than the exact engine is accepted because it
does not change the analysis: every built-in MySQL-family rule applies to both
`mysql` and `mariadb`, and the scanner treats them identically. The one
asymmetry inside the PostgreSQL family: the `PG` and `TX` rules apply to
PostgreSQL only, except where a rule was measured on the other engines, which
is `locking/set-not-null` on CockroachDB and YugabyteDB. So those databases
run the dialect-independent families plus that measured set — whether or not
a policy file exists, and regardless of what it declares.

On the standalone lint command, an explicit `--dialect` still overrides the
policy, and `--dev-url` is checked against the policy by exactly the same
family rule, so `ptah migrations lint` and `ptah migrations up` accept the same
policy files. The `--config` flag on `ptah migrations up` selects `ptah.yaml`;
it does not select a lint policy. This distinction prevents a project
configuration path from silently replacing the policy shipped with the
migration directory.

A type change raises a warning by default. Set
`rules: {data-dependent/alter-column-type: {severity: error}}` to block
it during apply.

The gate uses the same rule configuration and path matching as
`ptah migrations lint`. A rule set to `severity: warning`, listed under
`disabled-rules`, or excluded for a path stops blocking that pattern.
For example, `rules: {destructive/drop-column: {severity: warning}}`
allows a column drop without `--allow-destructive`. A `DROP TABLE` in
another pending file still aborts the apply. `--allow-destructive` bypasses
all findings for one run. Ptah still loads and validates the policy.

An `error` lint finding and a `destructive` safety assessment both block
an apply. Lint also accepts `info` and `warning`. Safety reports use
`safe`, `warning` and `destructive`.

`ptah.sum` covers migration SQL only. An edit to `.ptah-lint.yaml` passes
`ptah migrations validate` and `up --verify-sum`. An entry such as
`disabled-rules: [destructive]` can silently disable the destructive
checks. Commit the policy, review edits as changes to the gate and restrict
writes to the deployed migration directory.

## Next steps

- Every rule identifier, its meaning, and which surface reports it:
  [Lint rules](../../reference/lint-rules/).
- Running these gates on every pull request? [CI](../../testing/ci/).
- Proving the directory is the one you reviewed?
  [Integrity and safety](../integrity-and-safety/).
- Registering a rule from Go instead of YAML?
  [Reusable components](../../extend/components/).
