# Importing migrations from another tool

`ptah migrations import` converts an existing migration directory produced by
another versioned-migration tool into Ptah's native
`NNNNNNNNNN_description.up.sql` / `.down.sql` layout, preserving version order and
rewriting `ptah.sum`. A team already invested in another tool can adopt Ptah
without hand-rewriting its migration history.

This is distinct from **baseline** (`ptah migrations baseline`), which records
already-applied migrations as applied in the live database's revision table but
does not read another tool's files. Import is the "convert the files" half.

## Usage

```bash
ptah migrations import \
  --source-dir ./db/migrations \
  --migrations-dir ./migrations
```

| Flag | Meaning |
| --- | --- |
| `--source-dir` | Directory holding the source tool's migrations (required). |
| `--migrations-dir` | Output directory for the generated Ptah migrations (default `./migrations`). |
| `--from` | Source tool. Auto-detected from the directory layout when omitted. |
| `--dry-run` | Print the migrations that would be written without writing them. An output directory that cannot take the import is refused as in the real run. |
| `--allow-partial` | Import and write `ptah.sum` even though some source files were not converted. |
| `--repeatables` | What a source repeatable migration becomes: `once` (default), a one-time migration ordered after the versioned ones, or `on-change`, a Ptah repeatable migration `R__<identity>.sql` that `ptah migrations up` runs again whenever its content changes. |
| `--dialect` | Target dialect Liquibase typed changes such as `createTable` are rendered for. Refused for any other source tool. See [Typed changes](#typed-changes). |
| `--flyway-no-placeholders` | Import `${name}` in a Flyway migration as plain text. For a project that sets `placeholderReplacement` to `false`. Flyway sources only. |
| `--liquibase-dbms` | Liquibase's name for the database the history ran on, such as `postgresql`. Changesets and changes whose `dbms` does not select it are left out. Liquibase sources only. See [Keeping one database's history](#keeping-one-databases-history---liquibase-dbms). |
| `--server-version` | Release line of that dialect's server, such as `17` or `10.11.6-MariaDB`, so the rendering follows what that release accepts. Requires `--dialect`. |

The source tool is auto-detected; pass `--from` to be explicit or to disambiguate.

## Supported tools

| Tool | Status | Notes |
| --- | --- | --- |
| golang-migrate | **Supported** | `<version>_<name>.up.sql` / `.down.sql`; Pairs by numeric version and keeps the up name. |
| Goose | **Supported** | Single-file `<version>_<name>.sql` split by `-- +goose Up` / `-- +goose Down`. SQL only; Go-based migrations are rejected. See [Goose specifics](#goose-specifics). |
| Flyway | **Supported** | Versioned `V<version>__<desc>.sql` (dotted versions such as `V2.1` are supported), undo `U<version>__<desc>.sql` (paired to its versioned migration by version and imported as the down), and repeatable `R__<desc>.sql` (see `--repeatables`). A file with a `${name}` placeholder is refused. |
| Liquibase | **Supported** | All four serializations: formatted SQL, XML, YAML and JSON. See [Liquibase specifics](#liquibase-specifics). |
| dbmate | **Supported** | Single-file `<version>_<name>.sql` split by `-- migrate:up` / `-- migrate:down`. `transaction:false` on a directive becomes `-- +ptah no_transaction`. See [dbmate specifics](#dbmate-specifics). |

## Behavior

- **Version order is preserved.** Migrations are emitted in ascending source
  version order. A source version is kept as-is when it fits Ptah's version
  format (a 10-digit number, so up to `9999999999`). When any source version is
  wider than that — for example a 14-digit `YYYYMMDDHHMMSS` golang-migrate
  timestamp — all migrations are reassigned to sequential Ptah versions
  (`0000000001`, `0000000002`, …) in their existing order, and the original
  version is folded into the file name (`0000000001_v20230102030405_init...`) so
  history stays traceable. A duplicate or ambiguous source version fails the
  import loudly rather than silently dropping or reordering history.
- **Missing rollbacks** get a placeholder down migration, so every imported
  migration is a complete up/down pair.
- **Flyway specifics.** Dotted versions (`V2.1`) have no single-integer Ptah
  equivalent, so a Flyway directory that uses any dotted version is reassigned to
  sequential Ptah versions with the original version folded into the name
  (`0000000002_v2_1_add_email...`); a directory whose versions are all plain
  integers keeps them. An undo (`U<version>__…`) migration becomes the down of
  the versioned migration with the same version. A repeatable (`R__…`) migration
  is imported as a one-time migration ordered after every versioned one (named
  `repeatable_<desc>`) by default, and a later source change becomes a new Ptah
  migration rather than a re-run. With `--repeatables on-change` it is imported
  as a Ptah repeatable migration, `R__<identity>.sql`, which `ptah migrations up`
  runs again whenever its content changes. On an engine that does not run
  repeatable migrations, `up` refuses the directory.
- **Flyway placeholders.** Flyway replaces `${name}` with a value from its
  configuration before it runs a file. The file does not hold that value, so the
  import refuses it, naming the file and each placeholder. A placeholder in a
  comment counts, as it does in Flyway. Write in the value that ran. If the
  project sets `placeholderReplacement` to `false`, pass
  `--flyway-no-placeholders`, and the text imports as it is.
- **Liquibase specifics.** All four serializations are read, and a changelog
  construct that cannot become a migration file is refused by name. See
  [Liquibase specifics](#liquibase-specifics) below.
- **Goose and dbmate specifics.** A marker line is read as the source tool reads
  it. A file whose markers do not say which direction a statement belongs to is
  refused. See [Goose specifics](#goose-specifics) and
  [dbmate specifics](#dbmate-specifics).
- **No clobbering.** The import refuses to overwrite an existing migration file
  in the output directory — point `--migrations-dir` at an empty or new
  directory.
- **A changed target is refused.** The import writes `ptah.sum` over the whole
  output directory. If the directory has a `ptah.sum` and its files do not match
  it, the import names the files and writes nothing. A new `ptah.sum` would
  otherwise hide the change.
- **Integrity.** After writing, `ptah.sum` is refreshed, so
  `ptah migrations validate` passes against the imported directory immediately.
- **Every source file is accounted for.** See
  [What the import declines](#what-the-import-declines).

## What the import declines

Every file under `--source-dir` is either converted into a Ptah migration or
named on stderr with the reason it was not:

```console
$ ptah migrations import --from golang-migrate --source-dir ./src --migrations-dir ./out
Declined 2 source file(s):
  000002_add_index.sql: its name is not a golang-migrate migration file name (<version>_<name>.up.sql / .down.sql)
  tenant/000002_add_email.up.sql: it sits below the top level, and golang-migrate reads only the top level of the source directory
error: refusing to write ptah.sum for a partial import: 2 source file(s) were not converted (...); pass --allow-partial to import the rest anyway
```

Ptah cannot tell a `README` from a migration whose name missed the rule by one
character, so it reports both and lets you decide.

### Which directory levels each tool reads

| Tool | Depth | Why |
| --- | --- | --- |
| Flyway | The whole tree | A Flyway location is scanned recursively, so a project laid out per module or per release imports whole. This is also what `ptah-compat migrate import` does with the same directory. |
| golang-migrate | Top level only | golang-migrate's own reader does not descend into subfolders. |
| Goose | Top level only | Matches the tool's own reader. |
| Liquibase | Top level only | A master changelog names the files it includes; Ptah does not go looking beyond it. |
| dbmate | Top level only | Matches the tool's own reader. |

A file below the top level of a top-level-only source is declined by name rather
than dropped. If a directory holds all of its migrations one level down, the
import says so instead of reporting the layout as undetectable:

```console
error: no migration files at the top level of the source directory, but golang-migrate
migration files were found below it (v1/000001_create_users.up.sql); golang-migrate reads
only the top level, so point --source-dir at the directory that holds the migrations
```

### Files declined for a reason of their own

| File | Reason |
| --- | --- |
| Flyway `B<version>__<desc>.sql` | A baseline asserts a schema is already in place rather than describing a change to apply. Import the schema instead. |
| Flyway callbacks (`afterMigrate.sql`, `beforeEachMigrate__…`, …) | A callback runs around migrations rather than being one. |
| `<version>_<name>.up.<extension>` with an extension other than `.sql` | golang-migrate runs the file whatever its extension is. Rename it if it holds SQL. |
| `<version>_<name>.sql` with no `-- +goose Up` | The name is a Goose migration's and the content is not, which is more likely a missing marker than a file that was never a migration. |
| `<version>_<name>.sql` with no `-- migrate:up` | The same, for dbmate. |

### `ptah.sum` and partial imports

An import that declined a file which could carry SQL is refused before `ptah.sum`
is written. That is anything ending in `.sql`, in any case, and a golang-migrate
migration with any extension. For Liquibase it also includes XML, YAML and
JSON files with a databaseChangeLog root. A checksum over
the subset that survived would make the truncated directory validate clean, and
nothing downstream could then establish that SQL had been lost.

Pass `--allow-partial` to accept the declined set and import the rest; the
declined files are still named. A declined file that cannot carry migration SQL
(a `README`, a `.gitkeep`) is reported but does not block the import.

## Goose specifics

A line is an annotation where Goose reads one: a line that starts with `--` and
holds `+goose`, in any letter case, with or without a blank after the dashes.
`--+goose Down` and `-- +goose down` start the down section.

- `StatementBegin` and `StatementEnd` are left out. The block between them is one
  statement, so a semicolon is added at its end where the block has none.
- `NO TRANSACTION` becomes `-- +ptah no_transaction` in both directions.
- Between `ENVSUB ON` and `ENVSUB OFF`, Goose replaces `$NAME` and `${NAME}` with
  a value from the environment. The file does not hold that value, so a reference
  there is refused with the file, the line and the name. Write the value that ran
  in its place. `$$` and `\$` stand for one dollar sign, and the import writes
  it. Outside such a section `${NAME}` is plain text and stays.

The import refuses these files, as Goose does, and names the file and the line:

- an annotation Goose does not have, such as `-- +goose Dwon` or
  `-- +goose Down extra`, and an indented annotation;
- a second `Up` or a second `Down`, and SQL above the `Up`;
- a block that does not end, and a section marker inside a block. The
  `StatementEnd` above the marker is missing or misspelled there;
- a file that starts with a byte order mark, which hides its first line from
  Goose.

An annotation with the prefix in another letter case, such as `-- +Goose Down`,
is refused as well. Goose reads it as a comment and runs the lines under it with
the section above.

A comment above the `Up` is left out. Inside a block, a line that only resembles
an annotation, such as an indented one in a function body, is text of the
statement.

## Flyway specifics

`V2__add.sql.conf` beside `V2__add.sql` is the script configuration of that one
migration, and the import reads these keys from it:

| Key | Effect |
| --- | --- |
| `placeholderReplacement=false` | A `${name}` in that file is the text the database got, so it is kept. |
| `executeInTransaction=false` | The migration gets `-- +ptah no_transaction`. |
| `encoding=UTF-8`, `shouldExecute=true` | Nothing changes. |

Another value of `encoding` or `shouldExecute` refuses the import, and so does a key
Flyway does not have. With `shouldExecute`, Flyway can leave the migration out, by a
condition over values the file does not hold.

## dbmate specifics

dbmate has two directives, `-- migrate:up` and `-- migrate:down`, with any run of
blanks or none after the dashes. Any other line is text of its section, so
`-- migrate: copy the rows` is a comment.

- `transaction:false` on a directive becomes `-- +ptah no_transaction` in that
  direction alone.
- A file with several pairs of sections becomes one migration. Its up sections
  run in file order, and its down sections in reverse, as dbmate runs them.
- SQL above the first `-- migrate:up` is refused, and so are up and down sections
  that do not take turns. dbmate refuses both.
- A directive in capitals, or one with a blank in front, is refused with its
  line. dbmate reads it as a comment and runs the lines under it with the section
  above.
- A file that ends in an up section imports without a rollback, although dbmate
  refuses it. If a line of that section has the form of a directive and is none,
  such as `-- migrate:down;`, `-- migrate:dwon` or `-- migrate:rollback`, the
  import refuses the file with that line, because the lines under it may be the
  rollback.

## Liquibase specifics

All four serializations are read: formatted SQL, and the XML, YAML and JSON
changelogs. A changeset has no numeric version (it is identified by `author:id`
and applied in changelog order), so changesets are assigned sequential Ptah
versions in file order — files are ordered by name, changesets within a file by
appearance — with the `author:id` carried into the name
(`0000000001_alice_create_users...`).

Each file must give every changeset an author and an ID. Ptah rejects a
repeated pair in that file before filtering by database. Formatted SQL
accepts spaces in the author and double quotes around either part, as in
`--changeset John Smith:"add users"`. A `sqlFile` reference in a skipped
change or changeset accounts for the file without reading its contents.

In formatted SQL a changeset's rollback is the down, and a normal `--` SQL
comment is kept in the up. Ptah prefixes declared comments that start with
a Liquibase directive with `| ` so the text stays a comment. An `--ignoreLines:start` ... `--ignoreLines:end`
block, or `--ignoreLines:<n>` and the next n lines, is left out, as Liquibase
leaves it out: before the first changeset, inside one, or around a whole
`--changeset`. A block with no end runs to the end of the file. The spellings
Liquibase refuses, such as `--ignoreLines:START`, are refused.

The rollback is read as Liquibase 5.0.4 reads it, from two forms that may be
mixed in one changeset:

- A `--rollback <SQL>` line. The blank after the keyword is part of it, so
  `--rollback;` is a comment in the up, as it is to Liquibase.
- A `/* liquibase rollback` block. The opening line holds only those words, in
  any case, and the block ends at the first line that ends in `*/`. A block no
  line closes is refused, as Liquibase refuses it. An `--ignoreLines` directive
  or a `--changeset` marker inside a block is part of the rollback.

Liquibase ends each `--rollback` line with a line break, but joins the lines of
a block, and a block and a `--rollback` line after it, with nothing between
them. The down holds the text Liquibase runs: a block of one statement per line
becomes `DROP TABLE b;DROP TABLE a;`. Where the join changes the SQL, the
changeset is refused by name, because Liquibase does not run what the author
wrote: `DELETE FROM t` and `WHERE id = 1;` on two lines run as
`DELETE FROM tWHERE id = 1;`, and a `--` comment runs on over the next line.
Write such a rollback as `--rollback` lines. A rollback of `empty` or
`not required` becomes a down migration that runs nothing, as Liquibase runs
nothing to roll that changeset back. A rollback that names `changesetId` is refused, because Liquibase
reads it as a reference to another changeset and Ptah does not follow it.

In a changelog the changes are the up and
`rollback` is the down, whether it is written as a change list, a nested
`<sql>`, or bare SQL text. A `sql` change reads `splitStatements`,
`stripComments` and a `comment`, and refuses any other attribute by name, such
as `endDelimiter`, whose delimiter would stay in the SQL.

### Typed changes

A typed change describes a schema change without SQL, and Liquibase writes the
SQL when it runs, for the database it is pointed at. An import has to write it
now, so these changes convert only with `--dialect`:

`createTable`, `dropTable`, `addColumn`, `dropColumn`, `createIndex`,
`dropIndex`, `addPrimaryKey`, `addForeignKeyConstraint`, `renameTable`,
`renameColumn`.

The change is lowered to Ptah's AST and rendered by the same renderer that
writes every other Ptah migration, so the migration it becomes is written for
that dialect and no other. Nothing connects to a server, so the rendering
follows the dialect's default release line unless `--server-version` names
another; a value naming a different server product is refused. `sqlFile` converts without a dialect: the file it
names, which must lie inside the source directory, is SQL already.

Each change reads the attributes it understands and refuses any other by name,
because an attribute nothing reads is an attribute dropped. A declaration the
target cannot carry, such as `autoIncrement` on ClickHouse, refuses the
conversion for the same reason.

Where a schema is a database, as on MySQL, MariaDB and ClickHouse,
`renameTable` with a `schemaName` writes the new name with that schema too. A
bare name would move the table into the database the session uses.

#### Column types

A type may be a name from Liquibase's own vocabulary, such as `clob`,
`datetime`, `number` or `java.sql.Types.TIMESTAMP_WITH_TIMEZONE`. Liquibase
writes such a name as the type the database has, and so does the import:
`clob` becomes `text` on PostgreSQL and `longtext` on MySQL. The types are the
ones Liquibase 5.0.4 writes, except where the database reads the declared name
as it stands.

- `serial`, `bigserial`, `smallserial` and `int identity` become an integer
  column with `autoIncrement`.
- A name the database has no type for is refused with the column and the type:
  `mediumint` on PostgreSQL, `xml` on CockroachDB, `bit(8)` on SQL Server.
- An `unsigned` or `zerofill` integer becomes `NUMBER(38)` on Oracle, which
  holds every value of it. Every other database without unsigned types refuses
  it.
- A length the database cannot use is adapted as Liquibase adapts it:
  `datetime(7)` becomes `datetime(6)` on MySQL and MariaDB, `double(10)` becomes
  `double`, and `geometry(Point,4326)` becomes `geometry` on SQL Server.
- A type the database takes only with a length, such as `varchar` on MySQL, is
  refused without one. `binary` on Oracle becomes `BLOB` instead.
- Any other name is copied as it is written, because it may be a type of your
  own.

#### Column defaults

- `defaultValueNumeric` and `defaultValueDate` hold a number or an ISO date,
  time or timestamp, which stays a literal. Another value is an expression and
  is written without quotes: `defaultValueDate="now()"` becomes
  `DEFAULT now()`.
- A number in another spelling is written in decimal: `0x10` becomes `16`, and
  `1_000` becomes `1000`.
- A time without seconds gets `:00`.
- A value that is neither, such as `01/02/2024` or `1,000`, is refused.
- A `defaultValueDate` with a time zone keeps its offset on a timestamp type
  with a time zone: `timestamptz` on the PostgreSQL family, `datetimeoffset` on
  SQL Server, `timestamp with time zone` on Oracle. On any other column it is
  refused, because Liquibase converts the value to the zone of the machine it
  runs on.
- `CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP` is written on MySQL and
  MariaDB, and refused elsewhere. Liquibase leaves the `ON UPDATE` out for a
  database without it, so the column would stop following changes of its row.
- `defaultValueBoolean` is `1` or `0` on a number and on a bit column.
- `defaultValue` is text, with the quotes and the blanks at its ends that the
  changelog has. The exceptions are Liquibase's: `NULL` on any column, a
  function call such as `now()` on a numeric, timestamp or UUID column, the
  outer quotes of a value on a large text column such as `clob`, and the words
  for the current time on a timestamp column of SQLite (`CURRENT_TIMESTAMP`) and
  Oracle (`SYSDATE` and `SYSTIMESTAMP` too).

#### References to properties

A property reference such as `${schema}` is refused wherever Liquibase fills
one in: in formatted-SQL changesets and rollbacks, in every value of an XML,
YAML or JSON changeset, and in a `sqlFile`'s content. Liquibase takes the value
from an environment variable, a Java system property or a command-line
parameter of that name before any `--property` or `<property>` the changelog
defines, so the value that ran is not in the changelog. Measured with Liquibase
5.0.4: a changelog property `tbl` became `from_env` when `TBL=from_env` was
set. A property nothing references is accepted, and a `${` with no closing
brace is text, as it is to Liquibase.

A changeset with no `rollback` gets the rollback Liquibase derives: the inverse
of each change, last change first. A changeset holding a change with no
inverse — a drop, whose definition the changelog no longer has, or SQL — gets
no derived rollback, which is also when Liquibase requires one to be written.
A `rollback` that names another changeset is refused, because Ptah does not
follow the reference.

### Constructs that are refused

A construct that cannot become a migration file is **refused by name**, so an
import either carries the whole changelog or does not happen. A migration
directory that is not the changelog it claims to have imported applies cleanly
and is wrong, which is worse than an import that did not happen.

| Construct | Why it is refused |
| --- | --- |
| `include`, `includeAll` | They compose other changelog files. Ptah imports one changelog at a time, so the changesets those files hold would be left out. Import the referenced files instead. |
| `preConditions`, `context`, `contexts`, `labels`, `dbms` | They decide *whether* a changeset runs. A migration directory has no equivalent, so importing them would turn a conditional history into an unconditional one. Split the changelog, or import it by hand. `dbms`, on a changeset or on a change Liquibase selects by it, imports once `--liquibase-dbms` names the database (below). |
| `runAlways`, `runOnChange` set to `true` | Liquibase can run such a changeset again on a later update, and a Ptah migration runs once. Import it by hand. `false`, the default, is accepted. |
| `failOnError="false"`, `runOrder`, `runWith` other than `jdbc`, `runWithSpoolFile`, `objectQuotingStrategy` other than `LEGACY`, `endDelimiter` other than `;` | Each changes how Liquibase runs the changeset in a way a migration has no form for: it records a failed changeset as run, moves it in the order, runs it through a native client, quotes typed changes' names differently, or ends statements with a delimiter Ptah does not know. The message names the attribute and what it changes. |
| A changeset attribute Ptah does not read | Liquibase may read it, so importing without it could change what runs. Remove it, or import the changeset by hand. |
| A typed change without `--dialect` | It has no SQL until a database is chosen. Pass `--dialect`, or rewrite the changeset as a `sql` change. |
| A SQL Server trigger or routine in a `sql` change, another change after it, and no `--dialect` | Only `GO` ends its body, so the next change would become part of it. Pass `--dialect sqlserver`, and the import writes the `GO`. |
| A second document in a YAML changelog | Liquibase refuses the file as well. The changesets of that document would be left out. |
| Any other change type (`loadData`, `customChange`, …) | It is not SQL text and Ptah does not render it. Rewrite the changeset as a `sql` change, or import it by hand. |

The same attributes are refused in formatted SQL, where they follow `author:id`
on the `--changeset` line (`--changeset alice:1 dbms:mysql`), and a
`--preconditions` line is refused as `preConditions` is. An attribute of the
`<databaseChangeLog>` element, such as `context`, applies to every changeset in
the file and is read the same way.

These attributes have a form in a Ptah migration, so they convert rather than
refuse:

- `runInTransaction="false"` makes the migration a no-transaction one in both
  directions, since Liquibase rolls a changeset back in its own mode. A
  statement such as SQLite's `VACUUM` or PostgreSQL's
  `CREATE INDEX CONCURRENTLY` then applies, where it fails inside a
  transaction.
- `ignore="true"` means Liquibase never runs the changeset and never records it,
  so the import leaves it out and names it on stderr under `Skipped`. The rest
  of the changelog imports, and `ptah.sum` is written.

Attributes that decide nothing a migration carries import as if absent:
`created`, `logicalFilePath`, `onValidationFail`, `validCheckSum`, `comment`,
and a value that spells out Liquibase's default.

### Keeping one database's history: `--liquibase-dbms`

A changelog that separates its databases with `dbms` imports once the database
is named. `--liquibase-dbms` takes Liquibase's own name for the database the
history ran on -- `postgresql`, `mysql`, `mariadb`, `mssql`, `oracle`, `sqlite`,
`cockroachdb` and so on -- and the import keeps what Liquibase ran there:

```console
ptah migrations import --from liquibase --source-dir ./legacy --migrations-dir ./migrations --liquibase-dbms postgresql
```

- A changeset whose `dbms` selects the database imports without the attribute.
  One whose `dbms` does not is left out and named on stderr under `Skipped`.
- A `sql`, `sqlFile`, `insert` or `createProcedure` change is kept or left out
  by its own `dbms` in the same way, in the changes and in the rollback, and a
  changeset whose every change is left out is left out too.
- The match is Liquibase's: a comma-separated list, where `all` matches first,
  then `none` matches nothing, then `!name` excludes a database, and a list
  naming no database without `!` matches every one it does not exclude.
  Liquibase lowercases a changeset's `dbms` and compares a change's as written,
  and so does the import.
- A name Liquibase does not know is refused, in the flag and in the changelog.
  Ptah's dialect names are not Liquibase's: `postgres` is refused, `postgresql`
  is accepted.

`--dialect` cannot do this job. Liquibase's name for a database is not
always a function of the server: YugabyteDB is `yugabytedb` with the Liquibase
extension installed and `postgresql` without it, and Spanner is `cloudspanner`
through its JDBC driver and `postgresql` through PGAdapter. So the name comes
from the history, not from the dialect the typed changes are rendered for. The
two flags are independent and can be passed together.

A directory holding both a changelog and formatted-SQL files is refused as well:
the two shapes order changesets by different rules, and a changelog may
`include` the SQL files outright, so importing both would reorder or duplicate
history. Import them separately.

`migrate apply --dir` still refuses a serialized changelog and names
`migrate import` as the verb that reads one. Direct apply takes each file's own
name as its version, and a changelog has none — its order lives inside the
document.

## After importing

Verify the result, then treat the imported files as ordinary Ptah migrations:

```bash
ptah migrations validate --migrations-dir ./migrations
ptah migrations status --db-url "$DATABASE_URL" --migrations-dir ./migrations
```

If you are switching an already-migrated database over to Ptah, follow the import
with `ptah migrations baseline` so the revision table records the imported
migrations as already applied.
