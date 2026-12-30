---
title: SQLite
description: SQLite in Ptah - URL forms, the supported DDL surface, and which schema changes require a table rebuild.
type: reference
audience:
  - "database-engineer"
readerQuestion: "Which SQLite URL forms and schema changes does Ptah support?"
goal: "Look up the SQLite URL forms and schema changes Ptah supports."
sourceOfTruth:
  - "internal/capabilityprobe/cells.go"
  - "internal/dbschema"
generated: false
overlaps: []
disposition: keep
sourceMode: source-neutral
owns:
  - dialect-sqlite
---

Ptah uses a pure-Go SQLite driver. You can run the examples without CGO or a
database server.

## URLs

```bash
sqlite://relative.db
sqlite:///absolute/path/app.db
sqlite:file:C:/absolute/windows/path/app.db
sqlite:///:memory:
sqlite:file:memdb1?mode=memory&cache=shared
```

Use forward slashes and `file:` on Windows so you can encode reserved
characters and keep the drive letter out of the host.

Use `sqlite://app.db?mode=ro` for read-only access or `mode=rw` to require
an existing file. SQLite URI options also work on plain paths.

Local connections wait up to five seconds for a busy database. Choose
`_pragma=busy_timeout(1500)` for 1,500 milliseconds or `0` for immediate
failure. The driver accepts `_busy_timeout` and `_timeout` too.

Ptah adds `_pragma=foreign_keys(1)` unless you set `foreign_keys`. Each
pooled connection gets the file URL's pragmas. For `sqlite://:memory:`,
`mode=memory` and unnamed temporary databases such as
`sqlite:file:?cache=shared`, Ptah keeps one connection to the same database.

Two in-memory URLs share a database only if both use the same shared-cache
name, as in `sqlite:file:memdb1?mode=memory&cache=shared`. Ptah refuses a dev
URL that shares the target's name and cache or opens its file. Opening
`sqlite://dev?mode=memory` twice gives two private databases. SQLite uses
the last `cache` value. Ptah refuses a repeated `mode`.

## What renders natively

With `--server-version`, generated columns require SQLite 3.31 or later.
Ptah reports `RETURNING` support from SQLite 3.35.

The SQLite renderer and planner support:

- `CREATE TABLE`, including the `STRICT` and `WITHOUT ROWID` table options,
  with inline `PRIMARY KEY`, `UNIQUE`, `CHECK`, and `FOREIGN KEY` constraints.
  Spaces, line breaks and comments can separate `WITHOUT` and `ROWID`.
  The options belong to the SQLite owner: a Go annotation states them as
  `platform.sqlite.strict="true"` and `platform.sqlite.without_rowid="true"`,
  YAML in the table's `sqlite` platform group, HCL as the table's `strict` and
  `without_rowid` attributes, SQL after the column list, and another target
  leaves them out. A property takes exactly `true` or `false`, and any other
  value, an empty one included, is refused. A table declared without them has
  neither. SQLite has no
  statement that turns either on or off for a table that exists, so a changed
  option rebuilds the table, as below. SQLite assigns an automatic index to
  each `UNIQUE` constraint. Ptah matches the constraint name by its column
  list, including an inline `UNIQUE` on one column.
- The SQLite and Oracle renderers refuse a `CREATE TABLE` node that
  combines column definitions with a `SELECT` body. On SQLite a drop
  of several tables produces one `DROP TABLE` per table. In a trigger body,
  the statement terminator stays outside any trailing line comment.
- Enum annotations as `TEXT` columns plus a generated
  `CHECK ("column" IN (...))` constraint. Quotes distinguish `"Null"` from `NULL`.
- `CREATE INDEX`, including unique, descending, expression and partial
  indexes, and `DROP INDEX IF EXISTS` / `DROP TABLE IF EXISTS`. SQLite changes
  nothing about an index in place, so an index whose uniqueness, columns, key
  directions, key collations, expressions or predicate changed is dropped and
  created again. A key with a `COLLATE` of its own is read and compared as its
  text, spelled one way on both sides: `("code" COLLATE /*x*/ NOCASE ASC)` and
  `(code COLLATE NOCASE)` are one key. A key without one takes its column's
  collation and is a column. A key whose `COLLATE` repeats its column's
  collation compares unequal to a bare key, so a database index
  `(nc COLLATE NOCASE)` over a `NOCASE` column against a document `(nc)` plans
  one rebuild of the index.
- A column's `COLLATE`, written after its type: the name bare where it is a
  plain identifier, `COLLATE NOCASE`, and quoted otherwise. SQLite finds a
  collation by its name in any case, so the comparison compares names
  ignoring case: `nocase` and `NOCASE` are one collation. A column without a
  `COLLATE` compares as `BINARY`, so a declared `COLLATE BINARY` matches it.
- `ALTER TABLE ... ADD COLUMN`, `RENAME COLUMN`, and `RENAME TO`.
- Column and constraint changes ALTER TABLE cannot express, through a
  generated table-rebuild plan: create a rebuilt table in its desired shape,
  copy the retained columns, swap it in, and recreate the desired indexes and
  triggers when their metadata round-trips safely. A trigger can name its table
  `users` as `main.users` or `USERS`. One rebuild covers column
  drops, column type, nullability, collation, default and
  generated-expression changes, a key column that gains or loses `AUTOINCREMENT`, added and removed table
  constraints (including enum-backed `CHECK`
  constraints, and a `UNIQUE` a column declares, which SQLite keeps as an
  autoindex no `DROP INDEX` can name), a changed `STRICT` or `WITHOUT ROWID` option, and a column
  drop combined with a column addition. SQLite stores no table or column
  comments, so a declared comment causes no change. When a column becomes
  `NOT NULL` with a default, the copy uses `IFNULL(<column>, <default>)` to
  keep rows with `NULL` values.
- Column **additions** that require a rebuild. Ptah rebuilds the table
  automatically for `PRIMARY KEY`, `UNIQUE`, `AUTOINCREMENT`, `GENERATED ... STORED`,
  a foreign key without a `NULL` default, or a non-literal default.
- Views without `WITH CHECK OPTION`, and row-level triggers (SQLite has no
  statement-level triggers). A trigger without an explicit time runs
  `BEFORE` the event. Inspection recognizes comments between the words
  of the trigger header.

Inspection writes an unnamed single-column `UNIQUE` once, on its column.
A named key or a key over several columns stays a table constraint.
A checkpoint preserves these keys without declaring the names SQLite gives
their indexes.

`SERIAL` becomes `INTEGER PRIMARY KEY`. SQLite assigns rowids without
`AUTOINCREMENT`. With `auto_increment`, Ptah renders integer keys such
as `INT`, `BIGINT` and `SMALLINT` as `INTEGER PRIMARY KEY AUTOINCREMENT`
and refuses noninteger keys such as `TEXT`.

A single-column `INTEGER` primary key on a table with a rowid is the rowid
alias, and SQLite stores no `NULL` in it whether or not it says `NOT NULL`. The
two spellings are one table, so a comparison between them plans nothing. Any
other key column keeps its flag: `id TEXT PRIMARY KEY` holds `NULL` on a rowid
table, and making it `NOT NULL` rebuilds the table.

SQLite ignores the case of ASCII letters in names. Ptah reads the names of
tables and views the same way. `--include users` selects a table the schema
file declares as `Users`, and a trigger or an index written `ON USERS` belongs to
it. A foreign key that says `REFERENCES users(id)` also finds `Users`.

A foreign key references the parent table's primary key, a `UNIQUE`
constraint, or a unique index with no `WHERE` clause, and may list the key's
columns in any order. SQLite takes a unique index only where it compares each
key under the collation the column declares, which a bare column key always
does. Ptah refuses an index key with an expression or a `COLLATE`, because the
schema model holds it as text it cannot compare with the column's collation.
That is stricter than SQLite where the `COLLATE` names the column's own
collation. SQLite creates a table that references any other columns and fails
the first write to it with `foreign key mismatch`, so `ptah schema render` and
the `--to` document of `schema diff` refuse such a key.

A column's type is compared by the affinity it gives the column, so `VARCHAR(80)` and
`TEXT` are one type. A portable name such as `boolean` or `bytea` writes `INTEGER` or
`BLOB`. A column built by hand under that same word plans nothing either, since SQLite
keeps the word as the column's type. When Ptah copies a declared type from
SQLite, it quotes names that contain punctuation or SQL keywords. A type
such as `"custom,type"` stays on one column.

A rebuild of a table that other tables reference drops the original table,
which is a foreign-key violation while enforcement is on. The plan therefore
starts with `PRAGMA foreign_keys = off;` and ends with
`PRAGMA foreign_keys = on;`, and outside a transaction those two statements do
what they say. SQLite ignores the pragma inside a transaction, so Ptah suspends
enforcement on its connection instead, runs the transaction, and runs
`PRAGMA foreign_key_check` before it commits. A row that the transaction left
without its parent refuses the transaction and rolls it back. A row that had no
parent before the transaction appears in a warning and does not block the
commit. Declared rows in the same plan go inside
the pair, ahead of the enabling pragma.

`ptah schema apply`, `ptah migrations up`, `ptah seed` and their `ptah-compat`
counterparts do this for every transaction that holds a statement turning
`foreign_keys` off. The pragma can stand anywhere in the file, such as after a
backfill, and in any spelling SQLite accepts, such as
`PRAGMA main.foreign_keys('off')`. Foreign keys are then off for the whole
transaction, for the statements outside the pair too, so no `ON DELETE` or
`ON UPDATE` action runs in it. Outside the pair, Ptah therefore checks each
statement that deletes a parent row or changes its key, directly or through a
trigger, and refuses the transaction at the first statement that SQLite would
answer with an action or an error:

- With an `ON DELETE` or `ON UPDATE` action, `RESTRICT` included, the statement
  is refused when a child row holds the old key at the moment the action would
  run. This holds where another parent row takes that key, as after
  `UPDATE parent SET id = id - 1`, and where an `AFTER` trigger of the parent
  deletes or changes the child row. A `DELETE` that fires no trigger can remove
  a row together with the rows of the same table that reference it, except with
  `RESTRICT`.
- Without an action, the child row only needs some parent at the end of the
  statement, as in SQLite. A key that is `DEFERRABLE INITIALLY DEFERRED`, or any
  key after `PRAGMA defer_foreign_keys = on`, needs it before the commit.

A child row without a parent is found before the commit and not after the
statement. So a file can add the child row ahead of its parent, which SQLite
allows only for a deferred key.

`REPLACE` and `OR REPLACE` delete the rows that conflict with the new one, and
SQLite does not report which. Outside the pair, Ptah refuses them for a table
while a row references it through a foreign key with an `ON DELETE` action. This
holds for a new row without a conflict too, for an `UPDATE OR REPLACE` that can
change a unique key, for a key declared `ON CONFLICT REPLACE`, and for what the
triggers of a `REPLACE` write. Write `ON CONFLICT DO UPDATE` instead, which keeps
the row.
Without an `ON DELETE` action the statement is refused only when it leaves a row
without its parent.

While the unique index that a foreign key references is dropped, a statement that
changes or deletes a key of the parent, or writes the rows of the child, is
refused with `foreign key mismatch`, as in SQLite. Create the index first. A
write to a child whose parent table does not exist is refused too.

Ptah checks the tables of the connected schema. Outside the pair, a statement is
refused when it changes a key in a temporary table or in a table of an attached
database that a foreign key there uses. A temporary trigger that changes the
child rows of the table it stands on is refused too, because SQLite runs it
before Ptah can look at them.

Run a refused statement in a separate migration,
where the action runs, or change the child rows ahead of it. `ptah migrations up
--tx-mode all` runs all pending files in one transaction, so there a separate
file does not help.

A `DROP TABLE` outside the pair is refused while rows of another table reference
the dropped one. Outside a transaction, SQLite deletes those rows or refuses the
drop. Put the whole rebuild between the pragmas, or delete the child rows first
to remove the table. A rename of a referenced table outside the pair is refused
while `PRAGMA legacy_alter_table` is on, because the foreign keys would keep the
old name.

In a Go program, a transaction from `SchemaWriter().BeginTransaction` does the
same when the pragma is its first statement, as it is in a generated plan. A
later pragma is refused, because the transaction can no longer honor it. Where a
statement ran before it was refused, its changes are part of the transaction, so
the transaction can only be rolled back.

SQLite checks every view and trigger when a table is renamed, and the rename
fails while one names a table that does not exist. The rebuild drops the old
table before it renames the new one, so a view that selects from the table, or a
trigger of another table that writes it, would fail the rename. Where the plan
sees such an object, declared or kept out of scope by a selector, it renames
between `PRAGMA legacy_alter_table = on;` and `PRAGMA legacy_alter_table = off;`,
and the object names the table again once the new table takes its name. A
rebuild that nothing else names renames without the pair.

The pragma takes effect inside a transaction and belongs to the connection, so
it outlives the transaction. The plan cannot read the value the connection
holds, so it always writes `off` after the rename, and a comment above the pair
says so. `ptah schema apply` puts back the value it found when the transaction
ends. `ptah migrations up` puts it back after each file, in every `--tx-mode`,
so a file that sets the pragma does not change how the renames of the next file
treat views and triggers.

A rebuild copies only writable columns. SQLite computes generated values from
the new expressions. When dropping related tables, Ptah drops children first
and refuses a foreign key cycle between the tables.

A table with an `AUTOINCREMENT` key keeps its high-water mark through a rebuild.
The copy matches the table name in `sqlite_sequence` without regard to ASCII case. The copy sets the new table's mark to
the largest key it copies, and the drop deletes the old table's mark, so a key
handed out and then deleted would be handed out again: with rows 1 to 3 and row
3 deleted, the next row would get 3. Where the live table and the rebuilt table
both have `AUTOINCREMENT`, declared or kept out of scope by a selector, the plan
writes this statement between the new table's `CREATE TABLE` and the copy:

```sql
INSERT INTO sqlite_sequence (name, seq) SELECT 'new_kinds', seq FROM sqlite_sequence WHERE name = 'kinds' COLLATE NOCASE;
```

The statement reads the mark when it runs, inside the plan's transaction. The
copy keeps the larger of the two values, and the rename gives the row the
table's name, so the next row after the example above gets 4.

## Two CHECK constraints of one name

SQLite builds a table holding two `CHECK` constraints of one name. Ptah refuses
the pair before anything runs, because it tells the constraints of a table apart
by name and could neither compare nor drop one of them. Give one of them another
name.

## A column default with an operator

SQLite requires parentheses around expression defaults. SQLite 3.54
rejects `DEFAULT 1 - 2`, `DEFAULT 1 + 2` and `DEFAULT 'a' || 'b'`. With
`--dialect sqlite` or a `sqlite://` target, Ptah rejects these SQL forms
at the operator before planning and suggests `DEFAULT (1 - 2)` or the
corresponding expression.

SQLite reports `'a' || 'b'` without parentheses. Ptah writes
`DEFAULT ('a' || 'b')` and treats both spellings as equal on the next
apply. Ptah also wraps a Go or YAML `default_expr` such as `1 + 2` or
`datetime('now')`. A single string such as `'it''s'`, a number, a blob,
`NULL`, `TRUE`, `FALSE` and current-time keywords stay bare.

## A default in double quotes

SQLite reads a quoted name or a bare word in a default as a string:
`DEFAULT ""` stores the empty string, and `DEFAULT "new"`, `DEFAULT [new]` and
`DEFAULT new` store `new`. Ptah reads each the same way, from a SQL schema file
and from the database, and writes it single-quoted, so a rebuild keeps the
value the database stored. A default that does store quote characters, as
`DEFAULT '""'` does, stays different from `DEFAULT ''`. A database whose
default already stores the two quotes is changed back by a schema file that
declares the empty string, and the rows written meanwhile keep the quotes until
they are updated.

Quotes inside a single-quoted default are part of the value: `DEFAULT '"new"'`
in SQL and `default = "\"new\""` in HCL store the text with its quotes.

## What a rebuild still refuses

A rebuild is planned automatically wherever it can be. These are the cases it
cannot, each refused before any SQL runs and each naming what to do instead.

| Refused | Why | What to do |
| --- | --- | --- |
| Adding a `NOT NULL` column with no default | The rows copied from the old table have no value for it, so the new table's `NOT NULL` is violated as the copy runs | Give the column a default, or declare it nullable |
| Rebuilding a table that retains none of its columns | The rebuilt table would have nothing to copy and every existing row would be lost | Drop and recreate the table, which says the same thing out loud |
| Rebuilding a table the declaration does not contain | The rebuild needs the table's desired definition and there is none | Declare the table, or drop it instead of changing it |
| A trigger whose body is itself a `CREATE TRIGGER` statement | Recreating it would nest one trigger inside another | Declare the body as the statements the trigger runs, without the `CREATE TRIGGER` header |
| An `EXCLUDE` constraint | SQLite has no such constraint | Express the rule as a `UNIQUE` index when it compares whole values for equality, or as a `CHECK` constraint or trigger when it does not |
| A constraint change the comparison cannot attribute to a table | The rebuild does not know which table to rebuild | Declare the constraint on its table |
| An index `diff.skip: [drop_index]` or a selector keeps whose columns, key expression or `WHERE` clause read a column the rebuild removes | The rebuilt table has no column for the index to read | Keep the column, or remove the index in a separate migration first |
| A view, or a trigger of another table, that reads a column the rebuild removes | The rename leaves it as it is, and it would fail the first time it runs | Keep the column, or change the view or trigger first |

A table already holding `new_<name>` is **not** refused. That name is
an ordinary identifier and a schema is allowed to use it, so the rebuild's
scratch table steps aside to `new_<name>_1` and upward until it finds
a name nothing declares and nothing is dropping.

Triggers on a rebuilt table are recreated, not refused; only the nested-body
case above is turned away.

An index `diff.skip: [drop_index]` keeps goes back on the rebuilt table in the
text the catalog holds, so a collation or an expression key stays as written.

Inspection and cleanup reserve the table prefixes `sqlite_` and `libsql_`.
A name such as `libsqldata` remains a user table. Inspection also omits
Ptah's revision table. Foreign keys keep the stored table and column names
even if a clause uses a different ASCII case. A key without a matching clause
stops inspection because SQLite omits deferral from its foreign key catalog.

## Virtual tables

A virtual table is read as a virtual table, not as an ordinary one.
`ptah db read` emits the statement that created it:

```bash
ptah db read --db-url "sqlite://app.db"
```

```sql
CREATE VIRTUAL TABLE "docs" USING fts5(title, body);
```

On the compatibility surface the SQL format has to be asked for —
`ptah-compat schema inspect --url "sqlite://app.db" --format '{{ sql . }}'`. It
writes the plan that creates the schema, so the statement comes under a
`-- Create "docs" table` comment line. Without it, `schema inspect` returns HCL, as the community CLI does, and
neither HCL nor JSON has a virtual-table construct: the table renders as
`table "docs" { schema = schema.main }` with no columns, which is what the
pinned community binary emits for the same object and which does not replay.

The document is not changed — matching the community binary is what the surface
is for — but the loss is reported rather than left silent:

- ordinarily, a note on standard error names each virtual table the rendering
  dropped and points at `--format '{{ sql . }}'`, leaving standard output and
  the exit code untouched;
- under `PTAH_ATLAS_STRICT_COMPAT=1` the same condition is refused, because
  strict mode owns the process output contract. The SQL format is unaffected.

`ptah introspect` writes no Go struct for a virtual table, since Go annotations
cannot declare one and a struct would declare an ordinary table with no
columns. It names each one it leaves out on standard error, and a schema built
from the models leaves the table in place.

The module name and the text between its parentheses are carried verbatim, so
tokenizer options, quoted values and commas inside quoted arguments survive.
Applying that output to an empty database recreates the same object — a
full-text index that answers `MATCH`, not a plain table of the same name.

Nothing in the reader names a module. `PRAGMA table_list` classifies every
table as `table`, `virtual` or `shadow`, so `fts5`, `rtree`, `rtree_i32`,
`geopoly`, `fts5vocab`, `dbstat` and any module a build registers are all read
the same way.

Which modules this build registers is asked rather than assumed. It answers
`PRAGMA module_list` with exactly seven — `dbstat`, `fts5`, `fts5vocab`,
`geopoly`, `rtree`, `rtree_i32`, `sqlite_dbpage` — and `fts3` and `fts4` are
not among them. See [Virtual table limitations](#virtual-table-limitations) for
what follows from that.

The shadow tables a module maintains — `docs_data`, `docs_idx`, `docs_config`
and their siblings — are not reported at all. They are the module's own
bookkeeping, and applying a `CREATE TABLE` for one creates a table SQLite
would have created itself, which then collides when the virtual table is
created. Suppression comes from SQLite's classification rather than from the
names, so a `docs_data` an operator created is still reported as their table.

An explicit user-created index on a shadow table is refused during the read.
Ptah cannot expose the module-owned table as an ordinary desired object, and
omitting the index would claim a complete schema that cannot be replayed.
SQLite's own autoindexes have no stored `CREATE INDEX` statement and remain
internal to the module.

## Virtual tables in a comparison

A desired state can name a virtual table two ways. A native `.sql` schema file
may declare `CREATE VIRTUAL TABLE … USING …`, so `ptah db read` output is
readable back by the tool that wrote it; and `schema diff` accepts a **database
URL** as its desired side, read by the same reader that produced it. Go
annotations, HCL and YAML have no syntax for one.

Ptah keeps the text between the module's parentheses, including quotes
and embedded commas. Comparison ignores quotes around the module name
and whitespace at the outer edges of the argument list. A space inside
the list or a quoted value still matters. The SQLite owner reads the statement in a document
of the `sqlite` target and in one that names no target; a document of another
target refuses it as a CREATE target it does not know.

Each name either side calls virtual is classified, and only the answers a plan
cannot express are refused:

| desired side | database side | outcome |
| --- | --- | --- |
| does not name it, and **cannot** name it | virtual | **left alone** — the source has no virtual-table syntax, so its silence is not a request to drop |
| does not name it, but **could** | virtual | **refused** — dropping one deletes the index and everything in it, so Ptah does not plan that from an absence |
| ordinary table | virtual | **refused** — two kinds of object under one name |
| virtual | ordinary table | **refused** — the same collision, mirrored |
| virtual, different declaration | virtual | **refused** — no `ALTER VIRTUAL TABLE`, so converging destroys the index |
| virtual, same declaration | virtual | synced |
| virtual | absent | planned as `CREATE VIRTUAL TABLE` |

An object type a source cannot represent is outside the surface that source
manages. Go annotations, HCL and YAML have no `CREATE VIRTUAL TABLE`, so a
schema written in them never withheld one and a live index it does not mention
is left untouched — no refusal, and no drop. A native `.sql` document and a
database URL can both express one, so for those the ordinary declarative rule
holds and silence still means removal, which Ptah refuses rather than plans
because the drop is destructive.

The module declaration belongs to the SQLite owner, `ptah.run/dialect/sqlite/sqlitetable`,
as a table facet of a kind that defines what its table is. The common
comparison compares no columns of such a table, and removes a live one only
when the desired side's coverage describes virtual tables, which a SQLite
`.sql` document and a SQLite read do. A desired side that makes no claim, a
library caller's hand-built schema included, leaves the table in place.

The module name is folded the way SQLite folds an identifier; the module
arguments are compared verbatim, because only the module interprets them and
normalizing whitespace would equate two different tokenizers.
Catalog identifier bytes are preserved too: a quoted table named `" docs "`
is distinct from `docs`, and an authorized removal targets only the former.

Every verb that compares a live database is covered — `ptah schema apply`,
`diff`, `compare`, `plan`, `drift`, and `ptah-compat schema diff`,
`schema apply` and `migrate diff`. Reading is untouched: `ptah db read` and
`ptah-compat schema inspect` compare nothing.

Say which one you meant to proceed:

```bash
# keep it: both sides ignore the table, the rest converges
ptah schema apply --db-url "sqlite://app.db" --schema-file schema.sql --exclude docs

# drop it: plans DROP TABLE, destroying the index and the module's shadow tables
PTAH_SQLITE_ALLOW_VIRTUAL_TABLE_DROP=1 \
  ptah schema apply --db-url "sqlite://app.db" --schema-file schema.sql
```

An unset variable and an explicit false both keep the refusal. A value that is
not a boolean is a configuration error. An explicit SQLite URL or dialect is
validated before project configuration and command early returns. A SQLite URL
selected by project configuration is validated immediately after the effective
configuration merge and before source loading, path resolution, database or SQL
work. The public migration generator has no project-config merge and validates
before resolving filesystem paths.
`migrations checkpoint --dialect sqlite` validates before requiring the shadow
URL, then validates the URL-derived dialect again when the URL exists.
Non-SQLite operations do not consult the variable. The opt-in covers only the
first row of the table above — a kind collision and a changed declaration stay
refused however it is set.

A project that already configures the drop away is not asked for either
variable. With `diff.skip: [drop_table]` in `ptah.yaml`, or
`diff { skip { drop_table = true } }` in an Atlas project file, every table drop
and the dependent removals a dropped table carries are deleted from the diff
before any SQL is rendered, so the first row of the table above is not refused:
the `DROP TABLE` it warns about is never planned. Measured on an `fts5` database
whose desired state names only the ordinary table, `ptah schema apply` reported
`Schema is synced, no changes to be made.` at exit 0 with `MATCH` still
answering, where the same run without the policy exited 2. The other rows are
unaffected — `skip drop_table` filters removals, not modifications, and no
policy makes one kind of object convertible into another.

`drop_column` and `drop_index` are read the same way by the unregistered-module
guard below: a removed column is what makes SQLite rebuild a table, and a
removed index is a `DROP INDEX` against a table Ptah cannot classify, so a
project that skips either one is not refused for it. `drop_enum` and
`drop_schema` are not read at all, because SQLite has no enum type and no schema
a plan drops.

## Virtual table limitations

- Shadow tables belonging to a module the reading build does not register
  cannot be identified, because only that module knows which suffixes are its
  own. SQLite reports them as ordinary tables and so does Ptah. The virtual
  table itself is still recognized and still round-trips. This part is
  permanent because it is SQLite's own answer: no catalog field distinguishes a
  shadow table without the module.

  What is **not** permanent is planning against that description. Measured on
  `fts3` and `fts4`, excluding the virtual table left the module's storage in
  the comparison and `ptah schema apply` dropped every one of those tables at
  exit 0, after which `MATCH` answered `SQL logic error`; the `fts5` control
  reported a synced schema and changed nothing. A comparison whose database
  side holds a virtual table this build cannot load is now refused **when the
  plan could act on such a table** — when some live table in it is one the
  desired side does not name, or names and describes so differently that SQLite
  can only converge it by rebuilding, since a `DROP TABLE` and the rebuild
  SQLite uses in place of an `ALTER` destroy the module's storage equally, or
  loses an index or trigger the plan drops or replaces on it. A table that
  merely **gains** a column, an index or a trigger is none of those:
  `ALTER TABLE ... ADD COLUMN` is a statement SQLite has and a `CREATE` removes
  nothing, so that comparison runs at exit 0 with no opt-in.
  A generated **migration** is checked in both directions, because reversing an
  added column produces a removed one and SQLite converges that by rebuilding
  the table: `ptah migrations generate` is refused when its down file would
  rebuild such a table, even though its up file is the single
  `ALTER TABLE ... ADD COLUMN` the comparison admits. What the migration itself
  creates is discounted, so adding an ordinary table still generates both files
  and rolls back by dropping only that table. `ptah schema diff` and
  `ptah schema apply` plan no rollback and are unaffected.
  The refusal survives excluding the virtual table,
  because the tables at risk are not the one an operator would exclude; but a
  narrowing that leaves nothing the plan can touch, such as `--include users`,
  runs normally, and so do two databases that both hold the same index. A read
  still succeeds and prints a note, naming the virtual tables the rendered
  document still contains, or warning without a name where a projection dropped
  them and left their storage behind. `PTAH_SQLITE_ALLOW_UNREGISTERED_VIRTUAL_MODULE=1`
  restores the old comparison for an operator who wants it — two databases that
  both already hold the same `fts4` index then compare normally and report a
  synced schema. A project that skips `drop_table` needs no opt-in for the
  removal half either: the drops are deleted from the diff before anything is
  rendered, so only a rebuild of a table the desired state names is still
  refused. Separately, **adding** such a table has no opt-in: a plan
  carrying `CREATE VIRTUAL TABLE ... USING fts4` is answered with
  `no such module: fts4`, so that one is refused before the plan, and only where
  the statement would actually be planned.
- A user-created index on a recognized shadow table is refused rather than
  omitted. Ptah cannot replay that index without exposing the module-owned
  table as an ordinary schema object.
- A native `.sql` desired state or a database URL that does not name a live
  virtual table is refused rather than planned as a drop, because removing one
  deletes the index and everything in it. Name the table, scope the comparison
  past it, or set `PTAH_SQLITE_ALLOW_VIRTUAL_TABLE_DROP=1` to plan the drop
  deliberately. Go annotations, HCL and YAML have no virtual-table syntax, so a
  schema in them leaves a live virtual table in place.
- A changed declaration is refused rather than converged. Recreating a virtual
  table destroys its contents. Ptah preserves whitespace inside the
  argument list, so `fts5(title, body)` and `fts5( title , body )` are two
  declarations here. Planning a recreate is tracked in
  [#1028](https://github.com/stokaro/ptah/issues/1028).

## Rebuild-required changes

When a rebuild moves an index or trigger to another table, Ptah releases
its name before creating the replacement. A view and a table also share
one name. A plan that replaces one with the other drops the old object
first. A generated rollback restores the original `STRICT` and
`WITHOUT ROWID` options.

Ptah tries `new_<table>` for the copy, then numbered alternatives. A
table, view or index can hold the name even if a selector excludes it or
the plan drops it later. A view's output alias does not count as a read
of a column the rebuild drops.

Where Ptah cannot prove that a rebuild is safe, it reports a rebuild-required
error instead of writing unsafe or partial SQL. These changes report it:

- Adding a column, without any other change to the same table, in a shape
  SQLite cannot apply in place — a primary key, unique, or `AUTOINCREMENT`
  column, a `NOT NULL` column without a non-NULL literal default, an expression
  or parenthesized default, or a `STORED` generated column.
- Adding a `NOT NULL` column without a default as part of a rebuild: the copy
  step leaves the column out of the `INSERT`, so the first row would violate it.
- Rebuilding a table whose retained triggers use syntax Ptah cannot round-trip,
  or one for which all candidate copy names are taken.
- A constraint change the diff cannot attribute to a table, so there is no
  table to rebuild.

Model such changes as a manual migration that performs the rebuild — see
[Generate migrations](../../versioned/generate/) for hand-written pairs.

PostgreSQL-only objects — extensions, materialized views, row-level security,
roles, grants, and `EXCLUDE` constraints — are rejected by the SQLite planner
rather than silently skipped.

## Next steps

- Running the whole loop on SQLite first: [Quick start: versioned migrations](../../start/quick-start-migrations/).
- Testing against fresh ephemeral SQLite databases: [Test migrations and schemas](../../testing/migrations-and-schema/).
- Checking another engine's depth: [Database support matrix](../support-matrix/).
