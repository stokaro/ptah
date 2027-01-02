---
title: Inspect a database
description: Read a live database schema as SQL, HCL, JSON, DBML, or annotated Go models.
type: how-to
audience:
  - "database-engineer"
  - "ci-operator"
readerQuestion: "How do I read a live database schema as SQL, HCL, JSON, DBML, or annotated Go models?"
goal: "Choose the required output format and inspect a live schema."
sourceOfTruth:
  - "internal/cli/schema"
  - "migration/schemadiff"
  - "migration/planner"
generated: false
overlaps: []
disposition: keep
sourceMode: live-database-only
owns:
  - cli-ptah-db-read
  - cli-ptah-schema-inspect
---

You want to see the schema a live database actually has — to review it in the
terminal, commit it as a file, or turn it into a schema source Ptah can manage.
Ptah reads a live schema through three commands, each producing a different
representation:

| Command | Output | Reach for it when |
| --- | --- | --- |
| `ptah db read` | Executable SQL on stdout; connection status on stderr | You want a SQL snapshot you can review or redirect |
| `ptah introspect` | Annotated Go model files | You want the live schema to become your desired schema |
| `ptah schema inspect` | HCL, SQL, JSON, or DBML without banners | You want normalized output for files, diagrams, or scripts |

Prerequisites:

- A `ptah` binary on your machine ([Install Ptah](../../start/install/)).
- The URL of the database to inspect.

The examples use a local SQLite database, `sqlite://$PWD/app.db`, containing one
`users` table, so every command runs without a database daemon. Substitute your
own database URL throughout.

## Print the schema as SQL

`ptah db read` connects, reads every schema object, and prints the schema as
SQL:

```bash
ptah db read --db-url "sqlite://$PWD/app.db"
```

Standard output contains SQL only:

```sql
CREATE TABLE "users" (
  "id" INTEGER PRIMARY KEY AUTOINCREMENT,
  "email" TEXT NOT NULL UNIQUE,
  "name" TEXT
);
```

Connection progress and diagnostics go to standard error. You can redirect the
SQL without filtering the command output:

```bash
ptah db read --db-url "sqlite://$PWD/app.db" >schema.sql
sqlite3 restored.db <schema.sql
```

An inspected view keeps its output column names, including names supplied in a
`CREATE VIEW` column list. Ptah writes them as aliases in the view query when
the database reports them separately. If the names cannot be mapped to the
query's select items, the read reports the view by name as unread.

On SQL Server, a `GO` line follows each statement and ends its batch, so
`sqlcmd -i schema.sql` runs the output as written. See
[SQL Server scripts and batches](../../databases/sqlserver/#scripts-and-batches).

On PostgreSQL-family databases, `--schemas` accepts a comma-separated list of
database schemas to read; when empty, Ptah reads the connection's default
schema.

PostgreSQL roles are cluster-wide rather than per-database, so a read reports
only the roles the schemas being read actually use: a role that holds a
privilege on a relation, a column or a routine in them or on one of the
schemas, a role that granted one, a role a default privilege in them names, or
a role a row-level security policy on a table in them applies to. A
role that merely exists elsewhere on the server belongs to no schema being read
and is not described.

Equivalently, a read describes a role exactly when some other statement in the
same output names it, so the output never refers to a role it does not create.
Ownership alone is not a reason: Ptah writes no `OWNER TO` and no
`CREATE SCHEMA ... AUTHORIZATION`, so an owner would be a role the output
creates and never mentions again. For the same reason the output leaves out the
privileges an owner holds by default, on a relation whose ACL spells them out as
on one whose ACL is NULL: no `GRANT` produced them, and `CREATE TABLE`
re-establishes them for the new owner when the output is replayed. A privilege
the owner revoked from itself is stated as a `REVOKE`, and that names the owner.

A read that leaves roles out says so on standard error, and the fuller read is
still available on this same command:

```bash
PTAH_POSTGRES_INSPECT_ALL_ROLES=1 ptah db read --db-url "$PG_URL"
```

That describes every role Ptah manages on the server — what a read produced
before the scoping — which is what you want when the point of the read is to
reproduce a cluster's roles somewhere else. It changes the description only:
comparison already treats those roles as present either way. Reserved `pg_`
names and the bootstrap `postgres` superuser stay out of both. See
[PostgreSQL roles and grants](../../databases/postgresql/#roles-and-grants).

Leaving the variable unset keeps the scoped read; a valid boolean is honored;
anything else fails the read before the database is queried, naming the variable
and the value. See
[Boolean environment variables](../../reference/configuration/#boolean-environment-variables).

Role creation statements in PostgreSQL output are intended for
a clean target. If a role already exists, running the SQL by hand
fails before its description or grants are changed; this prevents privileges
from being attached to a role with unverified security attributes. Role
descriptions are restored with `COMMENT ON ROLE`; schema and table grants are
still emitted after successful role creation.

Feeding that description back through Ptah is different, because Ptah knows the
role is already there. `ptah-compat schema apply` plans no `CREATE ROLE` for a
role the target's server has, and evaluating the document on a `--dev-url` dev
database does not re-create one either — a dev database is reset before the
document is materialized on it, and resetting a database does not clear the
server's roles. Roles the dev database was not given are named on standard
error and are left exactly as the server has them; a role the server does not
have is still created there.

## Turn the schema into Go models

`ptah introspect` writes the live schema as annotated Go structs — Ptah's
desired-schema representation — so the database you already have becomes the
model you edit. With `--add-db-tags` or `--add-json-tags`, a column name that
contains a backtick uses a quoted Go string for the entire struct tag. The
tag keeps the original column name.

```bash
ptah introspect \
  --db-url "sqlite://$PWD/app.db" \
  --output ./models \
  --package models
```

Expected output includes:

```text
Generated 1 Go file(s) in .../models
Imported 1 table(s), 3 field(s), 0 enum(s)
```

Indexes on views and materialized views and triggers on views appear in the
same Go file as their views. PostgreSQL trigger annotations keep the called
function and its arguments. MySQL and MariaDB trigger annotations keep
execution order.

Each table becomes one struct, in a file named after the table. Two tables can
derive the same Go name and file name: PostgreSQL keeps `"Docs"` and `docs`
apart, and both derive the struct `Docs` and the file `<schema>_docs.go`. The
table whose schema-qualified name sorts second in byte order then takes a
numbered name, the struct `Docs2` in `<schema>_docs2.go`, so each table keeps
its own columns and its own file. The same holds for `foo_a` and `foo.a`, and
for a table and an enum that derive one Go name.

A name that holds a dot is written as one quoted identifier. The table
`x_linux.v2` becomes `name="\"x_linux.v2\""`, because a bare dot separates a
schema from a name. An enum of another schema carries the schema in its name,
such as `name="app.mood"`.

A file name also takes a number when the plain one would hide the file. Ptah
and the Go toolchain skip a file that ends in `_test.go`, and Go compiles a file
that ends in an operating system or an architecture, such as `_linux.go`, for
that target only. The SQLite table `load_test` is therefore written to
`load_test2.go`. The struct and the table keep their names.

Introspection is step one of bringing a database under Ptah management.
[Adopt an existing database](../../start/adopt-an-existing-database/) continues
from here: it verifies the round trip with a drift check, generates the initial
migration, and baselines the revision table.

## Export machine-readable output

`ptah schema inspect` writes schema output without status banners, so it can
be redirected straight into files. The default format is Atlas-shaped HCL:

```bash
ptah schema inspect --db-url "sqlite://$PWD/app.db" > schema.hcl
```

`schema.hcl` then contains:

```hcl
// Code generated by ptah; DO NOT EDIT.

schema "main" {
}

table "users" {
  schema = schema.main
  column "id" {
    type = sql("INTEGER")
    null = true
    auto_increment = true
  }
  column "email" {
    type = sql("TEXT")
    unique = true
  }
  column "name" {
    type = sql("TEXT")
    null = true
  }
  primary_key {
    columns = [column.id]
  }
}
```

Native inspection describes every construct Ptah models, including PostgreSQL
extensions, sequences, and row-level security policies. The Atlas-compatible
binary leaves those three block types out of its HCL by default, because the
tool it stands in for refuses a file containing them; that filtering is a
property of `ptah-compat` alone, never reaches this command, and
`PTAH_ATLAS_INSPECT_ALL_BLOCKS` has no effect here. See
[Blocks the compatibility surface leaves out by default](../../atlas/schema-commands/#blocks-the-compatibility-surface-leaves-out-by-default).

Because this command leaves no block type out, its output claims to describe
everything the HCL format can express, and its `ptah:not-described` header
carries only what the read itself did not describe, such as a role catalog the
server refused, so the plan that follows does not read that
silence as complete. The SQL format carries the same header, written with
`--`, and the SQL schema reader reads it back. Delete a block from it and the plan that follows removes
the object, which is what you asked for. The compatibility surface, which does leave blocks
out, says so in the document; see
[The document says what it does not describe](../../atlas/schema-commands/#the-document-says-what-it-does-not-describe).

A schema file evaluated on the `--dev-url` database adds what the file says it
does not describe: the lines of its own header, and the object families its
format has no syntax for, such as a sequence in YAML. A PostgreSQL range type
has no YAML or DBML syntax either, and the HCL and the SQL document carry a
`range` line for it, so applying the document leaves the range types of the
target in place. A checkpoint inspected this way keeps its account of itself.

What HCL has no syntax for at all is a different question, and it is answered
when the document is read rather than when it is written. A SQLite virtual table
has no block, so a document written in this format could not have named one —
and reading its silence as intent would make `ptah schema inspect > out.hcl`
followed by `ptah schema apply --to file://out.hcl` drop it, through Ptah's own
output. Every loader records those limits for the format it read, so the
comparison withholds the removal. HCL **does** have a `synonym`, an
`extended_property`, a `hypertable` and a `continuous_aggregate` block, as a Go
schema does, so silence about one of those in this format still removes it —
except a hypertable, whose removal TimescaleDB has no statement for and which is
refused instead. YAML has a key for none of the four.

A table's row deletion policy, such as one the Spanner provider reads, is
written as a `platform` block of its engine's properties, which a document read
back declares; DBML has no spelling for it.

A YDB table's TTL, changefeeds, column families, partitioning, read replicas and
key bloom filter have no HCL or DBML spelling through the YDB provider, and a
document read back keeps the table's settings; see
[YDB](../../extend/providers/ydb/).

A PostgreSQL partition has no HCL or DBML spelling. Those formats describe it as a
table with its columns and warn, and a document read back compares that table and
claims nothing about its parent or bound. `--format sql` writes `CREATE TABLE ...
PARTITION OF`; see [PostgreSQL](../../databases/postgresql/#table-partitions).

Both commands write a `permission` block by the same three rules: a schema is
declared whenever anything references one, a grantee is a `role.<name>`
reference only where the document declares that role block, and a target names
the kind of block the document declares for it — `view.<name>` for a view,
`materialized.<name>` for a materialized view. See
[Three rules a permission block is written by](../../atlas/schema-commands/#three-rules-a-permission-block-is-written-by).

`--format sql`, `--format json`, and `--format dbml` select SQL, JSON, and
DBML output. DBML is useful for relationship diagrams, but it represents a
narrower set of schema objects than HCL or SQL. Verify a DBML adoption with
`ptah schema drift --schema-file schema.dbml` before treating it as the
desired-schema source.

JSON inspection writes Ptah's desired schema model, including provider-owned
objects, facets, and coverage of the inspected namespaces. Common fields use
model names such as `Tables`, `Name`, and `Fields`. Feature envelopes identify
their owner, kind, representation, version, and definition. Providers must
support conversion to the desired representation; failed conversion or encoding
returns an error without a partial document. JSON remains diagnostic output,
not an accepted `--schema-file` input. The Atlas-compatible binary uses its own
compact JSON report and reports omissions on standard error.

| Output | Can Ptah load it back as a desired schema? | Role |
| --- | --- | --- |
| HCL | Yes, with `--schema-file schema.hcl` | Reusable authored source with the broadest static object model. |
| SQL | Yes, with `--schema-file schema.sql` | Reusable executable DDL within Ptah's parser subset. |
| DBML | Yes, with `--schema-file schema.dbml` | Reusable source for DBML's narrower table-and-relationship subset. |
| JSON | No | Diagnostic and automation output; it is not a schema input format. |
| Go annotations from `ptah introspect` | Yes, with `--root-dir ./models` | Reusable Go-specific source. |

```bash
ptah schema inspect \
  --db-url "sqlite://$PWD/app.db" \
  --format dbml > schema.dbml
```

`--schemas`,
`--include`, and `--exclude` select what is inspected, in that order:
`--schemas` names the database schemas, `--include` picks top-level resources
inside them with Atlas-style glob patterns, and `--exclude` subtracts from the
result, together with the `exclude` list of `ptah.yaml`. On PostgreSQL and
CockroachDB, a foreign key into a schema the run does not read, from a
`--schemas` list or a URL's `search_path`, keeps that schema's name in every
format.

```bash
ptah schema inspect --db-url "sqlite://$PWD/app.db" --include users
```

A MySQL or MariaDB URL that names no database is the whole server: the output
describes every user database, each table under its database, and `--schemas`
names databases. The server's own databases, such as `mysql` and `sys`, are
left out. A foreign key into a database the run does not read, from a URL that
names one database or from a `--schemas` list, keeps that database's name in
every format.

```bash
ptah schema inspect --db-url "mysql://root:pass@localhost:3306" --schemas app,audit
```

Child resources — columns, indexes, constraints, triggers, policies, grants —
ride along with their parent and cannot be selected on their own; a selector
that names one with `[type=column]` fails before the database is contacted.
A positional spelling such as `users.email` is not refused on its shape,
because it is indistinguishable from a table literally named `users.email`.
Whether it matched is decided by the projection: `path.Match` treats `.` as an
ordinary character, so `users.email`, `users*email`, `users?email`, and
`users[.]email` all select nothing, and inspection says so on standard error
while keeping exit status 0 and its rendered bytes.

A table whose own name contains a dot is selectable three ways —
`--include 'a.b.c'`, `--include 'a\.b\.c'`, or `--include 'main."a.b.c"'`.
The escaped and quoted spellings were once the documented workaround for the
bare one; all three work. A stored name that holds quote characters is
matched as written: on PostgreSQL the table created as `app2."""q"""`, stored
as `"q"`, is selected by `'"q"'` or `'app2."""q"""'`, and `q` selects only a
table stored as `q`. With `--exclude`, `'"q"'` leaves out the table `q` as well. Oracle allows no quote character in a name; its page
says how a selector meets a name created quoted there.

A selection that keeps an object whose dependency it dropped is refused rather
than rendered, so the output never references an object it omits.

The source does not have to be a live database: `--schema-file` inspects a
local `.hcl`, `.yaml`, `.yml`, `.sql`, or `.dbml` schema file, and `--migrations-dir`
inspects an Atlas-format migration directory. Both require `--dev-url` — a
disposable database that is reset, has the source materialized on it, and is
then introspected, so the output is normalized by a real database of the
target dialect.

`--schema-file` also accepts an `oci://` schema artifact, the same way every
other command with a `--schema-file` does. That is the selector the transport
belongs to: `schema diff` takes its desired-schema sources through
`--from`/`--to`, does not resolve `oci://`, and does not register
`--plain-http`. The artifact is pulled to its canonical HCL, then materialized
and introspected like any other schema file, so the output is byte-identical to
inspecting the same artifact after `ptah schema pull`. GHCR uses HTTPS by
default, so this command needs no transport flag:

```bash
ptah schema inspect \
  --schema-file oci://ghcr.io/acme/app-schema:v1 \
  --dev-url "postgres://localhost:5432/dev?sslmode=disable"
```

Use `--plain-http` only for an explicitly trusted local HTTP registry:

```bash
ptah schema inspect \
  --schema-file oci://localhost:5000/acme/app-schema:v1 \
  --dev-url "postgres://localhost:5432/dev?sslmode=disable" \
  --plain-http
```

The Atlas-compatible `ptah-compat schema inspect --url` does not accept
`oci://` and refuses it with `sql/sqlclient: unknown driver "oci"`. That is
deliberate: the compat surface's contract is to match the pinned community
binary, which has no `oci://` driver at all.

With `--output` the inspected schema is exported as files instead of one
stream — one file per object by default, or grouped with `--split schema` /
`--split type`:

```bash
ptah schema inspect --db-url "sqlite://$PWD/app.db" --format sql --output ./schema
```

A command that takes a database URL, such as `schema drift`, reads these files
in the dialect of that database. Give the dialect to a command that connects to
none:

```bash
ptah schema render --schema-file ./schema/main.sql --dialect sqlite
```

Use an empty output directory for each snapshot. A repeated export
overwrites current files and keeps files it cannot identify as its own.
Review warnings about files outside the export before using the directory
as a schema source. For example, a `views.hcl` from another run can cause
`schema diff` to recreate a dropped view. Move obsolete files out of the
directory after reviewing them.

For SQL output split by object, `main.sql` imports the files in statement order.
This puts each table before its comments, foreign keys and row security
settings. Indexes on different tables and overloaded routines can share
a name. The exporter assigns distinct paths in statement order.
For `--split type` or `--split schema`, pass the directory as the schema source.

When the SQL export has no statements, every split mode writes a single
`main.sql`. It carries the same coverage directives as the SQL output on
standard output. The file is empty when there are no directives.

The Atlas-compatible spelling, `ptah-compat schema inspect --url ...`, adds
custom Go templates, Mermaid output, and template-driven split exports; see
[Atlas schema commands](../../atlas/schema-commands/#inspect-a-schema-source).

## Failure modes

An unreachable database fails with exit code `2` on every native command. The
The `ptah db read` standard error stream ends with a connection checklist and
the underlying error:

```text
Make sure:
1. The database URL is correct
2. The database server is running
3. You have the correct permissions
4. The database exists
5. The connection completes within --connect-timeout (currently 10s)
error: failed to ping database: ...
```

Raise `--connect-timeout` for databases that are slow to accept connections.
For symptoms beyond connectivity, see
[Troubleshooting](../../operate/troubleshooting/).

## Next steps

- See how this schema differs from what you want:
  [Compare and drift](../compare-and-drift/).
- Make the inspected schema the one Ptah manages:
  [Adopt an existing database](../../start/adopt-an-existing-database/).
- Render the schema as a diagram instead of text:
  [Visualize the schema](../../schema/visualize/).
