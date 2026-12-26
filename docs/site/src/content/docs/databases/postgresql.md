---
title: PostgreSQL
description: What Ptah manages on PostgreSQL - schema objects, roles and grants, RLS, extensions, sequences, user-defined types, and version-dependent behavior.
type: reference
audience:
  - "database-engineer"
readerQuestion: "Which PostgreSQL objects and release lines does Ptah manage?"
goal: "Identify the PostgreSQL objects and release lines Ptah manages."
sourceOfTruth:
  - "internal/capabilityprobe/cells.go"
  - "internal/dbschema"
  - "engine/builtin"
  - "migration/schemadiff"
  - "migration/generator"
  - "internal/routineargs"
generated: false
searchAliases:
  - "PostgreSQL extension"
overlaps: []
disposition: keep
sourceMode: live-database-only
owns:
  - dialect-postgres
---

PostgreSQL is Ptah's primary first-party target, and this page is the map of
what Ptah manages on it beyond portable table DDL. Every object family below
is declared in your schema sources, flows through the full generate / compare
/ migrate / rollback lifecycle, and has its exact directive syntax in the
[Go annotation reference](../../reference/go-annotations/).
Commands that introspect this behavior require a live PostgreSQL database URL.

## Connecting

Use a `postgres://` or `postgresql://` URL:

```bash
ptah db read --db-url "postgres://user:pass@localhost:5432/app"
```

Commands that introspect PostgreSQL-family targets accept `--schemas` to scope
reading to a comma-separated list of database schemas. Empty means the
connection's default schema for a command that only describes the database,
such as `db read`. A command that compares the database with a desired
schema, such as `schema compare`, `schema drift`, `schema plan`, `schema apply`,
`migrations plan` or `migrations generate`, lets the URL decide instead: a URL
that pins `search_path` is read at that schema, one that pins none across every
schema, and the schemas the desired schema names are read too. A schema such a
command reads only because the URL pins no `search_path`, and that the desired
schema declares nothing in, has its tables planned for removal; the command
warns on standard error once for each one, as
[Generate migrations](../../versioned/generate/#which-schemas-plan-and-generate-read)
shows.

[Generated migration files](../../versioned/generate/#names-in-postgresql-migration-files)
keep object names qualified even when the URL pins `search_path`, so a user
object with a catalog object's name stays distinct from it. `migrations plan`
prints the names those files hold.

Each name in `--schemas` is trimmed of white space unless it is written as a
double-quoted field, so `--schemas '" a",b'` names the schemas ` a` and `b`.
White space before the opening quote is skipped, so `--schemas 'a, " a"'` names
`a` and ` a`, and a quoted name loses only its quotes: `--schemas '"Sales"'`
names `Sales`. A quoted field that names no schema, such as `""`, is refused,
and so is a value whose fields are all blank, such as `,` or `' , '`.

A URL's `search_path` is read with the server's grammar, so
`search_path=%20a` and `search_path=A` both select `a`. To select a schema
whose name holds white space, an upper-case letter or a comma, write it as one
quoted identifier: `search_path=%22%20a%22` selects ` a`. `ptah schema inspect`
then describes the tables of ` a` in that schema, and `ptah schema apply` pairs
them with the declared ones.

Ptah decodes the value the way the driver does before it sends it to the
server. A percent escape is decoded and a plus sign stays a plus sign, so
`search_path=a+b` selects the schema `a+b` and `search_path=a%2Bb` selects the
same schema. A URL that carries `search_path` twice selects the schema of the
last one, which is the one the driver sends.

A table name may begin or end with a space too, so ` t` and `t` are two tables.
Write such a name as one quoted identifier to keep its bytes: `name="\" t\""`
in a Go tag and `name: '" t"'` in YAML name ` t`. A bare name that begins or
ends with white space, `name=" t"` or `name: " t"`, is refused: read without
its space it would name `t`, and an apply would create `t` and drop ` t` with
its rows. A schema attribute follows the same rule. A name the database reads
back keeps its bytes, so `ptah schema apply` pairs ` t` and `t` each with its
own declaration, and a table the schema leaves out is dropped by its own name.
The same holds on MySQL, where a table name may begin with a space but not end
with one.

A URL that pins no `search_path` can still resolve to a schema other than
`public`. With the default search path `"$user", public`, a role named `app`
resolves to `app` in a database that holds a schema `app`, and to `public` in
one that does not. The rules below apply to such a connection.

The migration history stays in the schema that holds it. A migration that
creates the schema named after the connecting role moves the current schema
there for every later session, so `ptah migrations up` names the schema of its
history tables in every statement: where `"$user"` gives the current schema and
that schema holds no history, the history stays in the first schema of the path
that holds one. A schema the URL's `search_path` names explicitly, such as
`tenant1` in `search_path=tenant1,public`, keeps a history of its own.

A desired name written without a schema is placed in one schema before the
comparison, and every statement the plan writes names its schema:
`CREATE TABLE notes` is planned as `CREATE TABLE "public"."notes"`. A drop or an
alter of an object the target holds names its schema too, the current schema
included: removing the index `i` of `public.t` is `DROP INDEX "public"."i"`. This
holds for tables, indexes, constraints, sequences, enums, views, functions,
triggers, grants and the objects a feature owner keeps, such as domains,
policies and partitions.

Names are placed this way in `schema plan`, `schema apply`, `schema diff`,
`schema compare`, `schema drift`, `schema serve`, `migrate diff`,
`migrations generate --replay`, the entity check of `migrations baseline` and
the rollback `migrations down` derives. `migrations plan` and `migrations
generate` without `--replay` compare the names as the source writes them, so
the file they write keeps a bare name bare.

The comment `ptah-compat` writes above a statement, such as
`-- Drop index "i" from table: "t"`, keeps the bare name, as the community
binary writes it. View and routine bodies, defaults and other expressions are
SQL text and keep the names they were written with. A URL that pins
`search_path` resolves a bare name in that schema, and its plans name an object
of that schema bare.

A reference written without a schema, such as the table of an index or the
function a trigger runs, is placed when it names an object the desired schema
declares without a schema. A grant on the sequence a serial or identity
column creates is placed with the table, so a grant on `notes_id_seq` goes
where `notes` goes. The sequence is known by the name PostgreSQL gives it,
`<table>_<column>_seq` cut to 63 bytes. A grant on a sequence that an identity
column names with `SEQUENCE NAME`, or that PostgreSQL numbered because the name
was taken, keeps its name. A reference to anything else keeps its name and
resolves where the session finds it: a trigger that runs the built-in
`suppress_redundant_updates_trigger()` runs the one in `pg_catalog`.

A foreign key reference to a table follows the same rule. `REFERENCES users`
from a table of `app` reaches the table the session finds along its search
path, `public.users` under the default one, even beside a table `app.users`.
The plan writes the reference as declared, and the comparison reads it in the
first schema of the connection's search path that declares the table, so a
second plan finds nothing to change: under `search_path=app,public` with no
`app.users`, that is `public.users`. Write
`app.users` to reference the table of `app`. Without a connection, as in
`ptah schema render`, a reference that reaches no declared table in `public`
is refused, and the refusal names the qualified reference that reaches a
table of that name in another schema.

- With a `--dev-url` that pins no `search_path`, the name is placed where the
  dev database resolves it, as the community binary reads the desired schema on
  its dev database. A sibling database without the schema `app` resolves it to
  `public`, so `CREATE TABLE notes` beside an existing `public.notes` plans
  nothing for the table.
- With no `--dev-url`, or with one that pins `search_path`, the name is placed
  in the target's current schema, `app` here.
- `migrate diff` and `migrations generate --replay` place the name where the
  dev database they replay on resolves it.
- `schema diff` between two files places the names of both where the dev
  database resolves them, as the community binary creates each file on its dev
  database and reads it back: `DROP INDEX "public"."i"` on a dev URL that pins
  no `search_path`, `DROP INDEX "i"` on one that pins `public`.
- `schema diff` between two URLs that each pin one schema, `search_path=a` and
  `search_path=b`, compares the objects of `a` with the objects of `b` and names
  them bare. The schema `b` is the scope of the `--to` side, not an object the
  diff creates, so the diff writes no `CREATE SCHEMA`, as the community binary
  writes none.

Where the two readings of a name differ, the target's current schema and the
schema the name is placed in, a plan may create a table in one and drop the
table of that name in the other with its rows. `schema plan` and `schema apply`
refuse that plan and name the qualified spellings that settle it: with a dev
database resolving to `public` and `app.notes` on the target, `"app"."notes"`
keeps the table and `"public"."notes"` moves it; with no dev database and
`public.notes` on the target, `"public"."notes"` keeps it. A sequence is refused
the same way, since a drop loses its current value. A desired table or sequence
written with a schema, and a URL that pins `search_path`, are not refused.

A plan saved with `schema plan` records the schema it placed names in. Applied
with `schema apply --plan`, its rehearsal and the check of the state it reached
place the desired schema's names there too, whatever dev database the apply
names. An Atlas `.plan.hcl` has no place for it, so its names are placed where
the apply's dev database resolves them.

A sequence's `OWNED BY table.column` names a table in the sequence's own
schema, which is where PostgreSQL requires the owner to be and how a read
writes it. Ptah renders the owner with that schema, so the statement does not
depend on the session's search path.

The rehearsal on a dev database of another current schema gives the dev
database the target's current schema and sets the session's search path to the
target's, so each statement, its bodies included, resolves its names as it will
on the target. A plan that holds a provider's native operations or approved
inputs is planned again in that session before it runs there. When either URL
pins a `search_path`, the two must name the same schema.

On connection, Ptah reads the server version and selects the matching
capability preset, so planning adapts to the concrete server — see
[Dialects and capabilities](../../concepts/dialects-and-capabilities/).

A foreign key may reference a table in another schema of the same database,
such as `REFERENCES crm.customers (id)` on a table of `public`. A read of
`public` keeps the name `crm`: `db read` and SQL output write
`REFERENCES "crm"."customers"("id")`, HCL output writes `table.crm.customers`,
and a schema file declaring the key compares equal to the database. The same
holds on CockroachDB. The description does not hold `crm.customers`, so Ptah
cannot check its columns or its key, and the server checks them when the
statement runs.

Where the read a command compares against covers `crm` too, as
`schema apply` reads a URL naming no schema, a desired schema that declares
nothing of `crm` asks for its tables to be dropped. Ptah refuses a key into
such a schema by name rather than plan the drop. Scope the run with
`search_path`, declare the referenced table, or leave the table out with
`--exclude`: the plan never drops a table the run excludes, and compares a key
into it with the key the server holds.

Foreign key columns may use different widths within PostgreSQL's integer
family (`smallint`, `integer`, `bigint`), or different `varchar` lengths.
Ptah keeps the declared column types because PostgreSQL can compare these
values without widening the columns. This rule does not permit arbitrary
type pairs; PostgreSQL must have a suitable equality operator for the key.

### What the connecting role needs

A read takes its tables, columns, constraints, views and grants from
`pg_catalog`, which lists every object to every role. `schema diff`, `schema
compare`, `schema drift`, `schema inspect` and every other command that reads a
schema give the same answer for a role with no table privileges as for the
object's owner, so a comparison can run as a role that cannot read a single row.
`information_schema` is not read here: it answers only for what the role holds a
privilege on, and `pg_read_all_data` shows no constraint or grant through it.
[MySQL and MariaDB](../mysql/#what-the-connecting-account-needs) have no such
catalog, so there the account matters.

The role needs `CONNECT` on the database and `USAGE` on a schema on its
`search_path`. Ptah needs that schema to place the objects a name without a
schema refers to, and PostgreSQL resolves a schema the role has no `USAGE` on to
nothing. Such a connection is refused at exit 2, and the message names the
privilege:

```text
database URL selects schema "app", which does not exist in this database or holds no USAGE privilege for the connecting role
```

`USAGE` on the other schemas is not needed. A schema the role cannot use is read
like any other. A `search_path` that lists one is the exception for spelling:
PostgreSQL leaves it out of the role's search path, so a view body names its tables
with the schema, and the first schema the role can use becomes the default.

One fact needs more. A role's password is in `pg_catalog.pg_authid`, which only a
superuser can read by default. A comparison that has to decide whether to set a
declared password is refused at exit 2 for any other role; see
[Role passwords](#role-passwords).

## Version-dependent behavior

PostgreSQL release lines differ in grammar that reaches generated SQL:

- Trigger modification uses single-statement `CREATE OR REPLACE TRIGGER` on
  PostgreSQL 14+; older lines get an explicit drop-and-create sequence.
- In-place `ALTER COLUMN ... SET EXPRESSION` for generated columns requires
  PostgreSQL 17+. The statement keeps the column's kind, so a plan that would
  change an existing generated column between `STORED` and `VIRTUAL` stops
  with an error naming the column; see
  [The kind of a generated column](#the-kind-of-a-generated-column).
- A `VIRTUAL` generated column requires PostgreSQL 18+. On an older line
  Ptah refuses the declaration before anything is sent; see the same section.
- A column list on `ON DELETE SET NULL` or `ON DELETE SET DEFAULT` requires
  PostgreSQL 15+. On an older line Ptah refuses the declaration rather than
  render an action that clears every column of the key; see
  [Limit ON DELETE to some columns](../../schema/sql/#limit-on-delete-to-some-columns).
- `NOT ENFORCED` on a `CHECK` or a foreign key requires PostgreSQL 18+. On an
  older line Ptah refuses the declaration rather than render a constraint the
  server would check; see
  [Constraint enforcement and the MATCH type](#constraint-enforcement-and-the-match-type).
- `WITHOUT OVERLAPS` on a primary key or unique constraint and `PERIOD` on a
  foreign key require PostgreSQL 18+. On an older line, and on CockroachDB and
  YugabyteDB, Ptah refuses the declaration rather than render a key that
  accepts the overlapping rows; see [Temporal keys](#temporal-keys).
- A `CHECK` name is held once per table: two tables may each hold a `CHECK`
  named `ck`, and two `CHECK` constraints of one name in one table, on a
  column or on the table, are refused before any statement runs, with the
  server's own error, `ERROR: check constraint "dd" already exists (SQLSTATE
  42710)`. An unquoted name is read folded to lower case, so `DD` is `dd`.

## Schema objects

The annotation grammar covers, per object family:

- **Namespaces and infrastructure**: schemas, extensions, functions.
- **Types**: enum types (`CREATE TYPE ... AS ENUM`), domains, composite
  types, and range types.
- **Relations**: tables, views, materialized views, triggers, and standalone
  sequences.
- **Security**: roles, grants, and row-level security policies.

Logical replication publications have no annotation. A SQL or HCL schema
declares them; see
[Logical replication publications](#logical-replication-publications).

Several of these are features Atlas keeps out of its open-source core; Ptah
provides them as open, local, no-account capabilities. The sections below
summarize behavior that affects how you plan changes.

## How a declaration is compared with what the server stored

PostgreSQL does not keep the text that declared a type, a default or an
expression. It stores what it parsed and prints that back, so a declaration and
its own read-back rarely match as text:

Time defaults keep their SQL syntax: `DEFAULT CURRENT_TIMESTAMP` stays a
keyword expression, and `DEFAULT CURRENT_TIMESTAMP(3)` keeps its precision.
`DEFAULT NULL` means SQL null, the same as an omitted default.
`DEFAULT 'NULL'` is a string value and compares as a different default, and
so does `DEFAULT ''`.

PostgreSQL reads a date or time default of `'now'`, `'today'`, `'tomorrow'` or
`'yesterday'` once, when it creates the table or the domain, and stores that
moment as the default. Ptah refuses such a default, with or without a cast, as
`'now'::date`, `CAST('now' AS date)`, `date('today')` or `$$now$$`, in
parentheses, as `('now')`, with a time beside the word, as `'tomorrow 10:00'`,
and inside a longer expression, as `'tomorrow'::date + 1`; write `now()`, `CURRENT_TIMESTAMP` or
`CURRENT_DATE` instead. It is refused:

- on a column of a built-in date or time type, written plain or quoted, as
  `"pg_catalog"."timestamptz"`. A quoted name keeps its case, so `"Timestamp"`
  is a type somebody created;
- on a column of a domain the schema declares over such a type;
- on an array of such a type, with an array default that holds one of the
  words, as `'{now}'`, `ARRAY['today']::date[]` or `ARRAY['today', CURRENT_DATE]`.
  An `ARRAY['today']` with no cast and no element of another type is a
  `text[]`, which the server refuses with its own type error;
- as a domain's own default, as `CREATE DOMAIN moment AS timestamp DEFAULT 'now'`;
- on a type name that domains in more than one schema answer to, when any of
  them holds a date or time, since the server takes the one its search path
  finds first. Qualify the name with the domain's schema.

The refusal covers a SQL schema file's `CREATE TABLE`, `CREATE DOMAIN` and
`ALTER COLUMN ... SET DEFAULT`, and a `default` or `default_expr` in a Go
struct or a YAML schema. A word cast to a string type first, as
`('now'::text)::date`, is not refused: the server keeps that cast in the
default and converts the text for each row. On a column of any other type the
string is the value it spells, so `'today'` on an enum that has the value `today` is that value,
whatever the enum is named.

On a text column a string is never the expression its characters spell:
`DEFAULT 'now()'` and `DEFAULT now()` are different defaults, and so are
`'1 + 2'` and `(1 + 2)`. A `default` in a Go struct or a YAML schema is such a
string, whatever its characters spell; `default_expr` declares the expression.

The server spells each declared default the way it stores it, and a default it
spells as the stored one is the same default. A spelling that differs can hold
the same value: `DEFAULT (0::bigint)` is stored as `'0'::bigint` and
`DEFAULT 0` as `0`, and `ALTER COLUMN ... TYPE` keeps the default as the old
type spelled it. So the comparison then reads the value. A default loses a
cast only where the cast cannot change the value: a cast to the column's own
type without a length or precision, a number cast to a numeric type that holds
it exactly, and a cast to `text` or `varchar` without a length on a column that
stores characters. Any other cast is part of the default. On a `numeric` column,
`DEFAULT (1.5::integer)` stores 2 and differs from `DEFAULT 1.5`. A plan that
changes a column's type sets its default only where the value differs.

CockroachDB offers no temporary table by default, so it spells no declared
default, and the value is read in the same way. The CHECK probe is the
exception: it turns on `experimental_enable_temp_tables` for its own
transaction, so CockroachDB spells a declared CHECK as it does on PostgreSQL.
A role that may not create a temporary table on PostgreSQL or YugabyteDB
cannot have its defaults spelled either. A form the server rewrites, such as a
timestamp literal it fills in, then reads as a change, so the run warns and
names each such column whose type or default it plans to change. A CHECK whose
probe the server refuses for lack of privilege, as it refuses a role without
`TEMPORARY` on the database, is compared as written, and the run prints a
warning that names the CHECK and the server's answer.

| Declared | Read back |
| --- | --- |
| `varchar(10)[]` | `character varying(10)[]` |
| `DEFAULT '2020-01-01'::timestamp with time zone` | `'2020-01-01 00:00:00+00'::timestamp with time zone` |
| `DEFAULT 'x'::text::character varying` | `('x'::text)::character varying` |
| `CHECK (price >= 0)` on a numeric column | `(price >= (0)::numeric)` |
| routine argument `b text DEFAULT 'X'` | `b text DEFAULT 'X'::text` |
| routine argument `c numeric(10,2) = 1.5` | `c numeric DEFAULT 1.5` |
| routine result `SETOF public.items`, with `public` on the search path | `SETOF items` |
| routine body `BEGIN ATOMIC SELECT count(*) FROM v; END` | `BEGIN ATOMIC SELECT count(*) AS count FROM v; END`, on several lines |
| routine `f(x int)` body `BEGIN ATOMIC SELECT count(*) FROM t WHERE a > x; END` | `... FROM t WHERE (t.a > f.x); END` |

When a comparison has a connection, Ptah asks that server to spell each declared
column type and default, generated column expression, CHECK, `EXCLUDE` element
list and predicate, policy clause, index expression and predicate, trigger WHEN
condition, domain, and routine argument list and result the way its catalog
does. It creates a temporary object inside a transaction that is rolled back,
reads the stored form, and compares like with like. A column is asked only when
its default is declared or its type is not written the way the catalog reports
it. A routine is asked when it declares arguments or a result and the database
holds a routine of that name. Its temporary copy has the declared arguments and
return type, and a body the server does not check, because the signature does
not depend on the body.

The declared text goes into the statement that creates the temporary object,
inside the transaction that is rolled back. Text that ended the statement could
end the transaction too, and what it ran after a `COMMIT` would stay. So a
declaration is not asked when its text:

- leaves a string, quoted name or comment open;
- closes a parenthesis it does not open, or leaves one open;
- holds a semicolon outside a string.

Such a declaration is compared as written, and the run prints a warning that
names it and the reason. The text is read the way the servers read it:

- every character outside ASCII is part of a name, a no-break space or U+3000
  among them, even after an ASCII space, so `x€$a$` is one name;
- `$1` is a parameter, so in `$1$a$` a dollar quote starts after it;
- on CockroachDB a backslash escapes a quote in `b'...'`, as it does in
  `E'...'`;
- CockroachDB and YugabyteDB continue a string on the next line in the escape
  mode of the first segment.

Where the servers differ, the text is read each way, and a declaration is asked
only when every reading finds one statement. The transaction runs with
`standard_conforming_strings` on, so a backslash in a string other than `E'...'`
is an ordinary character, as it is in the text the reader is compared with. A
line comment is read both ways, since CockroachDB ends one only at a line feed.

The check keeps the warning accurate, and a second rule keeps the text inside
its statement. Every probe statement that carries declared text is sent
prepared, on the extended protocol. A PostgreSQL-family server refuses a
prepared statement that holds two commands, and runs neither of them. The
declaration is then compared as written, and the run prints the same warning,
saying the server reads more than one statement. A probe the server refuses for
another reason, such as a syntax error, is compared as written without a
warning, since applying the declaration reports the server's answer. The probe
writes a line break after the declared text, so a line comment at its end
closes there and the declaration is asked.

A SQL-standard routine body may hold semicolons, so the server parses the
statement first, without running it, and the routine is asked only when the
server reads one statement. After each probe Ptah asks the server which
transaction it is in, and a command whose probe ended the transaction, or
turned `standard_conforming_strings` off in it, stops with an error.

A generated column is asked on a temporary table that has the columns of the
table the database holds. The server adds casts the declaration does not
write: over a `varchar` column, `coalesce(title, '')` is stored as
`(COALESCE(title, ''::character varying))::text`. The two stored forms are then
compared byte for byte, so a cast written on one side only is a change. Over a
`char(5)` column, `octet_length(c)` counts the padding and
`octet_length(c::text)` does not. So `coalesce(title, '')` against
`coalesce(title::text, '')` plans a change too, although the two give one
value: SET EXPRESSION on PostgreSQL 18, which rewrites the table, and the
manual-migration warning on PostgreSQL 16.

The temporary table needs the `TEMPORARY` privilege on the database. With
`--dev-url`, `schema apply` and `schema plan` ask the dev database first, so the
target needs the privilege only for a table whose column types the dev database
does not have, such as an enum. A generated column no server could spell is
compared as written, and the run prints one warning that names it and the
server's answer. Run the dev database on the target's major version: another
major version can print another stored form, and the plan then changes
columns nobody changed.

A routine with a SQL-standard body, `BEGIN ATOMIC ... END` or `RETURN ...`, is
asked with its body too, a procedure without arguments included. PostgreSQL
keeps such a body parsed, and `pg_get_function_sqlbody` prints it in its own
spelling, so the temporary copy carries the declared body and its stored form
is compared with the one the database holds. The copy takes the routine's own
name, because the server qualifies a parameter with it, as `f.x`. A schema file
may leave the language out of such a routine: the server records it in
`LANGUAGE sql`, and the SQL schema reader does too.

- The body reads the tables and views the database holds. A body that reads
  one the plan has not created yet makes the server refuse the copy. A second
  copy with the body left out then answers for the arguments and the result,
  and the body is compared as written.
- A body that selects `*` is answered only while no table the database holds
  gains or loses a column, as on CockroachDB.
- YugabyteDB keeps a routine created in `pg_temp` past the rollback, so there
  the copy carries no body.

A result type keeps its schema in the read-back only where the session's search
path does not reach it: `SETOF public.items` reads back as `SETOF items`, and
`SETOF other.items` keeps `other.`. Only the server knows which applies, so a
result is not folded by removing its schema.

CockroachDB needs more than the signature, because it rewrites a routine when it
stores it:

| Declared | CockroachDB v26.3.2 stores |
| --- | --- |
| result `SETOF public.items` | `pg_get_function_result` `items`, with `proretset` true |
| result `TABLE (a INT8, b STRING)` | `record`, with `proretset` true |
| body `SELECT * FROM public.items` | `SELECT public.items.id, public.items.title FROM f1.public.items;` |

Ptah reads `SETOF` back from `proretset` where the result leaves it out.
CockroachDB refuses routines in `pg_temp`, so there the probe creates the declared
routine itself, language and body included, in the current schema inside the
rolled-back transaction, as the view probe does, and every routine the database
holds by name is asked. The stored body can only match the catalog's, never
make a body that matched as written differ. A body that selects `*` is answered
only while no table the database holds gains or loses a column: the stored
expansion lists the columns the table had, and a routine over a table the plan
widens is replaced so that its `*` covers the new column.

Ptah lowercases the words of an argument list and a return clause that are not
quoted, as the server does. A string literal, a quoted name and a dollar-quoted
string keep their case: an argument declared `DEFAULT 'X'` is created with
`'X'`.

The temporary table takes the name of the table the declaration is on, so an
expression that names its own table, such as `CHECK (clients.n > 0)` or a policy
subquery comparing with `clients.id`, resolves the way the server resolved it.
The server stores that qualifier unqualified. The probe searches `pg_temp` last,
so every other name in the expression, `public.clients` included, still reads
the real table.

An expression may also qualify a column with the schema and its own table, as
`public.clients.n`. On the temporary table the server refuses that spelling,
so the probe sends `clients.n`, which the server stores the same way. Where the
expression names the table anywhere else, as a policy subquery reading another
schema's `clients` does, the qualifier decides which table a column reads, and
the probe sends the expression as written.

One pass through the server does not always reach the database's spelling.
PostgreSQL prints `kind IN ('a', 'b')` as `kind::text = ANY ((ARRAY['a'::character
varying, 'b'::character varying])::text[])`, and stores that text, written back,
as `kind::text = ANY (ARRAY[('a'::character varying)::text, ...])`. A history
written from an inspected database holds the last form. When the declaration's
answer differs from the stored CHECK, Ptah asks the same server about both
texts once more and compares the two answers. A check whose values changed is
still a change.

The server asked is the one the other side was read from. `schema apply` asks
the target. `migrate diff` and `migrations generate --replay` ask the dev
database the migration directory was replayed on. Both compare on a session
they hold for the whole run, the apply lock or the replay, and the probe
transaction runs on that session while no transaction is open on it.

`schema diff` asks the server its `--from` side was read from, while that
connection is still open: the `--from` database itself, or the dev database
session the `--from` migration directory was replayed on, before the replay's
cleanup. It does so when `--to` is a schema file or another declaration, and
when both sides are databases. A `--from` database answers without `--dev-url`.

When `--from` is a schema file and `--to` is a database or a migration
directory, `schema diff` creates the file on the `--dev-url` database, reads it
back, and compares what it read. The `--from` side then holds the server's
spelling too, as Atlas CE's does. Two schema files are compared as written: they
spell an expression the same way when they declare the same schema.

Two databases are not always spelled alike, even on one server version. The
server prints `kind IN ('a', 'b')` as `kind::text = ANY ((ARRAY['a'::character
varying, 'b'::character varying])::text[])`. A migration that writes that text
back stores `kind::text = ANY (ARRAY[('a'::character varying)::text, ...])`.
`schema diff` therefore asks the `--from` database how it spells each
expression of the `--to` database. A migration directory compared with a
database is still compared as the two servers printed it.

A declaration the server refuses is compared with Ptah's own folding instead.
So is a comparison on a session with a transaction open, where the rollback
would discard the session's work, and every comparison without a connection.
A `schema diff` from a schema file to a database without `--dev-url` is one of
those comparisons. Pass `--dev-url` for that direction. A key column is NOT
NULL on the file's side either way, as the server holds it.

That folding reads a CHECK condition, an expression default and a generated
expression by the operator precedence of Table 4.2 in the PostgreSQL manual,
on PostgreSQL, CockroachDB and YugabyteDB alike. These rewrites are no
difference:

- the parentheses the server adds around each operation, so
  `n > 0 OR n IS NULL AND n <> 5` is the stored
  `((n > 0) OR ((n IS NULL) AND (n <> 5)))`;
- `BETWEEN` stored as two comparisons;
- `IN` over a list stored as `= ANY (ARRAY[...])`, where a list that changed is
  still a change;
- `LIKE` stored as `~~`, and the `::text` cast on a string.

An unquoted name folds A to Z only, as PostgreSQL folds it, so an unquoted `Ä`
is the stored `"Ä"`. On a `numeric`, `char(n)`, `varchar` or enum column the
server casts each element of an `IN` list, or the column, as in
`(n = ANY (ARRAY[(1)::numeric, (2)::numeric]))`. A cast may change a value,
so a list with the casts and one without them are not called one list. They
are compared with every cast taken away instead: a list that differs then
in an element is planned, and one that does not is left alone. So a `--from`
file that holds the server's spelling with the casts, as `schema inspect`
writes it, and an authored `--to` file plan a changed list and keep an
unchanged one. A cast an author writes that changes a value, as
`n IN (1.5::int)` beside `n IN (2)`, reads as a change. A diff whose `--from`
side is a database, and `schema apply`, ask that database how it stores the
declared condition.

A default, CHECK or policy the server rewrote in any other way is planned
again.
`ptah-compat schema diff` refuses a schema file without `--dev-url`, as Atlas
CE does, unless `PTAH_ATLAS_DIFF_WITHOUT_DEV_URL=1` is set.

The folding of a CHECK, an index predicate, a trigger condition and a view
body drops case and whitespace outside strings, and keeps each string as
written. A backslash is an ordinary character in a string other than
`E'...'`, as the server reads it with `standard_conforming_strings` on, so
`'p\'` ends at its second quote. `t <> 'p\'` against `t <> 'p'` is a change,
and so is `t || ' a  b'` against `t || ' a b'` in a view.

A view or materialized view body is compared by folding first. The server
expands a `*` into the column list when it creates the view, so
`SELECT * FROM orders WHERE total > 100` reads back as
`SELECT id, total FROM orders WHERE (total > 100)`. Ptah expands each top-level
`*` of a view that reads one table into that table's declared columns before it
compares, so the declaration and its read-back match. Because the declared
columns are used, a view created before its table gained a column is replaced,
and the new column appears in it. When a declared table loses a column that
the view captured through `SELECT *`, Ptah drops the view before the column
and creates it again afterward. A `*` over a join, over a function or inside
a subquery is compared as written, so such a view is replaced on every plan;
list its columns instead.

A body the fold finds different is then asked of the server, when the database
holds a view or materialized view of that name and the body selects no `*`.
Ptah creates a view with the declared body inside the rolled-back transaction,
reads `pg_get_viewdef` back and compares that with the catalog's. The server's
answer can only match a body; it never makes a body the fold matched differ.
This is what matches a view over a set-returning function, which the server
stores with the function's whole result as a column alias list:

| Declared | Read back |
| --- | --- |
| `SELECT id FROM public.all_items()` | `SELECT id FROM all_items() all_items(id, title, tags)` |
| `SELECT g FROM generate_series(1, 3) g` | `SELECT g FROM generate_series(1, 3) g(g)` |

The probe view is temporary on PostgreSQL and YugabyteDB. CockroachDB refuses
temporary views by default, so there it is created in the current schema inside
the same transaction. Either way it is dropped before the transaction rolls
back, because YugabyteDB keeps a temporary view through the rollback and the
session. A `*` is not asked, because the server expands it against the columns
the database holds now, not the ones the desired tables declare.

## Column collations

A column's `COLLATE` is written right after its type, each part of the name
quoted, so a mixed-case name and a schema keep what they name:

```sql
"title" varchar(80) COLLATE "app"."MixedCase"
```

In a SQL schema file an unquoted name folds to lower case, as PostgreSQL
folds it: `COLLATE Ucs_Basic` names `ucs_basic`, and `COLLATE
app."MixedCase"` names `MixedCase` in the schema `app`. So `COLLATE C` names
`c`, which PostgreSQL does not ship, and the server refuses the statement. The
rendered statement quotes every name, so it cannot show whether the name was
quoted. The error ends with a conditional hint: if the name was written
unquoted, write `COLLATE "C"`.

The comparison reads the collation each column declares from
`pg_attribute.attcollation`. A column whose declared collation differs is
changed with `ALTER COLUMN ... TYPE <type> COLLATE ...`, and one the
declaration names no collation for is given its type's collation back with
`ALTER COLUMN ... TYPE <type>`. Some declarations match what the server holds
without a change:

- A collation the column takes from its type anyway, `COLLATE "default"` on
  `text` or `COLLATE "C"` on `name`, matches a column that declares none. This
  match is by name alone, because the catalog reports the type's collation
  without its schema.
- Against a column that declares a collation, a name without a schema matches
  a collation of that name in any schema, and a name with a schema matches
  only that schema's collation.
- `COLLATE "pg_catalog"."C"` matches `COLLATE "C"`.

A plan rates a collation change as a warning, including a reset to the type's
collation. The change rebuilds every index on the column, and it fails where a
unique key holds values that the new collation finds equal. A planned `TYPE`
clause that restates the collation the column holds is rated by its type
change alone. A migration file has no plan behind it, so a `TYPE ... COLLATE`
in one is a warning that the collation may change. A `COLLATE` inside a string
literal, such as a column comment or a default, is not a collation clause.

A type change on a column with a collation restates the collation, because a
`TYPE` clause without `COLLATE` gives the column its new type's collation.
PostgreSQL makes a collation change with the `TYPE` clause, and refuses it
while a view or a generated column reads the column, so the plan rebuilds them
as for a type change; see [Changing a column type under a
view](#changing-a-column-type-under-a-view) and [Changing a column type under
a generated column](#changing-a-column-type-under-a-generated-column).

CockroachDB and YugabyteDB are not compared this way: a rendered schema
reports a column collation as not written there, and the comparison does not
read it.

## Constraint enforcement and the MATCH type

PostgreSQL 18 keeps a `CHECK` or a foreign key declared `NOT ENFORCED` and does
not check it. A foreign key declared `MATCH FULL` refuses a row whose key is
partly null. Ptah reads both clauses from a SQL file, writes them when it
renders the constraint, reads them back from `pg_get_constraintdef`, and
compares them. A constraint whose enforcement or MATCH type changes is dropped
and added again, because PostgreSQL 18.6 cannot change a `CHECK`'s enforcement
in place.

CockroachDB and YugabyteDB keep `MATCH FULL` too, and neither takes
`NOT ENFORCED`. The reader refuses `MATCH PARTIAL`, which PostgreSQL 18.6
answers with `MATCH PARTIAL not yet implemented`, and the renderer refuses
`NOT ENFORCED` for PostgreSQL before 18.

A command that connects plans for the server it connects to. `schema diff`
plans for the database it reads, or for the dev server it compares two files
on; a `docker://postgres/18` dev URL names that server in its tag. `schema
render`, which connects to nothing, plans for PostgreSQL 17 unless
`--server-version 18` names the target:

```bash
ptah schema render --dialect postgres --server-version 18 --root-dir ./models
```

## Temporal keys

PostgreSQL 18 adds temporal keys. A primary key or unique constraint whose
last column is a range or multirange type can be declared `WITHOUT OVERLAPS`:
two rows that agree on the other columns may not have overlapping ranges. A
foreign key can be declared with `PERIOD` before the last column of each side:
the referencing range must be covered by the ranges of the referenced rows.

```sql
CREATE TABLE rooms (
  id int,
  valid_at daterange,
  PRIMARY KEY (id, valid_at WITHOUT OVERLAPS)
);
CREATE TABLE bookings (
  room_id int,
  valid_at daterange,
  UNIQUE (room_id, valid_at WITHOUT OVERLAPS),
  FOREIGN KEY (room_id, PERIOD valid_at) REFERENCES rooms (id, PERIOD valid_at)
);
```

A key needs at least two columns. The server builds a GiST index for a
`WITHOUT OVERLAPS` key, and a scalar column in that index needs the
`btree_gist` extension, so declare `CREATE EXTENSION btree_gist` beside the
tables. A key made only of range columns needs no extension.

Each source spells the clauses its own way:

- SQL writes the clause inside the key: `PRIMARY KEY (id, valid_at WITHOUT
  OVERLAPS)`, `UNIQUE (id, valid_at WITHOUT OVERLAPS)`, and `FOREIGN KEY (id,
  PERIOD valid_at) REFERENCES p (id, PERIOD valid_at)`.
- A Go annotation sets `primary_key_without_overlaps="true"` beside the table's
  `primary_key`, or `without_overlaps="true"` on a `PRIMARY KEY` or `UNIQUE`
  constraint, and `period="true"` on a foreign key constraint with
  `foreign_columns`.
- YAML sets `primary_key_without_overlaps: true` on the table,
  `without_overlaps: true` on a `PRIMARY KEY` or `UNIQUE` constraint, and
  `period: true` on a foreign key constraint with `foreign_columns`.
- HCL sets `without_overlaps = true` in a `primary_key` or `unique` block, and
  `period = true` in a `foreign_key` block. The Ptah `constraint` block takes
  `without_overlaps` and `period` too.

A temporal key is always backed by a GiST index, so an HCL `primary_key` or
`unique` block with `without_overlaps = true` may also write `type = GIST`, and
reads the same with or without it. `type = GIST` on a key without
`without_overlaps`, or another `type` on a temporal key, is refused. A Go
annotation attribute written bare, such as `period`, means `true`; a value must
be exactly `true` or `false`, and an empty value or another case is refused. A YAML key is read as every boolean key of a schema is, so
`yes`, `on`, `no` and `off` are accepted too, and one written with no value or
as `null` is refused. Read as false, either would declare a plain key.

A temporal key of one column is refused from every source, SQL included,
because PostgreSQL needs at least two. So is a `PERIOD` foreign key with an
`ON DELETE` or `ON UPDATE` action other than `NO ACTION`: PostgreSQL 18.6 and
19.0 answer `unsupported ON DELETE action for foreign key constraint using
PERIOD` to the others. Both refusals come before any statement runs.

Ptah reads the clauses from `pg_get_constraintdef`, which prints `WITHOUT
OVERLAPS` after the last key column and `PERIOD` before the last column of each
side. That is the text the server derives from `pg_constraint.conperiod`. The
comparison treats the clause as part of the key: a key that gains or loses it,
or that moves the range to another column, is dropped and added again, because
PostgreSQL cannot change it in place. Replacing a primary key that foreign keys
reference also drops and adds those foreign keys.

A target that does not carry the `temporal_keys` capability refuses a
declaration that uses either clause, and names the constraint and the
capability. PostgreSQL 17 and earlier, CockroachDB, YugabyteDB, MySQL, MariaDB,
SQLite, SQL Server, Oracle and ClickHouse all refuse. Render for PostgreSQL 18
with `--server-version 18`, as for [other PostgreSQL 18
clauses](#constraint-enforcement-and-the-match-type).

The DBML export has no spelling for either clause and lists them among the
losses it reports. The Go annotation and HCL exports write them.

Under `PTAH_ATLAS_STRICT_COMPAT=1`, `ptah-compat` refuses a temporal key in a
desired or an inspected schema; see
[Strict CE mode](../../atlas/strict-ce-mode/#content-strict-mode-refuses).

## Unnamed constraints in a SQL file

PostgreSQL names a `CHECK`, a table-level `UNIQUE`, an `EXCLUDE` or a
`FOREIGN KEY` that the SQL leaves unnamed. A SQL schema file read for
PostgreSQL gives the constraint the same name, so the file compares equal to
the database its own SQL built, and a plan from the file creates the constraint
under that name.

The name is `<table>_<columns>_key` or `<table>_<columns>_fkey`, with the
columns joined by underscores. The columns of a `UNIQUE` are every column of
its index, the `INCLUDE` columns after the key columns, and a column named
twice is numbered the second time. A name longer than 63 bytes is cut, from the
longer of the table part and the columns part first, at a character boundary.
A name already taken in the schema is numbered `key1`, `fkey1` and on. For a
`UNIQUE`, a table, view, sequence or index of that name counts as taken too.
Measured on PostgreSQL 18.6:

| Declared | Name |
| --- | --- |
| `parent_id bigint REFERENCES parent(id)` on `child` | `child_parent_id_fkey` |
| `FOREIGN KEY (a, b) REFERENCES parent(id, k)` on `child` | `child_a_b_fkey` |
| a second foreign key over `p` on `twice` | `twice_p_fkey1` |
| `UNIQUE (a, b)` on `p` | `p_a_b_key` |
| `UNIQUE (x) INCLUDE (y)` on `i1` | `i1_x_y_key` |
| `UNIQUE (x, y) INCLUDE (z, x)` on `i3` | `i3_x_y_z_x1_key` |
| `UNIQUE (a)` on `q`, beside an index named `q_a_key` | `q_a_key1` |

An `EXCLUDE` is named `<table>_<elements>_excl`. An element that is a column
takes the column's name. An expression takes the name of the function it
calls, of the column or type a cast names, or a word such as `coalesce` or
`case`, and `expr` when it has none. A name an earlier element holds is
numbered, and the constraint name is cut and numbered the way a `UNIQUE` name
is, past tables, views, sequences and indexes as well. Measured on PostgreSQL
18.6:

| Declared | Name |
| --- | --- |
| `EXCLUDE USING gist (r WITH =, s WITH <>)` on `b` | `b_r_s_excl` |
| `EXCLUDE USING btree (lower(t) WITH =)` on `d` | `d_lower_excl` |
| `EXCLUDE USING btree ((r + 1) WITH =)` on `f` | `f_expr_excl` |
| `EXCLUDE USING gist (r WITH =, r WITH <>)` on `h` | `h_r_r1_excl` |

An `EXCLUDE` is paired by its name and compared by its access method, written
in any case, its elements and its `WHERE` clause. The server prints the
elements and the clause back its own way: `(lower(t)) WITH =` as
`lower(t) WITH =`, `WHERE (s > 0)` as `WHERE ((s > 0))`, and `WHERE (n >= 0)`
over a numeric column as `WHERE ((n >= (0)::numeric))`. With a connection the
declaration is spelled by the server first, as
[How a declaration is compared with what the server stored](#how-a-declaration-is-compared-with-what-the-server-stored)
describes; without one the texts are compared as written.

Catalog inspection preserves parentheses inside quoted strings and identifiers
in `EXCLUDE` elements and predicates. A malformed or unrepresented definition
stops the read and names the constraint. `INCLUDE`, storage parameters, and an
index tablespace on an `EXCLUDE` are not represented; inspection refuses those
clauses.

One `CREATE TABLE` builds a single constraint for index constraints that
share a key. For a primary key or a `UNIQUE` the key is the columns, the
`INCLUDE` columns and `NULLS NOT DISTINCT`. For an `EXCLUDE` it is the access
method, the elements and the `WHERE` clause. The primary key is kept first,
then the first of the others, and a name the dropped constraint carries goes to
the kept one when that one has none. A SQL schema file is read the same way.
Measured on PostgreSQL 18.6:

| Declared in one `CREATE TABLE` on `t` | Built |
| --- | --- |
| `id int PRIMARY KEY, CONSTRAINT u UNIQUE (id)` | the primary key, named `u` |
| `UNIQUE (a), CONSTRAINT n UNIQUE (a)` | `n` |
| `EXCLUDE USING btree (r WITH =)` twice | `t_r_excl` |
| `UNIQUE (a), UNIQUE NULLS NOT DISTINCT (a)` | `t_a_key`, `t_a_key1` |

Declared in separate statements, a `CREATE TABLE` and an `ALTER TABLE ... ADD`,
both constraints are built. A render writes the second one as an
`ALTER TABLE ... ADD CONSTRAINT` after its table, so a database built from the
render holds both as well. Elements and clauses are compared as the server's
lexer reads them: spacing and the case of an unquoted word do not matter, and
an extra pair of parentheses does, so the server can build one constraint for a
pair that Ptah reads as two. Deferral is part of the key too:
`UNIQUE (a) DEFERRABLE, UNIQUE (a)` builds both constraints.

A column's own `UNIQUE` is a key over that column alone, and it folds the same
way into an equal primary key or `UNIQUE` of the same `CREATE TABLE`:
`a int UNIQUE, CONSTRAINT uq_a UNIQUE (a)` builds `uq_a` alone, and
`id int PRIMARY KEY UNIQUE` builds the primary key alone. A render keeps the
column's key and adds the other one after the table, or adds the column's key
after the table where the other one is the primary key. How the comparison
reads the pair is described with the other `UNIQUE` rules below.

A `CHECK` is named `<table>_<column>_check` when its condition names exactly one
column of the table, and `<table>_check` when it names none or more than one.
It makes no difference whether the `CHECK` is written on the column or on the
table. A string literal, a function, a type, a collation and a qualifier are
not columns. The name is cut to 63 bytes the same way and numbered `check1`,
`check2` and on. A name counts as taken when another constraint in the schema
holds it; a table or an index of that name does not. A column may carry more
than one `CHECK`, and each is kept. Measured on PostgreSQL 18.6:

| Declared | Name |
| --- | --- |
| `CHECK (plan IN ('x','y'))` on `a` | `a_plan_check` |
| `CHECK (lo < hi)` on `c` | `c_check` |
| `a int CHECK (a IS NULL OR b IS NOT NULL)` on `e` | `e_check` |
| `CHECK (s COLLATE "C" > '')` on `co`, which has a column `C` | `co_s_check` |
| `a int CHECK (a > 0) CHECK (a < 10)` on `h2` | `h2_a_check`, `h2_a_check1` |

One `CREATE TABLE` names its constraints in the order PostgreSQL builds them,
and a SQL schema file is read in the same order. The server adds the `CHECK`s
first, then builds the primary key wherever the statement writes it, then every
`UNIQUE` and `EXCLUDE`, a column's own `UNIQUE` among them, and then the foreign
keys. Within each group it follows the statement, a column's constraints at the
column's place. A name the statement writes before a derived one numbers it,
and a derived name takes no account of a name the statement writes later.
Measured on PostgreSQL 18.6:

| Declared in one `CREATE TABLE` on `t` | Names |
| --- | --- |
| `CHECK (a > 0), a int CHECK (a < 10)` | `t_a_check` for `a > 0`, `t_a_check1` for `a < 10` |
| `UNIQUE NULLS NOT DISTINCT (a), a int UNIQUE` | `t_a_key` for the first, `t_a_key1` for the column's |
| `CONSTRAINT t_x_key UNIQUE (y), x int UNIQUE` | `t_x_key`, and `t_x_key1` for the column's |
| `x int UNIQUE, CONSTRAINT t_x_key CHECK (y > 0)` | `t_x_key` for the `CHECK`, `t_x_key1` for the column's |

A column's own `UNIQUE` that the server numbers this way is read as a `UNIQUE`
on the table under that name. A render writes a column's constraints before
the table's, so the key left on the column would take the first name there,
and the constraint that holds it would be refused.

A written name that a constraint built earlier already holds is refused, as
the server refuses it. The reader names both constraints in the error. Each of
these fails on PostgreSQL 18.6, and the reader refuses it:

| Declared in one `CREATE TABLE` on `t` | PostgreSQL answers |
| --- | --- |
| `x int UNIQUE, y int, CONSTRAINT t_x_key UNIQUE (y)` | `relation "t_x_key" already exists` |
| `a int CHECK (a > 0), CONSTRAINT t_a_check CHECK (a < 10)` | `check constraint "t_a_check" already exists` |
| `x int CHECK (x > 0), CONSTRAINT t_x_check UNIQUE (id)` | `constraint "t_x_check" for relation "t" already exists` |
| `id int PRIMARY KEY, x int, CONSTRAINT t_pkey UNIQUE (x)` | `relation "t_pkey" already exists` |
| `CONSTRAINT d UNIQUE (a), CONSTRAINT d UNIQUE (b)` | `relation "d" already exists` |

A foreign key is compared by its name, whether the file declares it on its
column or on its table. When the database holds the key under another name,
the plan drops that key and adds the declared one, so the table ends with the
keys a new database built from the file has. For a migration that names the
key `c_p_fk` and a schema file that writes `p_id bigint REFERENCES p(id)` on
`c`, the plan drops `c_p_fk` and adds `c_p_id_fkey`, as Atlas CE does.

A plan releases removed foreign keys before removing or replacing the keys
they reference and before changing their columns. Replacement foreign keys are
added after the referenced keys. This order also applies to reverse migrations
and self-references.

A foreign key depends on one index of the table it references, and PostgreSQL
refuses to drop that index while the foreign key exists. It does not move the
foreign key to another key over the same columns. Ptah reads the index from
`pg_constraint.conindid`. When a plan removes or replaces that key, it drops the
foreign key, changes the key, and adds the foreign key back, which takes a lock
on both tables and validates every row. A foreign key that depends on a key the
plan keeps stays untouched. A foreign key in a schema the run leaves out is not
read, so the server's refusal stops that plan and its transaction undoes it.

A primary key the plan removes or replaces leaves ahead of the column changes
when one of them needs it gone: a column of the key that stops being `NOT NULL`,
which PostgreSQL refuses with `column "id" is in a primary key`, or a new column
that declares `PRIMARY KEY`. Otherwise the key is replaced after them.

A declared primary key name over the columns the live key holds is a rename, on
PostgreSQL and CockroachDB: the plan writes `RENAME CONSTRAINT`, so the key's index
is not rebuilt and a foreign key over it stays. A key that declares no name keeps
the name it holds.

A column-level `UNIQUE` is compared by the name PostgreSQL gives it,
`<table>_<column>_key`, numbered `1` and on where another relation or
constraint of the schema already holds that name. When the database holds the
key over the column under another name, the plan drops that key and adds
`<table>_<column>_key`, as Atlas CE does. For a migration that names the key
`c_x_uq` and a schema file that writes `x int UNIQUE` on `c`, the plan drops
`c_x_uq` and adds `c_x_key`. Where a key the plan drops holds that name, the
plan drops it before it adds the column's key.

The column's key is one key over the column alone. Every other key of the
table, a second key over the column or a key over more columns that the column
leads, is compared by its name, so `a int UNIQUE, UNIQUE (a, b)` matches the
two keys it builds, and a key the file no longer declares is dropped.

A live key that states more than the column does is not the column's key: a key
that is `DEFERRABLE`, has an `INCLUDE` list or is `NULLS NOT DISTINCT`. A file
that writes `u int UNIQUE` plans to drop such a key and to add the plain one
under the same name, before any foreign key that references it. The same holds
for `id int PRIMARY KEY` and a live primary key that is `DEFERRABLE` or has an
`INCLUDE` list.

## Index definitions

An index is compared by its whole definition: its uniqueness, access method,
keys, `INCLUDE` columns, predicate and storage parameters. PostgreSQL alters
none of them in place, so a difference is planned as `DROP INDEX` and `CREATE
INDEX`.

A key is its column or expression with its collation, operator class, direction
and `NULLS` order. A SQL file may write all of them, each name with its schema:

```sql
CREATE INDEX people_name ON people (name COLLATE "C" text_pattern_ops DESC NULLS LAST);
CREATE INDEX people_search ON people USING gin (name extensions.gin_trgm_ops);
CREATE INDEX people_fold ON people (lower(first_name), lower(last_name)) WITH (fillfactor = 70);
```

- An expression is compared in the server's own spelling. Over a `varchar`
  column `lower(name)` is stored as `lower((name)::text)`, and each key of the
  index is asked about.
- A key that names no collation takes the one of its column, and matches a key
  that names that same collation. A name without a schema matches a collation
  of that name in any schema.
- Parentheses do not make a key an expression: `((name COLLATE "C"))` is the
  column under that collation, and a `COLLATE` over a whole expression is the
  collation of the key. The server stores them that way.
- An operator class outside the connection's search path is written with its
  schema, so an inspected index of an extension in a schema of its own builds
  in another database. A class named without a schema matches the class of that
  name in any schema.
- Every storage parameter is read and compared. Go annotations, YAML, DBML and
  HCL have no place for one other than `pages_per_range`. They leave a live
  index as it is, and an inspection to HCL names what it leaves out.
- HCL writes a key with a collation as text, `expr = "\"name\" COLLATE \"C\""`,
  and reads the collation back. A key with no collation says nothing about it
  in HCL, Go annotations, YAML and DBML: the live index keeps the one it has.

## Unique indexes and access methods

Of PostgreSQL's built-in access methods, only `btree` builds a unique index.
A unique index declared with `hash`, `gin`, `gist`, `brin` or `spgist` in any
schema source, such as `CREATE UNIQUE INDEX ... USING hash` in a SQL file, is
refused when Ptah renders or plans the schema, and the refusal names the index.
Applied, PostgreSQL would refuse the statement with `access method "hash" does
not support unique indexes`.

## Statements that run outside a transaction

PostgreSQL refuses some statements inside a transaction block whatever else
the block holds: `VACUUM`, `REINDEX ... CONCURRENTLY`, `REINDEX` of a schema, a
database or the system catalogs, `CREATE DATABASE` and `DROP DATABASE`,
`ALTER DATABASE ... SET TABLESPACE`, `ALTER SYSTEM`, `CREATE TABLESPACE` and
`DROP TABLESPACE`, and `DISCARD ALL`. A migration that holds one runs in a file
marked `-- +ptah no_transaction` (`-- atlas:txmode none` in an Atlas
directory). In a file the migrator wraps in a transaction, the migrator refuses
the file before any of its statements runs and names the statement, rather
than leaving PostgreSQL to refuse it part way through. A golang-migrate file
whose one statement is among them runs without a transaction, as
golang-migrate sends it. `CLUSTER` without a table is refused too, and is not
recognized here: only the statement as a whole tells it from `CLUSTER` of a
table.

## Concurrent index creation

`CREATE INDEX CONCURRENTLY` avoids blocking writes but cannot run inside a
transaction block. With `diff.concurrent_index: true` in `ptah.yaml`
([Configuration](../../reference/configuration/)), migration generation emits
`CONCURRENTLY` for new indexes on populated tables and pairs the file with
`-- +ptah no_transaction` so the migrator runs it outside a transaction. The
Atlas-compatible `migrate diff` (in the `ptah-compat` binary) with `diff.concurrent_index.create`
in `atlas.hcl` tags such files with the Atlas `-- atlas:txmode none` directive
instead ([Atlas migrate commands](../../atlas/migrate-commands/)); the
migrator honors both directives.

### A declared CONCURRENTLY is honored

The paragraph above is the heuristic: Ptah choosing `CONCURRENTLY` for you. A
desired state can also ask for it directly, and that request is carried through
to the plan:

```sql
CREATE INDEX CONCURRENTLY idx_widget_a ON widget (a);
```

`ptah schema diff` and `ptah schema apply` plan that index with `CONCURRENTLY`,
on a PostgreSQL-family target that has the capability, without any
`diff.concurrent_index` setting. The apply path refuses the statement inside a
transaction with an actionable message rather than failing at the server, so
`--tx-mode none` is the answer it names.

Two limits bound it, and they are the same two the heuristic uses:

- **A partitioned parent is excluded**, not refused. PostgreSQL has no
  concurrent index form for `relkind` `'p'`, and refusing would leave a project
  with a partitioned table unable to plan an index change at all.
- **`diff.concurrent_index.create = false` turns it off.** An explicit `false`
  is an instruction, and a description does not overrule it. Leaving the setting
  out is not the same answer: it leaves the description in charge.

The heuristic's "table already holds rows" test does not apply here. That test
exists because the heuristic is guessing what you would have wanted; a
declaration is not guessing, so an index declared concurrent on an empty table
is still built concurrently.

### What "populated" means when the database cannot say

The decision reads `pg_class.reltuples` and `pg_stat_all_tables.n_live_tup`,
and PostgreSQL reports **no row statistics at all** in more situations than it
reports zero rows: `reltuples` is `-1` until something vacuums or analyzes the
relation, and `n_live_tup` reads `0` after the cumulative counters are reset —
which happens on a crash-recovery restart, on `pg_stat_reset()`, and for a
table restored into a fresh cluster. A table holding millions of rows reports
exactly what an empty one reports.

Missing statistics alone would be a poor test, because `reltuples = -1` is also
the state of every table that has never had a row inserted — so reading it as
"row count unknown" would put every freshly created table into a
non-transactional migration of its own. Ptah asks the file system instead:
`pg_relation_size` reports the table's main fork, which is not reset by an
analyze, by a counter reset, or by a restore.

- **No statistics and no storage** is an empty table. It gets the plain,
  transactional `CREATE INDEX`.
- **No statistics but storage in use** is a row count Ptah genuinely does not
  know, and it counts as **populated** — the non-blocking build. Failing the
  other way was the wrong direction: a blocking `CREATE INDEX` immediately after
  a bulk load or a restore held writes for the length of the scan.

Running `ANALYZE` on the table before generating gives the decision a real
number in either case. A table that does not exist in the database yet is a
separate case and stays transactional — the migration creates it, so it starts
empty.

### An index a failed build left invalid

A `CREATE INDEX CONCURRENTLY` that fails leaves its index behind with
`pg_index.indisvalid` false. PostgreSQL does not use such an index, and a unique
one may let duplicates in, so it does not satisfy its declaration. `schema
compare` and `schema drift` report it, and `schema apply` drops it and builds
it again. Each prints why:

```text
warning: index public.t.ua is invalid, so it does not satisfy its declaration and is dropped and built again: a concurrent build of it failed, or is still running in another session; let a running build finish before you apply
```

`schema inspect` and `db read` print a warning beside the definition, which
reads as the definition of a working index. The index of a partitioned table
stays invalid until every partition has its copy attached, and is not reported.

If the rebuild of a unique index fails on duplicate rows, remove them first and
apply again.

### Partitioned parents

PostgreSQL has no concurrent index statement for a declaratively partitioned
parent: both `CREATE INDEX CONCURRENTLY` and `DROP INDEX CONCURRENTLY` are
refused on `relkind = 'p'` with SQLSTATE `0A000`, and they are refused at
execution time — after the migration file, its checksum and its commit exist.

Ptah reads the partitioned flag from the catalog (`information_schema` reports
a partitioned parent as an ordinary `BASE TABLE`, so it cannot carry this) and
handles the two cases differently:

- **The populated-table heuristic** excludes a partitioned parent and generates
  the plain, transactional statement. Nothing asked for a concurrent build, and
  the plain form is legal SQL that `ptah migrations lint` still reports as a
  blocking build: as [`locking/partitioned-index`](../../reference/lint-rules/), which names the
  sequence below, when the same migration creates the parent or `--dev-url`
  shows it partitioned, and as `locking/create-index` otherwise.
- **An explicit `diff.concurrent_index.create` / `diff.concurrent_index.drop`**
  fails generation before any file is written, naming the index and the
  partitioned table. Silently downgrading an explicit request would hand a
  project that asked for a non-blocking build a blocking one without saying so.

To build a partitioned index without locking every partition at once, use the
documented sequence by hand: `CREATE INDEX ... ON ONLY` the parent, then
`CREATE INDEX CONCURRENTLY` on each partition, then `ALTER INDEX ... ATTACH
PARTITION`. The parent index stays `indisvalid = false` until every partition is
attached, and Ptah's migration guards recognize that shape rather than treating
it as failed-build residue. The lint reports none of these steps: `ON ONLY` on a
partitioned parent creates the parent's index alone and reads no row, measured
at 11 ms beside a 5.3 s build of the whole index on PostgreSQL 18.6.

### The index copies a partitioned parent creates

Creating an index on a partitioned parent makes PostgreSQL create one copy of it
on every partition, under a name the server chooses (`events_2026_tenant_idx`).
Those copies are attached to the parent index and cannot be dropped on their own:

```sql
DROP INDEX "events_2026_tenant_idx";
-- ERROR:  cannot drop index events_2026_tenant_idx because index idx_events_tenant requires it
```

A desired state written against the parent never names them, so a comparison
that reads them as ordinary indexes plans exactly that refused statement — and
only on the *second* generate, because the copies do not exist until the first
migration has been applied. Ptah reads the attachment from `pg_inherits` and
plans neither a create nor a drop for an attached copy; the parent index is
where the plan acts.

The attachment is the test, not the name and not the table. An index created on
a partition directly is still managed, including one that happens to carry the
name PostgreSQL would have generated for a copy, and a copy attached under a
name of your own choosing is still left alone.

## Concurrent index removal

`DROP INDEX CONCURRENTLY` is the matching non-blocking removal, and it carries
the same restriction: it cannot run inside a transaction block.

The rollback of a concurrent index build always uses it where the target
supports it, so the down file undoes a non-blocking build without taking the
write lock the build avoided. For the up direction it is opt-in:
`diff.concurrent_index_drop: true` in `ptah.yaml`, or
`diff.concurrent_index.drop = true` in `atlas.hcl`, requests it for standalone
index removals. An index that is dropped and recreated under the same identity
is a redefinition rather than a standalone removal and keeps the blocking drop
the planner pairs with the rebuild.

## Migration locking

Migration runs serialize through a session-level advisory lock
(`pg_advisory_lock`, lock name `ptah_migrate` unless
`--migration-lock-name` chooses another), so two concurrent
`ptah migrations up` runs against one database cannot interleave. The key
derives from the name, not from the schema, so two histories in separate
schemas of one database still share the lock until each has a name of its own.
The name and the timeout flags are on [Apply migrations](../../versioned/apply/).

### Transaction poolers

A PostgreSQL advisory lock belongs to a **session**. A transaction pooler such
as PgBouncer in `pool_mode = transaction` hands a client whichever backend is
free between transactions, so two clients can be given the same backend — and
there the lock is reentrant and answers "acquired" to both.

That does not weaken the lock. It removes it, and it fails open: both runs
believe they hold it. Measured through PgBouncer 1.25.2 in transaction mode, two
independent client connections and one key:

```text
first handle         acquired=true  backend=113
second handle        acquired=true  backend=113
first handle again   acquired=true  backend=113
```

So Ptah checks, rather than trusts. After taking the lock it asks a second
connection for the same one; if that succeeds, the lock excludes nothing and the
command refuses before it changes anything:

```console
$ ptah migrations up --db-url "postgres://…@pgbouncer:6432/app"
error: postgres advisory lock "ptah_migrate" excludes nothing on this connection:
a second connection took the same lock, which is what a transaction-pooling proxy
such as PgBouncer produces — it hands both clients one backend session, where the
lock is reentrant. …
```

The check asks the property rather than identifying the proxy, so it holds for
any topology that shares backends, named or not, and costs one query against a
direct server.

**Point schema-mutating commands at the database directly.** Reads through a
pooler are unaffected — one server read both ways gives the same description,
and a live test asserts it — it is the lock that cannot survive one. Where the
risk is understood and accepted — a single deploy job that no other run can
race — `PTAH_ALLOW_UNVERIFIED_MIGRATION_LOCK=1` skips the refusal. It does not
skip the lock, only the proof that the lock excludes anybody.

A **transaction**-scoped advisory lock does survive a pooler, because it is held
to the end of a transaction and a pooler keeps one backend for the whole of one.
Measured through PgBouncer 1.25.2 in transaction mode, two concurrent
transactions and one key:

```text
first transaction    pg_try_advisory_xact_lock = true   backend 79
second transaction   pg_try_advisory_xact_lock = false  backend 82
```

It is not what Ptah's migration lock uses, because that lock is held across
planning and applying rather than inside one transaction. The property is
pinned by a live test so it is a measured fact rather than a plan.

### `search_path` in the URL

A `?search_path=` on a PostgreSQL URL is sent as a **startup parameter**, and
PgBouncer 1.25 refuses the connection outright rather than ignoring it:

```text
FATAL: unsupported startup parameter: search_path (SQLSTATE 08P01)
```

Nothing about the schema is wrong there, so Ptah reconnects without the
parameter and carries the selection itself. The server still resolves it —
`set_config('search_path', …, is_local => true)` inside a transaction that is
rolled back — so PostgreSQL's own rule decides, including a list, a `$user`
entry, and a schema the connected role may not use. A transaction is what makes
that safe through a pooler: the setting dies with the transaction, and a pooler
keeps one backend for the whole of one.

Measured on PostgreSQL 17 behind PgBouncer 1.25.2 in transaction mode, one
server reached two ways, the pooled answer beside the direct one for the same
URL:

| `search_path=` | schema selected |
| --- | --- |
| `app` | `app` |
| `app,public` | `app` |
| `nosuch,public` | `public` |
| `nosuch` | refused: `database URL selects schema "nosuch", which does not exist in this database or holds no USAGE privilege for the connecting role` |

The refusal is carried too. A URL naming a schema the database does not have is
rejected rather than folded back to `public`, because a caller who named a
schema and silently got a different one is the failure Ptah's realm cleanup
turns into a dropped schema.

PgBouncer 1.26 accepts the parameter and applies it on the backend it lends
with an unquoted `SET search_path=<value>`. A name that statement cannot read
as written is a syntax error there, and the pooler closes the connection: a name
holding a character other than a letter, a digit, `_` or `$`, a name beginning
with a digit or `$`, and a reserved word such as `user`. Ptah sends such an
entry as the quoted identifier the server folds it to, so `search_path=A+B`
reaches the server as `"a+b"` and selects the schema `a+b` directly and through
either pooler. Every other entry is sent as written.

**Only the schema selection is carried.** Every other startup parameter is the
operator's, and running a command without one would be running it under
settings nobody asked for, so it stays a failure that names the parameter:

```console
$ ptah schema inspect --db-url "postgres://…@pgbouncer:6432/app?statement_timeout=5000"
error: connect to --url: failed to ping database: the database URL carries the
startup parameter "statement_timeout", which the server or the proxy in front of
it refuses: server error: FATAL: unsupported startup parameter:
statement_timeout (SQLSTATE 08P01)
```

The proxy's own `FATAL` is kept, so nothing is taken on trust. Configuring the
proxy to pass a parameter through (PgBouncer: `track_extra_parameters`) is the
other way out, and it is the only way out for a parameter Ptah does not own.

## TimescaleDB

TimescaleDB is PostgreSQL with an extension installed. Ptah manages both of the
objects it adds — hypertables and continuous aggregates — and the two sections
below say what each declaration carries.

### Continuous aggregates

A TimescaleDB continuous aggregate is a view to PostgreSQL: `pg_class` reports
`relkind = 'v'`, and a reader that asks only PostgreSQL describes it as one.
Ptah reads it, declares it and plans it as itself.

Describing one as a view is wrong in both directions, and both were measured on
TimescaleDB 2.29.2 / PostgreSQL 17.11:

- a plan that dropped it emitted `DROP VIEW`, and the server answered
  `cannot drop continuous aggregate using DROP VIEW`, hinting at
  `DROP MATERIALIZED VIEW`. The plan could not apply, and the next run reported
  the same pending change.
- a plan that created it emitted `CREATE VIEW` with the body `pg_get_viewdef`
  answers, which is not the body anybody wrote: TimescaleDB rewrites the
  definition to select from the materialization hypertable, so the emitted view
  named a relation in a schema the extension owns.

So a continuous aggregate is read from `timescaledb_information.continuous_aggregates`
— which keeps the `SELECT` as it was written — and is left out of the view list.

Declare one over the hypertable it materializes:

```go
//ptah:schema:continuousaggregate name="readings_hourly" body="SELECT time_bucket('1 hour', time) AS bucket, device, avg(temperature) AS avg_temp FROM readings GROUP BY bucket, device"
type ReadingsHourly struct{}
```

```hcl
continuous_aggregate "readings_hourly" {
  schema = schema.public
  as     = "SELECT time_bucket('1 hour', time) AS bucket, device, avg(temperature) AS avg_temp FROM readings GROUP BY bucket, device"
}
```

which renders

```sql
CREATE MATERIALIZED VIEW "public"."readings_hourly" WITH (timescaledb.continuous) AS
SELECT time_bucket('1 hour', time) AS bucket, device, avg(temperature) AS avg_temp FROM readings GROUP BY bucket, device
WITH NO DATA;
```

**`WITH NO DATA` is not a preference.** Creating an aggregate with data
materializes the whole history the hypertable holds, which is an unbounded
amount of work a schema change must not start on its own; the first refresh is
an operation an operator runs. It is also what makes the statement usable inside
a transaction at all — without it the server answers
`CREATE MATERIALIZED VIEW ... WITH DATA cannot run inside a transaction block`.

`materialized_only` is optional, and an omitted one takes the server's own
default rather than `false`. The default is not a constant across TimescaleDB
versions — measured on 2.29.2, an aggregate created without the option is
reported with it `true` — so a declaration that did not choose is not compared
against it. In a Go annotation, `materialized_only` and the hypertable's
`if_not_exists` take exactly `true` or `false`, and a bare name means `true`.

The create runs after `create_hypertable`, because the extension checks: over an
ordinary table, `WITH (timescaledb.continuous)` answers
`invalid continuous aggregate view`.

#### A changed body is a drop and a create

There is no `CREATE OR REPLACE MATERIALIZED VIEW` — measured, it is
`syntax error at or near "MATERIALIZED"` — so a changed declaration is planned
as a `DROP MATERIALIZED VIEW` followed by the create, in that order. **The drop
discards the materialization**, and the aggregate starts empty again.

#### The body is compared through the server

TimescaleDB rewrites the definition before storing it, and the rewrite is not a
formatting difference. Measured on 2.29.2:

```text
declared                          stored
time_bucket('1 hour', time)    -> time_bucket('01:00:00'::interval, "time")
GROUP BY bucket, sensor        -> GROUP BY (time_bucket('01:00:00'::interval, "time")), sensor
```

The `GROUP BY` key written by its output name comes back as the whole expression
that name stood for, so no textual fold can decide whether two spellings are the
same aggregate. A comparison that holds a connection asks the server instead:
the declaration is created under a probe name inside a transaction, its stored
definition is read back, and the transaction is rolled back — the aggregate, its
materialization hypertable and everything else it made go with it.

Where there is no connection — `ptah schema render`, a comparison between two
files — the body stays **uncompared**, and only the options are. Reporting a
difference between two spellings of one `SELECT` would drop and recreate the
aggregate on every run, and each drop discards the materialization it exists to
keep.

A declared **view, materialized view or table** whose name a continuous
aggregate already occupies is refused before anything is compared, naming the
aggregate and the hypertable it materializes. The server's own answer at apply
time would be `relation "…" already exists`, halfway through a script.

### Hypertables

A hypertable is an ordinary table partitioned on a range dimension, and nothing
in an ordinary catalog can tell you that it is one. Measured on TimescaleDB
2.29.2 / PostgreSQL 17.11, after `create_hypertable('conditions', by_range('time'))`:
`pg_class` reports `relkind = 'r'`, `pg_depend` reports no extension ownership
for the table, and the index the call created carries the same `deptype` an
ordinary user index does. The extension's own catalog is the only evidence
there is.

Declare one beside the table it partitions. The settings belong to that table,
so the annotation has to sit in the Go file that declares the table, and the
block in an HCL schema that declares it -- the files of a schema directory
count as one schema. One that names a table declared anywhere else is refused,
and so is a name without a schema that two schemas declare a table under.

```go
//ptah:schema:hypertable table="readings" column="time" chunk_interval="1 day" if_not_exists="true"
type ReadingsHypertable struct{}
```

```hcl
hypertable "readings" {
  schema         = schema.public
  column         = "time"
  chunk_interval = "1 day"
  if_not_exists  = true
}
```

which renders, directly after the table's `CREATE TABLE`,

```sql
SELECT create_hypertable('"public"."readings"', by_range('time', INTERVAL '1 day'), if_not_exists => TRUE, create_default_indexes => FALSE);
```

The table name inside the literal keeps the quotes the `CREATE TABLE` gave it.
The server reads the literal as a name and folds an unquoted one to lower case,
so a table declared as `Readings` would otherwise not be found.

A table that already exists and becomes a hypertable gets the same call after
the statements that create or change its columns.

`chunk_interval` is optional and takes an interval in PostgreSQL's input form,
such as `1 hour`, `90 minutes`, `1 week` or `1 month`, or in the short form
`1h` or `7d`. The server reports the same interval in its own form, such as
`01:00:00`, `7 days` or `30 days`, and `timescaledb_information.dimensions`
returns that form. Ptah compares the two as intervals, not as text, so an equal
interval in either form is not a change: `1 hour` matches `01:00:00`, and
`1 week` matches `7 days`. TimescaleDB counts a month as 30 days and a year as
360 days, so `1 month` matches `30 days`. A different interval is still a
change. A spelling Ptah cannot read as an interval, such as an ISO 8601 duration
like `PT1H`, is compared as text. An omitted interval takes TimescaleDB's
default, which is 7 days for a `timestamptz` column, and is never compared.

**`create_default_indexes => FALSE` is not a preference.** The call creates an
index on the dimension unless told not to, and nothing declared it — measured on
2.29.2, the next comparison planned `DROP INDEX "readings_time_idx"`,
Ptah dropping an index the server had made a moment earlier, on every apply.
Suppressing it keeps the description the whole truth about which indexes exist;
declare an index on the dimension if you want one.

The call runs after the table exists and before anything writes rows. Measured
on the same server, `create_hypertable` against a missing relation answers
`relation "conditions" does not exist`, and against a table holding one row it
answers `table "loaded" is not empty`, hinting at `migrate_data => true`.
**Ptah never sends `migrate_data`**: it rewrites the whole table, which is a
decision an operator makes rather than one a migration takes on their behalf.

#### Building an index on a hypertable

The usual way to build an index without blocking writes does not work here.
Measured on TimescaleDB 2.30.1 / PostgreSQL 18.6, on a hypertable of three
populated chunks:

- `CREATE INDEX CONCURRENTLY` is refused: `hypertables do not support
  concurrent index creation`.
- A plain `CREATE INDEX` takes a `SHARE` lock on the hypertable and on every
  chunk for the whole build, so an `INSERT` waits until it finishes.
- `CREATE INDEX ... WITH (timescaledb.transaction_per_chunk)` builds one chunk
  at a time and locks only that chunk. An `INSERT` into another chunk, or into
  a new one, goes through. It cannot run inside a transaction block, so it
  belongs in a migration marked `no_transaction` (`-- atlas:txmode none` in an
  Atlas directory).
- A per-chunk build that is interrupted leaves the hypertable's index with
  `indisvalid = false`, and the chunks it had not reached without one. A rerun
  with `IF NOT EXISTS` skips the name and leaves both as they are, so drop the
  index before you run the migration again.

`ptah migrations lint` and `ptah-compat migrate lint` report a plain build as
[`locking/create-index`](../../reference/lint-rules/). With `--dev-url` the replay shows which
tables are hypertables, and on one the finding names the per-chunk build instead
of `CONCURRENTLY`. The per-chunk build is not reported as a blocking build, but
in a migration that runs inside a transaction it is reported as `transaction/per-chunk-index`, the
way `transaction/concurrent-index` reports `CONCURRENTLY` there.

On a server with the extension, `ptah migrations up` refuses the run before it
applies any migration of it, and names the line and the marker:

```text illustration
error: error running migrations: 0000000002_kind.up.sql cannot run inside a transaction: line 1 CREATE INDEX ... WITH (timescaledb.transaction_per_chunk) commits one transaction per chunk and is refused inside a transaction block; mark the file `-- +ptah no_transaction`, or move the per-chunk build into a migration of its own
SQL: CREATE INDEX events_kind_idx ON events (kind) WITH (timescaledb.transaction_per_chunk)
```

#### What cannot be undone

TimescaleDB has no `drop_hypertable` — measured, the call answers
`function drop_hypertable(unknown) does not exist` — and no call repartitions an
existing hypertable. So a hypertable the declaration leaves ordinary, and a
changed partitioning column, are refused before anything is applied. A changed
chunk interval is refused too: Ptah does not plan a change to an existing
hypertable's partitioning. A table the declaration no longer holds is another
matter: `DROP TABLE` removes its hypertable and chunks with it, so the drop is
planned as for any other table.

```console
$ ptah schema apply --db-url "$TIMESCALE_URL" --to file://schema.hcl
error: unsupported feature: readings is a hypertable and the desired schema does
not declare one; TimescaleDB has no statement that turns a hypertable back into
an ordinary table, so this needs an explicit migration that drops and recreates it
```

Planning nothing would be worse. The table stays partitioned, the description
says otherwise, and an operator reading "no changes" believes the two agree.

#### One range dimension

A second dimension is a separate call — `add_dimension` with `by_hash` — and no
declaration carries one. A table partitioned on two is described with the first,
and the read says so:

```text
note: 1 hypertable is described with the first partitioning dimension only,
because a declaration carries one range dimension and a second is a separate
call; replaying this description partitions on less than the server does, and a
diff between the two reports no difference: conditions (on time and 1 more
dimension).
```

A hypertable on one dimension is named nowhere, because the description is
complete for it.

#### The capability follows the connection

TimescaleDB is PostgreSQL with an extension installed, not a dialect or a
version of its own, and it puts no token in `version()`. So no preset sets the
`hypertables` or `continuous_aggregates` capability: what decides both is
`pg_extension`, read once when the connection opens. A PostgreSQL target without the extension skips the statement
and says so in the plan rather than failing at apply time on
`function create_hypertable(unknown, unknown) does not exist`. A target outside
the PostgreSQL family refuses a hypertable or a continuous aggregate before it
renders anything.

**Offline, the declaration is the evidence.** `ptah schema render` has no
connection to ask, so a document that declares the `timescaledb` extension
alongside a hypertable renders both — an extension the same script installs is
installed by the time the call runs. A document that declares the hypertable and
not the extension gets the skip comment instead, because nothing in it says the
target has the function.

The same rule reaches an apply that adds the extension in the same plan: the
connection was opened before the extension existed, so its answer is about the
past.

Only HCL and a Go schema can declare a hypertable or a continuous aggregate. A
YAML or `.sql` document records that it could not say so, and the comparison
then withholds the removal its silence would otherwise mean.

A declared hypertable or continuous aggregate needs the `timescaledb`
extension, so the comparison does not drop the extension while the schema
declares one. This holds when the schema names no extension at all, as a Go
schema without an extension annotation does. It does not install the extension
either: declare it, for example with
`//ptah:schema:extension name="timescaledb" if_not_exists="true"`, when Ptah
should create it.

## Next steps

- Declaring these objects in Go sources: [Go annotation reference](../../reference/go-annotations/).
- Targeting CockroachDB or YugabyteDB instead: [CockroachDB and YugabyteDB](../distributed/).
- Targeting Spanner's PostgreSQL interface: [Configure the Spanner provider](../../extend/providers/spanner/).
- Gating destructive changes before they run: [Lint and gate unsafe SQL](../../versioned/lint/).
