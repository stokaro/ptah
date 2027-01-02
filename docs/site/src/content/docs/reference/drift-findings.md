---
title: Drift findings
description: Every category a drift report counts a change under, with the severity it carries.
type: reference
audience:
  - "ci-operator"
  - "database-engineer"
readerQuestion: "Which finding categories can a drift report name, and how severe is each?"
goal: "Look up every category a drift report can name and the severity it carries."
sourceOfTruth:
  - "migration/safety"
  - "internal/cli/drift"
generated: false
searchAliases:
  - "drift categories"
overlaps: []
disposition: keep
---

`ptah schema drift` counts every difference between the desired schema and the
database under a finding category, and `ptah schema serve` counts the same
categories in its drift panel. A finding is named for the kind of object it
counts and for what applying the desired schema would do to it: `<kind>_added`
counts the objects the database lacks, `<kind>_removed` the objects the desired
schema does not declare, and `<kind>_modified` the objects both hold that
differ. Every difference the comparison reports is counted under a category, so
a report whose `drift` is true has at least one finding.

An object of a kind Ptah does not model is not a difference and has no category.
The report names it under `not_compared`. PostgreSQL lists
private foreign data options it cannot describe and each
constraint with `NO INHERIT`, which is described without that clause.

PostgreSQL also names rewrite rules, extended statistics, text search objects,
conversions, window and internal functions, table inheritance, typed
tables and unlogged sequences.
Column storage, compression and statistics settings, view column defaults
and comments, primary key comments, custom multirange names and composite
attribute collations appear here too. Replacing a function resets custom
`COST` and `ROWS` settings to PostgreSQL defaults. The report names each
affected function and setting.

Ptah lists publications under `not_compared` unless the desired schema
declares at least one publication.
A value of a ClickHouse named collection is listed there when the schema names an
environment variable for it; see
[Changes and hidden values](../../databases/clickhouse/#changes-and-hidden-values).
MySQL and MariaDB list events; see [Events](../../databases/mysql/#events).
A provider that cannot list a kind reports the whole kind without a name,
such as Spanner change streams.

A PostgreSQL enum whose values stand in another order than the schema declares is
no finding either, because an apply leaves the order as it is. The report names
it under `not_planned`. With `PTAH_POSTGRES_ENUM_REORDER=1` it counts as
`enum_values_modified`; see
[Values in another order](../../databases/postgresql/#values-in-another-order).
An index or a generated column whose expression the comparison could not decide
is in the same list; see [Indexes](../../databases/oracle/#indexes) on Oracle.

The categories are not disjoint: a change that has a category of its own, such
as a removal that takes a UNIQUE constraint's enforcement with it, is counted
under its kind as well. `migration/safety/categories_doc_test.go` fails when the
classifier reports a category this page does not list, when a row here names
one it does not report, or when the two give a category different severities.

## Kinds of object

| Kind | `_added` | `_removed` | `_modified` |
| --- | --- | --- | --- |
| `assumptions` | warning | destructive | |
| `columns` | warning | destructive | warning |
| `constraints` | warning | destructive | |
| `defined_types` | safe | destructive | warning |
| `denies` | warning | warning | |
| `dictionaries` | safe | destructive | warning |
| `enum_values` | warning | destructive | warning |
| `enums` | safe | destructive | |
| `fulltext_catalogs` | safe | destructive | |
| `fulltext_indexes` | warning | warning | |
| `functions` | safe | destructive | warning |
| `grants` | safe | warning | |
| `indexes` | warning | warning | |
| `materialized_views` | safe | destructive | destructive |
| `projections` | warning | warning | |
| `rls_enabled_tables` | safe | destructive | |
| `rls_policies` | safe | destructive | warning |
| `role_memberships` | safe | warning | warning |
| `roles` | safe | destructive | warning |
| `schemas` | safe | destructive | warning |
| `sequences` | safe | destructive | warning |
| `tables` | safe | destructive | |
| `triggers` | safe | destructive | warning |
| `views` | safe | destructive | warning |

A blank cell is a direction the kind has no category for. A table or an enum
type that differs is counted by what differs in it: its columns, its values or
its comment.

Removing an object is destructive when something is lost that the report cannot
give back: a table's or a materialized view's rows, a sequence's position, the
definition of a view, a function or a trigger that readers and writers rely on.
Removing an index, a privilege or a membership is a warning: nothing stored goes
with it, and a reader or a writer that relied on it slows down or is refused
until it is restored. A SQL Server `DENY` is a warning in both directions:
adding one refuses a role what it relied on, and taking one away gives the
privilege to every member a grant or a membership reaches. A modified materialized
view is destructive because the plan drops it and creates it again; one whose
only change is a setting its owner changes in place keeps its rows and is a
warning.

SQL Server replaces an alias or table type with `DROP TYPE` followed by
`CREATE TYPE`. Replacing the type can break its callers. ClickHouse replaces
a dictionary with `CREATE OR REPLACE DICTIONARY`. A changed SQL Server
full-text index or ClickHouse projection counts as a removal and an addition.
Both operations can affect query performance.

The plan check rates the statements a plan writes for a change as this page
rates the change, and tests plan each removal and each replacement on the
engines that have it and fail when the two ratings differ:

- `ptah migrations plan --check-destructive` refuses a plan that drops a
  sequence, a view, a materialized view or a trigger, and rates a `REVOKE` a
  warning.
- A drop of an object that stores nothing of its own, such as a view, a trigger,
  a routine or a policy, replaces the object where the same plan creates it
  again under the same name, and for a trigger or a policy on the same table. It
  is a warning, as `views_modified` and `triggers_modified` are, and so is a
  `CREATE OR REPLACE`. This includes functions and views with a definer or
  security mode. Changing a sequence or role in place also carries a warning.
  [A drop that loses nothing](../lint-rules/#a-drop-that-loses-nothing) lists the
  kinds.
- A drop with `CASCADE` stays destructive even when the object is created
  again: `CASCADE` also drops every object that depends on it, and creating it
  again does not bring them back. A PostgreSQL plan writes `CASCADE` only where
  it relies on it, so a view whose column list changes is dropped without it,
  and the plan check rates the drop a warning, as the drift report counts a
  modified view.
- A sequence and a materialized view lose their position or their rows when
  they are dropped, so a drop of either is destructive whatever follows it.

## Settings and parts of an object

The report also counts changes to names, settings, and parts of objects.

| Category | Severity | What it counts |
| --- | --- | --- |
| `column_charsets_converted` | destructive | MySQL and MariaDB character set conversions that can lose data. A change from `ascii` to `utf8mb3` or `utf8mb4`, or from `utf8mb3` to `utf8mb4`, preserves the bytes of every existing character. Those changes count only under `columns_modified`. |
| `column_identities_removed` | destructive | Columns that lose an identity and take none. The server drops the identity's sequence, and an insert that leaves the column out fails. Each is one of the `columns_modified` as well. |
| `column_protections_removed` | destructive | Columns that lose `NOT NULL` or lose or replace a MariaDB column `CHECK`. Each also counts under `columns_modified`. |
| `column_types_narrowed` | destructive | Column modifications whose new type cannot hold every value of the old one: a shorter string, a smaller text or blob type, fewer bytes or bits, a smaller integer, decimal or float, fewer enum members, or a temporal type with a lower precision, a smaller range or fewer fields. Each is one of the `columns_modified` as well. |
| `columns_renamed` | warning | Columns the plan renames in place. The values stay in the column, and queries using its former name may fail. |
| `comments_changed` | safe | Comments the plan writes in place on tables, indexes, constraints and the other objects that take a comment through a statement of their own. A column's comment is counted under `columns_modified`. |
| `constraints_validated` | warning | Constraints the database holds `NOT VALID` and the plan validates. Validation reads every row and fails on one the constraint refuses. |
| `constraints_disabled` | warning | Constraints the declaration disables and the plan writes `NOCHECK CONSTRAINT` for (SQL Server). The table can then take rows the constraint refuses. |
| `grant_options_added` | safe | Privileges the database holds without the `WITH GRANT OPTION` the desired schema gives them. |
| `grant_options_removed` | warning | Privileges the database holds `WITH GRANT OPTION` and the desired schema grants without it. |
| `index_visibility_changed` | warning | Indexes whose visibility to the optimizer changes: MySQL's `VISIBLE` and `INVISIBLE`, MariaDB's `IGNORED`. |
| `indexes_renamed` | warning | Indexes the plan renames in place, on YDB. A query that names the index stops finding it. |
| `removals_blocked` | destructive | Drops the comparison does not plan, because the database or the table holds an object the selection leaves out, such as a column `--exclude` names. The plan commands refuse them. |
| `rls_force_added` | safe | Tables whose `FORCE ROW LEVEL SECURITY` the plan turns on. |
| `rls_force_removed` | destructive | Tables whose `FORCE ROW LEVEL SECURITY` the plan turns off, which exempts the owner from the table's policies. |
| `table_collations_changed` | warning | Tables whose default collation changes, on MySQL and MariaDB. The columns the table holds keep their collations; a column added or restated without one takes the new default. |
| `tables_renamed` | warning | Tables the plan renames in place. The rows stay in the table, and queries using its former name may fail. |
| `unique_protections_removed` | destructive | Index removals that take a UNIQUE constraint's enforcement with them. Each is one of the `indexes_removed` as well. |
| `vector_dimension_changed` | destructive | Column modifications that change a pgvector dimension, which the server refuses while a row holds a vector. Each is one of the `columns_modified` as well. |

## Blocked drops

A drop the comparison withholds, because the database or the table holds an
object the selection leaves out, is listed under `removals_blocked`: in the
`diff` of the `schema drift --format json` report, and in `changes` of the
`schema diff --format json` document. The finding of the same name counts the
entries. The statements carry nothing for such a drop, and no other entry names
the table or any of its parts:

```json
"removals_blocked": [
  {
    "kind": "table",
    "name": "u",
    "blocked_by": {"object": "column app.u.c", "cause": "excluded", "pattern": "u"}
  }
]
```

`kind` is `table` or `database`, and `name` is spelled as the `DROP` would
name it. `blocked_by.object` names what the drop would remove, as the warning
does. `cause` says how the selection left it out:

- `excluded`: an `--exclude` pattern names the object;
- `not-included`: no `--include` pattern selects it;
- `kind-excluded`: an `--exclude` pattern leaves the whole kind out of the
  read, `object` names the kind, such as `triggers`, and `selector` quotes the
  pattern;
- `kind-not-included`: no `--include` pattern can select the kind, and `object`
  names the kind.

`pattern` names the database or the table as a selector on this run spells
it, which is the spelling the remedies in the warning quote. `selector` and
`pattern` are left out when empty.

A blocked table stays as the database holds it, so the comparison does not
drop what it needs either: a table its foreign key references, a function its
trigger executes, the enum types and domains of its columns, and each other
function, type and sequence it depends on. PostgreSQL and YugabyteDB record
those dependencies in `pg_depend`, for the table's defaults, constraints,
indexes and policies, and for each function and type kept this way, such as
the base type of a domain or the function its check calls. A function is
kept by the overload the record names. CockroachDB records none of them, so
there a function is kept, with every overload of its name, when a default, a
generated column, a check, an index or a policy of the table calls it by name.

Each object kept this way is listed with `needed_by`, the table that needs
it. `kind` is then `table`, `function`, `type`, `domain` or `sequence`, and
`blocked_by` is the entry of the drop that keeps that table. A table kept
this way is followed in turn, and the entries the selection blocks come
first:

```json
"removals_blocked": [
  {
    "kind": "table",
    "name": "u",
    "blocked_by": {"object": "column app.u.c", "cause": "excluded", "pattern": "u"}
  },
  {
    "kind": "table",
    "name": "t",
    "blocked_by": {"object": "column app.u.c", "cause": "excluded", "pattern": "u"},
    "needed_by": "u"
  }
]
```

## Feature owners, undecided objects and rows

A change a feature owner compares, such as a PostgreSQL extension, policy or
domain, is named `feature_changes:<change kind>` with the severity the owner
gives it. An owner that assesses the change's effect on access adds
`feature_access_widened:<change kind>`, `feature_access_narrowed:<change kind>`,
`feature_access_unchanged:<change kind>` or `feature_access_unknown:<change kind>`.
The JSON report's inventory counts an owner's objects under the same change
kind, and a provider's where the provider counts them; see
[How much each side holds](../../direct/compare-and-drift/#how-much-each-side-holds).
A declared object the read could not check is counted under one `undecided`
finding at `warning` severity; see
[Drift: the difference as a check](../../direct/compare-and-drift/#drift-the-difference-as-a-check).
Reference rows have
[findings of their own](../../direct/compare-and-drift/#reference-rows-are-part-of-the-check).

## The categories as data

`docs/drift-findings.json` in the Ptah repository lists every category a drift
report can carry: the categories above, `undecided`, and the reference rows'
`data_rows_inserted`, `data_rows_updated` and `data_rows_deleted`. The file is
generated, and a test fails when it falls behind the code, so a tool that keeps
its own list of categories can read it at the commit it pins rather than read
Ptah's source:

```bash illustration
git show <commit>:docs/drift-findings.json
```

Each entry names a category, the severities a finding of it can carry from the
lowest to the highest, and the forms it is written in: `bare` for the category
alone, and `qualified` for the category followed by a colon and a feature
owner's change kind.

```json
{
  "category": "feature_access_unknown",
  "severities": ["destructive"],
  "bare": true,
  "qualified": true
}
```

In Go, `migration/safety.FindingCategories` returns the schema comparison's
share of the list in the same shape.
