# HCL Schema Input

Ptah can generate SQL from an HCL schema file instead of scanning Go source
annotations. The HCL schema frontend builds the same `schemamodel.Database`
intermediate representation as Go annotations and YAML schema input, then runs
the normal finalization, dependency ordering, AST conversion, and dialect
renderers.

Ptah's HCL schema format is compatible with the Atlas HCL schema language for
the supported subset. Ptah is not affiliated with or endorsed by Ariga or Atlas.

Use HCL schema input when an existing Atlas-compatible schema file should be
used as a Ptah schema source.

## Generate SQL

```bash
go run ./cmd/ptah schema render --schema-file schema.hcl --dialect postgres
```

`--schema-file` accepts `.hcl`, `.yaml`, `.yml`, `.sql`, and `.dbml` inputs and is
repeatable. It can be combined with repeatable `--root-dir` values; Ptah merges
all inputs into one desired schema, deduplicates identical named objects, and
rejects conflicting definitions. If `--dialect` is omitted, Ptah renders every
supported dialect.

Relative schema-file inputs are confined to the process working directory after
symbolic-link resolution; pass an absolute pathname for an intentional source
outside it.

## Supported Shape

The parser supports the schema-object subset that maps directly to Ptah's
current schema IR:

- `schema` labels and `comment`, for table namespace references such as
  `schema = schema.main`
- `table` blocks, including `qualifier`, `depends_on`, `unlogged`, the Ptah
  `checks`,
  `custom`,
  `api_name`, `openapi_name`, `graphql_name`, `proto_name`, and nested
  `platform` parity extensions. `unlogged = true` renders
  `CREATE UNLOGGED TABLE` on PostgreSQL, whose writes skip the
  write-ahead log; the table is truncated after a crash and is not replicated,
  so it suits a cache and nothing whose contents have to survive. Other
  dialects render an ordinary table: CockroachDB reaches Ptah over the same
  wire protocol and does not create one, and YugabyteDB takes the
  keyword and creates an ordinary table. `depends_on` takes table references --
  `[table.t]` -- and orders this table after each one. The ordering already
  reads every foreign key; a declared edge is for a dependency no reference
  states, such as a default that calls a function reading another table. A name
  matching no table in this render contributes no edge rather than an error,
  because a table scoped to another dialect is absent from that render by
  design. `qualifier` disambiguates two tables that share a name, and Ptah
  addresses a table by its schema: `table.app.users` resolves to `app.users`,
  and the dependency map, the comparator and every renderer key on that
  qualified name. A qualifier naming the table's own schema therefore says what
  `schema` already says and is accepted; one naming anything else asks for a
  second address nothing in the model can express, and is refused rather than
  dropped
- `column` blocks with `type`, `null`, `auto_increment`, `unique`,
  `unique_expr`, `default`, `check`, `check_name`, `identity` (including its
  `options`), `comment`, and nested `platform` parity extensions; the Ptah
  `enum` parity extension preserves inline Go-annotation enum values, and
  `api_name`, `openapi_name`, `graphql_name`, `proto_name`, `api_type`, and
  `api_expose` preserve API export metadata
- `primary_key` blocks with `columns`; PostgreSQL primary keys also support
  `include` and `without_overlaps` (a temporal key, PostgreSQL 18), and MySQL
  and MariaDB primary keys support `type = HASH`. A temporal key may write
  `type = GIST`, the index it is always built on; `type = GIST` without
  `without_overlaps` is refused
- ClickHouse tables accept `sort` and `partition` blocks with `columns` or
  `on`, a `ttl` expression, a `settings` object and named `projection`
  blocks. A table without a projection declaration leaves the set unmanaged.
  Write `projections = []` to remove every projection.
- a ClickHouse `check` block with `assume = true` declares an `ASSUME`
  constraint, which needs a name. A table without one leaves the set
  unmanaged, and `assumptions = []` removes every one. A `schema` block takes
  `engine`, the engine of a database Ptah creates
- `index` blocks with `columns`, `on { column = ..., prefix = ... }`,
  `on { expr = "..." }`, `desc`, `unique`, `type`, `where`, and `comment`;
  an `on` block also accepts `nulls_first` or `nulls_last` (not both) for a key
  whose `NULL` ordering differs from its direction's default, which is
  `NULLS LAST` for ascending and `NULLS FIRST` for descending;
  PostgreSQL indexes also support `include`, BRIN `page_per_range`, and
  `nulls_distinct`, a ClickHouse data-skipping index takes its `type` and
  `granularity` directly or in a nested `platform "clickhouse"` block, and the Ptah `ops`
  parity extension preserves the Go annotation operator class. An `on` block
  has no attribute for the collation of a key, nor for a YugabyteDB key's `HASH`
  or `ASC`, so `expr` holds the text of such a key: `expr = "\"name\" COLLATE
  \"C\""` is the column `name` under that collation. A key that states neither
  says nothing about them, and the comparison keeps what the database holds. With
  `PTAH_POSTGRES_INDEX_STORAGE_PARAMS=true` an index accepts both
  `storage_params { fillfactor = 50 }` and `storage_params = { fillfactor = 50 }`.
  Inspection writes the object form. Both forms require the variable.
  With the variable off, the comparison keeps storage parameters the source
  cannot describe, and inspection names the ones it leaves out.
- Ptah `constraint` blocks when complete annotation metadata cannot fit the
  Atlas-native `check`, `unique`, `primary_key`, or `foreign_key` shape, such
  as a multi-column foreign key with a comment; one reads and writes
  `deferrable` and `initially` as a `foreign_key` block does, and on
  PostgreSQL also `without_overlaps` and `period`
- Ptah `exclude` blocks within a table for PostgreSQL exclusion constraints,
  with `name`, `using`, `elements` and optional `condition`, `deferrable`,
  `initially`, `comment` and `requires`. You can also label the block,
  set `type = GIST` and add an `on` block per column with `column` and
  `op`, such as `column = column.during` and `op = "&&"`.
- PostgreSQL `partition "june"` blocks with a `schema`, `of = table.invoices`
  and a `range` block. Write the lower and upper bounds as string lists
  such as `from = ["2025-06-01"]` and `to = ["2025-07-01"]`. HCL inspection
  writes the child as a table and warns that it leaves out the parent and
  bound. Use SQL to export the partition relationship.
- PostgreSQL functions accept unnamed arguments such as `arg { type = integer }`.
  A `materialized` block can contain the same `index` blocks as a table.
- `unique` blocks with `columns`; PostgreSQL unique constraints also support
  `include`, `nulls_distinct` and `without_overlaps` (a temporal key,
  PostgreSQL 18), which may write `type = GIST` as `primary_key` does
- `foreign_key` blocks with `columns` and `ref_columns`. The block may
  precede its columns. Use `[column.id]` for a key back to the same table,
  or `[table.users.column.id]` to name the table. All referenced columns
  must belong to one table. The block also accepts
  optional `on_delete`, `on_update`, `deferrable`, `initially` and `period`
  (a temporal foreign key, PostgreSQL 18). The Atlas PostgreSQL spelling
  `deferrable = INITIALLY_DEFERRED` or `INITIALLY_IMMEDIATE` sets both
  properties. Inspection writes a boolean `deferrable` and a separate
  `initially` string. `without_overlaps` and `period` are the spellings the public Atlas
  HCL reference gives. A target whose capability set lacks
  `deferrable_constraints` refuses a deferrable constraint by name rather than
  rendering it without the clause, and one that lacks `temporal_keys` refuses
  `without_overlaps` and `period` the same way. A `period` key takes no
  `on_delete` or `on_update` but `NO_ACTION`, which is all PostgreSQL accepts
- `check` blocks with `expr`
- `default = sql("...")` as a default expression
- `row_security` blocks inside `table` with `enabled = true`, an optional
  `enforced`, and an optional `comment`. `enforced = true` renders a second
  statement, `ALTER TABLE ... FORCE ROW LEVEL SECURITY`, which binds the table's
  owner to its policies; enabling alone leaves the owner exempt
- PostgreSQL `extension` blocks with `schema`, `if_not_exists`, `version`, and
  `comment`
- PostgreSQL `role` blocks with `login`, `superuser`, `create_db`,
  `create_role`, `inherit`, `replication`, `password`, and `comment`. A role
  with `external = true` can be named by permissions, policies and
  `member_of`. Ptah leaves its definition and memberships unmanaged even
  if the role is missing. Declare no other attributes or blocks on an
  external role. On YDB,
  `group = true` declares a group, and `member_of` lists the groups a role
  joins, each as `role.<name>` for a group the document declares or as a
  quoted name, such as `"DATA-READERS"`, for one it does not. A repeatable
  `membership` block names a group with `role = role.<name>` and states the
  options of that membership with the bool attributes `admin`, `inherit` and
  `set`; an option left out is not stated. A target without groups or
  memberships refuses either attribute, and one that cannot hold a stated
  option refuses it. `member_of = []` states that the role belongs to no role,
  and a role with neither the attribute nor a `membership` block keeps the
  memberships the server holds
- PostgreSQL `permission` blocks for table, schema, and sequence targets with
  `to`, `for`, `privileges`, `grantable`, and `comment`
- PostgreSQL `function` blocks with `schema`, `lang`, `arg`, `return`,
  `return_set`, `return_table`, `security`, `volatility`, `leakproof`,
  `parallel`, `set`, `as`, and `comment`; `return_set = true` renders `RETURNS
  SETOF <type>` and `return_table = { a = integer, b = text }` renders `RETURNS
  TABLE(a integer, b text)`, keeping the columns in the order they were written
  because that order is the shape of the row the function returns. Declaring
  `return` beside `return_table`, or `return_set` beside it, is refused: each
  pair is a syntax error on the server too; the Ptah `params` parity
  extension preserves parameter declarations that cannot be decomposed into
  Atlas-style `arg` blocks without changing their text. `set` is an object of
  `name = value` pairs and renders as the routine's `SET` clauses, read back
  from `pg_proc.proconfig`; pin `search_path` here on a `SECURITY DEFINER`
  routine, which otherwise resolves unqualified names through whatever the
  caller had set. Each value is written as that catalog keeps it, and Ptah adds
  the quotes SQL needs: `work_mem = "8MB"` renders `SET work_mem = '8MB'`. In a
  list setting a bare name is read in lower case and a name in double quotes is
  kept whole, so `search_path = "a, b"` names two schemas and `search_path =
  "\"a, b\""` names one; a list the server cannot read, or a name in single
  quotes, is refused
- `procedure` blocks, taking every attribute `function` takes except `return`,
  `leakproof`, `parallel`, `return_set` and `return_table`, each of which is
  refused inside one. Measured on
  PostgreSQL 17, a procedure carrying any of the three answers `ERROR: invalid
  attribute in procedure definition`. This is a
  Ptah block: the Atlas community CLI has no procedure block, and a routine
  described as a `function` when it is a procedure is a different object from
  the one in the database
- PostgreSQL `aggregate` blocks with `schema`, `state_func`, `state_type`, an
  `arg` block with a `type` for each argument, and `comment`. `state_func` takes
  `function.<name>` or a string. Ptah adds the other options of `CREATE
  AGGREGATE` as attributes, such as `initial_value`, `final_func` and
  `parallel`, a `mode = VARIADIC` on an argument, and an `order_by` block for
  each aggregated argument of an ordered-set aggregate. CockroachDB has no
  user-defined aggregates, and a declared one is refused there
- PostgreSQL `view` blocks with `schema`, `as`, `check_option`, `depends_on`,
  `comment`, a `security` block, and `column` blocks naming the view's output
  columns. `check_option` is `LOCAL` or `CASCADED`, the level of the view's
  check option; any other value is refused, and inspection writes the level
  the view holds. The `security` block is the spelling Atlas documents for a
  PostgreSQL view's options: `invoker` and `barrier`, each a bool, at least one
  of them set, stand for `security_invoker` and `security_barrier`. A view
  without the block states no options, and the plan refuses to remove a security
  option the view holds on; `invoker = false` or `barrier = false` removes it. A
  `column` block takes only a name label. Ptah refuses `comment` and `type`
  on a view column. Put a comment about the view on the view itself.
  The names are folded into the body rather than rendered as an alias list:
  PostgreSQL does not keep an alias list, storing `CREATE VIEW v (a, b) AS
  SELECT x, y` as `SELECT x AS a, y AS b`, so a rendered alias list would never
  match the view's own catalog row. A set operation takes the names in its first
  branch, and an item's own alias is replaced. An item whose last word can be an
  alias or a part of the expression is refused: write `AS` before the alias, or
  put the expression in parentheses. A label that is not a name in lower case is
  quoted the way the target dialect quotes a name. The body can start with a comment or a `WITH`
  clause, and the query can be in parentheses. A body whose select list
  cannot be read as one item per declared column -- `VALUES`, `SELECT *`, or a count that
  disagrees -- is refused rather than rewritten, because a wrong split names the author's
  columns wrongly and nothing downstream could report it. `depends_on` takes object references -- `[view.v, table.t]` --
  and orders this view after each one. The list brackets are required.
  Each entry must name a `view`, `materialized`, `table`, `function`, `aggregate` or `schema`.
  Ptah reports any unreadable entry as an error. The ordering already reads each body for
  the objects it names; a declared edge is for a dependency the body does not
  reveal, such as one reached through a function. A name matching no object in
  this render contributes no edge rather than an error, because an object scoped
  to another dialect is absent from that render by design
- `materialized` blocks with `schema`, `as`, `depends_on`, `comment`, and the
  same `column` blocks; `depends_on` is the same ordering edge, over the same
  sort. The block has no attribute for PostgreSQL storage parameters such as
  `fillfactor`, as Atlas's has none, so a document states nothing about them:
  the comparison keeps the ones the database holds, and a view the plan creates
  again gets them back. `schema inspect` names the parameters it leaves out
- PostgreSQL `trigger` blocks with `on`, one of `before`/`after`/`instead_of`,
  `for` or `foreach`, `comment`, and one of `as` or an `execute` block. The two
  differ in ownership: `as` gives the trigger a body, and Ptah generates a
  private function per trigger and drops it with the trigger; `execute {
  function = function.f }` binds the trigger to a function the schema declares
  separately, which several triggers may share and which dropping the trigger
  leaves in place. Declaring both is refused. The
  timing block sets each event the trigger fires on, `insert`, `update`,
  `delete` or `truncate`, to `true`, and every event it sets is read: a `before`
  block setting `insert` and `update` is `BEFORE INSERT OR UPDATE`. An event
  attribute that is not a bool is refused rather than read as unset
- ClickHouse `row_policy` blocks with `on`, `using`, `to`, and `as`.
  `on` is a table reference, `using` is a string or `sql(...)`, and `to` is a
  string naming users and roles, `ALL`, `ALL EXCEPT` names, or `NONE`.
  `as` takes `PERMISSIVE` or `RESTRICTIVE`. Omitted attributes select the
  server defaults: no filter, no recipients, and permissive composition.
  HCL export preserves policies and refuses a read that cannot describe them.
- ClickHouse `settings_profile` blocks with a `setting` block for each setting
  (`value`, `min`, `max`, `writability`), `inherit`, and one of `to`, `to_all` and
  `to_all_except`.
- ClickHouse `named_collection` blocks with an `item` block for each key (`value`,
  `overridable`). A value is a secret: a plan, a migration file and an inspected
  document hold a reference to an environment variable in its place.
  See [ClickHouse row policies](site/src/content/docs/databases/clickhouse.mdx#row-policies).
- PostgreSQL `policy` blocks with `on`, `as`, `for`, `to`, `using`, `check`,
  and `comment`. `as` takes `PERMISSIVE` (the default, left unwritten) or
  `RESTRICTIVE`; any other value is refused, because permissive is the weaker
  of the two and folding a misspelling into it would grant access the policy
  withholds. `to` lists roles as references (`role.app`), names
  (`"app"`, `app`) or keywords (`PUBLIC`). `PUBLIC` stands alone: a list that
  names another role beside it is refused, because PostgreSQL would keep only
  `PUBLIC`. A reference to another kind of
  object, such as `view.v`, is refused. So is a string that spells a role
  reference, such as `"role.app"`, because it is unclear whether it names
  the role `app` or a role named `role.app`
- PostgreSQL `sequence` blocks with `type`, `start`, `increment`, `min_value`,
  `max_value`, `cache`, `cycle`, `owned_by`, `if_not_exists`, and `comment`.
  `owner` and `owned_by` are equivalent. Use one of them with the column reference `table.rooms.column.id` or the string
  `"rooms.id"`, and both name the same column
- PostgreSQL `domain` blocks with `type`, `collate`, `null`, `default`, `check`,
  `check_name`, `check` sub-blocks with an `expr`, and `comment`
- PostgreSQL `composite` blocks with ordered `field` sub-blocks (each a name
  label, a `type` and an optional `collate`; quote multi-word types, e.g.
  `type = "double precision"`) and `comment`
- PostgreSQL `range` blocks with `subtype`, `subtype_opclass`, `collation`,
  `canonical`, `subtype_diff`, `multirange_type_name`, and `comment`
- Ptah `data` blocks with a table reference, key columns, and a data-file path

A `materialized` block accepts no `refresh_strategy`. Ptah does not refresh
materialized views: one is populated when it is created, a changed `as` body is
reconciled as a drop and a create that populates it again, and it goes stale
only when its source data changes, which schema reconciliation cannot observe.
Refresh from your own scheduler.

The attribute is refused, not ignored, and it is refused on presence while the
document is parsed -- before the value expression is read, so a bare identifier
and a `sql(...)` call are refused the same way a string is. It stays a
recognized attribute name so the refusal can carry the reason rather than
reading as a typo, and so the tolerant unknown-attribute handling on the
ptah-compat surface cannot discard it with a warning.

Every `schema "pg_catalog" {}` or `schema "information_schema" {}` block is an
explicit schema declaration, even when an extension also refers to it, and is
refused before SQL, including when comparison would otherwise report no changes.
To preserve an extension already installed in a
server-owned namespace without requesting `CREATE SCHEMA`, write the placement
as a string, for example `schema = "pg_catalog"`, and omit the schema block.
Ptah's generated HCL uses that spelling. CockroachDB likewise refuses its exact
`crdb_internal` namespace. Quoted lookalikes such as `schema "PG_CATALOG" {}`
or `schema "CRDB_INTERNAL" {}` remain user schemas.

A `schema` block with nothing in it declares the schema, so a plan on PostgreSQL,
CockroachDB, YugabyteDB or SQL Server creates it when the database lacks it. A plan
never creates the schema the connection resolved, and never drops a schema the
document does not mention.

The `extension.schema` attribute accepts an HCL string template or an exact
one-name schema traversal such as `schema.extensions` or
`schema["Extension Store"]`. A string template may evaluate declared variables;
a direct `var.*` traversal, another object namespace such as `table.*`, and an
over-qualified traversal such as `schema.extensions.extra` are refused instead
of being reinterpreted as schema names.

The two-label form `extension "extensions" "citext" {}` uses its first label
as the installation schema. If the block also carries a `schema` attribute,
that value must resolve exactly to the first label. An explicit empty value is
still present, so `schema = ""` conflicts with a nonempty schema label; on the
one-label form it explicitly selects the target's default schema.

Unsupported schema semantics are rejected with an explicit parse error instead
of being silently dropped from the generated Ptah IR.

### Unknown names: strict on Ptah's own commands, tolerant on the Atlas surface

Whether an unmodeled name is a parse error depends on which surface reads the
file, because the two surfaces answer to different contracts.

**Strict — an unmodeled name is a parse error.** This covers `--schema-file`,
every other path through Ptah's own schema loading, the schema artifact reader,
the Go-annotation exporter's render-then-reparse fidelity check, **and the
native `ptah schema apply`, `ptah schema diff`, `ptah schema inspect` and
`ptah schema plan` commands**. Here the file is read by Ptah's own CLI, an
unmodeled name is almost always a typo, and naming it is more useful than
dropping it. The exporter check is the sharper reason: it re-parses HCL that
Ptah itself rendered, so tolerance there would let a renderer that emits a
misspelled attribute pass unnoticed.

**Tolerant — an unmodeled name is dropped.** This covers the Atlas-compatible
command tree only: `ptah-compat schema apply`, `schema inspect`, `schema diff`,
`schema plan`, `schema plan validate` and `migrate diff` reading a `file://`
HCL source. Those files are written for another tool, which accepts constructs
Ptah does not model and drops them without a word; refusing the whole file where
that tool proceeds makes Ptah a non-starter as a replacement.

The split is the one stokaro/ptah#1016 left open, and it is a split in the
command tree, not in the file format: the same `schema.hcl` is refused by
`ptah schema inspect` and accepted by `ptah-compat schema inspect`.

Measured on the community Atlas binary with `schema inspect -u file://...`,
each time comparing the emitted DDL of a schema carrying the construct against
the same schema with it deleted: a top-level `annotation` block, a table-nested
`annotation` block, an unknown block nested in a `column` or an `index` body, an
`invisible = true` column attribute, and an unknown attribute in the `column`,
`table`, `index`, `schema`, `primary_key`, `foreign_key`, `check`, `enum` and
`view` positions all come back exit 0 with byte-identical DDL. Nonsense controls
(`frobnicate_nonsense`, `zzz_nonsense_attr`, `zzz_nonsense_block`) behave the
same as the real names in every one of those positions, which is what makes this
a general "drop names I do not model" policy rather than support for any
particular name. The tolerance therefore covers every position, not a shortlist.

Both modes read `renamed_from` on table and column blocks. The corresponding
SQL declaration puts `-- atlas:renamed_from old_name` on its own line before
the `CREATE TABLE` statement or column definition. See [HCL schema renames](site/src/content/docs/schema/hcl.md#rename-a-table-or-column).

Three other limits are deliberate.

Tolerance is name-level, never subtree-level. The body of a dropped construct is
still *evaluated*, so `annotation { gql = "Thing" }` is accepted while each of
these is refused, exactly as the community binary refuses them:

| inside a dropped construct | diagnostic |
| --- | --- |
| `ref = not_a_real_identifier` | unknown variable |
| `ref = variable.v` (the root is `var`, never `variable`) | unknown variable |
| `ref = frobnicate_nonsense("a")` | call to unknown function |
| `ref = 1 + "abc"` | invalid operand |
| `ref = 1 + string` | invalid operand |

Tolerance never repairs structure. A construct whose only nested block was
dropped is still incomplete: `partition { type = "HASH"  zzz_nonsense {} }`
fails with `partition requires columns attribute or by blocks`.

The scope a dropped body is evaluated in is *closed*. It holds `string`, `int` and
`bool`, the only bare identifiers measured to resolve inside a dropped body on
every dialect, and a measured function table (`format`, `join`, `jsonencode`,
`lower`, `split`, `title`, `trimspace`, `upper`). From the file it takes `var`,
`local` and the names its top-level `schema` blocks declare, so `ref = var.v` and
`ref = schema.main` resolve. `var.v.nope` and `1 + var.v` on a string variable are
refused, as the community binary refuses them. A reference to any other block does
not resolve:

| inside a dropped construct | community binary | Ptah |
| --- | --- | --- |
| `ref = table.t`, `ref = table.t.column.id` | exit 0 | refused, unknown variable `table` |
| `ref = column.id` inside a table body | exit 0 | refused, unknown variable `column` |
| `ref = attr.name` naming a block nested in the dropped one | exit 0 | refused, unknown variable `attr` |
| a call to a function outside the table above | exit 0 | refused, call to unknown function |

Each of those refuses a file the community binary accepts, which is the safe
direction — it costs a user an error message, where the opposite direction would
load a schema the real tool would have rejected. It is the direction this parser
takes on purpose, because the alternative is to model the file's blocks as
reference roots, and every attempt to do that has had to stand in for something it
could not enumerate, such as an unlabeled block. Each such stand-in turned into an
*accept*-where-the-binary-refuses divergence: `primary_key.nope`, `inner["typo"]`,
`table.t.column` and others, all measured. The names the scope does take from the
file have declared members, so a wrong one is still refused.

`partition` is dialect-split on the community binary and cannot be pinned to one
verdict by a dialect-agnostic parser: `type = HASH` unquoted is exit 1 on MySQL
(`There is no variable named "HASH"`) and exit 0 on PostgreSQL, which models
partitions. `type = "HASH"` quoted is exit 0 on both, and on MySQL the whole
`partition` block is dropped from the emitted DDL. What is dialect-independent,
and is pinned, is that `HASH` is not a reference root: `annotation { ref = HASH }`
is exit 1 on both dialects and here.

Dropping an unknown column attribute changes the DDL Ptah emits, so a
misspelled attribute (`nul = false`, `uniqe = true`) becomes an inert no-op on
the tolerant surface rather than a diagnostic. That is the behavior the
Atlas-compatible surface has to reproduce, and it is the reason the strict
default is kept on Ptah's own commands. Callers that want to say something about
what was dropped can pass `atlashcl.Options.RecordIgnored`, the schema-HCL
counterpart of the atlas.hcl parser's `Config.IgnoredConstructs`.

A dropped name is reported before its body is evaluated, so a file that fails
inside a dropped construct still says which construct was dropped. Without that
order the reader met only the reference diagnostic from the table above -- an
identifier and a position, naming neither the construct nor the fact that it
contributes nothing either way -- and the obvious repair looked like fixing the
reference rather than deleting the block. A nested name also says what held it,
as `block "column" in view`; one at the top level is held by nothing and says
nothing.

## Ptah Go-annotation parity extensions

Ptah accepts the Atlas-compatible subset above and a small set of explicitly
documented extensions. The extensions preserve Go annotation semantics that
the compatible shape cannot represent; they are Ptah syntax and should not be
assumed to work in the Atlas CLI.

```hcl
schema "app" {}

table "users" {
  schema = schema.app
  checks = ["id > 0"]
  custom = "WITHOUT OIDS"

  platform "mysql" {
    override "engine" {
      value = "InnoDB"
    }
  }

  column "status" {
    type = enum_user_status
    enum = ["active", "disabled"]
  }

  column "score" {
    type       = "DOUBLE PRECISION"
    check      = "score >= 0"
    check_name = "users_score_nonnegative"

    platform "mysql" {
      override "type" {
        value = "BIGINT"
      }
    }
  }

  exclude {
    name      = "users_no_overlap"
    using     = "gist"
    elements  = sql("id WITH =")
    condition = sql("id > 0")
    comment   = "No overlapping identifiers"
  }
}

role "app_user" {
  login    = true
  password = "SCRAM-SHA-256$..."
}

function "lookup_user" {
  schema = schema.app
  params = "IN user_id BIGINT, OUT display_value DOUBLE PRECISION"
  return = "DOUBLE PRECISION"
  lang   = "SQL"
  as     = "SELECT user_id::double precision"
}

data {
  table = table.app.users
  keys  = ["id"]
  file  = "users.yaml"
}
```

The `data.file` path is relative to the HCL file, and a path outside the project
is refused. Go annotation export rebases paths that were relative to a Go source
file so the same data file is loaded after migration. Role passwords remain string literals in the exported HCL;
treat those files as sensitive.

### API export metadata

Ptah HCL uses the following quoted-string attributes:

| Attribute | Accepted on | Meaning |
| --- | --- | --- |
| `api_name` | `table`, `column` | Shared OpenAPI, GraphQL, and Protobuf name fallback. |
| `openapi_name` | `table`, `column` | Exact OpenAPI component key on a table or property key on a column. |
| `graphql_name` | `table`, `column` | GraphQL type-name stem on a table or exact field identifier on a column. |
| `proto_name` | `table`, `column` | Protobuf message-name stem on a table or exact lower-snake-case field name on a column. |
| `api_type` | `column` | Contract-only type override shared by all three export targets. |
| `api_expose` | `column` | `read`, `write`, `read-write`, or `none`. |

```hcl
table "billing_invoices" {
  api_name     = "invoices"
  openapi_name = "invoice_documents"
  graphql_name = "invoice_records"
  proto_name   = "invoice_records"

  column "billing_amount_minor" {
    type         = integer
    api_name     = "amount"
    openapi_name = "amount_value"
    graphql_name = "amountMinor"
    proto_name   = "amount_minor"
    api_type     = "TEXT"
    api_expose   = "read"
  }
}
```

The target-specific attribute wins over `api_name`, which wins over the
database identity. GraphQL and Protobuf table values are stems that Ptah
singularizes and PascalCases; their column values are exact field identifiers.
Canonical HCL rendering preserves every attribute above, including through OCI
schema push and pull. Invalid target names, conflicts, and unknown or non-string
attributes fail before output. Strict Atlas CE mode rejects this Ptah extension
rather than silently discarding it. See
[API schema export](site/src/content/docs/schema/export.mdx) for complete
contract semantics and YAML/Go equivalents.

On MySQL and MariaDB, routine blocks accept `deterministic` and `data_access`
(such as `NO_SQL` or `"READS SQL DATA"`). Procedure arguments accept `mode`
(`IN`, `OUT`, or `INOUT`) and `charset`. Use `params` for arguments with a
default. A trigger can name its neighbor with `follows` or `precedes`.
Inspection writes the order with `follows` and warns when HCL omits the
stored `sql_mode`.

`collation` and `collate` name the same setting on a schema, table, or
column. On MySQL, `enforced = false` on a `check` block means `NOT ENFORCED`.
Inspection keeps that attribute. Other targets that support disabling a check
use the disabled state.
A column can declare `default "df_count" { as = 3 }` to name its default
constraint on SQL Server. Ptah fits derived check names to the target's
identifier limit and reserves room for a number when names collide.

Use a literal account name or a `role` reference in `to`, `from`, and
`member_of`. On PostgreSQL, `user "app" {}` declares a role with login
enabled by default. It takes the same attributes and memberships as
`role`. Use `user.app` to refer to that declaration in the same file.

When Go annotations omit the constraint name, HCL export leaves a `check`
block unlabeled and uses `foreign_key ""` for an unnamed foreign key.
If rendering the document again changes its text, export reports the first
line that differs.

Function, view, materialized-view, and trigger bodies remain raw SQL strings.
Go annotation export emits them as opaque HCL text and reports a warning for
each body because Ptah does not structurally parse dialect-specific SQL
sub-languages. These warnings block `--cleanup-go-annotations`, so destructive
cleanup cannot discard the only source while structural completeness remains
unproven. Export without cleanup, review the emitted bodies, remove all Ptah
schema annotations manually in one change, and switch the project to the HCL
source. Do not rerun export after manual removal starts; an export with no
annotations or no exportable HCL object fails without replacing an existing HCL
file.

Table features in HCL export stay attached by database schema and table name.
Changing the Go struct name does not change their placement.

Cleanup also verifies every recognized standalone annotation against the Go AST
and the parsed schema before publishing HCL. A directive in an unsupported
location, such as a role annotation attached to a constant, or a file-scoped RLS
directive that did not produce an RLS object makes cleanup fail with the source
file and line. Near-prefix comments such as `//ptah:schema:tableau` are not Ptah
directives and remain untouched. Move a recognized directive to one of the
placements listed in the Go annotation reference or remove it explicitly after
review; cleanup never guesses whether ignored text is disposable.

## Minimal Example

```hcl
schema "main" {}

table "users" {
  schema = schema.main

  column "id" {
    type = int
  }

  column "email" {
    type = varchar(255)
    null = false
  }

  column "bio" {
    type = text
  }

  primary_key {
    columns = [column.id]
  }

  index "idx_users_email" {
    unique = true
    columns = [column.email]
  }

  index "idx_users_bio" {
    type = FULLTEXT
    parser = ngram
    columns = [column.bio]
  }
}
```

## PostgreSQL Primary Key Include Example

```hcl
table "users" {
  column "id" {
    type = int
  }

  column "covering" {
    type = int
  }

  primary_key {
    columns = [column.id]
    include = [column.covering]
  }
}
```

## PostgreSQL Index Include Example

```hcl
table "users" {
  column "name" {
    type = text
  }

  column "active" {
    type = bool
  }

  index "idx_users_name" {
    columns = [column.name]
    include = [column.active]
  }
}
```

## PostgreSQL BRIN Storage Parameter Example

```hcl
table "users" {
  column "c" {
    type = int
  }

  index "idx_users_c" {
    type = BRIN
    columns = [column.c]
    page_per_range = 2
  }
}
```

## PostgreSQL NULLS NOT DISTINCT Example

```hcl
table "users" {
  column "c" {
    type = int
  }

  index "users_c_idx" {
    unique = true
    columns = [column.c]
    nulls_distinct = false
  }

  unique "users_c_key" {
    columns = [column.c]
    include = [column.covering]
    nulls_distinct = false
  }

  column "covering" {
    type = int
  }
}
```

## Foreign Key Example

```hcl
table "users" {
  column "id" {
    type = int
  }

  primary_key {
    columns = [column.id]
  }
}

table "posts" {
  column "id" {
    type = int
  }

  column "owner_id" {
    type = int
    null = true
  }
  column "slug" {
    type = text
    as = "lower(name)"
  }
  column "name_key" {
    type = text
    as {
      expr = "lower(name)"
      type = STORED
    }
  }

  foreign_key "owner_id" {
    columns = [column.owner_id]
    ref_columns = [table.users.column.id]
    on_delete = SET_NULL
  }
}
```

Each named foreign key is retained when several keys use the same local column.

## PostgreSQL Identity Columns

Atlas-style `identity` blocks map to PostgreSQL `GENERATED ... AS IDENTITY`
columns:

```hcl
table "users" {
  column "id" {
    type = int
    null = false
    identity {
      generated = BY_DEFAULT
      start = 10
      increment = 5
    }
  }
}
```

`generated` accepts `ALWAYS` or `BY_DEFAULT`. When omitted, Ptah follows
PostgreSQL and Atlas defaults and renders `BY DEFAULT`. The identity block
supports `start`, `increment`, and an `options` string for raw sequence options
(rendered inside `GENERATED ... AS IDENTITY (...)`). Other identity block
attributes are rejected instead of being silently dropped.

## SQL Server and Oracle settings

For SQL Server, `seed` names the identity start. Do not set both `seed`
and `start`. A view with `schema_bound = true` uses `SCHEMABINDING`.
For SQL Server indexes use `type = COLUMNSTORE`, `XML` or `SPATIAL`.
Omit `columns` for a clustered columnstore. A table `fulltext` block
uses `columns`, `primary_key = true` or `unique_key = index.name`, and
optionally `catalog = fulltext_catalog.name`.
`type_alias` declares a scalar type with `schema`, `type` and `null`.
`type_table` declares a table type with `column` blocks and an optional
`primary_key`. A SQL Server table can set `memory_optimized = true`
or `graph = NODE` or `EDGE`. For temporal tables, use `generated_always`
on the period columns and `period` and `system_versioned` on the table.
Both command trees refuse settings they cannot preserve, including
`fill_factor` on SQL Server and `bitmap`,
`reversed` and `validated` on Oracle indexes or keys.

## Oracle Identity Columns

With the Oracle dialect, an empty `identity {}` block renders
`GENERATED ALWAYS AS IDENTITY`. To allow explicit values, set
`generated = BY_DEFAULT`. Ptah refuses the `on_null` attribute in both the
native and compatibility commands.

## PostgreSQL Schema Objects

Ptah accepts the Atlas-style HCL object blocks that map to its current
`schemamodel.Database` IR. These blocks are primarily useful with
PostgreSQL-family rendering.

```hcl
schema "public" {}
schema "extensions" {}

extension "pg_trgm" {
  schema        = schema.extensions
  if_not_exists = true
  version       = "1.6"
  comment       = "trigram search"
}

sequence "order_number_seq" {
  schema    = schema.public
  type      = bigint
  start     = 1000
  increment = 1
  cache     = 10
  cycle     = false
}

domain "email" {
  schema     = schema.public
  type       = text
  null       = false
  check      = "VALUE ~ '@'"
  check_name = "email_has_at"
}

composite "address" {
  schema = schema.public
  field "street" {
    type = text
  }
  field "zip" {
    type = integer
  }
}

range "floatrange" {
  schema       = schema.public
  subtype      = float8
  subtype_diff = float8mi
}

role "app_user" {
  login   = true
  inherit = true
  comment = "application role"
}

table "users" {
  schema = schema.public

  column "id" {
    type = int
  }

  row_security {
    enabled  = true
    enforced = true
    comment  = "tenant isolation"
  }
}

function "get_current_tenant" {
  schema     = schema.public
  lang       = SQL
  return     = text
  security   = INVOKER
  volatility = STABLE
  as         = "SELECT current_setting('app.tenant_id', true)"
}

procedure "reap_sessions" {
  schema     = schema.public
  lang       = "plpgsql"
  security   = INVOKER
  volatility = VOLATILE
  as         = "BEGIN DELETE FROM sessions WHERE expires_at < now(); END;"
}

view "active_users" {
  schema  = schema.public
  as      = "SELECT id FROM users WHERE deleted_at IS NULL"
  comment = "active users"
}

materialized "user_stats" {
  schema = schema.public
  as     = "SELECT count(*) FROM users"
}

trigger "users_set_updated_at" {
  on = table.users
  before {
    update = true
  }
  for = ROW
  as  = "NEW.updated_at = now(); RETURN NEW;"
}

policy "users_tenant_policy" {
  on    = table.users
  as    = RESTRICTIVE
  for   = SELECT
  to    = [role.app_user]
  using = "get_current_tenant() IS NOT NULL"
}

permission {
  to         = role.app_user
  for        = table.users
  privileges = [SELECT, INSERT]
  grantable  = true
}

permission {
  to         = PUBLIC
  for        = schema.public
  privileges = [USAGE]
}
```

Ptah intentionally supports the subset it can round-trip through its IR. For
example, a view column's `type` and permission targets other than `table`,
`schema`, or `sequence` are rejected instead of being accepted and dropped.
Function arguments are accepted as Atlas `arg` blocks. Ptah also accepts a raw
`params` string and rejects a function that mixes the two representations.
A domain's `check_name` names its `check` constraint and needs `check`;
leaving it out, or writing `<domain>_check`, leaves the name to PostgreSQL.
A domain with several constraints takes a `check "<name>" { expr = "..." }`
block for each.

Some PostgreSQL object blocks documented by Atlas are gated by Atlas plans at
runtime. Ptah can still preserve their HCL shape for schema input/export; this
does not imply that every Atlas CLI command will apply those objects in Atlas
OSS.

## Current Limitations

The HCL schema frontend is intentionally conservative. It does not yet model
Atlas features that Ptah cannot represent without losing semantics, including:

- grantor metadata
- function options outside Ptah's current IR, such as argument defaults.
  Routine configuration
  settings are not in this list: the IR carries them and this frontend reads
  them from `set`. The attribute name `config_params` is refused, like any other
  name the block does not define
- view and materialized-view column types, which the server derives
- trigger `update_of` column lists, `referencing`, `when`, constraint, and
  deferrable metadata, and arguments passed to a trigger function
- permission targets other than schema, table, and sequence
- HCL objects outside direct schema definitions, such as realms and other
  dialect-specific object types

Inspection records omitted triggers and indexes on materialized views in
`ptah:not-described` header comments. Each record names the owning relation
and the object so applying the document can keep the live definition.

A top-level `env` block is refused. It marks the file as an `atlas.hcl` project
file rather than a schema file, and a project file holds no schema objects, so
reading one as a schema would produce an empty desired state and plan to drop
every table the real schema defines. The error names the offending block and its
position. Only a top-level `env` block is treated this way: an `env` attribute is
untouched, and a nested `env` block keeps reporting the surrounding object's own
error. Command-level `atlas.hcl` project config support is documented in
[Atlas Project Config](atlas_project_config.md).

One document declares each object once. A document that declares the same
object twice is refused, naming the kind and the object, because the second
declaration would otherwise be folded into the first and the run would report
success on a document PostgreSQL refuses. Identity is the object's own: `users`
and `Users` are two tables, one table name in two schemas is two tables, and an
index, constraint or foreign key name belongs to its table.

Which kinds refuse is decided by one measured rule: a repeat is refused where
the Atlas community CLI refuses the same document. That is `table`, `column`,
`index`, a named `check` or `constraint`, `foreign_key` (both the single-column
form written onto a column and the multi-column form written as a table
constraint), `enum`, `sequence`, `domain`, `composite`, `range`, `extension`
and `trigger`.

Two `policy` blocks that declare one policy are refused too, naming both
blocks. `users` and `public.users` name one table there, so the two spellings
collide. Merging would keep whichever came last, so this refusal holds whatever
the variables below say. The same goes for two `row_security` blocks of one
table that ask for different switches. A repeat that asks for the same switches
is read once.

Repeats that CLI reads at exit 0 are read at exit 0 here too: `view`,
`materialized` and `role`, whose blocks it drops unread, and `unique`,
`primary_key`, `row_security` and `variable`, which it merges. Setting
`PTAH_HCL_STRICT_REDECLARATIONS=1` refuses a repeated `view`, `materialized`,
`role` or `unique` as well, which is the rule an HCL schema *directory* already
applies across its files.

Four blocks are exempt under every setting: a repeated `schema` block, because a
directory of HCL files is read as one document and its files each open with the
same one; `function`, whose identity in PostgreSQL includes its argument types so
two blocks sharing a name can be two overloads; `permission`, which renders a
GRANT the engine accepts twice; and `data`, which declares no database object.

Setting `PTAH_HCL_MERGE_REDECLARATIONS=1` restores the merge for every kind
in the refused list above. Two `extension` blocks merge only when they are
equal; two that differ are refused, naming the extension, because keeping one
would drop the other's version, schema or comment.

An `enum` block accepts one or two labels. `enum "public" "mood"` names the
schema and then the enum, exactly as `table` does, and is the spelling the Atlas
community CLI's own inspect writes when one enum name exists in more than one
schema. By default two enums sharing a bare name are one object however they are
spelled, because that CLI keys enums by their bare name and answers
`duplicate enum "mood"`. Setting `PTAH_HCL_SCHEMA_SCOPED_ENUMS=1` keys them by
their qualified name, which is what `public.mood` and `other.mood` are, and is
the setting under which Ptah reads its own inspect output for such a database
back.

For identifiers with spaces or punctuation, use a bracket reference such as
`enum["order-status"]` or `enum["my schema"]["order-status"]`. Inspection
writes this form for names outside the ASCII identifier set. Inspection also
uses `sql("bigint unsigned")` for a MySQL or MariaDB type that is not an HCL
expression, and `sql("integer")` for a named PostgreSQL routine argument.
Unnamed arguments stay in the `params` string.

Only blocks belong at the top level. Native commands reject a stray attribute
at its source position. The compatibility reader evaluates the expression
and warns about the ignored attribute. An invalid expression still fails.

HCL files in one schema directory share `variable` and `locals` declarations.
A local can read a later declaration, even through `try` or `can`. Ptah
reports dependency cycles and duplicate names. A genuinely missing reference
can still select a fallback.

A top-level `variable` block requires a supported `type` and may declare a
`default` and `description`. `var.name` references are evaluated, and repeatable
`--var name=value` values override defaults. A required variable with no value
is refused as `missing value for required variable "name"`.

`--var` supplies values to whichever file declares the variable. One flag names
a value, and the file that needs it may be the `atlas.hcl` an `--env` selects or
the schema file `--schema-file` names, so both evaluators read the same
resolution rather than each carrying its own. Every native command that
registers `--var` and reads a schema file honors it, among them `ptah schema
render`, `ptah schema inspect`, `ptah schema diff`, `ptah schema plan`,
`ptah viz`, `ptah schema push` and `ptah migrations generate`. To read the
selected project's source with `schema compare`, `schema render` or either
migration command, pass `--env NAME --schema-file env://src`.
The native commands also read
`PTAH_VAR` when you omit `--var`.

## PostgreSQL Database Objects

For an event trigger, `execute` names a function returning `event_trigger`.
A foreign table and a user mapping refer to the same server. Configure
private options outside the schema. A collation can name an ICU locale.
A cast can use `INOUT`, `BINARY` or a function that takes the source type.

```hcl
event_trigger "audit" {
  on      = ddl_command_start
  tags    = ["CREATE TABLE"]
  execute = function.audit_ddl
}
server "files" {
  fdw = extension.file_fdw
}
user_mapping "public" {
  server = server.files
}
foreign_table "events" {
  server  = server.files
  options = { filename = "/dev/null" }
  column "message" {
    type = text
  }
}
collation "ci" {
  provider      = icu
  locale        = "und-u-ks-level2"
  deterministic = false
}
cast "color" {
  target = text
  method = INOUT
}
```

Declare the extension, trigger function and source type in the same schema
or supply them on the target. For the SQL declarations and dev database
limits, see the [PostgreSQL guide](site/src/content/docs/databases/postgresql.md).
