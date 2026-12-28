# PostgreSQL User-Defined Types with Ptah

Ptah supports three PostgreSQL user-defined type objects as first-class, annotation-driven schema elements: **domains**, **composite types**, and **range types**. Each flows through the full generate / compare / migrate / rollback / introspect lifecycle.

These are PostgreSQL features Atlas keeps out of its open-source core (they exist only in the proprietary "Pro" build). Ptah provides them as open (MIT), local, no-account, embeddable capabilities — see epic [#654](https://github.com/stokaro/ptah/issues/654).

These are PostgreSQL types. A declaration without `dialects`, an SQL file or an HCL document read for a PostgreSQL-family target or for no target, and a PostgreSQL catalog read produce them, and a plan for another target refuses them. Oracle has domains, from Oracle 23 on, and object types too, which a declaration scoped with `dialects="oracle"` and an Oracle document declare and a separate Oracle owner plans; see the Oracle database page. A domain or composite type declared for a target that has neither, such as MySQL, is refused when it is read.

## Domains

A domain is a base type with optional `COLLATE`, `NOT NULL`, `DEFAULT`, and `CHECK` clauses.

```go
//ptah:schema:domain name="email" type="TEXT" not_null="true" check="VALUE ~ '@'"
type EmailDomain struct{}
```

Renders `CREATE DOMAIN "email" AS TEXT NOT NULL CHECK (VALUE ~ '@');`.

| Attribute | Description |
| --- | --- |
| `name` | Domain name (required) |
| `schema` | Target schema/namespace |
| `type` | Underlying base data type (required) |
| `collate` | Collation of the values, as the catalog names it, such as `C` |
| `not_null` | `true` to add `NOT NULL` |
| `default` | Literal `DEFAULT` value |
| `default_expr` | `DEFAULT` expression |
| `check` | `CHECK` expression (uses `VALUE`) |
| `check_name` | Name of the `CHECK` constraint; needs `check` |
| `checks` | `name:(expression)` list, for a domain with several `CHECK` constraints |
| `comment` | Optional comment |

> Round-trip and reconciliation notes:
> - Base types are canonicalized before comparison (`VARCHAR(n)` ↔ `character varying(n)`, `float8` ↔ `double precision`, `int4` ↔ `integer`, etc.), so a domain over any spelling round-trips cleanly.
> - `check` and `default`/`default_expr` are compared through the server. PostgreSQL rewrites both on read-back (adding parentheses and `::casts`), so against a live database Ptah asks the server to normalize the declaration and compares that with what the catalog holds. The constraints are compared one by one: one the declaration does not state plans `ALTER DOMAIN ... DROP CONSTRAINT`, and one the domain does not hold plans `ADD CONSTRAINT ... CHECK`, which names it so the rollback can drop it. A changed `DEFAULT` plans `ALTER DOMAIN ... SET DEFAULT`. A declaration that states no `CHECK` or no default does not remove what the database holds.
> - The server refuses to normalize an expression that names what is not there yet, such as a function the same plan creates. The catalog cannot hold it, so the change is planned after the function. A server that answers nothing, because the role may not create a temporary domain, leaves the domain undecided, and the run says so. A comparison with no server to ask compares the text of neither, and still plans one that the domain does not have at all.
> - A `CHECK` keeps the name it is declared with: `check_name` or `checks` in a Go annotation, `check_name` or the label of a `check` block in an HCL `domain` block, and `CONSTRAINT <name> CHECK` in a SQL file, as `pg_dump` writes it. The creation writes the name, and another name in the catalog plans the drop and an `ADD CONSTRAINT` under the declared one. `<domain>_check`, the name the server assigns, reads as none in every format. A read of the database keeps the name too, so a down migration that creates the domain again writes it, and `ptah db read` writes it to Go and HCL. The server's own name is left out of both, since the server gives it again. A name without a `CHECK` is refused. An Oracle domain keeps no `CHECK` name, so `check_name` on one is refused.
> - `default` is the value itself, and Ptah quotes it when it writes SQL; `default_expr` is SQL, written as it is. A SQL schema file's `DEFAULT 'ab'` reads as the value `ab`, in any spelling of the string PostgreSQL reads, and any other default (`42`, `now()`, `'ab'::text`) reads as SQL. `DEFAULT NULL` is no default, which is what PostgreSQL stores for it.
> - Changing a domain's nullability uses `ALTER DOMAIN ... SET NOT NULL` or `ALTER DOMAIN ... DROP NOT NULL`. Columns using the domain keep their type.
> - There is no in-place `ALTER` for a base-type or a collation change, so a genuine `type` or `collate` modification is emitted as a **non-`CASCADE`** drop + recreate. PostgreSQL drops no type a column has, so Ptah refuses such a plan before it runs, naming the domain, the clause that changes and the columns. A declaration without `collate` does not remove the one the database holds, and the run says that it keeps the clause.

## Composite types

A composite type is a structured set of named fields, usable as a column type.

```go
//ptah:schema:composite name="address" fields="street:TEXT,city:TEXT,zip:INTEGER"
type AddressType struct{}
```

Renders `CREATE TYPE "address" AS ("street" TEXT, "city" TEXT, "zip" INTEGER);`.

| Attribute | Description |
| --- | --- |
| `name` | Composite type name (required) |
| `schema` | Target schema/namespace |
| `fields` | Comma-separated `name:type` list (required); a type may end in `COLLATE` and a collation, as in `street:text COLLATE "C"` |
| `comment` | Optional comment |

## Range types

A range type describes a range of values over an ordered subtype.

```go
//ptah:schema:range name="floatrange" subtype="float8" subtype_diff="float8mi"
type FloatRange struct{}
```

Renders `CREATE TYPE "floatrange" AS RANGE (SUBTYPE = float8, SUBTYPE_DIFF = float8mi);`.

| Attribute | Description |
| --- | --- |
| `name` | Range type name (required) |
| `schema` | Target schema/namespace |
| `subtype` | Element subtype (required) |
| `subtype_opclass` | Operator class for the subtype |
| `collation` | Collation for the subtype |
| `canonical` | Canonicalization function |
| `subtype_diff` | Subtype difference function |
| `multirange_type_name` | Name of the multirange type PostgreSQL 14 and later create beside the range type |
| `comment` | Optional comment |

Ptah matches ranges by schema and name. It compares the subtype and any
optional attributes the declaration sets or clears. A comment-only change
uses `COMMENT ON TYPE`. Other changes, including a different subtype, require
`DROP TYPE` and `CREATE TYPE`. Move dependent columns to another type first.

## Extension-owned types

Reading a PostgreSQL database describes only the enums, domains, composite types
and range types the user declared. One that an extension owns is left to the
extension, for the same reason extension-owned functions always have been: it
is created by `CREATE EXTENSION` and cannot be created or dropped
independently.

Describing one made the description declare a type the extension already
creates, and replaying such a description failed — measured on PostgreSQL
17.10 against `CREATE EXTENSION lo`, which supplies the domain `lo`:

```text
ERROR: type "lo" already exists (SQLSTATE 42710)
SQL: CREATE DOMAIN "lo" AS oid;
```

Ownership is read from `pg_depend` (`deptype = 'e'`) rather than from the type
name, so a type of your own named closely after an extension's — `lo_own`
beside `lo` — is still described in full.

## Ordering

Ptah emits user-defined types after extensions and enums but before tables, so table columns can reference them. Within the group the order is derived from what each definition names rather than fixed by kind: a domain over a composite waits for the composite, and a composite whose field is a domain waits for the domain. Both directions occur, so no fixed order of kinds serves them — `domains → ranges → composites` emitted `CREATE DOMAIN d_comp AS addr` ahead of `CREATE TYPE addr`, and PostgreSQL has no forward declaration for a type. A reference the plan does not create, such as a built-in type or a type the database already has, adds no ordering constraint, and a cycle — which PostgreSQL refuses to create anyway — falls back to declaration order rather than dropping a type from the plan.

Enums are emitted ahead of the whole group and take no part in the ordering, because an enum names no other user-defined type.

A domain or composite that changed is dropped and recreated. The drops are ordered by what the **database currently holds**, not by the target definitions the creations follow. A `DROP` executes against the schema as it stands, so the only reference that can block it is one that schema still carries: the deliberately non-`CASCADE` drop of a composite fails while a domain there still names it, so that domain goes first.

The two orders are the same when a reference survives the change, and they are not when the change is what moves it. Reconciling a database holding `CREATE TYPE cc AS (f integer)` with `CREATE DOMAIN dd AS cc` over it against a target of `CREATE DOMAIN dd AS integer` with `CREATE TYPE cc AS (f dd)` drops `dd` before `cc` and then creates `dd` before `cc` — the reverse of one another in name only. That is not a conflict: only the current schema can refuse a `DROP`, and only the target schema describes what is being built.

Removals of types that are gone from the target schema run after tables, and `DROP TYPE` / `DROP DOMAIN` are classified as destructive by the safety gate.
