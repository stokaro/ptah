---
title: Enforce naming and complexity conventions
description: Check every name a migration introduces against the project's patterns, and limit how complex a function, procedure or trigger body may grow.
type: how-to
audience:
  - "database-engineer"
  - "ci-operator"
readerQuestion: "How do I make migrations lint enforce our naming convention and limit the complexity of SQL routines?"
goal: "State the project's naming and routine complexity conventions and have lint enforce them."
sourceOfTruth:
  - "migration/lint"
  - "internal/routinecomplexity"
generated: false
overlaps: []
disposition: keep
---

The `naming` and `complexity` sections of `.ptah-lint.yaml` turn on rules that
are silent without them, because the convention is the project's to state.
Prerequisites: a migration directory and a lint policy file (see
[Lint and gate unsafe SQL](../lint/)).

## Enforce a naming convention

A `naming` section makes the naming rules, such as `naming/table-name`, check every
name a migration introduces against the patterns the project chooses: a schema or table it
creates or renames to, a column it declares, adds or renames to, an index or
unique key it names, and a foreign key or check constraint it names. Without
the section the rules stay silent, because the convention is the project's to
state.

```yaml
naming:
  match: '^[a-z][a-z0-9_]*$'
  message: use lower snake case
  severity: error
  index:
    match: '^idx_[a-z0-9_]+$'
    message: prefix an index with idx_
  foreign-key:
    match: '^fk_[a-z0-9_]+$'
```

- `match` is a Go regular expression every kind of name must satisfy. Anchor
  it: `^[a-z_]+$` is a convention, `[a-z]` accepts any name with a letter in
  it. Quoting is stripped before the match, so `"Users"` is judged as `Users`.
- `schema`, `table`, `column`, `index`, `foreign-key` and `check` each take a
  `match` and `message` of their own, which replace the shared ones for that
  kind. A kind with no pattern from either place is not checked. A unique or
  primary key constraint counts as an index, as it does for Atlas.
- `message` is appended to each finding. `severity` is the level the six
  findings report at, `warning` by default; a `rules` entry for one of the
  codes still wins, so `rules: { naming/column-name: { severity: info } }` softens columns
  alone.
- A rename checks the new name. The rules also check inline constraint
  names, each column in an `ADD` list, and full-text and clustered indexes.
- A pattern that does not compile, a kind block without a `match`, and a
  section with no pattern at all fail config parsing, so a naming block never
  reads as a convention enforced while checking nothing.

The same convention in `atlas.hcl`, where it is the Atlas naming analyzer's
block and reaches the same rules; `error = true` is the block's severity
switch:

```hcl
env "local" {
  lint {
    naming {
      error   = true
      match   = "^[a-z][a-z0-9_]*$"
      message = "use lower snake case"
      index {
        match   = "^idx_[a-z0-9_]+$"
        message = "prefix an index with idx_"
      }
      foreign_key {
        match = "^fk_[a-z0-9_]+$"
      }
    }
  }
}
```

The block applies under `--env local`. A `.ptah-lint.yaml` `naming` section
takes precedence over it, the way `rules` entries do.

## Limit routine complexity

A `complexity` section sets the most each measure of a function, procedure or
trigger function body may reach. Each limit turns on the rule named for it;
a measure without a limit is not checked, and without the section no rule
runs.

```yaml
complexity:
  control-flow: 10
  nesting-depth: 3
  statement-count: 40
  parameter-count: 6
```

- `control-flow` limits `complexity/control-flow`: one, plus one for each IF
  and ELSIF condition, each WHEN of a CASE statement or of an exception
  section, and each loop.
- `nesting-depth` limits `complexity/nesting-depth`: how many of those
  statements one statement sits inside. A block that only groups statements
  adds none.
- `statement-count` limits `complexity/statement-count`: every statement of the
  body, wherever it is nested. A control statement counts as one, and in
  PL/pgSQL so do the DECLARE section and an EXCEPTION section.
- `parameter-count` limits `complexity/parameter-count`.

A comment, a string and the text an `EXECUTE` runs are never counted as
control flow. A routine the directory defines for the first time is reported
when a measure is above its limit. A routine an earlier migration already
defines is reported only when a measure above its limit grew, compared with
the last earlier definition in the order the migrator runs the files; the
finding names that file and its value. The findings are warnings by default,
and a `rules` entry sets their severity, as for any rule.

PostgreSQL overloads are matched by schema and input types. Changing a
parameter name or writing an equivalent type alias keeps the comparison
with the earlier definition. The rules read trigger functions, SQL Server
`ALTER` and `CREATE OR ALTER` definitions and MySQL and MariaDB routines
that specify a `DEFINER`.

PL/pgSQL is measured in full. A MySQL, MariaDB or SQL Server body is measured
when it holds no IF, CASE, loop or handler, because Ptah does not split those
statements in these languages. Every body that is not measured is reported
under `coverage/unmeasured-routine` at `info`: a body in another language,
such as `LANGUAGE sql`, a statement Ptah could not split, a routine the parser
could not read, and a trigger whose body is written inside `CREATE TRIGGER`.
The rules read the body, so a run needs `--dialect`, a `dialect` key or a dev
URL; without one the run names them as missing that input. A limit below the
measure's smallest value, and a section with no limit, fail config parsing.

`ptah-compat migrate lint` reads the same section from `.ptah-lint.yaml`. No
Atlas check maps these rules, so it reports their findings under the Ptah
rule names, and `PTAH_ATLAS_STRICT_COMPAT=1` leaves them out.

## Next steps

- [Lint and gate unsafe SQL](../lint/) sets the rest of the policy, and the
  gate that carries an `error` finding into `ptah migrations up`.
- [Lint rules](../../reference/lint-rules/) lists every rule by name.
