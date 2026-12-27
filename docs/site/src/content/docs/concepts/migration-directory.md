---
title: The migration directory
description: The file layout, integrity file, revision table, and directory formats behind Ptah's versioned workflow.
type: concept
audience:
  - "all-users"
readerQuestion: "How does Ptah model the migration directory?"
goal: "Explain Ptah's model for the migration directory."
sourceOfTruth:
  - "migration/migrationfile"
  - "migration/migrator"
generated: false
overlaps: []
disposition: keep
---

A migration directory is versioned schema history as files: every change is an
ordered pair of files that lives in your repository, sealed by an
integrity file, while each target database records which versions it has
applied. The directory says what *can* run; the database says what *has* run;
everything the versioned workflow does is derived from the difference.

## How Ptah models it

A native migration directory holds one pair per version plus the integrity
file:

```text
1785255952_init.up.sql
1785255952_init.down.sql
1785255953_add_posts.up.sql
1785255953_add_posts.down.sql
ptah.sum
```

- **Versions order execution.** Generated and manually created migrations use
  a timestamp; imported migrations keep their source tool's versions.
- **Every version has both directions.** Ptah refuses to register a directory
  with a missing up or down half — rollback support is part of the migration
  contract, not an optional extra.
- **`ptah.sum` is the integrity file**: a hash of the directory and every
  migration file, committed alongside them, so out-of-band edits are detected
  before they are applied.
- **A checkpoint** is a special pair carrying a `.checkpoint` marker that
  fresh databases bootstrap from instead of replaying all of history — see
  [Checkpoints](../../versioned/checkpoints/). Atlas-format directories mark
  checkpoints with an `-- atlas:checkpoint` directive in the leading comment
  block instead, with the same bootstrap-or-skip semantics.
- **A repeatable migration** is a single file, `R__<identity>.sql`, with no
  version and no down half. `ptah migrations up` runs it after the versioned
  migrations and again whenever its content changes, and records it in a table
  of its own beside the revision table — see
  [Repeatable migrations](../../versioned/repeatable/). Only the native format
  has them; an Atlas directory reads the same name as the one-time version `R`,
  which runs over the Atlas revision table (`--revision-format atlas`).
- **A file may start with a UTF-8 byte order mark** (the bytes `EF BB BF`).
  Ptah removes that one mark before it reads the directives, lints the file
  and runs the SQL, so a directive on the first line still applies. A mark
  anywhere else is part of the SQL. `ptah.sum`, `atlas.sum` and the digest of
  a repeatable migration hash the file as it is on disk, mark included, as
  Atlas does for `atlas.sum`. The revision row of a migration in a directory
  without `atlas.sum` hashes the SQL that ran, without the mark.

A file is SQL unless the engine has a migration format of its own. An engine
without SQL, such as a document database, declares its formats through its
provider by file-name extension, as in `1785255954_add_users.up.mongodb.json`.
`ptah.sum` hashes such a file byte for byte, and the provider splits it into
the units the engine runs. A migration-shaped file in a format the engine does
not declare refuses the directory by name, as does a near miss such as
`1785255954_add_users.UP.mongodb.json`; a leftover copy such as
`1785255954_add_users.up.sql.orig` is ignored. A SQL engine refuses
`1_seed.up.csv` too.
[Migrations in the engine's own format](../../extend/executable-providers/#migrations-in-the-engines-own-format)
gives the full rules, and how lint and the data-safety gate treat such a file.

Applied versions are recorded in a **revision table** in the target database
(`schema_migrations` by default). Pending work is the set of directory
versions not present in that table, so a migration merged below the current
version is still detected; how it is treated is an execution-order policy on
[Apply migrations](../../versioned/apply/).

When comparing the schema, `schema compare` and `schema drift` use the
project's `migration.revisions_table` and `migration.revision_format`
to recognize Ptah's own history. For `migrations baseline`, pass the
matching `--migrations-table` or `--revision-format` when you check
against Go entities. A history table that belongs to another tool is
still an ordinary table in the comparison unless you exclude it.

## Directory formats

Ptah reads its native split-file layout and supported Atlas-format
directories. Format detection is automatic; pass `--dir-format atlas` (or
`ptah`) when auto-detection should not guess:

```bash
ptah migrations validate --dir ./migrations --dir-format atlas
```

A directory is read whole. A SQL file at its top level that the format does
not read refuses the directory, and the refusal names the file: `notes.sql`
beside Ptah migrations, `v2_b.sql` beside `1_a.sql` under detection, or
`3_c.SQL`. A Ptah file name is case-sensitive, so `0000000002_b.UP.sql` is
such a file too. A run that left such a file out would never apply it and
would report the directory applied. Every command that reads the directory
refuses it, `migrations ls` and `migrations hash` included, so a listing or a
sum never describes a directory a run refuses. `ptah migrations lint` reports
the file under `file-form/refused-file` at error severity and exits 1. With `--dev-url` it
reports the same finding and replays nothing, since a run would not start. A
file one level down belongs to another directory, such as a template a
migration includes, and is left alone.

Two files for one direction of one version are refused the same way, naming
both: `0000000002_a.up.sql` beside `0000000002_b.up.sql`, or a
`.checkpoint.up.sql` beside an ordinary up file of its version. A run that
kept one would never apply the other, and nothing in the directory says which
one the author meant. `ptah migrations lint` reports each of the files under
`file-form/refused-file`. An Atlas-format directory with two such files is refused when a
command loads its migrations, as `duplicate Atlas up migration for version
...`. Lint does not report that case, because an Atlas revision's identity is
known only once the migrations load.

Atlas-format directories use `atlas.sum` as their integrity file and can be
tracked with Atlas revision-table metadata (`--revision-format atlas`). On
PostgreSQL, through a URL that sets no `search_path`, that table lives in the
`atlas_schema_revisions` schema, where Atlas reads it, unless
`--migrations-schema` names another. A table of that name in the connection's
schema is then refused rather than read as an empty history, because reading
it as empty would apply the whole directory again. The
Atlas-compatible command surface — the `ptah-compat` drop-in binary — operates
on the same directories through its `migrate ...` commands; see the
[Atlas compatibility overview](../../atlas/overview/).

An Atlas file keeps its version as the file name spells it. `001_init.sql` is
recorded as `001` in an Atlas revision table, which is what Atlas writes, and
Atlas compares versions as text. The files of an Atlas directory run in
file-name order, compared byte for byte, so `10_b.sql` runs before `9_a.sql`.
Name the files so that this order is the order you want, for example with a
fixed-width number or a timestamp.

A version does not have to be a number: `v1_x.sql` is version `v1`. A
directory that holds such a version runs over the Atlas revision table
(`--revision-format atlas`), which records the version as text. A native
revision table stores numbers, and each row is matched to the file that
carries the number, so it refuses that directory. `R__view.sql` is such a
version, `R`, and so is `V1__init.sql`, `V1`. `ptah migrations lint` reports
every such file under `file-form/refused-file`. It reads the revision table a run uses from
`--revision-format`, `migration.revision_format` or `PTAH_REVISION_FORMAT`,
and reports nothing for the Atlas table.

Commands name such a file by the version it spells, `--to-version v1` and
`--version 00` included. A
migration tag records a number, so `--to-tag` is refused over such a directory,
and `ptah migrations checkpoint` refuses a version whose file name would sort
before an existing file, since the checkpoint would then run before a migration
it squashes. A directory that spells one number two ways, such as `1_a.sql` beside `001_b.sql`, is refused: the two
files would tie in numeric order. See
[Compatibility differences](../../atlas/retained-divergences/#one-version-spelled-two-ways).

## Stable local snapshots

Native `migrations up`, `migrations down`, `migrations status`,
`migrations set`, `migrations ls`, `migrations show`, and `lint`, plus
Atlas-compatible `migrate apply`, `migrate down`, `migrate status`,
`migrate set`, `migrate ls`, `migrate show`, and `migrate lint`, open a
local migration directory through a rooted handle and capture an immutable
in-memory snapshot before connecting to a database. `ls` and `show` never
connect to one at all: the directory is the whole of what they answer from. Their reports and rollback
verification reuse that snapshot. It contains migration SQL,
`.ptah-lint.yaml`, `ptah.sum`, and `atlas.sum`; unrelated files are excluded.

The snapshot is also what the integrity gate reads. On `migrate apply`,
`migrate status`, and `migrate set` the captured `atlas.sum` is verified
immediately after capture and before the database connection, so all three
refuse a directory that carries no integrity file or whose integrity file is
stale ([#974](https://github.com/stokaro/ptah/issues/974)). Verifying the
snapshot rather than the live directory is what makes the check and the work it
guards read the same bytes.

Relative CLI paths are rooted at the process working directory. Traversal and
symlink escapes outside that root are rejected. Explicit absolute paths remain
supported. A relative `migration.dir` in `atlas.hcl` resolves from the project
file's directory. Ptah keeps that project directory handle open from
`atlas.hcl` evaluation, including `file()` and `fileset()`, through migration
capture, so replacing the project pathname cannot redirect the command.
Both relative and absolute project values must remain inside that opened root
after symbolic-link resolution; parent traversal that resolves outside and
external symbolic links are refused. An explicit CLI `--dir` keeps CLI path
semantics.

Ptah reads the directory twice and accepts it only when both observed captures
match. This best-effort check rejects observed differences, but cannot defeat
coordinated writers or an ABA change that restores the original bytes before
the next observation. Hostile writers require trusted immutable input, manifest
or process controls, or a filesystem-level snapshot. After acceptance, checksum
verification, migration registration, destructive linting, shadow rollback
verification, execution, and template reports all consume the same captured
bytes.

## Writing back to the directory

The verbs that write a migration directory — `migrate diff`, `migrate new`, and
native `ptah migrations generate`, `ptah migrations create`,
`ptah migrations checkpoint` and `ptah migrations data` — bind it the
same way and keep the binding. They open the directory and its parent once,
before staging, and every staged file, published migration, `atlas.sum` or
`ptah.sum`, journal, commit marker, rollback quarantine and cleanup entry is
named as a direct child of one of those two handles. A migration directory that
does not exist yet is created through the bound parent, so it is materialized
where the run looked rather than where the pathname points by then. Recovery of
an interrupted batch runs through the same handles.

Both commits inside that boundary are conditional on what the run observed. A
migration file is created exclusively, so a name taken since the version was
chosen is reported rather than overwritten. The integrity file is a replacement
by construction and cannot use the same rule, so its commit is bound to the
checksum state captured immediately before it: a rival that wrote its own
`atlas.sum` or `ptah.sum` in between is reported, and its bytes are left in
place.

`atlas.sum` and `ptah.sum` take the same path. Writing `ptah.sum` by pathname
and unconditionally lets a checkpoint or data migration land in one directory
while its checksum lands in another, leaving the first uncovered and the second
describing a snapshot it never held ([#1118](https://github.com/stokaro/ptah/issues/1118)).

Replacing the directory after the run validated it therefore cannot redirect
what it writes, and a directory configured through `atlas.hcl` stays inside the
opened project root. See
[the publication boundary](../../atlas/migrate-commands/#the-publication-boundary)
for what remains keyed to the pathname and why.

`ptah migrations generate` plans and publishes in two steps, so the directory
can be replaced between them by something outside the run's control. The plan
binds the directory while it is being built and holds that binding open until
its publication attempt returns, so the plan is a claim on a filesystem object
rather than on a pathname. Publication refuses a directory that is no longer
the object the plan holds — a substitute that holds exactly the files the plan
verified, and a directory removed and recreated at the same pathname, are both
refused. The refusal is `migration directory changed before publication`,
and nothing is written
([#1118](https://github.com/stokaro/ptah/issues/1118)).

Holding the directory open is what makes the answer the same on every platform.
Comparing a recorded `os.SameFile` identity instead would ask the operating
system whether two identifiers match, and an identifier belonging to a removed
directory can be handed straight back to its replacement: measured over 20
remove-and-recreate cycles of one pathname, ext4 reissued it 20 times and APFS
none, so the same code refused the substitution on one filesystem and accepted
it on another. An open directory cannot have its identifier reissued.

Holding the directory open is not a lock on it. On Unix another process renames
or removes the held directory exactly as it always could; the guarantee is that
the plan keeps writing to the object it retained, and refuses to write at all
once revalidation shows the pathname no longer names that object. On Windows an
open handle is stronger and the rename or removal may be refused or deferred
instead. The plan releases the directory when its publication attempt returns —
whether that attempt published or failed — and a plan that is never published at
all releases it when it is collected.

This changes behavior twice over. A run that previously published into a
recreated directory now fails instead. And a migration directory containing a
symbolic link that points outside itself — a shared migration linked in from
elsewhere — is refused by `ptah migrations generate` rather than followed,
because the directory is read, checksummed and published through the object the
run opened. `ptah migrations up` already refused such a directory, so what the
generator used to do was publish into a directory the applier would not read;
the two now agree. A link whose target is inside the migration directory is
unaffected. The refusal names the entry and the rule.

## Consequences

- **The directory is portable.** Every environment replays the same files in
  the same order, and the directory can be published to and consumed from an
  OCI registry (`--migrations-dir oci://...`) without changing what it applies.
  What travels does change what the integrity file *establishes*: `ptah.sum`
  sits inside the artifact rather than beside the migrations in a reviewed
  repository, so over a movable tag it proves the pulled files are internally
  consistent, not that they are the reviewed ones. Pinning a digest fixes which
  bytes a later pull gets; it does not say who published them, and whoever
  repointed the tag chose the digest you would be pinning — see
  [Identity, integrity, and authenticity](../../operate/oci-registry/#identity-integrity-and-authenticity).
- **Edits are a maintenance operation.** Because files are hashed and ordered,
  changing history has dedicated commands rather than ad-hoc file edits — see
  [Maintain migration history](../../versioned/maintain-history/).
- **State questions have two answers.** "What does the schema look like?" is a
  question for the database; "what is pending?" is a question for the
  directory minus the revision table (`ptah migrations status`). "What is in
  the directory?" is a third kind, and needs no database at all —
  `ptah migrations ls` names the files and `ptah migrations show` prints one's
  SQL.

## Where it appears

- The lifecycle that produces and consumes the directory: [Versioned migrations](../../versioned/overview/).
- Sealing and verifying it: [Integrity and safety](../../versioned/integrity-and-safety/).
- Bringing history from another tool into it: [Import from another tool](../../versioned/import/).
